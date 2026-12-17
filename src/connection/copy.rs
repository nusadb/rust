//! The `COPY` data formats (§12): rows to and from the text format, and the binary stream of
//! §12.4. Pure encoding and decoding; the connections move the bytes.

use crate::error::{Error, Result};
use crate::types::value::{ToSql, Value};
use crate::wire::binary;
use crate::wire::protocol::TypeTag;

/// How much row data goes into one `CopyData` frame.
pub(crate) const CHUNK_BYTES: usize = 64 * 1024;

/// The binary stream's signature: `NUSACOPY`, `0xFF`, `\r`, `\n`.
pub(crate) const SIGNATURE: &[u8; 11] = b"NUSACOPY\xff\r\n";

/// The binary stream's trailer: a field count of `-1`.
const TRAILER: [u8; 2] = (-1_i16).to_be_bytes();

/// Append one row as a text-format line: each value written as it binds as a parameter, tab
/// between fields, `\N` for `NULL`, and a backslash before a backslash, tab, newline or carriage
/// return inside a field.
pub(crate) fn text_row<P: ToSql>(row: &[P], out: &mut Vec<u8>) -> Result<()> {
    for (i, value) in row.iter().enumerate() {
        if i > 0 {
            out.push(b'\t');
        }
        match value.try_to_sql_text()? {
            None => out.extend_from_slice(b"\\N"),
            Some(bytes) => {
                for b in bytes {
                    match b {
                        b'\\' => out.extend_from_slice(b"\\\\"),
                        b'\t' => out.extend_from_slice(b"\\t"),
                        b'\n' => out.extend_from_slice(b"\\n"),
                        b'\r' => out.extend_from_slice(b"\\r"),
                        other => out.push(other),
                    }
                }
            }
        }
    }
    out.push(b'\n');
    Ok(())
}

/// One text-format line as its fields: escapes decoded, `None` for `\N`.
fn parse_text_line(line: &[u8]) -> Result<Vec<Option<String>>> {
    let mut fields = Vec::new();
    for raw in line.split(|&b| b == b'\t') {
        if raw == b"\\N" {
            fields.push(None);
            continue;
        }
        let mut field = Vec::with_capacity(raw.len());
        let mut bytes = raw.iter();
        while let Some(&b) = bytes.next() {
            if b != b'\\' {
                field.push(b);
                continue;
            }
            match bytes.next() {
                Some(b't') => field.push(b'\t'),
                Some(b'n') => field.push(b'\n'),
                Some(b'r') => field.push(b'\r'),
                Some(b'b') => field.push(0x08),
                Some(b'f') => field.push(0x0c),
                Some(b'v') => field.push(0x0b),
                Some(&other) => field.push(other),
                None => field.push(b'\\'),
            }
        }
        fields.push(Some(String::from_utf8(field).map_err(|_| {
            Error::Conversion("a COPY field is not valid UTF-8".to_owned())
        })?));
    }
    Ok(fields)
}

/// Splits the text-format data of a `COPY ... TO STDOUT` into rows; a row may be cut across two
/// `CopyData` frames.
#[derive(Default)]
pub(crate) struct TextRows {
    tail: Vec<u8>,
    pub(crate) rows: Vec<Vec<Option<String>>>,
}

impl TextRows {
    pub(crate) fn push(&mut self, chunk: &[u8]) -> Result<()> {
        self.tail.extend_from_slice(chunk);
        let mut start = 0;
        while let Some(end) = self.tail[start..].iter().position(|&b| b == b'\n') {
            let line = &self.tail[start..start + end];
            let row = parse_text_line(line)?;
            self.rows.push(row);
            start += end + 1;
        }
        self.tail.drain(..start);
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Vec<Vec<Option<String>>>> {
        if !self.tail.is_empty() {
            let row = parse_text_line(&self.tail)?;
            self.rows.push(row);
        }
        Ok(self.rows)
    }
}

/// The header of a binary stream: signature, no flags, no extension.
pub(crate) fn binary_header() -> Vec<u8> {
    let mut out = SIGNATURE.to_vec();
    out.extend_from_slice(&0_u32.to_be_bytes());
    out.extend_from_slice(&0_u32.to_be_bytes());
    out
}

/// The trailer that ends a binary stream.
pub(crate) fn binary_trailer() -> [u8; 2] {
    TRAILER
}

/// Append one row to a binary stream: each value's text written in the binary layout of its
/// column's type.
pub(crate) fn binary_row<P: ToSql>(row: &[P], types: &[TypeTag], out: &mut Vec<u8>) -> Result<()> {
    if row.len() != types.len() {
        return Err(Error::Usage(format!(
            "a row of {} values for {} column types",
            row.len(),
            types.len()
        )));
    }
    let count = i16::try_from(row.len())
        .map_err(|_| Error::Usage("a binary COPY row has at most 32767 fields".to_owned()))?;
    out.extend_from_slice(&count.to_be_bytes());
    for (value, &tag) in row.iter().zip(types) {
        match value.try_to_sql_text()? {
            None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
            Some(text) => {
                let text = String::from_utf8(text)
                    .map_err(|_| Error::Conversion("a parameter's text is not UTF-8".to_owned()))?;
                let field = binary::encode(tag, &text)?;
                let len = i32::try_from(field.len()).map_err(|_| {
                    Error::Conversion("a binary COPY field is larger than 2 GiB".to_owned())
                })?;
                out.extend_from_slice(&len.to_be_bytes());
                out.extend_from_slice(&field);
            }
        }
    }
    Ok(())
}

fn malformed(what: &str) -> Error {
    Error::Conversion(format!("malformed binary COPY stream: {what}"))
}

/// Reads a binary `COPY ... TO STDOUT` stream (§12.4), checking it as strictly as the server
/// checks a load: the signature, no flags, every row with one field per column, every field at
/// its type's width, the trailer, and nothing after it.
pub(crate) struct BinaryRows<'t> {
    types: &'t [TypeTag],
    buf: Vec<u8>,
    header_read: bool,
    ended: bool,
    pub(crate) rows: Vec<Vec<Value>>,
}

impl<'t> BinaryRows<'t> {
    pub(crate) fn new(types: &'t [TypeTag]) -> Self {
        Self {
            types,
            buf: Vec::new(),
            header_read: false,
            ended: false,
            rows: Vec::new(),
        }
    }

    pub(crate) fn push(&mut self, chunk: &[u8]) -> Result<()> {
        if self.ended {
            if chunk.is_empty() {
                return Ok(());
            }
            return Err(malformed("data after the trailer"));
        }
        self.buf.extend_from_slice(chunk);
        let mut at = 0;
        if !self.header_read {
            let Some(consumed) = self.header()? else {
                return Ok(());
            };
            at = consumed;
            self.header_read = true;
        }
        while let Some(consumed) = self.row(at)? {
            at += consumed;
            if self.ended {
                if at != self.buf.len() {
                    return Err(malformed("data after the trailer"));
                }
                break;
            }
        }
        self.buf.drain(..at);
        Ok(())
    }

    /// The header's length once it has all arrived.
    fn header(&self) -> Result<Option<usize>> {
        let buf = &self.buf;
        let fixed = SIGNATURE.len() + 8;
        let check = buf.len().min(SIGNATURE.len());
        if buf[..check] != SIGNATURE[..check] {
            return Err(malformed("bad signature"));
        }
        if buf.len() < fixed {
            return Ok(None);
        }
        let flags = u32::from_be_bytes([buf[11], buf[12], buf[13], buf[14]]);
        if flags != 0 {
            return Err(malformed("a flag bit is set"));
        }
        let extension = u32::from_be_bytes([buf[15], buf[16], buf[17], buf[18]]) as usize;
        let total = fixed
            .checked_add(extension)
            .ok_or_else(|| malformed("header extension too long"))?;
        Ok((buf.len() >= total).then_some(total))
    }

    /// The length of the row (or trailer) at `at`, once it has all arrived.
    fn row(&mut self, at: usize) -> Result<Option<usize>> {
        let buf = &self.buf[at..];
        let Some(count) = buf.get(..2) else {
            return Ok(None);
        };
        let count = i16::from_be_bytes([count[0], count[1]]);
        if count == -1 {
            self.ended = true;
            return Ok(Some(2));
        }
        if usize::try_from(count).ok() != Some(self.types.len()) {
            return Err(malformed(&format!(
                "a row of {count} fields for {} column types",
                self.types.len()
            )));
        }
        let mut pos = 2;
        let mut fields = Vec::with_capacity(self.types.len());
        for &tag in self.types {
            let Some(len) = buf.get(pos..pos + 4) else {
                return Ok(None);
            };
            let len = i32::from_be_bytes([len[0], len[1], len[2], len[3]]);
            pos += 4;
            if len == -1 {
                fields.push(Value::Null);
                continue;
            }
            let len = usize::try_from(len).map_err(|_| malformed("a negative field length"))?;
            let Some(bytes) = buf.get(pos..pos + len) else {
                return Ok(None);
            };
            fields.push(binary::decode(bytes, tag)?);
            pos += len;
        }
        self.rows.push(fields);
        Ok(Some(pos))
    }

    pub(crate) fn finish(self) -> Result<Vec<Vec<Value>>> {
        if !self.header_read {
            return Err(malformed("the stream ended inside the header"));
        }
        if !self.ended {
            return Err(malformed("the stream ended without its trailer"));
        }
        Ok(self.rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_rows_escape_and_unescape() {
        let mut out = Vec::new();
        let row: [&dyn ToSql; 4] = [&1_i64, &"a\tb\\c\nd", &Option::<i64>::None, &true];
        text_row(&row, &mut out).unwrap();
        assert_eq!(out, b"1\ta\\tb\\\\c\\nd\t\\N\ttrue\n");
        let mut rows = TextRows::default();
        rows.push(&out[..5]).unwrap();
        rows.push(&out[5..]).unwrap();
        assert_eq!(
            rows.finish().unwrap(),
            vec![vec![
                Some("1".to_owned()),
                Some("a\tb\\c\nd".to_owned()),
                None,
                Some("true".to_owned())
            ]]
        );
    }

    fn stream(rows: &[Vec<&dyn ToSql>], types: &[TypeTag]) -> Vec<u8> {
        let mut out = binary_header();
        for row in rows {
            binary_row(row, types, &mut out).unwrap();
        }
        out.extend_from_slice(&binary_trailer());
        out
    }

    #[test]
    fn a_binary_stream_reads_back_byte_by_byte() {
        let types = [TypeTag::Int, TypeTag::Text, TypeTag::Date];
        let date = Value::Typed {
            tag: TypeTag::Date,
            text: "2024-01-02".to_owned(),
        };
        let data = stream(
            &[
                vec![&1_i64, &"a\tb", &date],
                vec![&2_i64, &Option::<&str>::None, &date],
            ],
            &types,
        );
        let mut reader = BinaryRows::new(&types);
        for b in &data {
            reader.push(std::slice::from_ref(b)).unwrap();
        }
        let rows = reader.finish().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Value::Int(1));
        assert_eq!(rows[0][1], Value::Text("a\tb".to_owned()));
        assert_eq!(rows[0][2], date);
        assert_eq!(rows[1][1], Value::Null);
    }

    #[test]
    fn a_malformed_binary_stream_is_refused() {
        let types = [TypeTag::Int];
        let good = stream(&[vec![&1_i64]], &types);
        let read = |data: &[u8]| {
            let mut r = BinaryRows::new(&types);
            r.push(data).and_then(|()| r.finish())
        };
        assert!(read(&good).is_ok());
        let mut bad_signature = good.clone();
        bad_signature[0] = b'X';
        assert!(read(&bad_signature).is_err());
        let mut flagged = good.clone();
        flagged[14] = 1;
        assert!(read(&flagged).is_err());
        assert!(read(&good[..good.len() - 2]).is_err(), "no trailer");
        assert!(read(&good[..10]).is_err(), "inside the header");
        let mut extra = good.clone();
        extra.push(0);
        assert!(read(&extra).is_err(), "bytes after the trailer");
        let two_columns = stream(&[vec![&1_i64, &2_i64]], &[TypeTag::Int, TypeTag::Int]);
        assert!(read(&two_columns).is_err(), "wrong field count");
        // A row that says it has no fields, followed by what would read as one.
        let mut no_fields = binary_header();
        no_fields.extend_from_slice(&0_i16.to_be_bytes());
        no_fields.extend_from_slice(&8_i32.to_be_bytes());
        no_fields.extend_from_slice(&1_i64.to_be_bytes());
        no_fields.extend_from_slice(&binary_trailer());
        assert!(
            read(&no_fields).is_err(),
            "a field count of 0 for one column"
        );
        let mut short_int = binary_header();
        short_int.extend_from_slice(&1_i16.to_be_bytes());
        short_int.extend_from_slice(&4_i32.to_be_bytes());
        short_int.extend_from_slice(&[0, 0, 0, 1]);
        short_int.extend_from_slice(&binary_trailer());
        assert!(read(&short_int).is_err(), "an INT of 4 bytes");
        let mut negative = binary_header();
        negative.extend_from_slice(&1_i16.to_be_bytes());
        negative.extend_from_slice(&(-2_i32).to_be_bytes());
        negative.extend_from_slice(&binary_trailer());
        assert!(read(&negative).is_err(), "a length of -2");
        // A header extension is skipped.
        let mut extended = SIGNATURE.to_vec();
        extended.extend_from_slice(&0_u32.to_be_bytes());
        extended.extend_from_slice(&3_u32.to_be_bytes());
        extended.extend_from_slice(b"abc");
        extended.extend_from_slice(&good[19..]);
        assert_eq!(read(&extended).unwrap().len(), 1);
    }

    #[test]
    fn a_binary_row_needs_a_type_per_value() {
        let mut out = Vec::new();
        let row: [&dyn ToSql; 2] = [&1_i64, &2_i64];
        assert!(binary_row(&row, &[TypeTag::Int], &mut out).is_err());
        let bad: [&dyn ToSql; 1] = [&"x"];
        assert!(binary_row(&bad, &[TypeTag::Int], &mut out).is_err());
    }
}
