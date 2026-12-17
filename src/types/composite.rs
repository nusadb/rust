//! Composite (row) values: a user-defined type's fields read from the server, and a composite
//! value's text, `(1,"a b",)`, split into typed fields.

use std::sync::Arc;

use crate::error::{Error, Result};
use crate::sql::quote_ident;
use crate::types::value::{FromSql, Value};
use crate::wire::protocol::TypeTag;

/// The separator between the parts of a composite type's definition in the server's catalog.
const DEF_SEPARATOR: char = '\u{1f}';

/// One field of a composite type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeField {
    /// The field's name.
    pub name: String,
    /// The field's type as declared (`INT`, `NUMERIC(10,2)`, `TEXT[]`).
    pub type_name: String,
    /// The field's type as the server reports a column of it.
    pub tag: TypeTag,
}

/// A composite type's name and fields, in declared order: from
/// `Connection::composite_type` (or the async twin), or built by hand with [`CompositeType::new`].
/// It reads a composite value into a [`Record`] whose fields have their types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeType {
    name: String,
    fields: Vec<CompositeField>,
    names: Arc<Vec<String>>,
}

impl CompositeType {
    /// A composite type with these fields.
    #[must_use]
    pub fn new(name: &str, fields: Vec<CompositeField>) -> Self {
        let names = Arc::new(fields.iter().map(|f| f.name.clone()).collect());
        Self {
            name: name.to_owned(),
            fields,
            names,
        }
    }

    /// The type's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The fields, in declared order.
    #[must_use]
    pub fn fields(&self) -> &[CompositeField] {
        &self.fields
    }

    /// Read a composite value (a column of this type) into a [`Record`], each field decoded at
    /// its type. `NULL` is an error; read the column as `Option<Record>` through
    /// [`CompositeType::parse_opt`] when it may be `NULL`.
    ///
    /// # Errors
    /// [`Error::Conversion`] when the value is not a composite of this many fields.
    pub fn parse(&self, value: &Value) -> Result<Record> {
        match value {
            Value::Text(s) | Value::Typed { text: s, .. } => self.parse_text(s),
            other => Err(Error::Conversion(format!(
                "cannot read {other:?} as a {} value",
                self.name
            ))),
        }
    }

    /// [`CompositeType::parse`], with `NULL` as `None`.
    ///
    /// # Errors
    /// As [`CompositeType::parse`].
    pub fn parse_opt(&self, value: &Value) -> Result<Option<Record>> {
        if value.is_null() {
            return Ok(None);
        }
        self.parse(value).map(Some)
    }

    /// Read a composite value's text into a [`Record`].
    ///
    /// # Errors
    /// [`Error::Conversion`] when the text is not a composite of this many fields.
    pub fn parse_text(&self, text: &str) -> Result<Record> {
        let raw = split_record(text)?;
        if raw.len() != self.fields.len() {
            return Err(Error::Conversion(format!(
                "a {} value has {} fields, not {}",
                self.name,
                self.fields.len(),
                raw.len()
            )));
        }
        let values = raw
            .into_iter()
            .zip(&self.fields)
            .map(|(field, def)| Value::decode(field.map(String::into_bytes), def.tag))
            .collect::<Result<_>>()?;
        Ok(Record {
            names: Some(Arc::clone(&self.names)),
            values,
        })
    }

    /// Read a composite value into `T` through its [`FromRecord`].
    ///
    /// # Errors
    /// As [`CompositeType::parse`], or `T`'s own conversion error.
    pub fn decode<T: FromRecord>(&self, value: &Value) -> Result<T> {
        T::from_record(&self.parse(value)?)
    }

    /// The catalog query for a type's definition.
    pub(crate) const CATALOG_SQL: &'static str =
        "SELECT def FROM nusadb_composites WHERE name = $1";

    /// The `(name, type)` pairs of a stored definition.
    pub(crate) fn parse_definition(name: &str, def: &str) -> Result<Vec<(String, String)>> {
        let parts: Vec<&str> = def.split(DEF_SEPARATOR).collect();
        if parts.len() % 2 != 0 || parts.is_empty() {
            return Err(Error::Protocol(format!(
                "the server's definition of composite type {name:?} is malformed"
            )));
        }
        Ok(parts
            .chunks_exact(2)
            .map(|pair| (pair[0].to_owned(), pair[1].to_owned()))
            .collect())
    }

    /// A query whose result columns have the fields' types, so the server reports each field's
    /// tag: `SELECT (NULL::"t")."a", ... LIMIT 0`.
    pub(crate) fn probe_sql(name: &str, fields: &[(String, String)]) -> Result<String> {
        let type_name = quote_ident(name)?;
        let columns = fields
            .iter()
            .map(|(field, _)| Ok(format!("(NULL::{type_name}).{}", quote_ident(field)?)))
            .collect::<Result<Vec<_>>>()?;
        Ok(format!("SELECT {} LIMIT 0", columns.join(", ")))
    }

    /// Put together the definition and the probed tags.
    pub(crate) fn from_parts(name: &str, fields: Vec<(String, String)>, tags: &[TypeTag]) -> Self {
        let fields = fields
            .into_iter()
            .enumerate()
            .map(|(i, (field, type_name))| CompositeField {
                name: field,
                type_name,
                tag: tags.get(i).copied().unwrap_or(TypeTag::Unknown),
            })
            .collect();
        Self::new(name, fields)
    }
}

/// A composite value's fields. From [`CompositeType::parse`] each field has its type; read
/// straight from a column ([`FromSql`]) every field is text, which [`Record::get`] still converts
/// to any type whose text it is.
#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    names: Option<Arc<Vec<String>>>,
    values: Vec<Value>,
}

impl Record {
    /// Split a composite value's text into untyped fields.
    ///
    /// # Errors
    /// [`Error::Conversion`] when the text is not a composite value.
    pub fn parse(text: &str) -> Result<Self> {
        Ok(Self {
            names: None,
            values: split_record(text)?
                .into_iter()
                .map(|f| f.map_or(Value::Null, Value::Text))
                .collect(),
        })
    }

    /// The number of fields.
    #[must_use]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether there are no fields.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// The raw value of field `index`.
    #[must_use]
    pub fn value(&self, index: usize) -> Option<&Value> {
        self.values.get(index)
    }

    /// Every field's value, in order.
    #[must_use]
    pub fn values(&self) -> &[Value] {
        &self.values
    }

    /// Field `index` as `T`.
    ///
    /// # Errors
    /// [`Error::Conversion`] when there is no such field or it is not a `T`.
    pub fn get<T: FromSql>(&self, index: usize) -> Result<T> {
        let value = self
            .values
            .get(index)
            .ok_or_else(|| Error::Conversion(format!("record field {index} out of range")))?;
        T::from_sql(value)
    }

    /// The field named `name` as `T` (only for a record read through its [`CompositeType`]).
    ///
    /// # Errors
    /// [`Error::Conversion`] when there is no such field or it is not a `T`.
    pub fn get_by_name<T: FromSql>(&self, name: &str) -> Result<T> {
        let index = self
            .names
            .as_ref()
            .and_then(|names| names.iter().position(|n| n == name))
            .ok_or_else(|| Error::Conversion(format!("no record field named {name:?}")))?;
        self.get(index)
    }
}

impl FromSql for Record {
    /// The fields of a composite column, as text.
    fn from_sql(value: &Value) -> Result<Self> {
        match value {
            Value::Text(s) | Value::Typed { text: s, .. } => Self::parse(s),
            other => Err(Error::Conversion(format!(
                "cannot read {other:?} as a record"
            ))),
        }
    }
}

/// Build a Rust value from a [`Record`], as [`FromRow`](crate::FromRow) does from a row.
pub trait FromRecord: Sized {
    /// Build `Self`, or fail with a conversion error.
    ///
    /// # Errors
    /// [`Error::Conversion`] when a field is missing or of the wrong type.
    fn from_record(record: &Record) -> Result<Self>;
}

impl FromRecord for Record {
    fn from_record(record: &Record) -> Result<Self> {
        Ok(record.clone())
    }
}

/// Split a composite value's text, `(1,"a b",)`, into its fields: `None` for an empty unquoted
/// field (`NULL`), and quoted fields unquoted (`""` and `\"` are a quote, `\\` a backslash).
///
/// # Errors
/// [`Error::Conversion`] when the text is not in parentheses or a quote is not closed.
pub fn split_record(text: &str) -> Result<Vec<Option<String>>> {
    let bad = || Error::Conversion(format!("not a composite value: {text:?}"));
    let body = text
        .trim()
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(bad)?;
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut quoted_field = false;
    let mut in_quotes = false;
    let mut chars = body.chars().peekable();
    while let Some(c) = chars.next() {
        if in_quotes {
            match c {
                '\\' => current.push(chars.next().ok_or_else(bad)?),
                '"' if chars.peek() == Some(&'"') => {
                    chars.next();
                    current.push('"');
                }
                '"' => in_quotes = false,
                c => current.push(c),
            }
            continue;
        }
        match c {
            '"' => {
                in_quotes = true;
                quoted_field = true;
            }
            ',' => {
                fields.push((quoted_field || !current.is_empty()).then(|| current.clone()));
                current.clear();
                quoted_field = false;
            }
            '\\' => current.push(chars.next().ok_or_else(bad)?),
            c => current.push(c),
        }
    }
    if in_quotes {
        return Err(bad());
    }
    fields.push((quoted_field || !current.is_empty()).then_some(current));
    Ok(fields)
}

/// The error for a type the catalog does not have.
fn missing(name: &str) -> Error {
    Error::Usage(format!("there is no composite type named {name:?}"))
}

impl crate::Connection {
    /// Read composite type `name`'s fields and their types from the server. The definition lives
    /// in a catalog only a superuser may read; for any other role this fails with SQLSTATE
    /// `42501`, and [`CompositeType::new`] builds the type by hand instead.
    ///
    /// # Errors
    /// A server error, or [`Error::Usage`] when there is no such type.
    pub fn composite_type(&mut self, name: &str) -> Result<CompositeType> {
        let found = self.run_unnamed(CompositeType::CATALOG_SQL, &[&name], false)?;
        let def: String = found.rows.first().ok_or_else(|| missing(name))?.get(0)?;
        let fields = CompositeType::parse_definition(name, &def)?;
        let probe = self.query(&CompositeType::probe_sql(name, &fields)?)?;
        Ok(CompositeType::from_parts(name, fields, &probe.column_types))
    }
}

#[cfg(feature = "async")]
impl crate::AsyncConnection {
    /// [`Connection::composite_type`](crate::Connection::composite_type) on an async connection.
    ///
    /// # Errors
    /// As [`Connection::composite_type`](crate::Connection::composite_type).
    pub async fn composite_type(&mut self, name: &str) -> Result<CompositeType> {
        let found = self
            .run_unnamed(CompositeType::CATALOG_SQL, &[&name], false)
            .await?;
        let def: String = found.rows.first().ok_or_else(|| missing(name))?.get(0)?;
        let fields = CompositeType::parse_definition(name, &def)?;
        let probe = self
            .query(&CompositeType::probe_sql(name, &fields)?)
            .await?;
        Ok(CompositeType::from_parts(name, fields, &probe.column_types))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_split_with_quotes_and_nulls() {
        assert_eq!(
            split_record(r#"(1,"a b",)"#).unwrap(),
            vec![Some("1".into()), Some("a b".into()), None]
        );
        assert_eq!(
            split_record(r#"(1,"a""b",,""," x")"#).unwrap(),
            vec![
                Some("1".into()),
                Some("a\"b".into()),
                None,
                Some(String::new()),
                Some(" x".into())
            ]
        );
        assert_eq!(
            split_record(r#"("{1,2}","{""a"": 1}")"#).unwrap(),
            vec![Some("{1,2}".into()), Some("{\"a\": 1}".into())]
        );
        assert_eq!(split_record("()").unwrap(), vec![None]);
        assert!(split_record("1,2").is_err());
        assert!(split_record("(\"open)").is_err());
    }

    #[test]
    fn a_typed_record_decodes_each_field_at_its_type() {
        let ty = CompositeType::new(
            "pt",
            vec![
                CompositeField {
                    name: "x".into(),
                    type_name: "INT".into(),
                    tag: TypeTag::Int,
                },
                CompositeField {
                    name: "ok".into(),
                    type_name: "BOOL".into(),
                    tag: TypeTag::Bool,
                },
                CompositeField {
                    name: "d".into(),
                    type_name: "DATE".into(),
                    tag: TypeTag::Date,
                },
            ],
        );
        let record = ty.parse_text("(7,true,)").unwrap();
        assert_eq!(record.value(0), Some(&Value::Int(7)));
        assert_eq!(record.value(1), Some(&Value::Bool(true)));
        assert_eq!(record.value(2), Some(&Value::Null));
        assert_eq!(record.get_by_name::<i64>("x").unwrap(), 7);
        assert!(record.get_by_name::<i64>("nope").is_err());
        assert!(ty.parse_text("(1,true)").is_err(), "a field short");
        let untyped = Record::parse("(7,true,)").unwrap();
        assert_eq!(untyped.get::<i64>(0).unwrap(), 7);
        assert!(untyped.get::<bool>(1).unwrap());
        assert_eq!(untyped.get::<Option<String>>(2).unwrap(), None);
    }

    #[test]
    fn definitions_and_probes() {
        let fields =
            CompositeType::parse_definition("pt", "x\u{1f}INT\u{1f}b c\u{1f}TEXT").unwrap();
        assert_eq!(
            fields,
            vec![
                ("x".to_owned(), "INT".to_owned()),
                ("b c".to_owned(), "TEXT".to_owned())
            ]
        );
        assert_eq!(
            CompositeType::probe_sql("we ird", &fields).unwrap(),
            "SELECT (NULL::\"we ird\").\"x\", (NULL::\"we ird\").\"b c\" LIMIT 0"
        );
        assert!(CompositeType::parse_definition("pt", "x").is_err());
    }
}
