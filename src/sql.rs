//! Building SQL text safely: quoted identifiers, quoted literals, and a small [`Sql`] type that
//! composes fragments with [`Sql::format`] and [`Sql::join`].
//!
//! Prefer parameters (`$1`) for values: they never touch the SQL text. Use this module for what a
//! parameter cannot carry, such as a table or column name chosen at run time, or a value in a
//! statement that takes no parameters (`SET`, `NOTIFY`, a `DEFAULT` in DDL).
//!
//! ```
//! use nusadb::sql::Sql;
//!
//! let table = "order items"; // from user input
//! let query = Sql::raw("SELECT {} FROM {} WHERE {} = {}").format(&[
//!     Sql::join(", ", [Sql::ident("id")?, Sql::ident("qty")?]),
//!     Sql::name(&format!("shop.\"{table}\""))?,
//!     Sql::ident("status")?,
//!     Sql::literal(&"it's paid")?,
//! ])?;
//! assert_eq!(
//!     query.as_str(),
//!     r#"SELECT "id", "qty" FROM "shop"."order items" WHERE "status" = 'it''s paid'"#
//! );
//! # Ok::<(), nusadb::Error>(())
//! ```
//!
//! Identifiers are always double-quoted, so a name is taken exactly as written (case included)
//! and can never end the quoting early. Literals are single-quoted with embedded quotes doubled;
//! the server reads a quoted string verbatim (a backslash is an ordinary character), so a value
//! cannot escape its literal either. Text holding a NUL character is refused, since the server
//! refuses it too.

use std::fmt;

use crate::error::{Error, Result};
use crate::types::value::ToSql;
use crate::wire::protocol::TypeTag;

/// A fragment of SQL text. Build it from trusted text with [`Sql::raw`], and from untrusted names
/// and values with [`Sql::ident`], [`Sql::name`] and [`Sql::literal`]; combine fragments with
/// [`Sql::format`] and [`Sql::join`]. The result is a plain string to pass to any query call.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct Sql(String);

fn refuse_nul(text: &str, what: &str) -> Result<()> {
    if text.contains('\0') {
        return Err(Error::Usage(format!(
            "{what} holds a NUL character, which SQL text cannot carry"
        )));
    }
    Ok(())
}

impl Sql {
    /// Trusted SQL text, used as it is. Never pass text that came from outside the program: that
    /// is what [`Sql::ident`] and [`Sql::literal`] are for.
    pub fn raw(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    /// One identifier, double-quoted (`"order items"`).
    ///
    /// # Errors
    /// [`Error::Usage`] for an empty name or one holding a NUL character.
    pub fn ident(name: &str) -> Result<Self> {
        quote_ident(name).map(Self)
    }

    /// A qualified name from its parts, each quoted on its own (`["shop", "items"]` is
    /// `"shop"."items"`).
    ///
    /// # Errors
    /// [`Error::Usage`] for no parts, or a part that [`Sql::ident`] refuses.
    pub fn ident_path<I, S>(parts: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let quoted = parts
            .into_iter()
            .map(|p| quote_ident(p.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        if quoted.is_empty() {
            return Err(Error::Usage("a name needs at least one part".to_owned()));
        }
        Ok(Self(quoted.join(".")))
    }

    /// A possibly qualified name written with dots (`shop.items`). A part in double quotes is
    /// taken as written, dots included (`shop."odd.name"`), with `""` for a quote inside it.
    ///
    /// # Errors
    /// [`Error::Usage`] for an empty part, an unclosed quote, text right after a closing quote,
    /// or a NUL character.
    pub fn name(dotted: &str) -> Result<Self> {
        refuse_nul(dotted, "a name")?;
        let parts = split_dotted(dotted)
            .ok_or_else(|| Error::Usage(format!("not a well-formed name: {dotted:?}")))?;
        Self::ident_path(parts)
    }

    /// A value as a literal, written the way it binds as a parameter: `NULL`, `TRUE`/`FALSE`, an
    /// integer as its digits, and anything else as a quoted string, with a cast to its type when
    /// the type is not text (`'2024-01-01'::DATE`). Arrays, ranges, vectors and geometry stay
    /// uncast, so the server types them where they are used, as it does their parameters.
    ///
    /// # Errors
    /// [`Error::Conversion`] when the value cannot be rendered, [`Error::Usage`] when its text
    /// holds a NUL character.
    pub fn literal<T: ToSql + ?Sized>(value: &T) -> Result<Self> {
        quote_literal(value).map(Self)
    }

    /// A positional parameter marker, `$n` (from 1).
    ///
    /// # Errors
    /// [`Error::Usage`] for `0`.
    pub fn placeholder(n: usize) -> Result<Self> {
        if n == 0 {
            return Err(Error::Usage("parameters are numbered from $1".to_owned()));
        }
        Ok(Self(format!("${n}")))
    }

    /// Fill this template's `{}` markers with `args`, in order, or `{0}`, `{1}`... by position.
    /// `{{` and `}}` stand for literal braces. Every marker must have an argument and every
    /// argument must be used.
    ///
    /// # Errors
    /// [`Error::Usage`] for a marker with no argument, an unused argument, a malformed marker, or
    /// both marker styles in one template.
    pub fn format(&self, args: &[Self]) -> Result<Self> {
        let template = &self.0;
        let mut out =
            String::with_capacity(template.len() + args.iter().map(|a| a.0.len()).sum::<usize>());
        let mut used = vec![false; args.len()];
        let mut next_auto = 0;
        let mut auto = false;
        let mut explicit = false;
        let mut chars = template.char_indices().peekable();
        let usage = |m: String| Error::Usage(m);
        while let Some((at, c)) = chars.next() {
            match c {
                '{' if chars.peek().map(|&(_, c)| c) == Some('{') => {
                    chars.next();
                    out.push('{');
                }
                '{' => {
                    let mut spec = String::new();
                    loop {
                        match chars.next() {
                            Some((_, '}')) => break,
                            Some((_, d)) if d.is_ascii_digit() => spec.push(d),
                            _ => {
                                return Err(usage(format!(
                                    "malformed marker at byte {at} of the template"
                                )))
                            }
                        }
                    }
                    let index = if spec.is_empty() {
                        auto = true;
                        next_auto += 1;
                        next_auto - 1
                    } else {
                        explicit = true;
                        spec.parse::<usize>()
                            .map_err(|_| usage(format!("marker {{{spec}}} is out of range")))?
                    };
                    if auto && explicit {
                        return Err(usage(
                            "a template uses {} or {0} markers, not both".to_owned(),
                        ));
                    }
                    let arg = args.get(index).ok_or_else(|| {
                        usage(format!(
                            "the template needs argument {index} but {} were given",
                            args.len()
                        ))
                    })?;
                    if let Some(slot) = used.get_mut(index) {
                        *slot = true;
                    }
                    out.push_str(&arg.0);
                }
                '}' if chars.peek().map(|&(_, c)| c) == Some('}') => {
                    chars.next();
                    out.push('}');
                }
                '}' => {
                    return Err(usage(format!(
                        "a lone }} at byte {at} of the template; write }}}} for a brace"
                    )))
                }
                c => out.push(c),
            }
        }
        if let Some(unused) = used.iter().position(|u| !u) {
            return Err(usage(format!(
                "argument {unused} is not used by the template"
            )));
        }
        Ok(Self(out))
    }

    /// `items` joined by the trusted `separator` (`", "`, `" AND "`).
    pub fn join<I: IntoIterator<Item = Self>>(separator: &str, items: I) -> Self {
        Self(
            items
                .into_iter()
                .map(|s| s.0)
                .collect::<Vec<_>>()
                .join(separator),
        )
    }

    /// The SQL text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The SQL text, owned.
    #[must_use]
    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Display for Sql {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for Sql {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<Sql> for String {
    fn from(sql: Sql) -> Self {
        sql.0
    }
}

/// One identifier, double-quoted with any quote inside it doubled.
///
/// # Errors
/// [`Error::Usage`] for an empty name or one holding a NUL character.
pub fn quote_ident(name: &str) -> Result<String> {
    refuse_nul(name, "an identifier")?;
    if name.is_empty() {
        return Err(Error::Usage("an identifier cannot be empty".to_owned()));
    }
    Ok(quote_ident_unchecked(name))
}

/// A value as a SQL literal (see [`Sql::literal`]).
///
/// # Errors
/// As [`Sql::literal`].
pub fn quote_literal<T: ToSql + ?Sized>(value: &T) -> Result<String> {
    let Some(bytes) = value.try_to_sql_text()? else {
        return Ok("NULL".to_owned());
    };
    let text = String::from_utf8(bytes)
        .map_err(|_| Error::Conversion("a literal's text is not UTF-8".to_owned()))?;
    refuse_nul(&text, "a literal")?;
    let tag = value.type_tag();
    match tag {
        TypeTag::Bool => match text.as_str() {
            "true" | "t" => return Ok("TRUE".to_owned()),
            "false" | "f" => return Ok("FALSE".to_owned()),
            _ => {}
        },
        TypeTag::Int if text.parse::<i64>().is_ok() => {
            // A negative number in parentheses, so it can never join a preceding `-` into `--`.
            return Ok(if text.starts_with('-') {
                format!("({text})")
            } else {
                text
            });
        }
        _ => {}
    }
    let quoted = quote_string(&text);
    Ok(match cast_name(tag) {
        Some(cast) => format!("{quoted}::{cast}"),
        None => quoted,
    })
}

/// A string as a quoted literal, quotes doubled.
pub(crate) fn quote_string(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The cast that keeps a quoted literal at its type, or `None` where the server types it from use.
const fn cast_name(tag: TypeTag) -> Option<&'static str> {
    Some(match tag {
        TypeTag::Bool => "BOOL",
        TypeTag::Int => "INT8",
        TypeTag::Float => "FLOAT8",
        TypeTag::Numeric => "NUMERIC",
        TypeTag::Bytes => "BYTEA",
        TypeTag::Date => "DATE",
        TypeTag::Time => "TIME",
        TypeTag::TimeTz => "TIMETZ",
        TypeTag::Timestamp => "TIMESTAMP",
        TypeTag::TimestampTz => "TIMESTAMPTZ",
        TypeTag::Interval => "INTERVAL",
        TypeTag::Uuid => "UUID",
        TypeTag::Json => "JSON",
        TypeTag::Macaddr => "MACADDR",
        TypeTag::Macaddr8 => "MACADDR8",
        TypeTag::Inet => "INET",
        TypeTag::Cidr => "CIDR",
        TypeTag::Bit | TypeTag::Varbit => "VARBIT",
        TypeTag::Tsvector => "TSVECTOR",
        TypeTag::Tsquery => "TSQUERY",
        TypeTag::Xml => "XML",
        _ => return None,
    })
}

/// Double-quote an identifier without checking it (the ORM's infallible quoting; the server
/// refuses a NUL itself).
pub(crate) fn quote_ident_unchecked(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Split a dotted name into its parts, unquoting a quoted part. `None` for an empty part, an
/// unclosed quote, or text right after a closing quote.
fn split_dotted(name: &str) -> Option<Vec<String>> {
    let mut parts = Vec::new();
    let mut chars = name.chars().peekable();
    loop {
        let mut part = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            loop {
                match chars.next()? {
                    '"' if chars.peek() == Some(&'"') => {
                        chars.next();
                        part.push('"');
                    }
                    '"' => break,
                    c => part.push(c),
                }
            }
            if !matches!(chars.peek(), None | Some('.')) {
                return None;
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == '.' {
                    break;
                }
                if c == '"' {
                    return None;
                }
                part.push(c);
                chars.next();
            }
        }
        if part.is_empty() {
            return None;
        }
        parts.push(part);
        match chars.next() {
            Some('.') => {}
            None => return Some(parts),
            Some(_) => return None,
        }
    }
}

/// The ORM's lenient form of [`Sql::name`]: each `.`-separated part is quoted on its own, a part
/// in double quotes is kept as written, and a quoted part that is never closed makes the whole
/// name one identifier, so the output is always balanced whatever the input.
pub(crate) fn quote_name_lenient(name: &str) -> String {
    split_name_lenient(name).unwrap_or_else(|| quote_ident_unchecked(name))
}

fn split_name_lenient(name: &str) -> Option<String> {
    let mut out = String::with_capacity(name.len() + 4);
    let mut chars = name.chars().peekable();
    loop {
        if chars.peek() == Some(&'"') {
            // A quoted part: copy it through its closing quote (`""` is an escaped quote).
            out.push(chars.next().unwrap_or('"'));
            let mut closed = false;
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        out.push(chars.next().unwrap_or('"'));
                    } else {
                        closed = true;
                        break;
                    }
                }
            }
            if !closed {
                return None;
            }
        } else {
            let mut part = String::new();
            while let Some(&c) = chars.peek() {
                if c == '.' {
                    break;
                }
                part.push(c);
                chars.next();
            }
            out.push_str(&quote_ident_unchecked(&part));
        }
        match chars.next() {
            Some('.') => out.push('.'),
            Some(c) => {
                // Text after a quoted part: keep it in the same identifier rather than drop it.
                let rest: String = std::iter::once(c).chain(chars).collect();
                out.push_str(&quote_ident_unchecked(&rest));
                return Some(out);
            }
            None => return Some(out),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::value::Value;

    #[test]
    fn identifiers_are_always_quoted_and_closed() {
        assert_eq!(quote_ident("users").unwrap(), "\"users\"");
        assert_eq!(quote_ident("Mixed Case").unwrap(), "\"Mixed Case\"");
        assert_eq!(
            quote_ident("x\"; DROP TABLE t; --").unwrap(),
            "\"x\"\"; DROP TABLE t; --\""
        );
        assert!(quote_ident("").is_err());
        assert!(quote_ident("a\0b").is_err());
        assert_eq!(
            Sql::ident_path(["shop", "order items"]).unwrap().as_str(),
            "\"shop\".\"order items\""
        );
        assert!(Sql::ident_path(Vec::<&str>::new()).is_err());
    }

    #[test]
    fn dotted_names_split_on_unquoted_dots() {
        assert_eq!(Sql::name("a.b").unwrap().as_str(), "\"a\".\"b\"");
        assert_eq!(
            Sql::name("a.\"odd.name\"").unwrap().as_str(),
            "\"a\".\"odd.name\""
        );
        assert_eq!(
            Sql::name("\"we\"\"ird\"").unwrap().as_str(),
            "\"we\"\"ird\""
        );
        for bad in ["", "a.", ".a", "a..b", "\"open", "\"x\"y", "a\"b", "a\0"] {
            assert!(Sql::name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn literals_cannot_escape_their_quotes() {
        assert_eq!(quote_literal(&"it's").unwrap(), "'it''s'");
        assert_eq!(
            quote_literal(&"'); DROP TABLE t; --").unwrap(),
            "'''); DROP TABLE t; --'"
        );
        assert_eq!(quote_literal(&"back\\slash").unwrap(), "'back\\slash'");
        assert_eq!(quote_literal(&Option::<i64>::None).unwrap(), "NULL");
        assert_eq!(quote_literal(&true).unwrap(), "TRUE");
        assert_eq!(quote_literal(&42_i64).unwrap(), "42");
        assert_eq!(quote_literal(&-42_i64).unwrap(), "(-42)");
        assert_eq!(quote_literal(&1.5_f64).unwrap(), "'1.5'::FLOAT8");
        assert_eq!(quote_literal(&vec![1_u8, 255]).unwrap(), "'\\x01ff'::BYTEA");
        assert_eq!(quote_literal(&vec![1_i64, 2]).unwrap(), "'{1,2}'");
        assert_eq!(
            quote_literal(&Value::Typed {
                tag: TypeTag::Date,
                text: "2024-01-01".to_owned()
            })
            .unwrap(),
            "'2024-01-01'::DATE"
        );
        assert!(quote_literal(&"nul\0here").is_err());
    }

    #[test]
    fn templates_fill_every_marker_once() {
        let t = Sql::raw("SELECT {} FROM {}");
        assert_eq!(
            t.format(&[Sql::ident("a").unwrap(), Sql::ident("t").unwrap()])
                .unwrap()
                .as_str(),
            "SELECT \"a\" FROM \"t\""
        );
        assert_eq!(
            Sql::raw("{1} {0} {{x}} {1}")
                .format(&[Sql::raw("a"), Sql::raw("b")])
                .unwrap()
                .as_str(),
            "b a {x} b"
        );
        assert!(t.format(&[Sql::raw("a")]).is_err(), "too few");
        assert!(t
            .format(&[Sql::raw("a"), Sql::raw("b"), Sql::raw("c")])
            .is_err());
        assert!(Sql::raw("{} {0}").format(&[Sql::raw("a")]).is_err());
        assert!(Sql::raw("{x}").format(&[Sql::raw("a")]).is_err());
        assert!(Sql::raw("{").format(&[]).is_err());
        assert!(Sql::raw("}").format(&[]).is_err());
        // An argument's own braces are not markers.
        assert_eq!(
            Sql::raw("{}")
                .format(&[Sql::literal(&"{}").unwrap()])
                .unwrap()
                .as_str(),
            "'{}'"
        );
        assert_eq!(
            Sql::join(", ", [Sql::raw("a"), Sql::raw("b")]).as_str(),
            "a, b"
        );
        assert_eq!(Sql::placeholder(3).unwrap().as_str(), "$3");
        assert!(Sql::placeholder(0).is_err());
    }
}
