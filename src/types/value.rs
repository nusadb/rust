//! Value model: decode a `DataRow` field (text format, §11.1) into a native [`Value`] by its column
//! [`TypeTag`], plus [`ToSql`] (bind a Rust value as a text parameter) and [`FromSql`] (read a column
//! back into a Rust type).
//!
//! Arbitrary-precision / arbitrary-shape types (`NUMERIC`, `DATE`/`TIME`/`TIMESTAMP*`, `INTERVAL`,
//! `UUID`, `JSON`, `ARRAY`, `VECTOR`) are kept as their canonical text, lossless and round-trippable.
//! `BOOL`/`INT`/`FLOAT` decode to native `bool`/`i64`/`f64`; `BYTES` decodes the `\x<hex>` text form
//! to raw bytes.

use crate::error::{Error, Result};
use crate::wire::protocol::TypeTag;

/// A decoded column value.
///
/// The types without a variant of their own (dates and times, `UUID`, `JSON`, arrays, ranges,
/// network addresses, bit strings, and the rest) are [`Value::Typed`]: the canonical text, tagged
/// with the column's type. Read them into a Rust type with [`FromSql`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// SQL `NULL`.
    Null,
    /// `BOOL`.
    Bool(bool),
    /// `INT` (64-bit signed).
    Int(i64),
    /// `FLOAT` (IEEE-754 double).
    Float(f64),
    /// `NUMERIC`: canonical decimal text (exact at arbitrary precision).
    Numeric(String),
    /// `TEXT`.
    Text(String),
    /// `BYTES`: raw field bytes as received.
    Bytes(Vec<u8>),
    /// `DATE`, `TIME`, `TIMETZ`, `TIMESTAMP`, `TIMESTAMPTZ`, `INTERVAL`, `UUID`, `JSON`, `ARRAY`,
    /// `VECTOR`, `MACADDR`, `MACADDR8`, `INET`, `CIDR`, `BIT`, `VARBIT`, `RANGE`, `GEOMETRY`,
    /// `TSVECTOR`, `TSQUERY` and `XML`, kept as canonical text, tagged so callers know the
    /// column's declared type.
    Typed {
        /// The column's declared type.
        tag: TypeTag,
        /// The canonical text rendering.
        text: String,
    },
}

impl Value {
    /// `true` if this is SQL `NULL`.
    #[must_use]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Borrow as `i64` if this is an `INT`.
    #[must_use]
    pub const fn as_i64(&self) -> Option<i64> {
        if let Self::Int(n) = self {
            Some(*n)
        } else {
            None
        }
    }

    /// Borrow as `f64` if this is a `FLOAT`.
    #[must_use]
    pub const fn as_f64(&self) -> Option<f64> {
        if let Self::Float(n) = self {
            Some(*n)
        } else {
            None
        }
    }

    /// Borrow as `bool` if this is a `BOOL`.
    #[must_use]
    pub const fn as_bool(&self) -> Option<bool> {
        if let Self::Bool(b) = self {
            Some(*b)
        } else {
            None
        }
    }

    /// Borrow the text of any string-backed value (`TEXT`, `NUMERIC`, `DATE`, `JSON`, …).
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) | Self::Numeric(s) => Some(s),
            Self::Typed { text, .. } => Some(text),
            _ => None,
        }
    }

    /// Borrow raw bytes if this is `BYTES`.
    #[must_use]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        if let Self::Bytes(b) = self {
            Some(b)
        } else {
            None
        }
    }

    /// The elements of an array value (`{1,2,NULL}`), each decoded at the array's element type
    /// when the server reported it ([`TypeTag::ArrayOf`]) and as text otherwise. A `NULL` element
    /// is [`Value::Null`].
    ///
    /// # Errors
    /// [`Error::Conversion`] when the value is not a one-dimensional array.
    pub fn array_elements(&self) -> Result<Vec<Self>> {
        let text = self
            .as_str()
            .ok_or_else(|| Error::Conversion(format!("cannot read {self:?} as an array")))?;
        let element = match self {
            Self::Typed { tag, .. } => tag.element(),
            _ => None,
        };
        crate::types::external::split_array(text)?
            .into_iter()
            .map(|item| match item {
                None => Ok(Self::Null),
                Some(s) => Self::decode_element(s, element),
            })
            .collect()
    }

    /// One array element's text as a value of the element type (`TEXT` when it is unknown).
    pub(crate) fn decode_element(text: String, element: Option<TypeTag>) -> Result<Self> {
        match element {
            Some(tag) => Self::decode(Some(text.into_bytes()), tag),
            None => Ok(Self::Text(text)),
        }
    }

    /// Decode one `DataRow` field in the text format (§11.1) or, when `binary`, the binary format
    /// (§11.2). Both give the same value.
    pub(crate) fn decode_field(field: Option<Vec<u8>>, tag: TypeTag, binary: bool) -> Result<Self> {
        match field {
            None => Ok(Self::Null),
            Some(bytes) if binary => crate::wire::binary::decode(&bytes, tag),
            Some(bytes) => Self::decode(Some(bytes), tag),
        }
    }

    /// Decode one `DataRow` field (`None` = NULL, `Some(bytes)` = text-format value) by its column
    /// type. Unknown / unresolvable types are treated as `TEXT`.
    pub(crate) fn decode(field: Option<Vec<u8>>, tag: TypeTag) -> Result<Self> {
        let Some(bytes) = field else {
            return Ok(Self::Null);
        };
        if tag == TypeTag::Bytes {
            // A BYTEA column arrives in text format as `\x<hex>`; decode it to the raw bytes.
            let text = String::from_utf8(bytes)
                .map_err(|_| Error::Protocol("invalid UTF-8 in BYTEA field".to_owned()))?;
            return Ok(Self::Bytes(decode_bytea_hex(&text)?));
        }
        let text = String::from_utf8(bytes)
            .map_err(|_| Error::Protocol("invalid UTF-8 in value field".to_owned()))?;
        Ok(match tag {
            TypeTag::Bool => Self::Bool(matches!(text.as_str(), "true" | "t" | "TRUE" | "T")),
            TypeTag::Int => text
                .parse::<i64>()
                .map(Self::Int)
                .unwrap_or(Self::Text(text)),
            TypeTag::Float => text
                .parse::<f64>()
                .map(Self::Float)
                .unwrap_or(Self::Text(text)),
            TypeTag::Numeric => Self::Numeric(text),
            TypeTag::Text | TypeTag::Unknown => Self::Text(text),
            TypeTag::Bytes => unreachable!("handled above"),
            other => Self::Typed { tag: other, text },
        })
    }
}

/// Decode the BYTEA hex text form `\x<hex>` into raw bytes (empty `\x` → empty vec).
fn decode_bytea_hex(s: &str) -> Result<Vec<u8>> {
    let h = s.strip_prefix("\\x").unwrap_or(s);
    if h.len() % 2 != 0 {
        return Err(Error::Protocol(
            "malformed BYTEA hex (odd length)".to_owned(),
        ));
    }
    (0..h.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&h[i..i + 2], 16)
                .map_err(|_| Error::Protocol("malformed BYTEA hex".to_owned()))
        })
        .collect()
}

impl std::fmt::Display for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Null => write!(f, "NULL"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Int(n) => write!(f, "{n}"),
            Self::Float(n) => write!(f, "{n}"),
            Self::Numeric(s) | Self::Text(s) => write!(f, "{s}"),
            Self::Typed { text, .. } => write!(f, "{text}"),
            Self::Bytes(b) => write!(
                f,
                "\\x{}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            ),
        }
    }
}

/// Bind a Rust value as a positional `$n` parameter. Parameters travel in **text format** (§10.4)
/// with the type each declares, so the server binds them as exactly that type (a `&str` that looks
/// like a number still binds as text); `None` is SQL `NULL`.
///
/// `Sync` so that `&dyn ToSql` parameters can be held by a future that moves between threads.
pub trait ToSql: Sync {
    /// Render to the text bytes the wire carries, or `None` for SQL `NULL`.
    fn to_sql_text(&self) -> Option<Vec<u8>>;

    /// The type the parameter binds as. [`TypeTag::Unknown`] (the default) lets the server infer it
    /// from the text.
    fn type_tag(&self) -> TypeTag {
        TypeTag::Unknown
    }

    /// [`to_sql_text`](Self::to_sql_text) for a value whose rendering can fail. The driver binds
    /// parameters through this, so a value that cannot be rendered is an error, never a `NULL`.
    ///
    /// # Errors
    /// [`Error::Conversion`] when the value cannot be rendered.
    fn try_to_sql_text(&self) -> Result<Option<Vec<u8>>> {
        Ok(self.to_sql_text())
    }
}

macro_rules! to_sql_display {
    ($tag:expr; $($t:ty),*) => {$(
        impl ToSql for $t {
            fn to_sql_text(&self) -> Option<Vec<u8>> {
                Some(self.to_string().into_bytes())
            }
            fn type_tag(&self) -> TypeTag {
                $tag
            }
        }
    )*};
}
to_sql_display!(TypeTag::Int; i8, i16, i32, i64, u8, u16, u32);
to_sql_display!(TypeTag::Float; f32, f64);

// A `u64` past `i64::MAX` does not fit an `INT`; it binds as `NUMERIC` so it is never wrapped.
impl ToSql for u64 {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(self.to_string().into_bytes())
    }
    fn type_tag(&self) -> TypeTag {
        if i64::try_from(*self).is_ok() {
            TypeTag::Int
        } else {
            TypeTag::Numeric
        }
    }
}

impl ToSql for bool {
    fn type_tag(&self) -> TypeTag {
        TypeTag::Bool
    }

    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(if *self {
            b"true".to_vec()
        } else {
            b"false".to_vec()
        })
    }
}

impl ToSql for str {
    fn type_tag(&self) -> TypeTag {
        TypeTag::Text
    }

    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(self.as_bytes().to_vec())
    }
}

impl ToSql for String {
    fn type_tag(&self) -> TypeTag {
        TypeTag::Text
    }

    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(self.clone().into_bytes())
    }
}

impl<T: ToSql> ToSql for Option<T> {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        self.as_ref().and_then(ToSql::to_sql_text)
    }
    fn try_to_sql_text(&self) -> Result<Option<Vec<u8>>> {
        self.as_ref().map_or(Ok(None), ToSql::try_to_sql_text)
    }
    fn type_tag(&self) -> TypeTag {
        self.as_ref().map_or(TypeTag::Unknown, ToSql::type_tag)
    }
}

// Raw bytes bind as the BYTEA text form `\x<hex>`, which the server coerces into a BYTEA column.
impl ToSql for [u8] {
    fn type_tag(&self) -> TypeTag {
        TypeTag::Bytes
    }

    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(Value::Bytes(self.to_vec()).to_string().into_bytes())
    }
}

impl ToSql for Vec<u8> {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        self.as_slice().to_sql_text()
    }
    fn type_tag(&self) -> TypeTag {
        TypeTag::Bytes
    }
}

impl<T: ToSql + ?Sized> ToSql for &T {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        (**self).to_sql_text()
    }
    fn try_to_sql_text(&self) -> Result<Option<Vec<u8>>> {
        (**self).try_to_sql_text()
    }
    fn type_tag(&self) -> TypeTag {
        (**self).type_tag()
    }
}

/// Render one already-encoded array element into a `{...}` literal, quoting only when the token
/// would otherwise be ambiguous (empty, `NULL`, or containing a delimiter / quote / backslash /
/// whitespace). `None` is the unquoted SQL `NULL`.
fn array_element_text(rendered: Option<Vec<u8>>) -> String {
    match rendered {
        None => "NULL".to_string(),
        Some(bytes) => {
            let s = String::from_utf8_lossy(&bytes);
            let needs_quote = s.is_empty()
                || s.eq_ignore_ascii_case("NULL")
                || s.chars()
                    .any(|c| matches!(c, '{' | '}' | ',' | '"' | '\\') || c.is_whitespace());
            if !needs_quote {
                return s.into_owned();
            }
            let mut out = String::with_capacity(s.len() + 2);
            out.push('"');
            for c in s.chars() {
                if c == '\\' || c == '"' {
                    out.push('\\');
                }
                out.push(c);
            }
            out.push('"');
            out
        }
    }
}

/// Build a SQL array literal `{elem,elem,...}` from each element's already-encoded text.
pub(crate) fn array_literal<I: IntoIterator<Item = Option<Vec<u8>>>>(items: I) -> Vec<u8> {
    let mut out = String::from("{");
    for (i, item) in items.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&array_element_text(item));
    }
    out.push('}');
    out.into_bytes()
}

/// Bind a slice / `Vec` of scalars as a SQL array literal (`{a,b}`). `u8` is left out on purpose:
/// a `[u8]` / `Vec<u8>` is BYTEA, above.
macro_rules! to_sql_array {
    ($($t:ty),*) => {$(
        impl ToSql for [$t] {
            fn to_sql_text(&self) -> Option<Vec<u8>> {
                Some(array_literal(self.iter().map(ToSql::to_sql_text)))
            }
            fn type_tag(&self) -> TypeTag {
                TypeTag::Array
            }
        }
        impl ToSql for Vec<$t> {
            fn to_sql_text(&self) -> Option<Vec<u8>> {
                self.as_slice().to_sql_text()
            }
            fn type_tag(&self) -> TypeTag {
                TypeTag::Array
            }
        }
    )*};
}
to_sql_array!(i16, i32, i64, f32, f64, bool, String);

// `&str` elements need their own arm: the element type is a reference, not a value type.
impl ToSql for [&str] {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(array_literal(self.iter().map(ToSql::to_sql_text)))
    }
    fn type_tag(&self) -> TypeTag {
        TypeTag::Array
    }
}

impl ToSql for Vec<&str> {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        self.as_slice().to_sql_text()
    }
    fn type_tag(&self) -> TypeTag {
        TypeTag::Array
    }
}

impl ToSql for Value {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        match self {
            Self::Null => None,
            other => Some(other.to_string().into_bytes()),
        }
    }
    fn type_tag(&self) -> TypeTag {
        match self {
            Self::Null => TypeTag::Unknown,
            Self::Bool(_) => TypeTag::Bool,
            Self::Int(_) => TypeTag::Int,
            Self::Float(_) => TypeTag::Float,
            Self::Numeric(_) => TypeTag::Numeric,
            Self::Text(_) => TypeTag::Text,
            Self::Bytes(_) => TypeTag::Bytes,
            Self::Typed { tag, .. } => *tag,
        }
    }
}

/// Read a column [`Value`] back into a Rust type.
pub trait FromSql: Sized {
    /// Convert, or fail with [`Error::Conversion`] on a type mismatch.
    fn from_sql(value: &Value) -> Result<Self>;
}

impl FromSql for Value {
    fn from_sql(value: &Value) -> Result<Self> {
        Ok(value.clone())
    }
}

impl FromSql for i64 {
    fn from_sql(value: &Value) -> Result<Self> {
        match value {
            Value::Int(n) => Ok(*n),
            Value::Text(s) | Value::Numeric(s) => s
                .parse()
                .map_err(|_| Error::Conversion(format!("cannot read {s:?} as i64"))),
            other => Err(Error::Conversion(format!("cannot read {other:?} as i64"))),
        }
    }
}

impl FromSql for f64 {
    fn from_sql(value: &Value) -> Result<Self> {
        match value {
            Value::Float(n) => Ok(*n),
            Value::Int(n) => Ok(*n as Self),
            Value::Numeric(s) | Value::Text(s) => s
                .parse()
                .map_err(|_| Error::Conversion(format!("cannot read {s:?} as f64"))),
            other => Err(Error::Conversion(format!("cannot read {other:?} as f64"))),
        }
    }
}

impl FromSql for bool {
    fn from_sql(value: &Value) -> Result<Self> {
        match value {
            Value::Bool(b) => Ok(*b),
            // An array element or a text column holding a boolean's text form.
            Value::Text(s) => match s.as_str() {
                "true" | "t" | "T" | "TRUE" => Ok(true),
                "false" | "f" | "F" | "FALSE" => Ok(false),
                _ => Err(Error::Conversion(format!("cannot read {s:?} as bool"))),
            },
            other => Err(Error::Conversion(format!("cannot read {other:?} as bool"))),
        }
    }
}

impl FromSql for String {
    fn from_sql(value: &Value) -> Result<Self> {
        match value {
            Value::Null => Err(Error::Conversion("NULL into non-Option String".to_owned())),
            other => Ok(other.to_string()),
        }
    }
}

impl FromSql for Vec<u8> {
    fn from_sql(value: &Value) -> Result<Self> {
        match value {
            Value::Bytes(b) => Ok(b.clone()),
            other => Err(Error::Conversion(format!("cannot read {other:?} as bytes"))),
        }
    }
}

impl<T: FromSql> FromSql for Option<T> {
    fn from_sql(value: &Value) -> Result<Self> {
        if value.is_null() {
            Ok(None)
        } else {
            T::from_sql(value).map(Some)
        }
    }
}
