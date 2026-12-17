//! More Rust types as parameters and column values: the narrower integers and `f32`, arrays read
//! into `Vec`s, and (behind optional features) dates and times (`chrono`), UUIDs (`uuid`), JSON
//! (`json`) and exact decimals (`decimal`).
//!
//! Every value travels as the server's canonical text (§11.1) and declares its type tag, so the
//! server binds it as exactly that type.

use crate::error::{Error, Result};
use crate::types::value::{FromSql, Value};

/// The text a non-`NULL` value carries, whatever its declared type.
fn text_of(value: &Value) -> Option<&str> {
    match value {
        Value::Text(s) | Value::Numeric(s) => Some(s),
        Value::Typed { text, .. } => Some(text),
        _ => None,
    }
}

fn mismatch(value: &Value, to: &str) -> Error {
    Error::Conversion(format!("cannot read {value:?} as {to}"))
}

macro_rules! from_sql_narrow_int {
    ($($t:ty),*) => {$(
        impl FromSql for $t {
            fn from_sql(value: &Value) -> Result<Self> {
                let wide = i64::from_sql(value)?;
                <$t>::try_from(wide).map_err(|_| {
                    Error::Conversion(format!("{wide} does not fit in {}", stringify!($t)))
                })
            }
        }
    )*};
}
from_sql_narrow_int!(i32, i16, i8, u32, u16, u8);

impl FromSql for u64 {
    fn from_sql(value: &Value) -> Result<Self> {
        match value {
            Value::Int(n) => {
                u64::try_from(*n).map_err(|_| Error::Conversion(format!("{n} does not fit in u64")))
            }
            other => text_of(other)
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| mismatch(other, "u64")),
        }
    }
}

impl FromSql for f32 {
    #[allow(clippy::cast_possible_truncation)] // f64 -> f32 rounds to nearest, the intent here
    fn from_sql(value: &Value) -> Result<Self> {
        let wide = f64::from_sql(value)?;
        let narrow = wide as f32;
        if wide.is_finite() && !narrow.is_finite() {
            return Err(Error::Conversion(format!("{wide:e} does not fit in f32")));
        }
        Ok(narrow)
    }
}

/// Split a canonical `{...}` array text into its elements (`None` for an unquoted `NULL`).
///
/// # Errors
/// [`Error::Conversion`] for text that is not a one-dimensional array literal.
pub(crate) fn split_array(text: &str) -> Result<Vec<Option<String>>> {
    let bad = || Error::Conversion(format!("not an array: {text:?}"));
    let inner = text
        .trim()
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .ok_or_else(bad)?;
    let mut out = Vec::new();
    if inner.is_empty() {
        return Ok(out);
    }
    let mut chars = inner.chars().peekable();
    loop {
        let mut item = String::new();
        let quoted = chars.peek() == Some(&'"');
        if quoted {
            chars.next();
            loop {
                match chars.next() {
                    Some('\\') => item.push(chars.next().ok_or_else(bad)?),
                    Some('"') => break,
                    Some(c) => item.push(c),
                    None => return Err(bad()),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == ',' {
                    break;
                }
                if matches!(c, '{' | '}' | '"') {
                    // A nested array, a stray brace or quote: not a one-dimensional literal.
                    return Err(bad());
                }
                item.push(c);
                chars.next();
            }
            if item.is_empty() {
                // An empty element is always written quoted (`""`).
                return Err(bad());
            }
        }
        out.push(if !quoted && item.eq_ignore_ascii_case("NULL") {
            None
        } else {
            Some(item)
        });
        match chars.next() {
            Some(',') => {}
            None => return Ok(out),
            Some(_) => return Err(bad()),
        }
    }
}

/// Read every element of an array column as `T`. When the server reported the element type
/// (protocol 1.2), each element is decoded at that type first, as a column of it would be.
fn array_elements<T: FromSql>(value: &Value) -> Result<Vec<Option<T>>> {
    let text = text_of(value).ok_or_else(|| mismatch(value, "an array"))?;
    let element = match value {
        Value::Typed { tag, .. } => tag.element(),
        _ => None,
    };
    split_array(text)?
        .into_iter()
        .map(|item| {
            item.map(|s| T::from_sql(&Value::decode_element(s, element)?))
                .transpose()
        })
        .collect()
}

macro_rules! from_sql_array {
    ($($t:ty),*) => {$(
        impl FromSql for Vec<$t> {
            fn from_sql(value: &Value) -> Result<Self> {
                array_elements::<$t>(value)?
                    .into_iter()
                    .map(|item| {
                        item.ok_or_else(|| {
                            Error::Conversion("NULL element into a Vec without Option".to_owned())
                        })
                    })
                    .collect()
            }
        }
        impl FromSql for Vec<Option<$t>> {
            fn from_sql(value: &Value) -> Result<Self> {
                array_elements::<$t>(value)
            }
        }
    )*};
}
from_sql_array!(i64, i32, i16, i8, f64, f32, bool, String);

/// An array's elements as values; a `NULL` element is [`Value::Null`].
impl FromSql for Vec<Value> {
    fn from_sql(value: &Value) -> Result<Self> {
        value.array_elements()
    }
}
#[cfg(feature = "chrono")]
from_sql_array!(
    chrono::NaiveDate,
    chrono::NaiveTime,
    chrono::NaiveDateTime,
    chrono::DateTime<chrono::Utc>,
    chrono::DateTime<chrono::FixedOffset>
);
#[cfg(feature = "uuid")]
from_sql_array!(uuid::Uuid);
#[cfg(feature = "decimal")]
from_sql_array!(rust_decimal::Decimal);

/// Bind a slice or `Vec` of these as an array literal, each element written as it binds alone.
#[cfg(any(feature = "chrono", feature = "uuid", feature = "decimal"))]
macro_rules! to_sql_array_of {
    ($($t:ty),*) => {$(
        impl crate::types::value::ToSql for [$t] {
            fn to_sql_text(&self) -> Option<Vec<u8>> {
                Some(crate::types::value::array_literal(
                    self.iter().map(crate::types::value::ToSql::to_sql_text),
                ))
            }
            fn type_tag(&self) -> crate::wire::protocol::TypeTag {
                crate::wire::protocol::TypeTag::Array
            }
        }
        impl crate::types::value::ToSql for Vec<$t> {
            fn to_sql_text(&self) -> Option<Vec<u8>> {
                self.as_slice().to_sql_text()
            }
            fn type_tag(&self) -> crate::wire::protocol::TypeTag {
                crate::wire::protocol::TypeTag::Array
            }
        }
    )*};
}
#[cfg(feature = "chrono")]
to_sql_array_of!(
    chrono::NaiveDate,
    chrono::NaiveTime,
    chrono::NaiveDateTime,
    chrono::DateTime<chrono::Utc>
);
#[cfg(feature = "uuid")]
to_sql_array_of!(uuid::Uuid);
#[cfg(feature = "decimal")]
to_sql_array_of!(rust_decimal::Decimal);

/// Declare a type tag for a value rendered through `Display`.
#[cfg(any(feature = "uuid", feature = "decimal"))]
macro_rules! to_sql_text_as {
    ($tag:expr; $($t:ty),*) => {$(
        impl $crate::types::value::ToSql for $t {
            fn to_sql_text(&self) -> Option<Vec<u8>> {
                Some(self.to_string().into_bytes())
            }
            fn type_tag(&self) -> $crate::wire::protocol::TypeTag {
                $tag
            }
        }
    )*};
}

#[cfg(feature = "chrono")]
pub(crate) mod chrono_types {
    use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Utc};

    use super::{mismatch, text_of};
    use crate::error::Result;
    use crate::types::value::{FromSql, ToSql, Value};
    use crate::wire::protocol::TypeTag;

    impl ToSql for NaiveDate {
        fn to_sql_text(&self) -> Option<Vec<u8>> {
            Some(self.format("%Y-%m-%d").to_string().into_bytes())
        }
        fn type_tag(&self) -> TypeTag {
            TypeTag::Date
        }
    }

    impl ToSql for NaiveTime {
        fn to_sql_text(&self) -> Option<Vec<u8>> {
            Some(self.format("%H:%M:%S%.f").to_string().into_bytes())
        }
        fn type_tag(&self) -> TypeTag {
            TypeTag::Time
        }
    }

    impl ToSql for NaiveDateTime {
        fn to_sql_text(&self) -> Option<Vec<u8>> {
            Some(self.format("%Y-%m-%d %H:%M:%S%.f").to_string().into_bytes())
        }
        fn type_tag(&self) -> TypeTag {
            TypeTag::Timestamp
        }
    }

    impl<Tz: chrono::TimeZone> ToSql for DateTime<Tz>
    where
        Tz::Offset: Sync,
    {
        // Sent as UTC: the instant is exact whatever the offset (one with seconds included), and
        // the server keeps the instant, not the offset.
        fn to_sql_text(&self) -> Option<Vec<u8>> {
            Some(
                self.with_timezone(&Utc)
                    .format("%Y-%m-%d %H:%M:%S%.f+00:00")
                    .to_string()
                    .into_bytes(),
            )
        }
        fn type_tag(&self) -> TypeTag {
            TypeTag::TimestampTz
        }
    }

    fn parse<T>(value: &Value, to: &str, read: impl Fn(&str) -> Option<T>) -> Result<T> {
        text_of(value)
            .and_then(|s| read(&wide_year(s.trim())))
            .ok_or_else(|| mismatch(value, to))
    }

    /// A date whose year has more than four digits (`10000-01-01`) carries an explicit sign for
    /// the parser (`+10000-01-01`).
    pub(crate) fn wide_year(s: &str) -> std::borrow::Cow<'_, str> {
        match s.find('-') {
            Some(i) if i > 4 && s.as_bytes()[..i].iter().all(u8::is_ascii_digit) => {
                std::borrow::Cow::Owned(format!("+{s}"))
            }
            _ => std::borrow::Cow::Borrowed(s),
        }
    }

    impl FromSql for NaiveDate {
        fn from_sql(value: &Value) -> Result<Self> {
            parse(value, "a date", |s| {
                NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()
            })
        }
    }

    impl FromSql for NaiveTime {
        fn from_sql(value: &Value) -> Result<Self> {
            parse(value, "a time", |s| {
                NaiveTime::parse_from_str(s, "%H:%M:%S%.f").ok()
            })
        }
    }

    impl FromSql for NaiveDateTime {
        fn from_sql(value: &Value) -> Result<Self> {
            parse(value, "a timestamp", |s| {
                NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").ok()
            })
        }
    }

    /// A `TIMESTAMPTZ` text: `YYYY-MM-DD HH:MM:SS[.f]` and an offset of `+HH`, `+HH:MM` or
    /// `+HH:MM:SS`.
    pub(crate) fn parse_timestamptz(s: &str) -> Option<DateTime<FixedOffset>> {
        let split = s.rfind(['+', '-']).filter(|&i| i > 10)?;
        let (local, offset) = s.split_at(split);
        let sign = if offset.starts_with('-') { -1 } else { 1 };
        let mut parts = offset[1..].split(':');
        let hours: i32 = parts.next()?.parse().ok()?;
        let minutes: i32 = parts.next().map_or(Some(0), |m| m.parse().ok())?;
        let seconds: i32 = parts.next().map_or(Some(0), |m| m.parse().ok())?;
        if parts.next().is_some() {
            return None;
        }
        let offset = FixedOffset::east_opt(sign * (hours * 3600 + minutes * 60 + seconds))?;
        let local = NaiveDateTime::parse_from_str(local, "%Y-%m-%d %H:%M:%S%.f").ok()?;
        local.and_local_timezone(offset).single()
    }

    impl FromSql for DateTime<FixedOffset> {
        fn from_sql(value: &Value) -> Result<Self> {
            parse(value, "a timestamp with time zone", parse_timestamptz)
        }
    }

    impl FromSql for DateTime<Utc> {
        fn from_sql(value: &Value) -> Result<Self> {
            DateTime::<FixedOffset>::from_sql(value).map(|t| t.with_timezone(&Utc))
        }
    }
}

#[cfg(feature = "uuid")]
mod uuid_types {
    use super::{mismatch, text_of};
    use crate::error::Result;
    use crate::types::value::{FromSql, Value};

    to_sql_text_as!(crate::wire::protocol::TypeTag::Uuid; uuid::Uuid);

    impl FromSql for uuid::Uuid {
        fn from_sql(value: &Value) -> Result<Self> {
            text_of(value)
                .and_then(|s| uuid::Uuid::parse_str(s.trim()).ok())
                .ok_or_else(|| mismatch(value, "a UUID"))
        }
    }
}

#[cfg(feature = "decimal")]
mod decimal_types {
    use std::str::FromStr;

    use super::{mismatch, text_of};
    use crate::error::Result;
    use crate::types::value::{FromSql, Value};

    to_sql_text_as!(crate::wire::protocol::TypeTag::Numeric; rust_decimal::Decimal);

    impl FromSql for rust_decimal::Decimal {
        fn from_sql(value: &Value) -> Result<Self> {
            match value {
                Value::Int(n) => Ok(Self::from(*n)),
                other => text_of(other)
                    .and_then(|s| Self::from_str(s.trim()).ok())
                    .ok_or_else(|| mismatch(other, "a decimal")),
            }
        }
    }
}

#[cfg(feature = "json")]
mod json_types {
    use super::{mismatch, text_of};
    use crate::error::{Error, Result};
    use crate::types::value::{FromSql, ToSql, Value};
    use crate::wire::protocol::TypeTag;

    impl ToSql for serde_json::Value {
        fn to_sql_text(&self) -> Option<Vec<u8>> {
            Some(self.to_string().into_bytes())
        }
        fn type_tag(&self) -> TypeTag {
            TypeTag::Json
        }
    }

    impl FromSql for serde_json::Value {
        fn from_sql(value: &Value) -> Result<Self> {
            let text = text_of(value).ok_or_else(|| mismatch(value, "JSON"))?;
            serde_json::from_str(text).map_err(|e| Error::Conversion(format!("invalid JSON: {e}")))
        }
    }

    /// Any serde type as a `JSON` parameter or column value. Needs the `json` feature.
    #[derive(Debug, Clone, PartialEq, Eq, Default)]
    pub struct Json<T>(pub T);

    impl<T: serde::Serialize + Sync> ToSql for Json<T> {
        /// The JSON text, or `None` when the value cannot be serialized; the driver binds through
        /// [`try_to_sql_text`](ToSql::try_to_sql_text), which reports that as an error.
        fn to_sql_text(&self) -> Option<Vec<u8>> {
            serde_json::to_vec(&self.0).ok()
        }
        fn try_to_sql_text(&self) -> Result<Option<Vec<u8>>> {
            serde_json::to_vec(&self.0)
                .map(Some)
                .map_err(|e| Error::Conversion(format!("cannot serialize to JSON: {e}")))
        }
        fn type_tag(&self) -> TypeTag {
            TypeTag::Json
        }
    }

    impl<T: serde::de::DeserializeOwned> FromSql for Json<T> {
        fn from_sql(value: &Value) -> Result<Self> {
            let text = text_of(value).ok_or_else(|| mismatch(value, "JSON"))?;
            serde_json::from_str(text)
                .map(Json)
                .map_err(|e| Error::Conversion(format!("invalid JSON: {e}")))
        }
    }
}

#[cfg(feature = "json")]
pub use json_types::Json;

#[cfg(test)]
mod tests {
    use super::split_array;

    #[test]
    fn arrays_split_with_quoting_and_nulls() {
        assert_eq!(
            split_array("{1,2,3}").unwrap(),
            vec![Some("1".into()), Some("2".into()), Some("3".into())]
        );
        assert_eq!(
            split_array(r#"{"a b","c,d",NULL,"NULL","x\"y"}"#).unwrap(),
            vec![
                Some("a b".into()),
                Some("c,d".into()),
                None,
                Some("NULL".into()),
                Some("x\"y".into())
            ]
        );
        assert_eq!(split_array("{}").unwrap(), Vec::<Option<String>>::new());
        assert!(split_array("{{1,2},{3,4}}").is_err());
        assert!(split_array("1,2").is_err());
        assert!(split_array("{a}b}").is_err());
        assert!(split_array("{,}").is_err());
        assert!(split_array("{1,}").is_err());
        assert_eq!(
            split_array(r#"{"",x}"#).unwrap(),
            vec![Some(String::new()), Some("x".into())]
        );
    }
}
