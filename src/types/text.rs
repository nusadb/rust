//! Types the driver carries as their canonical text but binds with their own type tag: bit strings
//! (`BIT`, `VARBIT`), geometry, text search vectors and queries, and XML.

use std::fmt;
use std::str::FromStr;

use crate::error::{Error, Result};
use crate::types::value::{FromSql, ToSql, Value};
use crate::wire::protocol::TypeTag;

fn text_of<'a>(value: &'a Value, to: &str) -> Result<&'a str> {
    match value {
        Value::Text(s) | Value::Numeric(s) => Ok(s),
        Value::Typed { text, .. } => Ok(text),
        other => Err(Error::Conversion(format!("cannot read {other:?} as {to}"))),
    }
}

/// A string of bits, as a `BIT` or `VARBIT` value (`10110`). It binds as `VARBIT`; the server
/// checks a `BIT(n)` column's width on assignment.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct BitString(String);

impl BitString {
    /// The bits from their text, `0`s and `1`s.
    ///
    /// # Errors
    /// [`Error::Conversion`] for any other character.
    pub fn new(bits: &str) -> Result<Self> {
        if let Some(c) = bits.chars().find(|c| !matches!(c, '0' | '1')) {
            return Err(Error::Conversion(format!(
                "a bit string holds only 0 and 1, not {c:?}"
            )));
        }
        Ok(Self(bits.to_owned()))
    }

    /// The bits from booleans, first bit first.
    pub fn from_bits(bits: impl IntoIterator<Item = bool>) -> Self {
        Self(
            bits.into_iter()
                .map(|b| if b { '1' } else { '0' })
                .collect(),
        )
    }

    /// How many bits there are.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no bits.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Bit `index` (from the left), or `None` past the end.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<bool> {
        self.0.as_bytes().get(index).map(|&b| b == b'1')
    }

    /// The bits in order.
    pub fn iter(&self) -> impl Iterator<Item = bool> + '_ {
        self.0.bytes().map(|b| b == b'1')
    }

    /// The text form.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for BitString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for BitString {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        Self::new(s)
    }
}

impl ToSql for BitString {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(self.0.clone().into_bytes())
    }
    fn type_tag(&self) -> TypeTag {
        TypeTag::Varbit
    }
}

impl FromSql for BitString {
    fn from_sql(value: &Value) -> Result<Self> {
        Self::new(text_of(value, "a bit string")?)
    }
}

/// Text newtypes that bind with their own type tag.
macro_rules! tagged_text {
    ($($(#[$doc:meta])* $name:ident => $tag:expr, $what:literal;)*) => {$(
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
        pub struct $name(pub String);

        impl $name {
            /// The canonical text.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl From<&str> for $name {
            fn from(text: &str) -> Self {
                Self(text.to_owned())
            }
        }

        impl From<String> for $name {
            fn from(text: String) -> Self {
                Self(text)
            }
        }

        impl ToSql for $name {
            fn to_sql_text(&self) -> Option<Vec<u8>> {
                Some(self.0.clone().into_bytes())
            }
            fn type_tag(&self) -> TypeTag {
                $tag
            }
        }

        impl FromSql for $name {
            fn from_sql(value: &Value) -> Result<Self> {
                text_of(value, $what).map(|t| Self(t.to_owned()))
            }
        }
    )*};
}

tagged_text! {
    /// A geometry value as its text (`(1,2)` for a point). The server types it where it is used,
    /// since one tag covers every shape.
    Geometry => TypeTag::Geometry, "a geometry";
    /// A `TSVECTOR` as its text (`'cat' 'fat'`).
    TsVector => TypeTag::Tsvector, "a text search vector";
    /// A `TSQUERY` as its text (`'fat' & 'cat'`).
    TsQuery => TypeTag::Tsquery, "a text search query";
    /// An `XML` document or fragment as its text.
    Xml => TypeTag::Xml, "XML";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bit_strings_hold_only_bits() {
        let bits = BitString::new("1011").unwrap();
        assert_eq!(bits.len(), 4);
        assert_eq!(bits.get(0), Some(true));
        assert_eq!(bits.get(1), Some(false));
        assert_eq!(bits.get(4), None);
        assert_eq!(bits.iter().collect::<Vec<_>>(), [true, false, true, true]);
        assert_eq!(BitString::from_bits([true, false]).as_str(), "10");
        assert!(BitString::new("102").is_err());
        assert!(BitString::new("").unwrap().is_empty());
    }
}
