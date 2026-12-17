//! Range values (`INT4RANGE`, `INT8RANGE`, `NUMRANGE`, `DATERANGE`, `TSRANGE`, `TSTZRANGE`) as
//! [`Range<T>`], read from and written as the canonical text (`[1,10)`, `(,5]`, `empty`).

use std::fmt;
use std::ops::Bound;
use std::str::FromStr;

use crate::error::{Error, Result};
use crate::types::value::{FromSql, ToSql, Value};
use crate::wire::binary::split_range_bounds;
use crate::wire::protocol::TypeTag;

/// A type that can be a range bound: how one bound is written in a range's text and read back.
/// Implemented for `i32`, `i64`, and with their features `rust_decimal::Decimal`,
/// `chrono::NaiveDate`, `chrono::NaiveDateTime` and `chrono::DateTime<Utc>`.
pub trait RangeBound: Sized {
    /// The bound's text, before any quoting (`5`, `2024-01-01 10:00:00`).
    fn format_bound(&self) -> String;

    /// Read a bound's text, already unquoted.
    ///
    /// # Errors
    /// [`Error::Conversion`] when the text is not a value of this type.
    fn parse_bound(text: &str) -> Result<Self>;
}

fn bad_bound(text: &str, to: &str) -> Error {
    Error::Conversion(format!("cannot read range bound {text:?} as {to}"))
}

macro_rules! int_bound {
    ($($t:ty),*) => {$(
        impl RangeBound for $t {
            fn format_bound(&self) -> String {
                self.to_string()
            }
            fn parse_bound(text: &str) -> Result<Self> {
                text.trim().parse().map_err(|_| bad_bound(text, stringify!($t)))
            }
        }
    )*};
}
int_bound!(i32, i64);

#[cfg(feature = "decimal")]
impl RangeBound for rust_decimal::Decimal {
    fn format_bound(&self) -> String {
        self.to_string()
    }
    fn parse_bound(text: &str) -> Result<Self> {
        text.trim()
            .parse()
            .map_err(|_| bad_bound(text, "a decimal"))
    }
}

#[cfg(feature = "chrono")]
mod chrono_bounds {
    use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};

    use super::{bad_bound, RangeBound};
    use crate::error::Result;
    use crate::types::external::chrono_types::{parse_timestamptz, wide_year};

    impl RangeBound for NaiveDate {
        fn format_bound(&self) -> String {
            self.format("%Y-%m-%d").to_string()
        }
        fn parse_bound(text: &str) -> Result<Self> {
            Self::parse_from_str(&wide_year(text.trim()), "%Y-%m-%d")
                .map_err(|_| bad_bound(text, "a date"))
        }
    }

    impl RangeBound for NaiveDateTime {
        fn format_bound(&self) -> String {
            self.format("%Y-%m-%d %H:%M:%S%.f").to_string()
        }
        fn parse_bound(text: &str) -> Result<Self> {
            Self::parse_from_str(&wide_year(text.trim()), "%Y-%m-%d %H:%M:%S%.f")
                .map_err(|_| bad_bound(text, "a timestamp"))
        }
    }

    impl RangeBound for DateTime<Utc> {
        fn format_bound(&self) -> String {
            self.format("%Y-%m-%d %H:%M:%S%.f+00").to_string()
        }
        fn parse_bound(text: &str) -> Result<Self> {
            parse_timestamptz(&wide_year(text.trim()))
                .map(|t| t.with_timezone(&Utc))
                .ok_or_else(|| bad_bound(text, "a timestamp with time zone"))
        }
    }
}

/// A range: empty, or the values between two bounds, each included, excluded, or absent
/// (unbounded on that side).
///
/// It binds as its text, and the server types it where it is used (a range's tag does not carry
/// its subtype). The server stores a range of integers or dates in its `[)` form, so `[1,10]`
/// reads back as `[1,11)`; compare with that form.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Range<T> {
    /// The empty range, which contains nothing.
    Empty,
    /// The values from `lower` to `upper`.
    Span {
        /// The lower bound.
        lower: Bound<T>,
        /// The upper bound.
        upper: Bound<T>,
    },
}

impl<T> Range<T> {
    /// The range from `lower` to `upper`.
    pub const fn new(lower: Bound<T>, upper: Bound<T>) -> Self {
        Self::Span { lower, upper }
    }

    /// The common half-open range `[lower, upper)`.
    pub const fn closed_open(lower: T, upper: T) -> Self {
        Self::Span {
            lower: Bound::Included(lower),
            upper: Bound::Excluded(upper),
        }
    }

    /// The empty range.
    pub const fn empty() -> Self {
        Self::Empty
    }

    /// Whether this is the empty range.
    pub const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    /// The lower bound, `None` for the empty range.
    pub const fn lower(&self) -> Option<&Bound<T>> {
        match self {
            Self::Empty => None,
            Self::Span { lower, .. } => Some(lower),
        }
    }

    /// The upper bound, `None` for the empty range.
    pub const fn upper(&self) -> Option<&Bound<T>> {
        match self {
            Self::Empty => None,
            Self::Span { upper, .. } => Some(upper),
        }
    }
}

impl<T: PartialOrd> Range<T> {
    /// Whether `value` lies in the range.
    pub fn contains(&self, value: &T) -> bool {
        match self {
            Self::Empty => false,
            Self::Span { lower, upper } => {
                let above = match lower {
                    Bound::Included(l) => value >= l,
                    Bound::Excluded(l) => value > l,
                    Bound::Unbounded => true,
                };
                let below = match upper {
                    Bound::Included(u) => value <= u,
                    Bound::Excluded(u) => value < u,
                    Bound::Unbounded => true,
                };
                above && below
            }
        }
    }
}

/// A bound's text in a range literal, quoted when it holds a character the literal gives meaning
/// to.
fn quote_bound(text: &str) -> String {
    let needs_quotes = text.is_empty()
        || text
            .chars()
            .any(|c| matches!(c, ' ' | ',' | '(' | ')' | '[' | ']' | '"' | '\\'));
    if !needs_quotes {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        if c == '"' || c == '\\' {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('"');
    out
}

impl<T: RangeBound> fmt::Display for Range<T> {
    /// The canonical text: `empty`, or the bounds in their brackets (`[1,10)`, `(,5]`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self::Span { lower, upper } = self else {
            return f.write_str("empty");
        };
        let (open, lower) = match lower {
            Bound::Included(v) => ('[', quote_bound(&v.format_bound())),
            Bound::Excluded(v) => ('(', quote_bound(&v.format_bound())),
            Bound::Unbounded => ('(', String::new()),
        };
        let (close, upper) = match upper {
            Bound::Included(v) => (']', quote_bound(&v.format_bound())),
            Bound::Excluded(v) => (')', quote_bound(&v.format_bound())),
            Bound::Unbounded => (')', String::new()),
        };
        write!(f, "{open}{lower},{upper}{close}")
    }
}

impl<T: RangeBound> FromStr for Range<T> {
    type Err = Error;

    /// Read a range's text: `empty`, or `[` or `(`, the bounds (either may be left out, either may
    /// be quoted), and `]` or `)`.
    fn from_str(s: &str) -> Result<Self> {
        let text = s.trim();
        if text.eq_ignore_ascii_case("empty") {
            return Ok(Self::Empty);
        }
        let bad = || Error::Conversion(format!("not a range: {s:?}"));
        let inclusive_lower = match text.as_bytes().first() {
            Some(b'[') => true,
            Some(b'(') => false,
            _ => return Err(bad()),
        };
        let inclusive_upper = match text.as_bytes().last() {
            Some(b']') => true,
            Some(b')') => false,
            _ => return Err(bad()),
        };
        let inner = text.get(1..text.len() - 1).ok_or_else(bad)?;
        let (lower, upper) = split_range_bounds(inner).ok_or_else(bad)?;
        let bound = |text: Option<String>, inclusive: bool| -> Result<Bound<T>> {
            Ok(match text {
                None => Bound::Unbounded,
                Some(t) if inclusive => Bound::Included(T::parse_bound(&t)?),
                Some(t) => Bound::Excluded(T::parse_bound(&t)?),
            })
        };
        Ok(Self::Span {
            lower: bound(lower, inclusive_lower)?,
            upper: bound(upper, inclusive_upper)?,
        })
    }
}

impl<T: RangeBound + Sync> ToSql for Range<T> {
    fn to_sql_text(&self) -> Option<Vec<u8>> {
        Some(self.to_string().into_bytes())
    }
    fn type_tag(&self) -> TypeTag {
        TypeTag::Range
    }
}

impl<T: RangeBound> FromSql for Range<T> {
    fn from_sql(value: &Value) -> Result<Self> {
        match value {
            Value::Text(s) | Value::Typed { text: s, .. } => s.parse(),
            other => Err(Error::Conversion(format!(
                "cannot read {other:?} as a range"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_parse_and_print_their_canonical_text() {
        let r: Range<i64> = "[1,10)".parse().unwrap();
        assert_eq!(r, Range::closed_open(1, 10));
        assert!(r.contains(&1) && r.contains(&9) && !r.contains(&10));
        assert_eq!(r.to_string(), "[1,10)");
        let open: Range<i32> = "(,5]".parse().unwrap();
        assert_eq!(open, Range::new(Bound::Unbounded, Bound::Included(5)));
        assert!(open.contains(&-100) && open.contains(&5) && !open.contains(&6));
        assert_eq!(open.to_string(), "(,5]");
        assert_eq!("empty".parse::<Range<i64>>().unwrap(), Range::Empty);
        assert_eq!(Range::<i64>::Empty.to_string(), "empty");
        assert!(!Range::<i64>::Empty.contains(&0));
        assert_eq!(
            "(,)".parse::<Range<i64>>().unwrap(),
            Range::new(Bound::Unbounded, Bound::Unbounded)
        );
        assert_eq!(
            "[\"1\",\"2\"]".parse::<Range<i64>>().unwrap(),
            Range::new(Bound::Included(1), Bound::Included(2))
        );
        for bad in ["", "[1,2", "1,2)", "[1)", "[1,2,3)", "[a,2)", "{1,2}"] {
            assert!(bad.parse::<Range<i64>>().is_err(), "{bad}");
        }
    }

    #[cfg(feature = "chrono")]
    #[test]
    fn timestamp_bounds_are_quoted() {
        use chrono::{NaiveDate, NaiveDateTime};
        let start = NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(10, 0, 0)
            .unwrap();
        let r: Range<NaiveDateTime> = Range::new(Bound::Included(start), Bound::Unbounded);
        assert_eq!(r.to_string(), "[\"2024-01-01 10:00:00\",)");
        assert_eq!(r.to_string().parse::<Range<NaiveDateTime>>().unwrap(), r);
    }
}
