//! The binary value format (§11.2): decoding a binary field into the same [`Value`] its text form
//! decodes to, and encoding a value's text into the binary layout (for a binary `COPY` load).
//!
//! Both directions go through the canonical text, so a value read in binary is indistinguishable
//! from the same value read in text, and a value bound in text can be written in binary. Every read
//! is bounds-checked and every width is exact: a field one byte short or long is an error.

use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use crate::error::{Error, Result};
use crate::types::value::Value;
use crate::wire::protocol::TypeTag;

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

fn bad(what: &str) -> Error {
    Error::Conversion(format!("malformed binary {what} value"))
}

fn bad_text(what: &str, text: &str) -> Error {
    Error::Conversion(format!("cannot write {text:?} as a binary {what}"))
}

/// Exactly `N` bytes, or an error naming the type.
fn fixed<const N: usize>(bytes: &[u8], what: &str) -> Result<[u8; N]> {
    <[u8; N]>::try_from(bytes).map_err(|_| bad(what))
}

fn utf8(bytes: &[u8], what: &str) -> Result<String> {
    String::from_utf8(bytes.to_vec()).map_err(|_| bad(what))
}

// ---- calendar arithmetic (proleptic Gregorian, no time zones) ----

/// Days since 1970-01-01 to `(year, month, day)`.
pub(crate) fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    // `day` is 1..=31 and `month` 1..=12 by construction.
    (year, month as u32, day as u32)
}

/// `(year, month, day)` to days since 1970-01-01. The caller checks the date exists.
pub(crate) fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let month = i64::from(month);
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        _ => 28,
    }
}

// ---- text forms, as the server writes them ----

fn push_year(out: &mut String, year: i64) {
    if (0..=9999).contains(&year) {
        let _ = write!(out, "{year:04}");
    } else if year < 0 {
        let _ = write!(out, "-{:04}", year.unsigned_abs());
    } else {
        let _ = write!(out, "{year}");
    }
}

/// `YYYY-MM-DD`.
pub(crate) fn format_date(days: i64) -> String {
    let (year, month, day) = civil_from_days(days);
    let mut out = String::with_capacity(10);
    push_year(&mut out, year);
    let _ = write!(out, "-{month:02}-{day:02}");
    out
}

/// A fraction of a second as `.ffffff` without trailing zeros, nothing for a whole second.
fn push_fraction(out: &mut String, micros: u64) {
    if micros != 0 {
        let digits = format!("{micros:06}");
        out.push('.');
        out.push_str(digits.trim_end_matches('0'));
    }
}

/// `HH:MM:SS[.ffffff]` for a non-negative count of microseconds (hours may pass 23).
fn push_clock(out: &mut String, micros: u64) {
    let micros_per_second = MICROS_PER_SECOND.unsigned_abs();
    let seconds = micros / micros_per_second;
    let _ = write!(
        out,
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        (seconds / 60) % 60,
        seconds % 60
    );
    push_fraction(out, micros % micros_per_second);
}

/// A time of day from microseconds since midnight.
pub(crate) fn format_time(micros: i64) -> String {
    let mut out = String::with_capacity(15);
    push_clock(&mut out, micros.unsigned_abs());
    out
}

/// A zone offset east of UTC as `+HH`, `+HH:MM` or `+HH:MM:SS`.
pub(crate) fn format_offset(east_seconds: i64) -> String {
    let sign = if east_seconds < 0 { '-' } else { '+' };
    let secs = east_seconds.unsigned_abs();
    let mut out = format!("{sign}{:02}", secs / 3600);
    if secs % 3600 != 0 {
        let _ = write!(out, ":{:02}", (secs / 60) % 60);
        if secs % 60 != 0 {
            let _ = write!(out, ":{:02}", secs % 60);
        }
    }
    out
}

/// `YYYY-MM-DD HH:MM:SS[.ffffff]` from microseconds since the epoch.
pub(crate) fn format_timestamp(micros: i64) -> String {
    let days = micros.div_euclid(MICROS_PER_DAY);
    let mut out = format_date(days);
    out.push(' ');
    push_clock(&mut out, micros.rem_euclid(MICROS_PER_DAY).unsigned_abs());
    out
}

fn push_unit(parts: &mut Vec<String>, n: i64, one: &str, many: &str) {
    if n != 0 {
        parts.push(format!("{n} {}", if n == 1 { one } else { many }));
    }
}

/// An interval as the server writes it: `1 year 2 mons 3 days 04:05:06.5`.
pub(crate) fn format_interval(months: i32, days: i32, micros: i64) -> String {
    let mut parts = Vec::with_capacity(4);
    push_unit(&mut parts, i64::from(months / 12), "year", "years");
    push_unit(&mut parts, i64::from(months % 12), "mon", "mons");
    push_unit(&mut parts, i64::from(days), "day", "days");
    if micros != 0 || parts.is_empty() {
        let mut clock = String::new();
        if micros < 0 {
            clock.push('-');
        }
        push_clock(&mut clock, micros.unsigned_abs());
        parts.push(clock);
    }
    parts.join(" ")
}

/// A decimal from its mantissa and scale (`150`, `2` is `1.50`).
pub(crate) fn format_numeric(mantissa: i128, scale: u8) -> String {
    let digits = mantissa.unsigned_abs().to_string();
    let scale = usize::from(scale);
    let mut out = String::with_capacity(digits.len() + scale + 3);
    if mantissa < 0 {
        out.push('-');
    }
    if scale == 0 {
        out.push_str(&digits);
        return out;
    }
    let padded = if digits.len() <= scale {
        format!("{}{digits}", "0".repeat(scale + 1 - digits.len()))
    } else {
        digits
    };
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    out.push_str(whole);
    out.push('.');
    out.push_str(fraction);
    out
}

fn format_uuid(bytes: [u8; 16]) -> String {
    let mut out = String::with_capacity(36);
    for (i, b) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        let _ = write!(out, "{b:02x}");
    }
    out
}

pub(crate) fn format_mac(bytes: &[u8]) -> String {
    bytes
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<Vec<_>>()
        .join(":")
}

// ---- binary to Value ----

/// Decode one binary field (§11.2) of a column of type `tag` into the [`Value`] its text form
/// would decode to.
pub(crate) fn decode(bytes: &[u8], tag: TypeTag) -> Result<Value> {
    Ok(match tag {
        TypeTag::Bool => match bytes {
            [0] => Value::Bool(false),
            [1] => Value::Bool(true),
            _ => return Err(bad("BOOL")),
        },
        TypeTag::Int => Value::Int(i64::from_be_bytes(fixed(bytes, "INT")?)),
        TypeTag::Float => Value::Float(f64::from_bits(u64::from_be_bytes(fixed(bytes, "FLOAT")?))),
        TypeTag::Numeric => Value::Numeric(utf8(bytes, "NUMERIC")?),
        TypeTag::Text | TypeTag::Unknown => Value::Text(utf8(bytes, "TEXT")?),
        TypeTag::Bytes => Value::Bytes(bytes.to_vec()),
        other => Value::Typed {
            tag: other,
            text: decode_text(bytes, other)?,
        },
    })
}

/// The canonical text of a binary field whose value the driver keeps as text.
fn decode_text(bytes: &[u8], tag: TypeTag) -> Result<String> {
    Ok(match tag {
        TypeTag::Date => format_date(i64::from(i32::from_be_bytes(fixed(bytes, "DATE")?))),
        TypeTag::Time => format_time(i64::from_be_bytes(fixed(bytes, "TIME")?)),
        TypeTag::TimeTz => {
            let raw: [u8; 12] = fixed(bytes, "TIMETZ")?;
            let (local, zone) = raw.split_at(8);
            let local = i64::from_be_bytes(fixed(local, "TIMETZ")?);
            let west = i32::from_be_bytes(fixed(zone, "TIMETZ")?);
            let mut out = format_time(local);
            out.push_str(&format_offset(-i64::from(west)));
            out
        }
        TypeTag::Timestamp => format_timestamp(i64::from_be_bytes(fixed(bytes, "TIMESTAMP")?)),
        TypeTag::TimestampTz => {
            let mut out = format_timestamp(i64::from_be_bytes(fixed(bytes, "TIMESTAMPTZ")?));
            out.push_str("+00");
            out
        }
        TypeTag::Interval => {
            let raw: [u8; 16] = fixed(bytes, "INTERVAL")?;
            let months = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
            let days = i32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
            let micros = i64::from_be_bytes(fixed(&raw[8..], "INTERVAL")?);
            format_interval(months, days, micros)
        }
        TypeTag::Uuid => format_uuid(fixed(bytes, "UUID")?),
        TypeTag::Macaddr => format_mac(&fixed::<6>(bytes, "MACADDR")?),
        TypeTag::Macaddr8 => format_mac(&fixed::<8>(bytes, "MACADDR8")?),
        TypeTag::Inet | TypeTag::Cidr => decode_inet(bytes, tag == TypeTag::Cidr)?,
        TypeTag::Bit | TypeTag::Varbit => decode_bits(bytes)?,
        TypeTag::Range => decode_range(bytes)?,
        // NUMERIC, JSON, ARRAY, VECTOR, GEOMETRY, TSVECTOR, TSQUERY, XML, and anything newer: the
        // canonical text itself.
        _ => utf8(bytes, tag.name())?,
    })
}

fn decode_inet(bytes: &[u8], cidr: bool) -> Result<String> {
    let what = if cidr { "CIDR" } else { "INET" };
    let (&flags, rest) = bytes.split_first().ok_or_else(|| bad(what))?;
    let (&prefix, address) = rest.split_first().ok_or_else(|| bad(what))?;
    let (addr, max): (IpAddr, u8) = if flags & 0b10 != 0 {
        (Ipv6Addr::from(fixed::<16>(address, what)?).into(), 128)
    } else {
        (Ipv4Addr::from(fixed::<4>(address, what)?).into(), 32)
    };
    if prefix > max {
        return Err(bad(what));
    }
    Ok(if cidr || prefix != max {
        format!("{addr}/{prefix}")
    } else {
        addr.to_string()
    })
}

fn decode_bits(bytes: &[u8]) -> Result<String> {
    let (count, packed) = bytes.split_at_checked(4).ok_or_else(|| bad("BIT"))?;
    let count = u32::from_le_bytes(fixed(count, "BIT")?) as usize;
    if packed.len() != count.div_ceil(8) {
        return Err(bad("BIT"));
    }
    Ok((0..count)
        .map(|i| {
            if packed[i / 8] & (0x80 >> (i % 8)) != 0 {
                '1'
            } else {
                '0'
            }
        })
        .collect())
}

const RANGE_EMPTY: u8 = 0b0_0001;
const RANGE_LOWER_INFINITE: u8 = 0b0_0010;
const RANGE_UPPER_INFINITE: u8 = 0b0_0100;
const RANGE_LOWER_INCLUSIVE: u8 = 0b0_1000;
const RANGE_UPPER_INCLUSIVE: u8 = 0b1_0000;

/// The element kinds of a binary range (§11.2).
const RANGE_INT: u8 = 0;
const RANGE_NUMERIC: u8 = 1;
const RANGE_DATE: u8 = 2;
const RANGE_TIMESTAMP: u8 = 3;
const RANGE_TIMESTAMPTZ: u8 = 4;

/// One finite bound of a binary range, as its text in a range literal, and the bytes after it.
fn decode_bound(kind: u8, bytes: &[u8]) -> Result<(String, &[u8])> {
    let take = |n: usize| bytes.split_at_checked(n).ok_or_else(|| bad("RANGE"));
    Ok(match kind {
        RANGE_INT => {
            let (raw, rest) = take(8)?;
            (i64::from_le_bytes(fixed(raw, "RANGE")?).to_string(), rest)
        }
        RANGE_NUMERIC => {
            let (raw, rest) = take(17)?;
            let mantissa = i128::from_le_bytes(fixed(&raw[..16], "RANGE")?);
            let scale = raw[16];
            if scale > 38 {
                return Err(bad("RANGE"));
            }
            (format_numeric(mantissa, scale), rest)
        }
        RANGE_DATE => {
            let (raw, rest) = take(4)?;
            (
                format_date(i64::from(i32::from_le_bytes(fixed(raw, "RANGE")?))),
                rest,
            )
        }
        RANGE_TIMESTAMP | RANGE_TIMESTAMPTZ => {
            let (raw, rest) = take(8)?;
            let mut text = format_timestamp(i64::from_le_bytes(fixed(raw, "RANGE")?));
            if kind == RANGE_TIMESTAMPTZ {
                text.push_str("+00");
            }
            (format!("\"{text}\""), rest)
        }
        _ => return Err(bad("RANGE")),
    })
}

fn decode_range(bytes: &[u8]) -> Result<String> {
    let [kind, flags, rest @ ..] = bytes else {
        return Err(bad("RANGE"));
    };
    if flags & RANGE_EMPTY != 0 {
        return if rest.is_empty() {
            Ok("empty".to_owned())
        } else {
            Err(bad("RANGE"))
        };
    }
    let mut rest = rest;
    let mut out = String::new();
    let lower_infinite = flags & RANGE_LOWER_INFINITE != 0;
    out.push(if !lower_infinite && flags & RANGE_LOWER_INCLUSIVE != 0 {
        '['
    } else {
        '('
    });
    if !lower_infinite {
        let (text, after) = decode_bound(*kind, rest)?;
        out.push_str(&text);
        rest = after;
    }
    out.push(',');
    let upper_infinite = flags & RANGE_UPPER_INFINITE != 0;
    if !upper_infinite {
        let (text, after) = decode_bound(*kind, rest)?;
        out.push_str(&text);
        rest = after;
    }
    out.push(if !upper_infinite && flags & RANGE_UPPER_INCLUSIVE != 0 {
        ']'
    } else {
        ')'
    });
    if !rest.is_empty() {
        return Err(bad("RANGE"));
    }
    Ok(out)
}

// ---- text parsing, for writing the binary layout ----

/// Digits only, at least one, as a number.
fn number<T: std::str::FromStr>(s: &str) -> Option<T> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// `YYYY-MM-DD` (a year of four or more digits, optionally signed) to days since the epoch.
pub(crate) fn parse_date(text: &str) -> Option<i64> {
    let (negative, body) = match text.as_bytes().first()? {
        b'+' => (false, &text[1..]),
        b'-' => (true, &text[1..]),
        _ => (false, text),
    };
    let mut parts = body.splitn(3, '-');
    let year_text = parts.next()?;
    if year_text.len() < 4 {
        return None;
    }
    // Far past any date the server spells; the bound keeps the day arithmetic from overflowing.
    let year: i64 = number(year_text).filter(|y: &i64| *y < 10_000_000)?;
    let year = if negative { -year } else { year };
    let month: u32 = number(parts.next()?).filter(|m| (1..=12).contains(m))?;
    let day_text = parts.next()?;
    if day_text.len() != 2 {
        return None;
    }
    let day: u32 = number(day_text)?;
    if day == 0 || day > days_in_month(year, month) {
        return None;
    }
    Some(days_from_civil(year, month, day))
}

/// `HH:MM[:SS[.ffffff]]` to microseconds, at most `limit`. Digits past the sixth are dropped, as
/// the server does.
pub(crate) fn parse_clock(text: &str, limit: i64) -> Option<i64> {
    let mut parts = text.splitn(3, ':');
    let hours: i64 = number(parts.next()?)?;
    let minutes: i64 = number(parts.next()?).filter(|m| *m < 60)?;
    let (seconds, micros) = match parts.next() {
        None => (0, 0),
        Some(sec) => {
            let (whole, fraction) = sec.split_once('.').unwrap_or((sec, ""));
            let whole: i64 = number(whole).filter(|s| *s < 60)?;
            let mut micros = 0_i64;
            if sec.contains('.') {
                if fraction.is_empty() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                for (i, digit) in fraction.bytes().take(6).enumerate() {
                    micros += i64::from(digit - b'0') * 10_i64.pow(5 - i as u32);
                }
            }
            (whole, micros)
        }
    };
    let total = hours
        .checked_mul(3600)?
        .checked_add(minutes * 60 + seconds)?
        .checked_mul(MICROS_PER_SECOND)?
        .checked_add(micros)?;
    (total <= limit).then_some(total)
}

/// A zone offset (`Z`, `+HH`, `+HHMM`, `+HH:MM`) to seconds east of UTC.
pub(crate) fn parse_offset(text: &str) -> Option<i64> {
    if text.eq_ignore_ascii_case("z") {
        return Some(0);
    }
    let sign = match text.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let body = &text[1..];
    let (hours, minutes) = match body.split_once(':') {
        Some((h, m)) => (h, m),
        None if body.len() == 4 => body.split_at(2),
        None => (body, "00"),
    };
    if hours.len() != 2 || minutes.len() != 2 {
        return None;
    }
    let hours: i64 = number(hours).filter(|h| *h < 24)?;
    let minutes: i64 = number(minutes).filter(|m| *m < 60)?;
    Some(sign * (hours * 3600 + minutes * 60))
}

/// Where a trailing zone offset starts in a time or timestamp text, if it has one.
fn offset_start(text: &str, from: usize) -> Option<usize> {
    if text.ends_with(['Z', 'z']) {
        return Some(text.len() - 1);
    }
    text.get(from..)?.rfind(['+', '-']).map(|i| i + from)
}

/// `YYYY-MM-DD[ T]HH:MM[:SS[.f]]` (the time may be left out), with a zone offset when `with_zone`,
/// to microseconds since the epoch (UTC for a zoned value; a zoned text without an offset is UTC).
pub(crate) fn parse_timestamp(text: &str, with_zone: bool) -> Option<i64> {
    let text = text.trim();
    // The date ends at the first space or `T` after its year.
    let date_end = text
        .char_indices()
        .skip(1)
        .find(|&(_, c)| c == ' ' || c == 'T')
        .map_or(text.len(), |(i, _)| i);
    let days = parse_date(&text[..date_end])?;
    let rest = text.get(date_end..)?.trim_start_matches([' ', 'T']);
    let (clock, east) = if with_zone {
        match offset_start(rest, 1) {
            Some(i) => (&rest[..i], parse_offset(rest[i..].trim())?),
            None => (rest, 0),
        }
    } else {
        (rest, 0)
    };
    let micros = if clock.trim().is_empty() {
        0
    } else {
        parse_clock(clock.trim(), MICROS_PER_DAY - 1)?
    };
    days.checked_mul(MICROS_PER_DAY)?
        .checked_add(micros)?
        .checked_sub(east * MICROS_PER_SECOND)
}

/// An interval text (`1 year 2 mons 3 days 04:05:06.5`, `-1 days -00:00:01`, `90 seconds`) to
/// `(months, days, micros)`.
pub(crate) fn parse_interval(text: &str) -> Option<(i32, i32, i64)> {
    let mut months = 0_i64;
    let mut days = 0_i64;
    let mut micros = 0_i64;
    let mut words = text.split_whitespace().peekable();
    let mut any = false;
    while let Some(word) = words.next() {
        any = true;
        if word.contains(':') {
            let (negative, clock) = match word.as_bytes().first()? {
                b'-' => (true, &word[1..]),
                b'+' => (false, &word[1..]),
                _ => (false, word),
            };
            let value = parse_clock(clock, i64::MAX)?;
            micros = micros.checked_add(if negative { -value } else { value })?;
            continue;
        }
        let unit = words.next()?.to_ascii_lowercase();
        let (negative, digits) = match word.as_bytes().first()? {
            b'-' => (true, &word[1..]),
            b'+' => (false, &word[1..]),
            _ => (false, word),
        };
        let sign = if negative { -1 } else { 1 };
        let unit = unit.trim_end_matches('s');
        let per_unit = match unit {
            "hour" | "hr" => Some(3600 * MICROS_PER_SECOND),
            "minute" | "min" => Some(60 * MICROS_PER_SECOND),
            "second" | "sec" => Some(MICROS_PER_SECOND),
            "millisecond" | "m" => Some(1000),
            "microsecond" | "u" => Some(1),
            _ => None,
        };
        if let Some(per_unit) = per_unit {
            // A time unit may carry a fraction (`0.5 seconds`).
            let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
            let whole: i64 = number(whole)?;
            let mut value = whole.checked_mul(per_unit)?;
            if !fraction.is_empty() {
                let fraction_value: f64 = format!("0.{fraction}").parse().ok()?;
                value = value.checked_add((fraction_value * per_unit as f64) as i64)?;
            }
            micros = micros.checked_add(sign * value)?;
            continue;
        }
        let n: i64 = number(digits)?;
        match unit {
            "year" | "yr" => months = months.checked_add(n.checked_mul(12)? * sign)?,
            "mon" | "month" => months = months.checked_add(sign * n)?,
            "week" => days = days.checked_add(n.checked_mul(7)? * sign)?,
            "day" => days = days.checked_add(sign * n)?,
            _ => return None,
        }
    }
    if !any {
        return None;
    }
    Some((
        i32::try_from(months).ok()?,
        i32::try_from(days).ok()?,
        micros,
    ))
}

fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let hex: String = text
        .trim()
        .trim_start_matches('{')
        .trim_end_matches('}')
        .chars()
        .filter(|&c| c != '-')
        .collect();
    if hex.len() != 32 {
        return None;
    }
    let mut out = [0_u8; 16];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(i * 2..i * 2 + 2)?, 16).ok()?;
    }
    Some(out)
}

/// A MAC address of `len` bytes: hex pairs separated by `:` or `-` (or none).
pub(crate) fn parse_mac(text: &str, len: usize) -> Option<Vec<u8>> {
    let hex: String = text
        .trim()
        .chars()
        .filter(|&c| c != ':' && c != '-' && c != '.')
        .collect();
    if hex.len() != len * 2 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    (0..len)
        .map(|i| u8::from_str_radix(hex.get(i * 2..i * 2 + 2)?, 16).ok())
        .collect()
}

/// `address[/prefix]` to the address and prefix (the full width when it is left out).
pub(crate) fn parse_inet(text: &str) -> Option<(IpAddr, u8)> {
    let text = text.trim();
    let (address, prefix) = match text.split_once('/') {
        Some((a, p)) => (a, Some(p)),
        None => (text, None),
    };
    let addr: IpAddr = address.parse().ok()?;
    let max = if addr.is_ipv4() { 32 } else { 128 };
    let prefix = match prefix {
        Some(p) => number::<u8>(p).filter(|p| *p <= max)?,
        None => max,
    };
    Some((addr, prefix))
}

/// Whether `addr` has no bits set past its first `prefix` bits.
pub(crate) fn host_bits_clear(addr: IpAddr, prefix: u8) -> bool {
    let (bits, width): (u128, u32) = match addr {
        IpAddr::V4(a) => (u128::from(u32::from(a)), 32),
        IpAddr::V6(a) => (u128::from(a), 128),
    };
    let host = width - u32::from(prefix);
    host == 0 || bits & ((1_u128 << host) - 1) == 0
}

/// A decimal text (`-12.50`) to its mantissa and scale.
fn parse_numeric(text: &str) -> Option<(i128, u8)> {
    let text = text.trim();
    let (negative, body) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let (whole, fraction) = body.split_once('.').unwrap_or((body, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let scale = u8::try_from(fraction.len()).ok().filter(|s| *s <= 38)?;
    let mantissa: i128 = digits.parse().ok()?;
    Some((if negative { -mantissa } else { mantissa }, scale))
}

/// Split a range literal's inside at its comma into the two bound texts (`None` for an
/// unbounded side), unquoting a quoted bound.
pub(crate) fn split_range_bounds(inner: &str) -> Option<(Option<String>, Option<String>)> {
    let mut bounds = Vec::with_capacity(2);
    let mut current = String::new();
    let mut quoted = false;
    let mut was_quoted = false;
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if quoted {
            match c {
                '\\' => current.push(chars.next()?),
                '"' if chars.peek() == Some(&'"') => {
                    chars.next();
                    current.push('"');
                }
                '"' => quoted = false,
                c => current.push(c),
            }
            continue;
        }
        match c {
            '"' => {
                quoted = true;
                was_quoted = true;
            }
            ',' => {
                bounds.push((!current.is_empty() || was_quoted).then(|| current.clone()));
                current.clear();
                was_quoted = false;
            }
            '\\' => current.push(chars.next()?),
            c => current.push(c),
        }
    }
    if quoted {
        return None;
    }
    bounds.push((!current.is_empty() || was_quoted).then_some(current));
    match <[Option<String>; 2]>::try_from(bounds) {
        Ok([lower, upper]) => Some((lower, upper)),
        Err(_) => None,
    }
}

/// The binary element kind a range bound's text has: an integer, a decimal, a date, or a
/// timestamp with or without a zone.
fn bound_kind(text: &str) -> Option<u8> {
    let t = text.trim();
    let body = t.strip_prefix(['-', '+']).unwrap_or(t);
    if !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit()) {
        return Some(RANGE_INT);
    }
    if parse_numeric(t).is_some() {
        return Some(RANGE_NUMERIC);
    }
    if parse_date(t).is_some() {
        return Some(RANGE_DATE);
    }
    if parse_timestamp(t, false).is_some() {
        return Some(RANGE_TIMESTAMP);
    }
    if parse_timestamp(t, true).is_some() {
        return Some(RANGE_TIMESTAMPTZ);
    }
    None
}

fn encode_bound(kind: u8, text: &str, out: &mut Vec<u8>) -> Option<()> {
    let t = text.trim();
    match kind {
        RANGE_INT => out.extend_from_slice(&t.parse::<i64>().ok()?.to_le_bytes()),
        RANGE_NUMERIC => {
            let (mantissa, scale) = parse_numeric(t)?;
            out.extend_from_slice(&mantissa.to_le_bytes());
            out.push(scale);
        }
        RANGE_DATE => out.extend_from_slice(&i32::try_from(parse_date(t)?).ok()?.to_le_bytes()),
        RANGE_TIMESTAMP => out.extend_from_slice(&parse_timestamp(t, false)?.to_le_bytes()),
        _ => out.extend_from_slice(&parse_timestamp(t, true)?.to_le_bytes()),
    }
    Some(())
}

fn encode_range(text: &str) -> Option<Vec<u8>> {
    let text = text.trim();
    if text.eq_ignore_ascii_case("empty") {
        return Some(vec![
            RANGE_INT,
            RANGE_EMPTY | RANGE_LOWER_INFINITE | RANGE_UPPER_INFINITE,
        ]);
    }
    let lower_inclusive = match text.as_bytes().first()? {
        b'[' => true,
        b'(' => false,
        _ => return None,
    };
    let upper_inclusive = match text.as_bytes().last()? {
        b']' => true,
        b')' => false,
        _ => return None,
    };
    let (lower, upper) = split_range_bounds(text.get(1..text.len() - 1)?)?;
    // Both bounds share one kind; a timestamp beats a date and a decimal beats an integer.
    let kinds: Vec<u8> = [&lower, &upper]
        .into_iter()
        .flatten()
        .map(|b| bound_kind(b))
        .collect::<Option<_>>()?;
    let kind = kinds.iter().copied().max().unwrap_or(RANGE_INT);
    if kinds
        .iter()
        .any(|&k| (k >= RANGE_DATE) != (kind >= RANGE_DATE))
    {
        return None;
    }
    let mut flags = 0;
    if lower.is_none() {
        flags |= RANGE_LOWER_INFINITE;
    } else if lower_inclusive {
        flags |= RANGE_LOWER_INCLUSIVE;
    }
    if upper.is_none() {
        flags |= RANGE_UPPER_INFINITE;
    } else if upper_inclusive {
        flags |= RANGE_UPPER_INCLUSIVE;
    }
    let mut out = vec![kind, flags];
    for bound in [lower, upper].into_iter().flatten() {
        encode_bound(kind, &bound, &mut out)?;
    }
    Some(out)
}

fn encode_bits(text: &str) -> Option<Vec<u8>> {
    let count = u32::try_from(text.len()).ok()?;
    let mut out = count.to_le_bytes().to_vec();
    let mut packed = vec![0_u8; text.len().div_ceil(8)];
    for (i, c) in text.bytes().enumerate() {
        match c {
            b'1' => packed[i / 8] |= 0x80 >> (i % 8),
            b'0' => {}
            _ => return None,
        }
    }
    out.extend_from_slice(&packed);
    Some(out)
}

fn decode_hex_bytes(text: &str) -> Option<Vec<u8>> {
    let hex = text.strip_prefix("\\x")?;
    if hex.len() % 2 != 0 {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect()
}

/// Write a value's text, as a parameter of type `tag` would carry it, in the binary layout of a
/// column of that type (§11.2).
///
/// # Errors
/// [`Error::Conversion`] when the text is not a value of that type.
pub(crate) fn encode(tag: TypeTag, text: &str) -> Result<Vec<u8>> {
    let what = tag.name();
    let fail = || bad_text(what, text);
    Ok(match tag {
        TypeTag::Bool => match text.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "yes" | "y" | "on" | "1" => vec![1],
            "f" | "false" | "no" | "n" | "off" | "0" => vec![0],
            _ => return Err(fail()),
        },
        TypeTag::Int => text
            .trim()
            .parse::<i64>()
            .map_err(|_| fail())?
            .to_be_bytes()
            .to_vec(),
        TypeTag::Float => text
            .trim()
            .parse::<f64>()
            .map_err(|_| fail())?
            .to_bits()
            .to_be_bytes()
            .to_vec(),
        TypeTag::Bytes => decode_hex_bytes(text).ok_or_else(fail)?,
        TypeTag::Date => i32::try_from(parse_date(text.trim()).ok_or_else(fail)?)
            .map_err(|_| fail())?
            .to_be_bytes()
            .to_vec(),
        TypeTag::Time => parse_clock(text.trim(), MICROS_PER_DAY)
            .ok_or_else(fail)?
            .to_be_bytes()
            .to_vec(),
        TypeTag::TimeTz => {
            let t = text.trim();
            let i = offset_start(t, 1).ok_or_else(fail)?;
            let local = parse_clock(&t[..i], MICROS_PER_DAY).ok_or_else(fail)?;
            let east = parse_offset(&t[i..]).ok_or_else(fail)?;
            let west = i32::try_from(-east).map_err(|_| fail())?;
            let mut out = local.to_be_bytes().to_vec();
            out.extend_from_slice(&west.to_be_bytes());
            out
        }
        TypeTag::Timestamp => parse_timestamp(text, false)
            .ok_or_else(fail)?
            .to_be_bytes()
            .to_vec(),
        TypeTag::TimestampTz => parse_timestamp(text, true)
            .ok_or_else(fail)?
            .to_be_bytes()
            .to_vec(),
        TypeTag::Interval => {
            let (months, days, micros) = parse_interval(text).ok_or_else(fail)?;
            let mut out = months.to_be_bytes().to_vec();
            out.extend_from_slice(&days.to_be_bytes());
            out.extend_from_slice(&micros.to_be_bytes());
            out
        }
        TypeTag::Uuid => parse_uuid(text).ok_or_else(fail)?.to_vec(),
        TypeTag::Macaddr => parse_mac(text, 6).ok_or_else(fail)?,
        TypeTag::Macaddr8 => parse_mac(text, 8).ok_or_else(fail)?,
        TypeTag::Inet | TypeTag::Cidr => {
            let (addr, prefix) = parse_inet(text).ok_or_else(fail)?;
            let cidr = tag == TypeTag::Cidr;
            if cidr && !host_bits_clear(addr, prefix) {
                return Err(fail());
            }
            let mut out = vec![
                u8::from(cidr) | if addr.is_ipv6() { 0b10 } else { 0 },
                prefix,
            ];
            match addr {
                IpAddr::V4(a) => out.extend_from_slice(&a.octets()),
                IpAddr::V6(a) => out.extend_from_slice(&a.octets()),
            }
            out
        }
        TypeTag::Bit | TypeTag::Varbit => encode_bits(text.trim()).ok_or_else(fail)?,
        TypeTag::Range => encode_range(text).ok_or_else(fail)?,
        // Canonical text: TEXT, NUMERIC, JSON, ARRAY, VECTOR, GEOMETRY, TSVECTOR, TSQUERY, XML, and a
        // column of unknown type.
        _ => text.as_bytes().to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_round_trip_through_days() {
        for days in [-719_528_i64, -1, 0, 1, 19_782, 2_932_896, 2_932_897] {
            assert_eq!(parse_date(&format_date(days)), Some(days), "{days}");
        }
        assert_eq!(format_date(19_782), "2024-02-29");
        assert_eq!(format_date(2_932_897), "10000-01-01");
        assert_eq!(format_date(-719_162), "0001-01-01");
        assert_eq!(parse_date("2023-02-29"), None);
        assert_eq!(parse_date("2024-13-01"), None);
        assert_eq!(parse_date("24-01-01"), None);
    }

    #[test]
    fn intervals_format_as_the_server_writes_them() {
        assert_eq!(
            format_interval(14, 3, 14_706_500_000),
            "1 year 2 mons 3 days 04:05:06.5"
        );
        assert_eq!(format_interval(0, -1, -1_000_000), "-1 days -00:00:01");
        assert_eq!(format_interval(-14, 0, 0), "-1 years -2 mons");
        assert_eq!(format_interval(0, 0, 0), "00:00:00");
        assert_eq!(format_interval(0, 0, -1), "-00:00:00.000001");
        assert_eq!(format_interval(0, 0, 90_000_000_000), "25:00:00");
        assert_eq!(format_interval(1, 1, 0), "1 mon 1 day");
        for (text, parts) in [
            ("1 year 2 mons 3 days 04:05:06.5", (14, 3, 14_706_500_000)),
            ("-1 days -00:00:01", (0, -1, -1_000_000)),
            ("90 seconds", (0, 0, 90_000_000)),
            ("1 week", (0, 7, 0)),
            ("0.5 seconds", (0, 0, 500_000)),
        ] {
            assert_eq!(parse_interval(text), Some(parts), "{text}");
        }
        assert_eq!(parse_interval("1 fortnight"), None);
        assert_eq!(parse_interval("9223372036854775807 years"), None);
        assert_eq!(parse_interval("9223372036854775807 hours"), None);
        assert_eq!(parse_date("99999999999-01-01"), None);
        assert_eq!(parse_interval(""), None);
    }

    #[test]
    fn numerics_keep_their_scale() {
        assert_eq!(format_numeric(150, 2), "1.50");
        assert_eq!(format_numeric(-15, 1), "-1.5");
        assert_eq!(format_numeric(5, 3), "0.005");
        assert_eq!(format_numeric(0, 3), "0.000");
        assert_eq!(format_numeric(42, 0), "42");
        assert_eq!(parse_numeric("-12.50"), Some((-1250, 2)));
        assert_eq!(parse_numeric("1e5"), None);
    }

    #[test]
    fn every_binary_value_decodes_to_its_text_value() {
        let cases: &[(TypeTag, &[u8], &str)] = &[
            (TypeTag::Date, b"\x00\x00MF", "2024-02-29"),
            (TypeTag::Time, b"\x00\x00\x00\x0b\x88;\xa3\x10", "13:45:30.25"),
            (
                TypeTag::TimeTz,
                b"\x00\x00\x00\x0b\x887\xd2\x80\xff\xff\x9d\x90",
                "13:45:30+07",
            ),
            (
                TypeTag::TimeTz,
                b"\x00\x00\x00\x0b\x887\xd2\x80\x00\x0018",
                "13:45:30-03:30",
            ),
            (
                TypeTag::Timestamp,
                b"\x00\x06\r\xdfq\xed) ",
                "2024-01-01 10:00:00.5",
            ),
            (
                TypeTag::TimestampTz,
                b"\x00\x06\r\xd9\x93\xdc\x0c\x00",
                "2024-01-01 03:00:00+00",
            ),
            (
                TypeTag::Timestamp,
                b"\xff\xff\xff\xff\xff\xf8^\xe0",
                "1969-12-31 23:59:59.5",
            ),
            (
                TypeTag::Interval,
                b"\x00\x00\x00\x0e\x00\x00\x00\x03\x00\x00\x00\x03l\x93a\xa0",
                "1 year 2 mons 3 days 04:05:06.5",
            ),
            (
                TypeTag::Uuid,
                b"\xa0\xee\xbc\x99\x9c\x0bN\xf8\xbbmk\xb9\xbd8\n\x11",
                "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            ),
            (TypeTag::Macaddr, b"\x08\x00+\x01\x02\x03", "08:00:2b:01:02:03"),
            (TypeTag::Inet, b"\x00\x18\xc0\xa8\x01\x05", "192.168.1.5/24"),
            (TypeTag::Inet, b"\x00\x20\x0a\x00\x00\x01", "10.0.0.1"),
            (TypeTag::Cidr, b"\x01\x08\n\x00\x00\x00", "10.0.0.0/8"),
            (
                TypeTag::Inet,
                b"\x02\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01",
                "::1",
            ),
            (TypeTag::Varbit, b"\x05\x00\x00\x00\xb0", "10110"),
            (TypeTag::Varbit, b"\x09\x00\x00\x00\xaa\x80", "101010101"),
            (TypeTag::Varbit, b"\x00\x00\x00\x00", ""),
            (
                TypeTag::Range,
                b"\x00\x08\x01\x00\x00\x00\x00\x00\x00\x00\n\x00\x00\x00\x00\x00\x00\x00",
                "[1,10)",
            ),
            (
                TypeTag::Range,
                b"\x01\x10\x0f\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\xe1\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02",
                "(1.5,2.25]",
            ),
            (
                TypeTag::Range,
                b"\x02\x08\x0bM\x00\x00*M\x00\x00",
                "[2024-01-01,2024-02-01)",
            ),
            (
                TypeTag::Range,
                b"\x03\x0c\x00\x88\xe5q\xdf\r\x06\x00",
                "[\"2024-01-01 10:00:00\",)",
            ),
            (
                TypeTag::Range,
                b"\x04\x12\x00\x88\xe5q\xdf\r\x06\x00",
                "(,\"2024-01-01 10:00:00+00\"]",
            ),
            (TypeTag::Range, b"\x00\x07", "empty"),
        ];
        for &(tag, bytes, text) in cases {
            assert_eq!(
                decode(bytes, tag).unwrap(),
                Value::Typed {
                    tag,
                    text: text.to_owned()
                },
                "{tag:?} {text}"
            );
            // And back: the text writes the same bytes.
            assert_eq!(encode(tag, text).unwrap(), bytes, "{tag:?} {text}");
        }
    }

    #[test]
    fn an_unbounded_range_of_any_kind_reads_the_same() {
        let open = Value::Typed {
            tag: TypeTag::Range,
            text: "(,)".to_owned(),
        };
        assert_eq!(decode(b"\x01\x06", TypeTag::Range).unwrap(), open);
        assert_eq!(
            decode(&encode(TypeTag::Range, "(,)").unwrap(), TypeTag::Range).unwrap(),
            open
        );
    }

    #[test]
    fn malformed_binary_values_are_refused() {
        assert!(decode(b"\x00\x00\x00", TypeTag::Int).is_err());
        assert!(decode(b"\x02", TypeTag::Bool).is_err());
        assert!(decode(b"\x00\x00", TypeTag::Date).is_err());
        assert!(decode(b"\x05\x00\x00\x00", TypeTag::Varbit).is_err());
        assert!(decode(b"\x05\x00\x00\x00\x00\x00", TypeTag::Varbit).is_err());
        assert!(decode(b"\x00\x21\x00\x00\x00\x00", TypeTag::Inet).is_err());
        assert!(decode(b"\x00\x08\x01", TypeTag::Range).is_err());
        assert!(decode(b"\x00\x07\x00", TypeTag::Range).is_err());
        assert!(decode(b"\x09\x08\x00\x00\x00\x00\x00\x00\x00\x00", TypeTag::Range).is_err());
        let mut scale_too_big = vec![1_u8, RANGE_UPPER_INFINITE];
        scale_too_big.extend_from_slice(&[0; 16]);
        scale_too_big.push(39);
        assert!(decode(&scale_too_big, TypeTag::Range).is_err());
        assert!(decode(&[0xff], TypeTag::Text).is_err());
    }

    #[test]
    fn text_that_is_not_the_type_is_refused() {
        assert!(encode(TypeTag::Int, "12x").is_err());
        assert!(encode(TypeTag::Date, "2024-02-30").is_err());
        assert!(encode(TypeTag::Cidr, "10.0.0.1/8").is_err());
        assert!(encode(TypeTag::Varbit, "102").is_err());
        assert!(encode(TypeTag::Bytes, "abc").is_err());
        assert!(encode(TypeTag::Range, "[1,").is_err());
        assert!(encode(TypeTag::Range, "[2024-01-01,5)").is_err());
        assert_eq!(encode(TypeTag::Bytes, "\\x00ff").unwrap(), vec![0, 255]);
        assert_eq!(
            encode(TypeTag::TimestampTz, "2024-01-01 10:00:00+05:30").unwrap(),
            encode(TypeTag::TimestampTz, "2024-01-01 04:30:00+00").unwrap()
        );
        assert_eq!(
            encode(TypeTag::Time, "10:00:00.1234567").unwrap(),
            encode(TypeTag::Time, "10:00:00.123456").unwrap(),
        );
    }
}
