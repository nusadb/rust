//! Diagnostics through `tracing` (feature `tracing`): one `DEBUG` event per statement and per
//! connect, with target `nusadb`. The event carries the SQL text and how long it took, never the
//! parameter values. Without the feature these calls compile to nothing.

use std::time::Instant;

use crate::error::Result;

/// When an operation started.
pub(crate) fn start() -> Instant {
    Instant::now()
}

/// Report a finished statement: `op` names the call, `sql` its text.
#[cfg(feature = "tracing")]
pub(crate) fn finished<T>(op: &'static str, sql: &str, started: Instant, result: &Result<T>) {
    let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    match result {
        Ok(_) => tracing::debug!(target: "nusadb", op, sql, elapsed_us, "statement finished"),
        Err(error) => tracing::debug!(
            target: "nusadb",
            op,
            sql,
            elapsed_us,
            error = %error,
            code = error.code().unwrap_or(""),
            "statement failed"
        ),
    }
}

#[cfg(not(feature = "tracing"))]
#[inline]
pub(crate) fn finished<T>(_op: &'static str, _sql: &str, _started: Instant, _result: &Result<T>) {}

/// Report a finished connect to `host:port/database`.
#[cfg(feature = "tracing")]
pub(crate) fn connected<T>(
    host: &str,
    port: u16,
    database: &str,
    started: Instant,
    result: &Result<T>,
) {
    let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    match result {
        Ok(_) => tracing::debug!(target: "nusadb", host, port, database, elapsed_us, "connected"),
        Err(error) => tracing::debug!(
            target: "nusadb",
            host,
            port,
            database,
            elapsed_us,
            error = %error,
            "connect failed"
        ),
    }
}

#[cfg(not(feature = "tracing"))]
#[inline]
pub(crate) fn connected<T>(
    _host: &str,
    _port: u16,
    _database: &str,
    _started: Instant,
    _result: &Result<T>,
) {
}
