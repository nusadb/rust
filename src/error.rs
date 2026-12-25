//! The driver's error type. Every fallible API returns [`Result<T, Error>`].

use std::fmt;

/// A `nusadb` driver error.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// A network / socket I/O failure.
    Io(std::io::Error),
    /// The server returned an `Error` frame: a 5-char SQLSTATE plus a human-readable message.
    Server {
        /// The 5-character SQLSTATE code (§14). Branch on the class (the first two characters),
        /// not on the whole code, which may be refined within its class. `XX000` means a fault in
        /// the server; a mistake in the query carries its own class.
        code: String,
        /// The human-readable message.
        message: String,
    },
    /// The protocol was violated by the peer (bad magic, malformed frame, unexpected message, an
    /// over-large frame, invalid UTF-8, a truncated payload, …). Carries a description.
    Protocol(String),
    /// Authentication failed (wrong password, missing user, mechanism mismatch, or a forged server
    /// signature). Deliberately coarse to avoid leaking which check failed.
    Auth(String),
    /// The connection-string / config could not be parsed.
    Config(String),
    /// A value could not be converted to or from the requested Rust type.
    Conversion(String),
    /// The connection pool is exhausted or has been closed.
    Pool(String),
    /// `COMMIT` rolled the transaction back instead, because a statement in it had failed: none of
    /// its work was kept.
    TransactionRolledBack(String),
    /// The call cannot do what was asked of it: SQL text holding a NUL character, a template whose
    /// markers do not match its arguments, a `COPY` statement in a format the helper does not
    /// write, and the like. Nothing was sent, or the exchange was ended cleanly; the connection
    /// is still usable.
    Usage(String),
    /// A statement in a pipeline failed. The server skipped the statements after it in the same
    /// pipeline; the ones before it ran, and their results are in `completed`.
    Pipeline {
        /// The failed statement's position in the pipeline, from 0.
        index: usize,
        /// Why it failed.
        source: Box<Error>,
        /// The results of the statements before it, in order.
        completed: Vec<crate::QueryResult>,
    },
    /// A query that must return a row returned none.
    RowNotFound,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io error: {e}"),
            Self::Server { code, message } => write!(f, "server error [{code}]: {message}"),
            Self::Protocol(m) => write!(f, "protocol error: {m}"),
            Self::Auth(m) => write!(f, "authentication error: {m}"),
            Self::Config(m) => write!(f, "config error: {m}"),
            Self::Conversion(m) => write!(f, "conversion error: {m}"),
            Self::Pool(m) => write!(f, "pool error: {m}"),
            Self::TransactionRolledBack(m) => write!(f, "transaction rolled back: {m}"),
            Self::Usage(m) => write!(f, "usage error: {m}"),
            Self::Pipeline { index, source, .. } => {
                write!(f, "statement {index} of the pipeline failed: {source}")
            }
            Self::RowNotFound => f.write_str("the query returned no rows"),
        }
    }
}

impl Error {
    /// The SQLSTATE of a server error (see [`crate::sqlstate`]), or `None` for an error the driver
    /// raised itself. A check the driver makes on the server's behalf (starting a transaction
    /// inside another, `25001`) is reported as the server would report it.
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Server { code, .. } => Some(code),
            Self::Pipeline { source, .. } => source.code(),
            _ => None,
        }
    }

    /// Whether running the whole transaction again may succeed: a serialization failure or a
    /// deadlock (SQLSTATE class `40`).
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        self.code().is_some_and(|c| c.starts_with("40"))
    }

    /// Whether the statement broke a constraint (SQLSTATE class `23`: unique, foreign key, check,
    /// not null).
    #[must_use]
    pub fn is_constraint_violation(&self) -> bool {
        self.code().is_some_and(|c| c.starts_with("23"))
    }

    /// Whether the statement was cancelled, by a cancel request or a statement timeout.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.code() == Some(crate::sqlstate::QUERY_CANCELED)
    }

    /// Whether the error is a socket that timed out.
    pub(crate) fn is_timeout(&self) -> bool {
        matches!(self, Self::Io(e) if e.kind() == std::io::ErrorKind::TimedOut)
    }

    /// Whether the error is a socket or protocol failure. A connection that hit one while talking
    /// to the server reports [`is_broken`](crate::Connection::is_broken), and a pool drops it.
    #[must_use]
    pub fn is_connection_error(&self) -> bool {
        match self {
            Self::Pipeline { source, .. } => source.is_connection_error(),
            other => matches!(other, Self::Io(_) | Self::Protocol(_)),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Pipeline { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// The crate-wide result alias.
pub type Result<T> = std::result::Result<T, Error>;
