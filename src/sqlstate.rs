//! SQLSTATE codes a NusaDB server reports, for matching [`Error::code`](crate::Error::code).
//!
//! Branch on the class (the first two characters) where you can: a code may be refined within its
//! class. [`Error::is_retryable`](crate::Error::is_retryable) and
//! [`Error::is_constraint_violation`](crate::Error::is_constraint_violation) do that for the
//! common cases.

/// The statement uses a feature the server does not support.
pub const FEATURE_NOT_SUPPORTED: &str = "0A000";
/// A subquery returned more rows than one.
pub const CARDINALITY_VIOLATION: &str = "21000";
/// A value is too long for its column type.
pub const STRING_DATA_RIGHT_TRUNCATION: &str = "22001";
/// A number is out of range for its type.
pub const NUMERIC_VALUE_OUT_OF_RANGE: &str = "22003";
/// A date or time is malformed.
pub const INVALID_DATETIME_FORMAT: &str = "22007";
/// A date or time is out of range.
pub const DATETIME_FIELD_OVERFLOW: &str = "22008";
/// Division by zero.
pub const DIVISION_BY_ZERO: &str = "22012";
/// A parameter or argument value is invalid.
pub const INVALID_PARAMETER_VALUE: &str = "22023";
/// A value's text is not valid for its type.
pub const INVALID_TEXT_REPRESENTATION: &str = "22P02";
/// A `NOT NULL` column was given `NULL`.
pub const NOT_NULL_VIOLATION: &str = "23502";
/// A row references a key that does not exist (foreign key).
pub const FOREIGN_KEY_VIOLATION: &str = "23503";
/// A unique or primary key would be duplicated.
pub const UNIQUE_VIOLATION: &str = "23505";
/// A `CHECK` constraint failed.
pub const CHECK_VIOLATION: &str = "23514";
/// A transaction is already in progress.
pub const ACTIVE_SQL_TRANSACTION: &str = "25001";
/// A write was attempted in a read-only transaction.
pub const READ_ONLY_SQL_TRANSACTION: &str = "25006";
/// No transaction is in progress.
pub const NO_ACTIVE_SQL_TRANSACTION: &str = "25P01";
/// The transaction failed earlier; only `ROLLBACK` is accepted until it ends.
pub const IN_FAILED_SQL_TRANSACTION: &str = "25P02";
/// The named prepared statement does not exist.
pub const INVALID_SQL_STATEMENT_NAME: &str = "26000";
/// The named cursor does not exist.
pub const INVALID_CURSOR_NAME: &str = "34000";
/// The named database does not exist.
pub const INVALID_CATALOG_NAME: &str = "3D000";
/// The named schema does not exist.
pub const INVALID_SCHEMA_NAME: &str = "3F000";
/// The transaction could not be serialized against a concurrent one; run it again.
pub const SERIALIZATION_FAILURE: &str = "40001";
/// The transaction was chosen to break a deadlock; run it again.
pub const DEADLOCK_DETECTED: &str = "40P01";
/// The role lacks a privilege the statement needs.
pub const INSUFFICIENT_PRIVILEGE: &str = "42501";
/// The statement is not valid SQL.
pub const SYNTAX_ERROR: &str = "42601";
/// A column does not exist.
pub const UNDEFINED_COLUMN: &str = "42703";
/// A function or operator does not exist for these argument types.
pub const UNDEFINED_FUNCTION: &str = "42883";
/// A table or view does not exist.
pub const UNDEFINED_TABLE: &str = "42P01";
/// An object of that name already exists.
pub const DUPLICATE_OBJECT: &str = "42710";
/// A table of that name already exists.
pub const DUPLICATE_TABLE: &str = "42P07";
/// The values do not match the column's type.
pub const DATATYPE_MISMATCH: &str = "42804";
/// The server has as many connections as it accepts.
pub const TOO_MANY_CONNECTIONS: &str = "53300";
/// A query went past a limit (rows, nesting, memory budget).
pub const PROGRAM_LIMIT_EXCEEDED: &str = "54000";
/// A lock could not be taken without waiting.
pub const LOCK_NOT_AVAILABLE: &str = "55P03";
/// The statement was cancelled (a cancel request or a statement timeout).
pub const QUERY_CANCELED: &str = "57014";
/// An internal fault in the server.
pub const INTERNAL_ERROR: &str = "XX000";
