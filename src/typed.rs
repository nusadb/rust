//! Typed queries: run a statement and get its rows back as Rust values.
//!
//! Any [`FromRow`] type works: a struct with `#[derive(FromRow)]` (feature `derive`), a tuple of
//! [`FromSql`] values (one per column, in order), or a type with a hand-written impl.
//!
//! ```no_run
//! # fn demo(conn: &mut nusadb::Connection) -> nusadb::Result<()> {
//! let pairs: Vec<(i64, String)> = conn.query_as("SELECT id, name FROM users WHERE id > $1", &[&10_i64])?;
//! let count: i64 = conn.query_scalar("SELECT count(*) FROM users", &[])?;
//! let first: Option<(i64, String)> = conn.query_opt_as("SELECT id, name FROM users LIMIT 1", &[])?;
//! # Ok(()) }
//! ```

use crate::connection::{Connection, QueryResult, Row};
use crate::error::{Error, Result};
use crate::orm::FromRow;
use crate::types::value::{FromSql, ToSql};

impl FromRow for Row {
    fn from_row(row: &Row) -> Result<Self> {
        Ok(row.clone())
    }
}

/// A tuple reads columns 0, 1, 2, … in order; the row must have at least as many columns.
macro_rules! tuple_from_row {
    ($($idx:tt $name:ident),+) => {
        impl<$($name: FromSql),+> FromRow for ($($name,)+) {
            fn from_row(row: &Row) -> Result<Self> {
                Ok(($(row.get::<$name>($idx)?,)+))
            }
        }
    };
}

tuple_from_row!(0 A);
tuple_from_row!(0 A, 1 B);
tuple_from_row!(0 A, 1 B, 2 C);
tuple_from_row!(0 A, 1 B, 2 C, 3 D);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K);
tuple_from_row!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K, 11 L);

/// Every row of `result` as `T`.
pub(crate) fn all<T: FromRow>(result: &QueryResult) -> Result<Vec<T>> {
    result.rows.iter().map(T::from_row).collect()
}

/// The first row of `result` as `T`, if there is one.
pub(crate) fn first<T: FromRow>(result: &QueryResult) -> Result<Option<T>> {
    result.rows.first().map(T::from_row).transpose()
}

/// The first column of the first row; [`Error::RowNotFound`] when there is no row, and a
/// conversion error when the row has no column.
pub(crate) fn scalar<T: FromSql>(result: &QueryResult) -> Result<T> {
    result.rows.first().ok_or(Error::RowNotFound)?.get(0)
}

impl Connection {
    /// Run `sql` with `$1..$n` parameters and read every row as `T`.
    ///
    /// # Errors
    /// As [`Connection::query_params`], or a conversion error from `T`.
    pub fn query_as<T: FromRow>(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<Vec<T>> {
        all(&self.query_params(sql, params)?)
    }

    /// Run `sql` and read its first row as `T`; [`Error::RowNotFound`] when there is none.
    ///
    /// # Errors
    /// As [`Connection::query_as`], or [`Error::RowNotFound`].
    pub fn query_one_as<T: FromRow>(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<T> {
        first(&self.query_params(sql, params)?)?.ok_or(Error::RowNotFound)
    }

    /// Run `sql` and read its first row as `T`, or `None` when there is none.
    ///
    /// # Errors
    /// As [`Connection::query_as`].
    pub fn query_opt_as<T: FromRow>(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<Option<T>> {
        first(&self.query_params(sql, params)?)
    }

    /// Run `sql` and read the first column of its first row (a count, an id, a flag). A NULL is
    /// read as `T` reads it, so use `Option<T>` for a column that can be NULL.
    ///
    /// # Errors
    /// As [`Connection::query_as`], or [`Error::RowNotFound`] when there is no row.
    pub fn query_scalar<T: FromSql>(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<T> {
        scalar(&self.query_params(sql, params)?)
    }
}

#[cfg(feature = "async")]
impl crate::aio::AsyncConnection {
    /// Async [`Connection::query_as`].
    ///
    /// # Errors
    /// As [`Connection::query_as`].
    pub async fn query_as<T: FromRow>(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<Vec<T>> {
        all(&self.query_params(sql, params).await?)
    }

    /// Async [`Connection::query_one_as`].
    ///
    /// # Errors
    /// As [`Connection::query_one_as`].
    pub async fn query_one_as<T: FromRow>(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<T> {
        first(&self.query_params(sql, params).await?)?.ok_or(Error::RowNotFound)
    }

    /// Async [`Connection::query_opt_as`].
    ///
    /// # Errors
    /// As [`Connection::query_opt_as`].
    pub async fn query_opt_as<T: FromRow>(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<Option<T>> {
        first(&self.query_params(sql, params).await?)
    }

    /// Async [`Connection::query_scalar`].
    ///
    /// # Errors
    /// As [`Connection::query_scalar`].
    pub async fn query_scalar<T: FromSql>(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<T> {
        scalar(&self.query_params(sql, params).await?)
    }
}
