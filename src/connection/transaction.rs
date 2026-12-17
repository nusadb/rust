//! A transaction as a guard: started by [`Connection::start_transaction`] or
//! [`Connection::build_transaction`], ended by [`Transaction::commit`] or
//! [`Transaction::rollback`], and rolled back if it is dropped without either.

use std::ops::{Deref, DerefMut};

use crate::connection::Connection;
use crate::error::{Error, Result};

/// How strongly a transaction is isolated from concurrent ones (`BEGIN ISOLATION LEVEL ...`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    /// `READ UNCOMMITTED`.
    ReadUncommitted,
    /// `READ COMMITTED`, the server's default.
    ReadCommitted,
    /// `REPEATABLE READ`.
    RepeatableRead,
    /// `SERIALIZABLE`. A conflicting transaction fails with a class `40` error; run it again.
    Serializable,
}

impl IsolationLevel {
    const fn sql(self) -> &'static str {
        match self {
            Self::ReadUncommitted => "READ UNCOMMITTED",
            Self::ReadCommitted => "READ COMMITTED",
            Self::RepeatableRead => "REPEATABLE READ",
            Self::Serializable => "SERIALIZABLE",
        }
    }
}

/// Builds a transaction's options before it starts. From [`Connection::build_transaction`].
#[must_use = "a transaction builder does nothing until `begin` is called"]
pub struct TransactionBuilder<'c> {
    conn: &'c mut Connection,
    isolation: Option<IsolationLevel>,
}

impl<'c> TransactionBuilder<'c> {
    pub(crate) fn new(conn: &'c mut Connection) -> Self {
        Self {
            conn,
            isolation: None,
        }
    }

    /// Run the transaction at `level` instead of the session's default.
    pub fn isolation(mut self, level: IsolationLevel) -> Self {
        self.isolation = Some(level);
        self
    }

    /// Start the transaction.
    ///
    /// # Errors
    /// Fails when the connection is already in a transaction, or on a server or I/O error.
    pub fn begin(self) -> Result<Transaction<'c>> {
        if self.conn.in_transaction() {
            return Err(Error::Server {
                code: "25001".to_owned(),
                message: "a transaction is already in progress on this connection".to_owned(),
            });
        }
        let sql = match self.isolation {
            Some(level) => format!("BEGIN ISOLATION LEVEL {}", level.sql()),
            None => "BEGIN".to_owned(),
        };
        self.conn.query(&sql)?;
        Ok(Transaction {
            conn: self.conn,
            finished: false,
        })
    }
}

/// An open transaction. Use the connection through it (it dereferences to [`Connection`]), then
/// [`commit`](Self::commit) or [`rollback`](Self::rollback). Dropping it without either rolls it
/// back.
#[must_use = "a transaction is rolled back when dropped; call `commit` to keep its work"]
pub struct Transaction<'c> {
    conn: &'c mut Connection,
    finished: bool,
}

impl Transaction<'_> {
    /// Commit the transaction.
    ///
    /// # Errors
    /// [`Error::TransactionRolledBack`] when a statement in it had failed, so the server rolled
    /// it back instead of committing (its work is gone); otherwise a server or I/O error.
    pub fn commit(mut self) -> Result<()> {
        self.finished = true;
        self.conn.commit()
    }

    /// Roll the transaction back.
    ///
    /// # Errors
    /// A server or I/O error.
    pub fn rollback(mut self) -> Result<()> {
        self.finished = true;
        self.conn.query("ROLLBACK").map(|_| ())
    }
}

impl Transaction<'_> {
    /// Mark the transaction ended, so dropping the guard does not roll it back.
    pub(crate) fn finish(&mut self) {
        self.finished = true;
    }
}

impl Deref for Transaction<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.conn
    }
}

impl DerefMut for Transaction<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        self.conn
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        // Best effort: a broken connection cannot roll back, and its pool discards it.
        if !self.finished && !self.conn.is_broken() && self.conn.in_transaction() {
            let _ = self.conn.query("ROLLBACK");
        }
    }
}

/// The outcome of a `COMMIT`: the server answers a failed transaction's `COMMIT` with a rollback.
pub(crate) fn committed(tag: &str) -> Result<()> {
    if tag == "ROLLBACK" {
        return Err(Error::TransactionRolledBack(
            "a statement in the transaction failed, so COMMIT rolled it back".to_owned(),
        ));
    }
    Ok(())
}
