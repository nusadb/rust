//! Two-phase commit: a transaction prepared under a global id (`PREPARE TRANSACTION`), then
//! committed or rolled back later (`COMMIT PREPARED` / `ROLLBACK PREPARED`), possibly from another
//! connection. Plain SQL; these helpers quote the id and read the list of prepared transactions.

use crate::connection::{Connection, QueryResult};
use crate::error::{Error, Result};
use crate::sql::quote_string;

/// The longest transaction id the helpers send, in bytes.
pub const MAX_GID_LEN: usize = 200;

/// The id as a quoted literal, refusing one the server could not store: empty, longer than
/// [`MAX_GID_LEN`] bytes, or holding a NUL character.
pub(crate) fn gid_literal(gid: &str) -> Result<String> {
    if gid.is_empty() {
        return Err(Error::Usage("a transaction id cannot be empty".to_owned()));
    }
    if gid.len() > MAX_GID_LEN {
        return Err(Error::Usage(format!(
            "a transaction id is at most {MAX_GID_LEN} bytes, not {}",
            gid.len()
        )));
    }
    if gid.contains('\0') {
        return Err(Error::Usage(
            "a transaction id cannot hold a NUL character".to_owned(),
        ));
    }
    Ok(quote_string(gid))
}

pub(crate) fn prepare_sql(gid: &str) -> Result<String> {
    Ok(format!("PREPARE TRANSACTION {}", gid_literal(gid)?))
}

pub(crate) fn commit_sql(gid: &str) -> Result<String> {
    Ok(format!("COMMIT PREPARED {}", gid_literal(gid)?))
}

pub(crate) fn rollback_sql(gid: &str) -> Result<String> {
    Ok(format!("ROLLBACK PREPARED {}", gid_literal(gid)?))
}

/// The query that lists the prepared transactions.
pub(crate) const LIST_SQL: &str =
    "SELECT gid, prepared, owner, database FROM nusadb_prepared_xacts ORDER BY gid";

/// A transaction prepared for two-phase commit and not yet committed or rolled back, from
/// [`Connection::prepared_transactions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedTransaction {
    /// The id it was prepared under.
    pub gid: String,
    /// When it was prepared, as the server's timestamp text.
    pub prepared: String,
    /// The role that prepared it.
    pub owner: String,
    /// The database it belongs to.
    pub database: String,
}

pub(crate) fn read_list(result: &QueryResult) -> Result<Vec<PreparedTransaction>> {
    result
        .rows
        .iter()
        .map(|row| {
            Ok(PreparedTransaction {
                gid: row.get_by_name("gid")?,
                prepared: row.get_by_name("prepared")?,
                owner: row.get_by_name("owner")?,
                database: row.get_by_name("database")?,
            })
        })
        .collect()
}

/// The outcome of `PREPARE TRANSACTION`: like `COMMIT`, a transaction that had failed is rolled
/// back instead.
pub(crate) fn prepared(tag: &str) -> Result<()> {
    if tag == "ROLLBACK" {
        return Err(Error::TransactionRolledBack(
            "a statement in the transaction failed, so PREPARE TRANSACTION rolled it back"
                .to_owned(),
        ));
    }
    Ok(())
}

impl Connection {
    /// Prepare the open transaction for two-phase commit under `gid` (`PREPARE TRANSACTION`). The
    /// transaction ends on this connection; its work is kept on the server until
    /// [`Self::commit_prepared`] or [`Self::rollback_prepared`], from any connection.
    ///
    /// # Errors
    /// [`Error::Usage`] for an id that cannot be sent, [`Error::TransactionRolledBack`] when the
    /// transaction had failed, or a server error (no transaction open, an id already in use).
    pub fn prepare_transaction(&mut self, gid: &str) -> Result<()> {
        let sql = prepare_sql(gid)?;
        prepared(&self.query(&sql)?.tag)
    }

    /// Commit the transaction prepared under `gid` (`COMMIT PREPARED`). Run it outside a
    /// transaction block.
    ///
    /// # Errors
    /// [`Error::Usage`] for an id that cannot be sent, or a server error (no such transaction,
    /// or a transaction block is open).
    pub fn commit_prepared(&mut self, gid: &str) -> Result<()> {
        let sql = commit_sql(gid)?;
        self.query(&sql).map(|_| ())
    }

    /// Roll back the transaction prepared under `gid` (`ROLLBACK PREPARED`). Run it outside a
    /// transaction block.
    ///
    /// # Errors
    /// As [`Self::commit_prepared`].
    pub fn rollback_prepared(&mut self, gid: &str) -> Result<()> {
        let sql = rollback_sql(gid)?;
        self.query(&sql).map(|_| ())
    }

    /// The transactions prepared for two-phase commit and still waiting, by id.
    ///
    /// # Errors
    /// A server or I/O error.
    pub fn prepared_transactions(&mut self) -> Result<Vec<PreparedTransaction>> {
        read_list(&self.query(LIST_SQL)?)
    }
}

impl crate::Transaction<'_> {
    /// Prepare this transaction for two-phase commit under `gid` instead of committing it (see
    /// [`Connection::prepare_transaction`]).
    ///
    /// # Errors
    /// As [`Connection::prepare_transaction`]. A failed prepare leaves the transaction to be
    /// rolled back when the guard is dropped.
    pub fn prepare(mut self, gid: &str) -> Result<()> {
        let result = self.prepare_transaction(gid);
        if result.is_ok() {
            self.finish();
        }
        result
    }
}

#[cfg(feature = "async")]
impl crate::AsyncConnection {
    /// [`Connection::prepare_transaction`] on an async connection.
    ///
    /// # Errors
    /// As [`Connection::prepare_transaction`].
    pub async fn prepare_transaction(&mut self, gid: &str) -> Result<()> {
        let sql = prepare_sql(gid)?;
        prepared(&self.query(&sql).await?.tag)
    }

    /// [`Connection::commit_prepared`] on an async connection.
    ///
    /// # Errors
    /// As [`Connection::commit_prepared`].
    pub async fn commit_prepared(&mut self, gid: &str) -> Result<()> {
        let sql = commit_sql(gid)?;
        self.query(&sql).await.map(|_| ())
    }

    /// [`Connection::rollback_prepared`] on an async connection.
    ///
    /// # Errors
    /// As [`Connection::commit_prepared`].
    pub async fn rollback_prepared(&mut self, gid: &str) -> Result<()> {
        let sql = rollback_sql(gid)?;
        self.query(&sql).await.map(|_| ())
    }

    /// [`Connection::prepared_transactions`] on an async connection.
    ///
    /// # Errors
    /// As [`Connection::prepared_transactions`].
    pub async fn prepared_transactions(&mut self) -> Result<Vec<PreparedTransaction>> {
        read_list(&self.query(LIST_SQL).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transaction_ids_are_quoted_and_checked() {
        assert_eq!(prepare_sql("tx-1").unwrap(), "PREPARE TRANSACTION 'tx-1'");
        assert_eq!(
            commit_sql("it's; DROP TABLE t; --").unwrap(),
            "COMMIT PREPARED 'it''s; DROP TABLE t; --'"
        );
        assert_eq!(
            rollback_sql("back\\slash").unwrap(),
            "ROLLBACK PREPARED 'back\\slash'"
        );
        assert!(prepare_sql("").is_err());
        assert!(prepare_sql("a\0b").is_err());
        assert!(prepare_sql(&"x".repeat(MAX_GID_LEN)).is_ok());
        assert!(prepare_sql(&"x".repeat(MAX_GID_LEN + 1)).is_err());
        assert!(prepared("PREPARE TRANSACTION").is_ok());
        assert!(matches!(
            prepared("ROLLBACK"),
            Err(Error::TransactionRolledBack(_))
        ));
    }
}
