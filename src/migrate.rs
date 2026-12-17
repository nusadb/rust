//! Schema migrations: numbered SQL scripts, each applied once, in order, and recorded in a table.
//!
//! A migration is a file named `<version>_<name>.sql` (`0001_create_users.sql`); the version is
//! a positive integer. [`Migrator::run`] applies the ones not yet recorded, each in its own
//! transaction together with its record, so a failed script leaves nothing behind. It refuses to
//! run when an applied script has since been edited, or when the database holds a version the
//! migrator does not know.
//!
//! ```no_run
//! # fn demo(conn: &mut nusadb::Connection) -> nusadb::Result<()> {
//! use nusadb::migrate::Migrator;
//!
//! // Read the scripts at run time ...
//! let applied = Migrator::from_dir("migrations")?.run(conn)?;
//! // ... or build them into the binary (feature `derive`):
//! // let applied = nusadb::migrations!("migrations").run(conn)?;
//! println!("applied {applied:?}");
//! # Ok(()) }
//! ```

use std::path::Path;

use sha2::{Digest, Sha256};

use crate::connection::Connection;
use crate::error::{Error, Result};
use crate::orm::quote_name;

/// The table that records applied migrations, unless [`Migrator::table`] names another.
pub const DEFAULT_TABLE: &str = "_nusadb_migrations";

/// One migration script.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Migration {
    /// Its version; migrations run in increasing order.
    pub version: i64,
    /// Its name (the file name after the version, without `.sql`).
    pub name: String,
    /// The SQL; it may hold several statements.
    pub sql: String,
}

impl Migration {
    /// A migration from its parts.
    pub fn new(version: i64, name: impl Into<String>, sql: impl Into<String>) -> Self {
        Self {
            version,
            name: name.into(),
            sql: sql.into(),
        }
    }

    /// The SHA-256 of the SQL, in hex: what is recorded to notice a script edited after it ran.
    #[must_use]
    pub fn checksum(&self) -> String {
        Sha256::digest(self.sql.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }
}

/// A migration the database has recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedMigration {
    /// Its version.
    pub version: i64,
    /// Its name.
    pub name: String,
    /// The checksum recorded when it ran.
    pub checksum: String,
}

/// Parse `<version>_<name>.sql` into its version and name.
///
/// # Errors
/// [`Error::Config`] when the name does not have that shape.
pub fn parse_file_name(file: &str) -> Result<(i64, String)> {
    let bad = || {
        Error::Config(format!(
            "migration file {file:?} is not named <version>_<name>.sql"
        ))
    };
    let stem = file.strip_suffix(".sql").ok_or_else(bad)?;
    let (version, name) = stem.split_once('_').ok_or_else(bad)?;
    let version: i64 = version.parse().map_err(|_| bad())?;
    if version <= 0 || name.is_empty() {
        return Err(bad());
    }
    Ok((version, name.to_owned()))
}

/// Applies a set of migrations to a database.
#[derive(Debug, Clone)]
pub struct Migrator {
    migrations: Vec<Migration>,
    table: String,
}

impl Migrator {
    /// A migrator for these migrations, in any order.
    ///
    /// # Errors
    /// [`Error::Config`] when two share a version or a version is not positive.
    pub fn new(mut migrations: Vec<Migration>) -> Result<Self> {
        migrations.sort_by_key(|m| m.version);
        for pair in migrations.windows(2) {
            if pair[0].version == pair[1].version {
                return Err(Error::Config(format!(
                    "two migrations have version {}",
                    pair[0].version
                )));
            }
        }
        if let Some(m) = migrations.iter().find(|m| m.version <= 0) {
            return Err(Error::Config(format!(
                "migration version {} is not positive",
                m.version
            )));
        }
        Ok(Self {
            migrations,
            table: DEFAULT_TABLE.to_owned(),
        })
    }

    /// For `nusadb::migrations!`, which has checked the versions while compiling.
    #[doc(hidden)]
    #[must_use]
    pub fn from_checked(migrations: Vec<Migration>) -> Self {
        Self {
            migrations,
            table: DEFAULT_TABLE.to_owned(),
        }
    }

    /// The `*.sql` files of directory `dir`, read now. Other files are ignored.
    ///
    /// # Errors
    /// [`Error::Io`] when the directory or a file cannot be read, [`Error::Config`] on a badly
    /// named file or a repeated version.
    pub fn from_dir(dir: impl AsRef<Path>) -> Result<Self> {
        let mut migrations = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) != Some("sql") {
                continue;
            }
            let file = path
                .file_name()
                .and_then(|f| f.to_str())
                .ok_or_else(|| Error::Config(format!("{} is not UTF-8", path.display())))?;
            let (version, name) = parse_file_name(file)?;
            migrations.push(Migration::new(
                version,
                name,
                std::fs::read_to_string(&path)?,
            ));
        }
        Self::new(migrations)
    }

    /// Record applied migrations in table `name` instead of [`DEFAULT_TABLE`].
    #[must_use]
    pub fn table(mut self, name: &str) -> Self {
        name.clone_into(&mut self.table);
        self
    }

    /// The migrations, in version order.
    #[must_use]
    pub fn migrations(&self) -> &[Migration] {
        &self.migrations
    }

    fn create_sql(&self) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS {} (version BIGINT NOT NULL, name TEXT NOT NULL, \
             checksum TEXT NOT NULL, PRIMARY KEY (version))",
            quote_name(&self.table)
        )
    }

    fn select_sql(&self) -> String {
        format!(
            "SELECT version, name, checksum FROM {} ORDER BY version",
            quote_name(&self.table)
        )
    }

    fn insert_sql(&self) -> String {
        format!(
            "INSERT INTO {} (version, name, checksum) VALUES ($1, $2, $3)",
            quote_name(&self.table)
        )
    }

    fn read_applied(result: &crate::QueryResult) -> Result<Vec<AppliedMigration>> {
        result
            .rows
            .iter()
            .map(|r| {
                Ok(AppliedMigration {
                    version: r.get(0)?,
                    name: r.get(1)?,
                    checksum: r.get(2)?,
                })
            })
            .collect()
    }

    /// The migrations still to apply, after checking the recorded ones against this set.
    fn pending(&self, applied: &[AppliedMigration]) -> Result<Vec<&Migration>> {
        for a in applied {
            match self.migrations.iter().find(|m| m.version == a.version) {
                None => {
                    return Err(Error::Usage(format!(
                        "the database has migration {} ({}), which this migrator does not know",
                        a.version, a.name
                    )))
                }
                Some(m) if m.checksum() != a.checksum => {
                    return Err(Error::Usage(format!(
                        "migration {} ({}) was edited after it was applied",
                        a.version, a.name
                    )))
                }
                Some(_) => {}
            }
        }
        Ok(self
            .migrations
            .iter()
            .filter(|m| !applied.iter().any(|a| a.version == m.version))
            .collect())
    }

    /// The migrations the database has recorded (creating the record table if needed).
    ///
    /// # Errors
    /// A server error.
    pub fn applied(&self, conn: &mut Connection) -> Result<Vec<AppliedMigration>> {
        conn.execute(&self.create_sql())?;
        Self::read_applied(&conn.query(&self.select_sql())?)
    }

    /// Apply every migration not yet recorded, in order; returns the versions applied now.
    /// Each runs in its own transaction with its record. On an error the migrations before it
    /// stay applied and the failed one leaves nothing.
    ///
    /// # Errors
    /// A server error from a script, or [`Error::Usage`] when an applied script was edited or
    /// the database records a version this migrator does not have. Run it outside a transaction.
    pub fn run(&self, conn: &mut Connection) -> Result<Vec<i64>> {
        if conn.in_transaction() {
            return Err(Error::Usage(
                "run migrations outside a transaction: each one opens its own".to_owned(),
            ));
        }
        let applied = self.applied(conn)?;
        let mut done = Vec::new();
        for m in self.pending(&applied)? {
            let insert = self.insert_sql();
            let checksum = m.checksum();
            conn.transaction(|tx| {
                tx.query(&m.sql)?;
                tx.query_params(&insert, &[&m.version, &m.name.as_str(), &checksum.as_str()])?;
                Ok(())
            })?;
            done.push(m.version);
        }
        Ok(done)
    }

    /// Async [`Migrator::applied`].
    ///
    /// # Errors
    /// As [`Migrator::applied`].
    #[cfg(feature = "async")]
    pub async fn applied_async(
        &self,
        conn: &mut crate::AsyncConnection,
    ) -> Result<Vec<AppliedMigration>> {
        conn.execute(&self.create_sql()).await?;
        Self::read_applied(&conn.query(&self.select_sql()).await?)
    }

    /// Async [`Migrator::run`].
    ///
    /// # Errors
    /// As [`Migrator::run`].
    #[cfg(feature = "async")]
    pub async fn run_async(&self, conn: &mut crate::AsyncConnection) -> Result<Vec<i64>> {
        if conn.in_transaction() {
            return Err(Error::Usage(
                "run migrations outside a transaction: each one opens its own".to_owned(),
            ));
        }
        let applied = self.applied_async(conn).await?;
        let mut done = Vec::new();
        for m in self.pending(&applied)? {
            let insert = self.insert_sql();
            let checksum = m.checksum();
            conn.begin().await?;
            let step = async {
                conn.query(&m.sql).await?;
                conn.query_params(&insert, &[&m.version, &m.name.as_str(), &checksum.as_str()])
                    .await
            }
            .await;
            match step {
                Ok(_) => conn.commit().await?,
                Err(e) => {
                    let _ = conn.rollback().await;
                    return Err(e);
                }
            }
            done.push(m.version);
        }
        Ok(done)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names() {
        assert_eq!(
            parse_file_name("0001_create_users.sql").unwrap(),
            (1, "create_users".to_owned())
        );
        for bad in [
            "create.sql",
            "0_x.sql",
            "-1_x.sql",
            "1_.sql",
            "1_x.txt",
            "x_y.sql",
        ] {
            assert!(parse_file_name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn versions_are_sorted_and_unique() {
        let m =
            Migrator::new(vec![Migration::new(2, "b", ""), Migration::new(1, "a", "")]).unwrap();
        let versions: Vec<i64> = m.migrations().iter().map(|m| m.version).collect();
        assert_eq!(versions, [1, 2]);
        assert!(
            Migrator::new(vec![Migration::new(1, "a", ""), Migration::new(1, "b", "")]).is_err()
        );
    }

    #[test]
    fn edited_and_unknown_migrations_are_refused() {
        let m = Migrator::new(vec![Migration::new(1, "a", "SELECT 1")]).unwrap();
        let recorded = |version, checksum: &str| AppliedMigration {
            version,
            name: "a".to_owned(),
            checksum: checksum.to_owned(),
        };
        let good = m.migrations()[0].checksum();
        assert!(m.pending(&[recorded(1, &good)]).unwrap().is_empty());
        assert!(m.pending(&[recorded(1, "other")]).is_err());
        assert!(m.pending(&[recorded(2, &good)]).is_err());
        assert_eq!(m.pending(&[]).unwrap().len(), 1);
    }
}
