//! # nusadb: native Rust driver and ORM for NusaDB
//!
//! `nusadb` speaks the [Nusa Wire Protocol](https://github.com/nusadb/nusadb/blob/master/docs/wire-protocol.md) (`PROTOCOL_VERSION 1.3`, and older servers)
//! directly over TCP, with no engine linkage and no C bindings (an async runtime only with the
//! `async` feature). It is built for three
//! things: **fast** (buffered framing, native value decoding, pooled connections), **stable**
//! (no panics in the library path, bounds-checked decoding, constant-time SCRAM verification), and
//! **complete**: because a driver is a SQL-text transport, it supports *every* query the server
//! accepts: any DDL/DML/SELECT, joins, CTEs, window functions, subqueries, set-ops, transactions,
//! stored procedures, and all 27 value types are decoded to native Rust, from text or binary
//! results.
//!
//! ## Quick start
//!
//! ```no_run
//! use nusadb::{Connection, Value};
//!
//! let mut conn = Connection::connect("nusadb://nusadb-root@127.0.0.1:5678/nusadb")?;
//! conn.execute("CREATE TABLE t (id INT NOT NULL, name TEXT, PRIMARY KEY (id))")?;
//! conn.query_params("INSERT INTO t VALUES ($1, $2)", &[&1_i64, &"alice"])?;
//!
//! let result = conn.query("SELECT id, name FROM t ORDER BY id")?;
//! for row in &result.rows {
//!     let id: i64 = row.get(0)?;
//!     let name: String = row.get(1)?;
//!     println!("{id} {name}");
//! }
//! # Ok::<(), nusadb::Error>(())
//! ```
//!
//! ## Transactions, pooling, ORM
//!
//! ```no_run
//! use nusadb::{Pool, Config};
//! use nusadb::orm::{Select, Insert};
//!
//! let pool = Pool::new(Config::from_url("nusadb://nusadb-root@127.0.0.1:5678/nusadb")?, 8)?;
//! let mut conn = pool.get()?;
//!
//! conn.transaction(|tx| {
//!     Insert::into("t").set("id", 2_i64).set("name", "bob").run(tx)?;
//!     Ok(())
//! })?;
//!
//! let rows = Select::from("t").filter("id", 2_i64).limit(1).fetch(&mut conn)?;
//! # Ok::<(), nusadb::Error>(())
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(clippy::all)]

mod error;

// The wire protocol: framing, binary values and SCRAM.
mod wire;

// Sockets and TLS.
mod transport;

// The blocking connection and what runs on it: cursors, COPY, pipelines, pools, transactions.
mod connection;

// Values: the Value type, conversions, and the network, range, text and composite types.
mod types;

// query_as / query_one_as / query_opt_as / query_scalar, and FromRow for tuples.
mod typed;

pub mod sql;

pub mod migrate;

#[cfg(feature = "bensin")]
pub mod bensin;

/// SQLSTATE codes the server reports.
pub mod sqlstate;

/// Query-builder ORM (`Select`/`Insert`/`Update`/`Delete`, [`orm::FromRow`]).
pub mod orm;

/// Async API on the Tokio runtime (feature `async`): [`aio::AsyncConnection`] and [`aio::AsyncPool`].
#[cfg(feature = "async")]
pub mod aio;

#[cfg(feature = "async")]
pub use aio::client::AsyncClient;
#[cfg(feature = "async")]
pub use aio::{AsyncConnection, AsyncPool, AsyncPooled, AsyncRowStream};
#[cfg(feature = "async")]
pub use connection::cursor::AsyncCursor;

pub use connection::cursor::{Cursor, CursorOptions, ScrollMode};
pub use connection::notice::{Notice, NoticeHandler};
pub use connection::pipeline::Pipeline;
pub use connection::pool::{Pool, PoolOptions, PooledConnection};
pub use connection::transaction::{IsolationLevel, Transaction, TransactionBuilder};
pub use connection::twophase::{PreparedTransaction, MAX_GID_LEN};
pub use connection::{
    CancelHandle, Config, Connection, Notification, Prepared, QueryResult, Row, RowStream,
    DEFAULT_PREPARE_THRESHOLD, STATEMENT_CACHE_SIZE,
};
pub use error::{Error, Result};
pub use orm::{Delete, FromRow, Insert, Select, Update};
pub use transport::tls::TlsConfig;
pub use types::composite::{split_record, CompositeField, CompositeType, FromRecord, Record};
pub use types::network::{Cidr, IpNet, MacAddr};
pub use types::range::{Range, RangeBound};
pub use types::text::{BitString, Geometry, TsQuery, TsVector, Xml};
pub use types::value::{FromSql, ToSql, Value};
pub use wire::protocol::{TransactionStatus, TypeTag};

#[cfg(feature = "json")]
pub use types::external::Json;

/// `#[derive(FromRow)]` (feature `derive`): read a row into a struct by column name. See
/// [`nusadb_macros::FromRow`] for the attributes.
#[cfg(feature = "derive")]
pub use nusadb_macros::FromRow;

/// `nusadb::migrations!("dir")` (feature `derive`): the `<version>_<name>.sql` files of `dir`
/// (relative to the crate's `Cargo.toml`), built into the program as a [`migrate::Migrator`].
#[cfg(feature = "derive")]
pub use nusadb_macros::migrations;

/// Open a connection from a `nusadb://[user[:password]@]host[:port]/database` URL.
///
/// # Errors
/// Returns [`Error::Config`] on a malformed URL, [`Error::Io`] on a connect failure, and
/// [`Error::Auth`] / [`Error::Server`] if the handshake is rejected.
pub fn connect(url: &str) -> Result<Connection> {
    Connection::connect(url)
}
