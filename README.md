# nusadb: native Rust driver and ORM for NusaDB

`nusadb` is a fast, stable, dependency-light Rust client for NusaDB. It speaks the
[Nusa Wire Protocol](https://github.com/nusadb/nusadb/blob/master/docs/wire-protocol.md) (`PROTOCOL_VERSION 1.1`) directly over TCP. It
does **not** link the engine or use C bindings, and needs an async runtime only for the `async`
feature.

Framing is buffered, values decode straight to Rust types, and sockets run with `nodelay`. The
library path does not panic: decoding is bounds-checked and SCRAM verification is constant-time.
Because a driver carries SQL text, it supports every query the server accepts, from DDL and DML to
joins, CTEs, window functions, subqueries, set operations, transactions and stored procedures, and
it decodes all 16 wire value types.

> Standalone crate: it has its own `[workspace]`, so it builds and publishes independently of the
> NusaDB engine workspace.

## Install

```toml
[dependencies]
nusadb = "0.1"                                            # sync, plaintext (default)
# nusadb = { version = "0.1", features = ["tls"] }        # + sync TLS
# nusadb = { version = "0.1", features = ["async"] }      # + Tokio async API
# nusadb = { version = "0.1", features = ["async-tls"] }  # + async over TLS
```

### Features

| feature | adds |
| --- | --- |
| *(default)* | sync, plaintext driver + pool + ORM |
| `tls` | sync TLS 1.3 (rustls / `ring`) |
| `async` | async API on Tokio (`AsyncConnection`, `AsyncPool`) |
| `async-tls` | async + TLS (`async` + `tls` + tokio-rustls) |
| `chrono` | `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ` as `chrono` types |
| `uuid` | `UUID` as `uuid::Uuid` |
| `json` | `JSON` as `serde_json::Value`, or any serde type through `nusadb::Json<T>` |
| `decimal` | `NUMERIC` as `rust_decimal::Decimal` |
| `tracing` | a `DEBUG` event per statement and connect through `tracing` |

## Quick start

```rust
use nusadb::Connection;

let mut conn = Connection::connect("nusadb://nusadb-root@127.0.0.1:5678/nusadb")?;

conn.execute("CREATE TABLE users (id INT NOT NULL, name TEXT, PRIMARY KEY (id))")?;
conn.query_params("INSERT INTO users VALUES ($1, $2)", &[&1_i64, &"alice"])?;

let result = conn.query("SELECT id, name FROM users ORDER BY id")?;
for row in &result.rows {
    let id: i64 = row.get(0)?;
    let name: String = row.get_by_name("name")?;
    println!("{id}: {name}");
}
# Ok::<(), nusadb::Error>(())
```

## Connection settings

A URL carries everything; `Config` holds the same settings as fields.

```text
nusadb://user:password@host:5678/database?statement_timeout=30s&keepalive=60s
nusadb://app@[::1]:5678/shop                       IPv6 hosts go in brackets
nusadbs://app@db.example.com/shop                  TLS, verified against the public roots
```

| URL key | `Config` field | meaning |
| --- | --- | --- |
| `connect_timeout` | `connect_timeout` | give up connecting after this long (each address of the host is tried) |
| `statement_timeout` | `statement_timeout` | the server cancels a statement that runs longer (SQLSTATE `57014`) |
| `keepalive` | `keepalive` | TCP keepalive probes after this much idle time, so a dead peer is noticed |
| `tls` | `tls` | `disable`, `require` (public roots) or `insecure` (no verification; tests only) |
| `tls_ca` | `tls.ca_cert_pem` | PEM file of CA certificates to trust instead of the public roots |
| `tls_cert`, `tls_key` | `tls.client_cert_pem`, `tls.client_key_pem` | client certificate and key, for a server that requires one |

Durations are seconds (`30`) or carry a unit (`500ms`, `30s`, `5min`, `1h`). Percent-encode reserved
characters in the user, password and database. An unknown key is an error, not ignored. The
statement timeout is set again whenever a pool resets a returned connection.

Building a `Config` in code, start from `Config::default()` (or a parsed URL) and set the fields
you need, so new settings in later releases keep their defaults:

```rust
let config = Config {
    host: "db.internal".to_owned(),
    statement_timeout: Some(Duration::from_secs(30)),
    ..Config::default()
};
```

## Parameters & types

Parameters are positional (`$1`, `$2`, …) and bind any `ToSql` type; `Option<T>` is `NULL`:

```rust
conn.query_params(
    "INSERT INTO t (id, name, active) VALUES ($1, $2, $3)",
    &[&1_i64, &Option::<&str>::None, &true],
)?;
```

Results decode to native Rust via the protocol-1.1 typed column metadata:

| NusaDB type | `Value` variant | read via `row.get::<T>()` |
| --- | --- | --- |
| `BOOL` | `Value::Bool` | `bool` |
| `INT` | `Value::Int` | `i64`, `i32`, `i16`, `i8`, `u64`, `u32`, `u16`, `u8` (range-checked) |
| `FLOAT` | `Value::Float` | `f64`, `f32` (range-checked) |
| `NUMERIC` | `Value::Numeric` | `String`, `f64`; `rust_decimal::Decimal` with `decimal` |
| `TEXT` | `Value::Text` | `String` |
| `BYTES` | `Value::Bytes` | `Vec<u8>` |
| `DATE` | `Value::Typed { tag, text }` | `String`; `chrono::NaiveDate` with `chrono` |
| `TIME` | `Value::Typed { tag, text }` | `String`; `chrono::NaiveTime` with `chrono` |
| `TIMESTAMP` | `Value::Typed { tag, text }` | `String`; `chrono::NaiveDateTime` with `chrono` |
| `TIMESTAMPTZ` | `Value::Typed { tag, text }` | `String`; `chrono::DateTime<Utc>` / `DateTime<FixedOffset>` with `chrono` |
| `UUID` | `Value::Typed { tag, text }` | `String`; `uuid::Uuid` with `uuid` |
| `JSON` | `Value::Typed { tag, text }` | `String`; `serde_json::Value` / `nusadb::Json<T>` with `json` |
| `ARRAY` | `Value::Typed { tag, text }` | `String`, `Vec<T>`, `Vec<Option<T>>` for `i64`, `i32`, `i16`, `f64`, `f32`, `bool`, `String` |
| `INTERVAL`/`VECTOR` | `Value::Typed { tag, text }` | `String` |

Parameters declare their type, so the server binds each as exactly that type: a `&str` binds as
`TEXT` even when it looks like a number. The same Rust types work as parameters. Times carry
microsecond precision; a `TIMESTAMPTZ` is sent as UTC and keeps its exact instant.

`result.column_types` exposes each column's `TypeTag` (like JDBC `getColumnTypeName`).

`BYTEA` round-trips as raw bytes: a `Vec<u8>` / `&[u8]` parameter binds as the `\x<hex>` text form
(coerced into the `BYTEA` column), and a `BYTES` column decodes back to `Value::Bytes` / `Vec<u8>`.

## Prepared statements

```rust
let stmt = conn.prepare("SELECT name FROM users WHERE id = $1")?;
let a = conn.query_prepared(&stmt, &[&1_i64])?;
let b = conn.query_prepared(&stmt, &[&2_i64])?;
conn.close_prepared(&stmt)?;   // free it on the server
```

`prepare_cached(sql)` returns the statement this connection already prepared for the same SQL,
preparing it on first use. A connection keeps up to `STATEMENT_CACHE_SIZE` (256) of them and closes
the oldest past that; a closed statement still works and is prepared again when next used.

## Streaming large results

`query` reads the whole result before returning. `query_stream` reads it a batch at a time (1024
rows per round trip, or your own size with `query_stream_with`), so the driver never holds more than
one batch:

```rust
let mut total = 0_i64;
for row in conn.query_stream("SELECT amount FROM payments WHERE day = $1", &[&day])? {
    total += row?.get::<i64>(0)?;
}
```

Dropping the stream early is fine: the connection ends the exchange and is ready for its next
statement. `AsyncConnection::query_stream` returns a stream read with `while let Some(row) =
stream.next().await`.

## Transactions

```rust
conn.transaction(|tx| {
    tx.execute("UPDATE accounts SET balance = balance - 10 WHERE id = 1")?;
    tx.execute("UPDATE accounts SET balance = balance + 10 WHERE id = 2")?;
    Ok(())
})?; // COMMIT on Ok, ROLLBACK on Err
```

Or hold the transaction as a value. It rolls back when dropped without `commit()`, so an early
return or a `?` never leaves it open:

```rust
use nusadb::IsolationLevel;

let mut tx = conn.build_transaction().isolation(IsolationLevel::Serializable).begin()?;
tx.execute("UPDATE accounts SET balance = balance - 10 WHERE id = 1")?;
tx.commit()?;
```

`start_transaction()` is the same with the default isolation level. Starting one while another is
open is an error.

When a statement inside a transaction fails, the server rolls the whole transaction back at
`COMMIT`. `commit()` then returns `Error::TransactionRolledBack`, so lost work is never reported as
saved. `transaction_status()` says where the connection stands (`Idle`, `InTransaction`, or `Failed`
after an error), as of the last statement it ran.

Inside an open transaction, `savepoint(name)` marks a point you can later undo to with
`rollback_to_savepoint(name)` (the transaction stays open) or forget with
`release_savepoint(name)`. The async `AsyncConnection` has the same three methods.

## Errors

A server error carries its SQLSTATE code. `nusadb::sqlstate` names the codes the server reports, and
`Error` has helpers for the common decisions:

```rust
use nusadb::sqlstate;

match conn.execute("INSERT INTO users VALUES (1, 'alice')") {
    Err(e) if e.code() == Some(sqlstate::UNIQUE_VIOLATION) => { /* already there */ }
    Err(e) if e.is_retryable() => { /* serialization failure or deadlock: run it again */ }
    other => { other?; }
}
```

`is_constraint_violation()` covers every integrity constraint, `is_cancelled()` a statement stopped
by a cancel request, and `is_connection_error()` a connection that can no longer be used.

## Notifications (LISTEN/NOTIFY)

`listen(channel)` subscribes the connection; a `notify(channel, payload)` from any connection on the
same database is then delivered asynchronously. `poll_notification(timeout)` waits for the next one
(a buffered one returns immediately; `None` blocks), or `notifications()` drains those buffered while
reading other responses. `AsyncConnection` has the same methods.

```rust
conn.listen("orders")?;
// ... elsewhere: other.notify("orders", Some("42"))?;
if let Some(note) = conn.poll_notification(Some(Duration::from_secs(5)))? {
    println!("{} {}", note.channel, note.payload);
}
conn.unlisten("orders")?;
```

## Connection pool

```rust
use nusadb::{Pool, Config};

let pool = Pool::new(Config::from_url("nusadb://nusadb-root@127.0.0.1:5678/nusadb")?, 16)?;
let mut conn = pool.get()?;            // blocks if the pool is saturated
let n = conn.query("SELECT count(*) FROM users")?.rows.len();
// `conn` returns to the pool on drop.
```

A connection comes back clean: one left inside a transaction is rolled back, its session settings
and `LISTEN` subscriptions are reset, and a broken one is dropped. `PoolOptions` sets the rest:

```rust
use std::time::Duration;
use nusadb::PoolOptions;

let pool = Pool::with_options(
    config,
    PoolOptions::new(16)
        .acquire_timeout(Some(Duration::from_secs(5)))   // default 30 s; then Error::Pool
        .idle_timeout(Some(Duration::from_secs(600)))
        .max_lifetime(Some(Duration::from_secs(3600)))
        .test_on_checkout(true),                         // one round trip per checkout
);
```

`PooledConnection::discard()` drops a connection instead of returning it. `AsyncPool` takes the same
options.

## ORM / query builder

A thin, native builder (double-quoted identifiers, `$n` params, constant `LIMIT`/`OFFSET`,
`RETURNING *`). Covers the full SELECT surface: `DISTINCT`, joins, comparison/`IN`/`LIKE`/
`BETWEEN`/`NULL` predicates, `GROUP BY` + `HAVING`, set operations (`UNION`/`INTERSECT`/`EXCEPT`),
and aggregate terminals. Drop to raw SQL any time.

```rust
use nusadb::orm::{Select, Insert, Update, Delete, FromRow};
use nusadb::{Row, Result};

Insert::into("users").set("id", 3_i64).set("name", "carol").run(&mut conn)?;

let rows = Select::from("users")
    .columns(&["id", "name"])
    .filter("id", 3_i64)
    .order_by("id", false)
    .limit(10)
    .offset(20)         // pagination: a constant OFFSET, inlined for the server
    .fetch(&mut conn)?;

// DISTINCT, joins (inner/left/right/full/cross), and aggregate terminals.
let cities = Select::from("users").distinct().columns(&["city"]).fetch(&mut conn)?;
let joined = Select::from("orders")
    .columns(&["id"])
    .inner_join("users", "\"orders\".\"user_id\" = \"users\".\"id\"")
    .fetch(&mut conn)?;
let n = Select::from("users").count(&mut conn)?;          // also: sum / avg / min / max
let avg_id = Select::from("users").avg("id", &mut conn)?;

// Predicates, GROUP BY + HAVING, and set operations.
let adults = Select::from("users")
    .gte("age", 18_i64)
    .where_in("city", &["NY", "LA"])
    .is_not_null("email")
    .fetch(&mut conn)?;
let by_city = Select::from("users")
    .select_raw(&["city", "count(*) AS n"])
    .group_by(&["city"])
    .having("count(*) > $1", &[1_i64.into()])
    .fetch(&mut conn)?;
let combined = Select::from("a").columns(&["id"])
    .union(Select::from("b").columns(&["id"]))
    .order_by("id", false)
    .fetch(&mut conn)?;

// Update and Delete take the same predicates as Select.
Update::table("users").set("name", "carol2").filter("id", 3_i64).run(&mut conn)?;
Delete::from("users").lt("last_seen", cutoff).is_null("email").run(&mut conn)?;

// Insert or update on a key conflict; an Insert with no set() inserts the column defaults.
Insert::into("users")
    .set("id", 3_i64)
    .set("name", "carol")
    .on_conflict_update(&["id"], &["name"])
    .run(&mut conn)?;
Insert::into("visits").on_conflict_do_nothing(&[]).run(&mut conn)?;

// Map rows into your own structs:
struct User { id: i64, name: String }
impl FromRow for User {
    fn from_row(row: &Row) -> Result<Self> {
        Ok(Self { id: row.get(0)?, name: row.get(1)? })
    }
}
let users: Vec<User> = Select::from("users").fetch_as(&mut conn)?;
```

Names may be qualified: `Select::from("app.users").columns(&["users.id"])` quotes each part on its
own; write a part in double quotes to keep a dot inside it (`"\"odd.name\""`). An `Update` with no
`set` is refused rather than sent.

The aggregate terminals ignore `ORDER BY`, `LIMIT` and `OFFSET`. On a query with `DISTINCT`,
`GROUP BY`, `HAVING` or set operations they run over its result rows, so `count` counts the distinct
rows or the groups. Parameters convert from `bool`, every integer type, `f32`/`f64`, strings, bytes,
`Option<T>`, and with their features the `chrono`, `uuid`, `rust_decimal` and `serde_json` types.

With the `async` feature every terminal has an `_async` twin taking an `AsyncConnection`:
`fetch_async`, `fetch_as_async`, `fetch_one_async`, `count_async` (and the other aggregates), and
`run_async` on `Insert`, `Update` and `Delete`.

## TLS (feature `tls`)

The Nusa Wire Protocol uses **implicit** TLS 1.3 (rustls, `ring` provider): the client opens TLS
immediately, then handshakes inside the encrypted stream. Use the `nusadbs://` scheme, or set
`Config::tls`:

```rust
use nusadb::{Config, Connection, TlsConfig};

// Public roots (Mozilla/webpki):
let mut conn = Connection::connect("nusadbs://app@db.example.com:5678/nusadb")?;

// Private CA:
let mut cfg = Config::from_url("nusadb://app@db.internal:5678/nusadb")?;
cfg.tls = Some(TlsConfig::with_ca_pem(std::fs::read("ca.pem")?));
let mut conn = Connection::connect_config(&cfg)?;

// Dev only: skip verification (never in production):
cfg.tls = Some(TlsConfig::danger_insecure());

// A server started with a client CA requires a client certificate:
cfg.tls = Some(
    TlsConfig::with_ca_pem(std::fs::read("ca.pem")?)
        .with_client_cert(std::fs::read("client.pem")?, std::fs::read("client-key.pem")?),
);
# Ok::<(), nusadb::Error>(())
```

## Async (feature `async`)

`AsyncConnection` / `AsyncPool` mirror the sync API on Tokio (add `async-tls` for TLS):

```rust
# async fn demo() -> nusadb::Result<()> {
use nusadb::{AsyncConnection, AsyncPool, Config};

let mut conn = AsyncConnection::connect("nusadb://nusadb-root@127.0.0.1:5678/nusadb").await?;
conn.execute("CREATE TABLE t (id INT NOT NULL, PRIMARY KEY (id))").await?;
conn.query_params("INSERT INTO t VALUES ($1)", &[&1_i64]).await?;
let rows = conn.query("SELECT id FROM t").await?;

conn.begin().await?;
conn.execute("INSERT INTO t VALUES (2)").await?;
conn.commit().await?;

let pool = AsyncPool::new(Config::from_url("nusadb://nusadb-root@127.0.0.1:5678/nusadb")?, 16)?;
let mut c = pool.get().await?;            // awaits a free slot; returns to the pool on drop
let _ = c.query("SELECT 1").await?;
# Ok(()) }
```

An async call that is cancelled part way (dropped by a timeout or `select!`) leaves its
`AsyncConnection` broken, and a pool drops it rather than hand it out again.

### One connection for many tasks

`AsyncClient` is a cloneable handle to one connection. Calls from any number of tasks go out back
to back without waiting for earlier replies (pipelining), and each caller gets its own reply. A
caller that stops waiting does not disturb the others: its reply is read and dropped.

```rust
# async fn demo() -> nusadb::Result<()> {
use nusadb::AsyncClient;

let client = AsyncClient::connect("nusadb://nusadb-root@127.0.0.1:5678/nusadb").await?;
let (a, b) = tokio::join!(
    client.query_params("SELECT name FROM users WHERE id = $1", &[&1_i64]),
    client.query("SELECT count(*) FROM orders"),
);
# Ok(()) }
```

The session is shared too, so a transaction, `SET` or `LISTEN` affects every task on that client.
Run transactions on an `AsyncConnection` or a pooled one.

## Tracing (feature `tracing`)

Each statement and connect emits one `DEBUG` event with target `nusadb`: the operation, the SQL
text, the time it took, and on failure the error and its SQLSTATE. Parameter values are never
recorded. Note that the SQL text itself is, so keep values out of it (bind them as parameters).

## Authentication

- **Trust** (dev/local): no password, so pass `password: None`.
- **SCRAM-SHA-256** (RFC 7677): set `password`; the driver runs the full SASL exchange and verifies
  the server's signature in constant time (mutual auth).

## Cancellation

```rust
let handle = conn.cancel_handle();   // (pid, secret) from BackendKeyData
// from another thread/connection, to abort an in-flight statement:
handle.cancel()?;
```

## Bulk load / export (`COPY`)

`copy_in` / `copy_out` stream the [`COPY` sub-protocol](https://github.com/nusadb/nusadb/blob/master/docs/wire-protocol.md), one round trip
for the whole dataset instead of a row per insert. You write the `COPY` statement (with any
`WITH (...)` options) and move bytes in the server's text format: tab-delimited fields, `\N` for
SQL `NULL`, newline per row.

```rust
use std::io::Cursor;

// Bulk load: stream any Read of text-format rows.
let mut rows = Cursor::new("1\talice\n2\t\\N\n3\tcarol\n");
let loaded = conn.copy_in("COPY users (id, name) FROM STDIN", &mut rows)?;
assert_eq!(loaded, 3);

// Bulk export: collect the rows into any Write.
let mut out = Vec::new();
let exported = conn.copy_out("COPY users TO STDOUT", &mut out)?;
# Ok::<(), nusadb::Error>(())
```

If the source fails mid-load the driver sends `CopyFail`, and a `COPY` the server refuses (bad SQL,
an RLS-protected table) returns an error. Either way the connection is left ready for the next
statement. `AsyncConnection` exposes the same `copy_in` / `copy_out` over Tokio (an `AsyncRead`
source, an `AsyncWrite` sink) with the `async` feature.

## Status & roadmap

Supported today: trust + SCRAM auth, **TLS 1.3** (feature `tls`), simple & extended
(parameterized/prepared) queries, a per-connection statement cache, streamed results, all value
types, transactions (closure or guard, isolation levels, savepoints), SQLSTATE error helpers,
connection pooling with timeouts and cleanup on return, a shared pipelined async client,
statement timeouts, TCP keepalive, client certificates, `tracing` events, cancellation, **`COPY` FROM/TO** (bulk load/export, sync **and** async), the ORM
builders, and a full **async** API on Tokio (features `async` / `async-tls`).

Not yet: binary result formats (text is used throughout, and is lossless for every type). An additive
follow-up; it does not change the surface above.

## Testing

The integration tests boot a real `nusadb-server`. Point them at one with `NUSADB_SERVER_BIN`; without
it they skip cleanly.

```bash
NUSADB_SERVER_BIN=/path/to/nusadb-server cargo test --all-features
```

## License

Apache-2.0.
