# nusadb: native Rust driver and ORM for NusaDB

`nusadb` is a fast, stable, dependency-light Rust client for NusaDB. It speaks the
[Nusa Wire Protocol](https://github.com/nusadb/nusadb/blob/master/docs/wire-protocol.md) (`PROTOCOL_VERSION 1.3`, and older servers) directly over TCP. It
does **not** link the engine or use C bindings, and needs an async runtime only for the `async`
feature.

Framing is buffered, values decode straight to Rust types, and sockets run with `nodelay`. The
library path does not panic: decoding is bounds-checked and SCRAM verification is constant-time.
Because a driver carries SQL text, it supports every query the server accepts, from DDL and DML to
joins, CTEs, window functions, subqueries, set operations, transactions and stored procedures, and
it decodes all 27 wire value types, from text or binary results.

> Standalone crate: it has its own `[workspace]`, so it builds and publishes independently of the
> NusaDB engine workspace.

## Install

```toml
[dependencies]
nusadb = "0.1.5"                                            # sync, plaintext (default)
# nusadb = { version = "0.1.5", features = ["tls"] }        # + sync TLS
# nusadb = { version = "0.1.5", features = ["async"] }      # + Tokio async API
# nusadb = { version = "0.1.5", features = ["async-tls"] }  # + async over TLS
# nusadb = { version = "0.1.5", features = ["derive"] }     # + #[derive(FromRow)], migrations!
```

### Features

| feature | adds |
| --- | --- |
| *(default)* | sync, plaintext driver + pool + ORM |
| `tls` | sync TLS 1.3 (rustls / `ring`) |
| `async` | async API on Tokio (`AsyncConnection`, `AsyncPool`) |
| `async-tls` | async + TLS (`async` + `tls` + tokio-rustls) |
| `chrono` | `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ` as `chrono` types, and ranges of them |
| `uuid` | `UUID` as `uuid::Uuid` |
| `json` | `JSON` as `serde_json::Value`, or any serde type through `nusadb::Json<T>` |
| `decimal` | `NUMERIC` as `rust_decimal::Decimal`, and `NUMRANGE` as `Range<Decimal>` |
| `tracing` | a `DEBUG` event per statement and connect through `tracing` |
| `derive` | `#[derive(FromRow)]` and `nusadb::migrations!` (from the `nusadb-macros` crate) |
| `bensin` | the Bensin ORM, `nusadb::bensin` (includes `derive`) |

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
| `connect_timeout` | `connect_timeout` | give up connecting after this long: TCP connect (every address of the host, together), TLS, startup and authentication, until the server is ready for queries |
| `statement_timeout` | `statement_timeout` | the server cancels a statement that runs longer (SQLSTATE `57014`) |
| `keepalive` | `keepalive` | TCP keepalive probes after this much idle time, so a dead peer is noticed |
| `tls` | `tls` | `disable`, `require` (public roots) or `insecure` (no verification; tests only) |
| `tls_ca` | `tls.ca_cert_pem` | PEM file of CA certificates to trust instead of the public roots |
| `tls_cert`, `tls_key` | `tls.client_cert_pem`, `tls.client_key_pem` | client certificate and key, for a server that requires one |
| `binary_results` | `binary_results` | `true` asks for results in the binary format (default `false`) |
| `prepare_threshold` | `prepare_threshold` | runs of the same parameterized SQL before it is prepared (default `5`; `none` never) |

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
| `ARRAY` | `Value::Typed { tag, text }` | `String`, `Vec<Value>`, `Vec<T>` and `Vec<Option<T>>` for `i64`, `i32`, `i16`, `i8`, `f64`, `f32`, `bool`, `String`, and with features the `chrono` types, `Uuid` and `Decimal` |
| `INTERVAL`/`VECTOR` | `Value::Typed { tag, text }` | `String` |
| `INET` | `Value::Typed { tag, text }` | `std::net::IpAddr` (a single host), `nusadb::IpNet` (an address with its prefix) |
| `CIDR` | `Value::Typed { tag, text }` | `nusadb::Cidr`, `nusadb::IpNet` |
| `MACADDR`/`MACADDR8` | `Value::Typed { tag, text }` | `nusadb::MacAddr` |
| `BIT`/`VARBIT` | `Value::Typed { tag, text }` | `nusadb::BitString` |
| `RANGE` | `Value::Typed { tag, text }` | `nusadb::Range<T>` for `i32`, `i64`, and with features `Decimal`, `NaiveDate`, `NaiveDateTime`, `DateTime<Utc>` |
| `GEOMETRY`/`TSVECTOR`/`TSQUERY`/`XML` | `Value::Typed { tag, text }` | `String`, `nusadb::Geometry`, `TsVector`, `TsQuery`, `Xml` |

Parameters declare their type, so the server binds each as exactly that type: a `&str` binds as
`TEXT` even when it looks like a number. The same Rust types work as parameters. Times carry
microsecond precision; a `TIMESTAMPTZ` is sent as UTC and keeps its exact instant.

`result.column_types` exposes each column's `TypeTag`. The driver asks for protocol minor 3, so an
array column reports its element type, `TypeTag::ArrayOf(element)` (`INT[]` is `ArrayOf(0x02)`); a
1.1 server reports the plain `TypeTag::Array`, and `TypeTag::is_array()` covers both. Array elements
are decoded at their element type (`Value::array_elements`, `Vec<Value>`).

A `Range<T>` is empty or two bounds, each `Bound::Included`, `Bound::Excluded` or `Bound::Unbounded`,
and reads and writes the canonical text (`[1,10)`, `(,5]`, `empty`). The server stores an integer or
date range in its `[)` form, so `[1,10]` reads back as `[1,11)`. A `BitString` binds as `VARBIT`; the
server takes one into a `BIT(n)` column through a cast (`$1::bit(4)`).

```rust
use std::net::IpAddr;
use nusadb::{Cidr, IpNet, MacAddr, Range};

let host: IpAddr = "10.0.0.7".parse()?;
let net: Cidr = "10.0.0.0/8".parse()?;
conn.query_params(
    "INSERT INTO hosts (addr, net, mac, ports) VALUES ($1, $2, $3, $4)",
    &[&host, &net, &"08:00:2b:01:02:03".parse::<MacAddr>()?, &Range::closed_open(8000_i32, 9000)],
)?;
let row = &conn.query("SELECT addr, net, ports FROM hosts")?.rows[0];
let ports: Range<i32> = row.get(2)?;
assert!(ports.contains(&8080));
```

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
the least recently used past that; a closed statement still works and is prepared again when next
used.

`query_params` prepares on its own: once the same SQL has run `prepare_threshold` times (5 by
default) it is prepared and kept in the same cache, and later runs only bind it. If the server no
longer has the statement, it is prepared again and the call retried once, unless the error failed a
transaction. Set `prepare_threshold: None` (or `?prepare_threshold=none`) to turn this off, or call
`set_prepare_threshold` on a connection.

## Batches and pipelines

`execute_many` runs one statement once per row of parameters. The executions are pipelined (up to
256 go out before their replies are read), the statement is parsed again only when a row's parameter
types change, and the call returns the total of the affected rows. The first error stops the batch
and is returned. Outside a transaction the call is one transaction of its own: when it fails, none
of its rows is applied, on every server version. Its `BEGIN` and `COMMIT` go out with the first and
last batch of rows, so this costs no extra round trip. Inside a transaction the call is part of it.

When that transaction of its own loses a write conflict or a deadlock (SQLSTATE `40001` or `40P01`),
the call runs again from its first row, as the server does for a single statement outside a
transaction: up to 50 more attempts, each after a short random pause (below 0.4 ms before the first retry,
doubling, at most 5 ms). The rows are read once, so the driver keeps them to send again, up to
8 MiB of rendered parameters; a larger batch is not retried. Any other error, a broken connection
or a call inside your transaction is not retried either; there the conflict is yours to retry, with
the whole transaction. The count returned is that of the attempt that went through.

```rust
let rows: Vec<[&dyn nusadb::ToSql; 2]> = vec![[&1_i64, &"ann"], [&2_i64, &"bob"]];
let inserted = conn.execute_many("INSERT INTO users VALUES ($1, $2)", &rows)?;
```

A `Pipeline` queues different statements and runs them together, returning one result each:

```rust
use nusadb::Pipeline;

let mut pipeline = Pipeline::new();
pipeline
    .push("UPDATE stock SET qty = qty - $1 WHERE id = $2", &[&1_i64, &7_i64])?
    .push("INSERT INTO orders (item) VALUES ($1)", &[&7_i64])?
    .push("SELECT qty FROM stock WHERE id = $1", &[&7_i64])?;
let results = conn.run_pipeline(&pipeline)?;
```

When a statement fails the server skips the rest, and the error is `Error::Pipeline { index, source,
completed }`: which statement failed, why, and the results of the ones before it. The driver sends
the statements as you queued them, with one `Sync` per 256. Outside a transaction, what a failure
leaves of the statements before it depends on the server: from NusaDB 0.1.0-beta.25 on, the
statements before one `Sync` run as one transaction, so the failure takes them back too; older
servers commit each statement on its own, so those before the failure stay. Run the pipeline inside
a transaction to get all or nothing on every server.

## Server-side cursors

A cursor keeps a query's result on the server and hands it over a few rows at a time. Without
`hold` it lives until its transaction ends (declaring one outside a transaction fails with SQLSTATE
`25P01`); with `hold` it outlives the transaction and works outside one.

```rust
use nusadb::{CursorOptions, ScrollMode};

let mut tx = conn.start_transaction()?;
let mut cur = tx.declare_cursor_with(
    "big",
    "SELECT id, total FROM orders WHERE day = $1 ORDER BY id",
    &[&day],
    CursorOptions::new().scroll(true).itersize(500),
)?;
let first = cur.fetch(10)?;           // the next 10 rows
for row in cur.by_ref().take(1000) {  // iterating reads 500 at a time
    let row = row?;
}
cur.scroll(0, ScrollMode::Absolute)?; // back to the start (returns false past either end)
let rest = cur.fetch_all()?;
cur.close()?;
tx.commit()?;
```

`AsyncConnection::declare_cursor` returns an `AsyncCursor` with the same calls (`next().await` in
place of the iterator). Cursor rows come in the text format.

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

The acquire timeout bounds the whole of `get()`: waiting for a free connection, opening a new one
and the checkout test. Past it `get()` returns `Error::Pool`, gives back its place in the pool and
closes the connection it was opening. `connect_timeout` bounds each new connection on its own, from
the TCP connect to the moment the server is ready for queries, so the shorter of the two ends a slow
open.

Keep the pool within the server's connection limit. The server serves at most `--max-connections`
connections at once (25 by default) and keeps further ones waiting in its queue until a connection
ends, so a pool larger than that limit, or pools on several hosts that add up past it, wait on the
server rather than on the pool. The acquire timeout ends that wait; a server started with
`--reject-excess-connections` refuses such a connection at once with `53300` instead.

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

## Typed queries, `#[derive(FromRow)]` and migrations

`query_as`, `query_one_as`, `query_opt_as` and `query_scalar` run a statement and read its rows as
any `FromRow` type: a tuple of values (one per column, in order), a struct with
`#[derive(FromRow)]` (feature `derive`), or your own impl. They exist on `Connection` and, with
`async`, on `AsyncConnection`.

```rust
use nusadb::FromRow;

#[derive(FromRow)]
struct User {
    id: i64,
    #[nusadb(rename = "full_name")]   // read another column
    name: String,
    email: Option<String>,             // NULL reads as None
    #[nusadb(default)]                 // Default::default() when the result has no such column
    score: i32,
    #[nusadb(skip)]                    // never read
    cache: Option<String>,
}

let users: Vec<User> = conn.query_as("SELECT * FROM users WHERE score > $1", &[&10_i32])?;
let user: User = conn.query_one_as("SELECT * FROM users WHERE id = $1", &[&1_i64])?; // Error::RowNotFound if none
let maybe: Option<(i64, String)> = conn.query_opt_as("SELECT id, full_name FROM users LIMIT 1", &[])?;
let n: i64 = conn.query_scalar("SELECT count(*) FROM users", &[])?;
```

`#[nusadb(rename_all = "camelCase")]` on the struct names every column by a rule (`snake_case`,
`camelCase`, `PascalCase`, `lowercase`, `UPPERCASE`, `SCREAMING_SNAKE_CASE`, `kebab-case`), and
`#[nusadb(flatten)]` reads a field as a `FromRow` type of its own from the same row.

Migrations are files named `<version>_<name>.sql`. `Migrator` applies the ones not yet applied, in
order, each in its own transaction with its record in `_nusadb_migrations`, and refuses to run
when an applied file was edited afterwards.

```rust
use nusadb::migrate::Migrator;

let applied = Migrator::from_dir("migrations")?.run(&mut conn)?;  // read at run time
let applied = nusadb::migrations!("migrations").run(&mut conn)?;  // built into the program
```

For a full ORM (models mapped to tables, typed columns, relations, `CREATE TABLE` from a
struct), see [Bensin](#bensin-orm-feature-bensin) below.

## Bensin ORM (feature `bensin`)

Bensin maps Rust structs to NusaDB tables. Columns are typed constants, so comparing a column with a
value of the wrong type does not compile, and every value goes to the server as a `` parameter,
never pasted into the SQL.

```toml
nusadb = { version = "0.1.5", features = ["bensin"] }          # sync
# nusadb = { version = "0.1.5", features = ["bensin", "async"] } # + the _async methods
```

Columns of `chrono`, `uuid`, `serde_json` and `rust_decimal` types need the driver features of the
same names (`chrono`, `uuid`, `json`, `decimal`).

### A model

```rust
use nusadb::bensin::{Model, prelude::*};

#[derive(Model, Debug, Clone)]
#[bensin(table = "teams")]
struct Team {
    #[bensin(primary_key, auto)]      // the server assigns it (an identity column)
    id: i64,
    #[bensin(unique)]
    name: String,
}

#[derive(Model, Debug, Clone)]
#[bensin(table = "players")]
struct Player {
    #[bensin(primary_key, auto)]
    id: i64,
    #[bensin(references = "teams(id)")]
    team_id: Option<i64>,
    name: String,
    age: Option<i32>,                 // Option = a column that may be NULL
    #[bensin(column = "nick", sql_type = "VARCHAR(20)")]
    nickname: Option<String>,
}
```

The derive generates one constant per column (`Player::AGE`, `Player::TEAM_ID`, …), the
`FromRow` impl, and the `Model` impl.

| attribute | on | meaning |
| --- | --- | --- |
| `table = "name"` | struct | the table (default: the struct name in snake_case) |
| `rename_all = "rule"` | struct | column names from field names: `snake_case`, `camelCase`, … |
| `primary_key` | field | the key column; exactly one field |
| `auto` | field | filled by the server: left out of `INSERT` and `UPDATE`, read back after them |
| `column = "name"` | field | the column's name, when it differs from the field's |
| `sql_type = "…"` | field | the type `create_table` uses, instead of the one for the Rust type |
| `unique`, `references = "table"` / `"table(column)"` | field | constraints for `create_table` |
| `default` | field | `Default::default()` when a result has no such column |
| `skip` | field | not a column; always `Default::default()` |

### Using it

```rust
let mut conn = nusadb::Connection::connect("nusadb://nusadb-root@127.0.0.1:5678/nusadb")?;
Team::create_table(&mut conn)?;
Player::create_table(&mut conn)?;

// Insert: returns the row as stored, with the id the server gave it.
let red = Team { id: 0, name: "red".into() }.insert(&mut conn)?;
let ann = Player { id: 0, team_id: Some(red.id), name: "Ann".into(), age: Some(31), nickname: None }
    .insert(&mut conn)?;
Player::insert_many(&[/* … */], &mut conn)?;   // one statement

// Query.
let adults = Player::find()
    .filter(Player::AGE.gte(18).and(Player::NAME.like("A%")))
    .order_by(Player::NAME.asc())
    .limit(20)
    .offset(40)
    .all(&mut conn)?;
let n = Player::find().filter(Player::AGE.is_null()).count(&mut conn)?;
let one = Player::find_by_key(ann.id, &mut conn)?;              // Option<Player>
let any = Player::find().filter(Player::TEAM_ID.is_in([1_i64, 2])).exists(&mut conn)?;

// Change one row (every column but the key and the auto ones), or many.
let mut ann = ann;
ann.age = Some(32);
let ann = ann.update(&mut conn)?;
Player::find().filter(Player::TEAM_ID.eq(red.id)).update().set(Player::AGE, Some(40)).run(&mut conn)?;
ann.upsert(&mut conn)?;                                         // INSERT … ON CONFLICT (key) DO UPDATE

// Delete.
ann.delete(&mut conn)?;
Player::find().filter(Player::AGE.lt(10)).delete(&mut conn)?;
```

Conditions: `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `like`, `ilike`, `between`, `is_in`, `not_in`,
`is_null`, `is_not_null`, combined with `and`, `or`, `not`. `Expr::raw("length(name) > ?",
vec![3.into()])` covers the rest, still with parameters.

### Relations and joins

```rust
let reds = red.children(Player::TEAM_ID).order_by(Player::NAME.asc()).all(&mut conn)?;
let team: Option<Team> = reds[0].parent(Player::TEAM_ID, &mut conn)?;

// Every team with its players, in two queries in total (not one per team).
let teams = Team::find().all(&mut conn)?;
for (team, players) in nusadb::bensin::load_children(teams, Player::TEAM_ID, None, &mut conn)? {
    println!("{}: {}", team.name, players.len());
}

// Filter on another table's columns; the rows read are still Players.
let on_red = Player::find()
    .inner_join::<Team>(Player::TEAM_ID.eq_col(Team::ID.nullable()))
    .filter(Team::NAME.eq("red"))
    .all(&mut conn)?;
```

### Transactions and async

A model method takes `&mut Connection`, so it runs inside the driver's transactions as is:

```rust
conn.transaction(|tx| {
    let team = Team { id: 0, name: "green".into() }.insert(tx)?;
    Player { id: 0, team_id: Some(team.id), name: "Gil".into(), age: None, nickname: None }.insert(tx)?;
    Ok(())
})?;
```

With the `async` feature every call has an `_async` twin on `nusadb::AsyncConnection`
(`insert_async`, `all_async`, `count_async`, `load_children_async`, …); bring them in with
`use nusadb::bensin::prelude::*` or `use nusadb::bensin::ModelAsync`.

### Not covered

One primary key column per model (no composite keys); joins read the first model's rows only;
`create_table` makes the table but does not alter it, so evolve a schema with the driver's
migrations (`nusadb::migrate`).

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

The row helpers do the formatting. `copy_in_rows` writes each value as it binds as a parameter
(escaping tabs, newlines and backslashes), and `copy_out_rows` returns each field's text, `None` for
`NULL`. The binary helpers read and write the binary stream (`WITH (FORMAT binary)`), given each
column's type; a value that is not of its column's type is refused before anything is sent, and the
stream read back is checked strictly (signature, flags, field counts, field widths, trailer).

```rust
use nusadb::TypeTag;

let rows: Vec<[&dyn nusadb::ToSql; 2]> = vec![[&1_i64, &"tab\there"], [&2_i64, &Option::<&str>::None]];
conn.copy_in_rows("COPY users (id, name) FROM STDIN", &rows)?;
let text = conn.copy_out_rows("COPY users TO STDOUT")?;           // Vec<Vec<Option<String>>>

let types = [TypeTag::Int, TypeTag::Text];
let values = conn.copy_out_binary("COPY users TO STDOUT WITH (FORMAT binary)", &types)?;
conn.copy_in_binary("COPY archive FROM STDIN WITH (FORMAT binary)", &types, &values)?;
```

A helper refuses (with `Error::Usage`) a `COPY` whose format or direction does not match it, and
ends the exchange cleanly.

## Binary results

Results normally come as text. With `Config::binary_results` (or `?binary_results=true`, or
`set_binary_results`) every statement sent through the extended protocol asks for the binary format
instead, and `query_binary` does so for one call. The values decode exactly as their text forms do,
so switching never changes what you read; binary skips parsing numbers, dates and times as text.
Plain `query` calls and cursor fetches stay text.

## Building SQL safely

Bind values as parameters wherever you can. For what a parameter cannot carry (a table or column
chosen at run time, a value in DDL), `nusadb::sql` quotes it:

```rust
use nusadb::sql::Sql;

let query = Sql::raw("SELECT {} FROM {} WHERE {} = {}").format(&[
    Sql::join(", ", [Sql::ident("id")?, Sql::ident("Display Name")?]),
    Sql::name("shop.items")?,
    Sql::ident("status")?,
    Sql::literal(&"it's paid")?,
])?;
conn.query(query.as_str())?;
```

Identifiers are always double-quoted and literals single-quoted, with quotes doubled, so a name or
value can never end its quoting. A literal keeps its type (`'2024-01-01'::DATE`), and text holding a
NUL character is refused. The ORM quotes through the same rules.

## Composite types

`composite_type(name)` reads a composite type's fields and their types from the server (its
definition is in a catalog only a superuser may read; `CompositeType::new` builds one by hand). It
then parses a value of the type into a `Record`, each field at its type:

```rust
use nusadb::{FromRecord, Record};

struct Point { x: i64, label: Option<String> }
impl FromRecord for Point {
    fn from_record(r: &Record) -> nusadb::Result<Self> {
        Ok(Self { x: r.get_by_name("x")?, label: r.get_by_name("label")? })
    }
}

let point_type = conn.composite_type("point2")?;
let row = &conn.query("SELECT location FROM places")?.rows[0];
let point: Point = point_type.decode(row.value(0).unwrap())?;
```

A `Record` read straight from a column (`row.get::<Record>(i)`) has text fields, which `get::<T>`
still converts.

## Notices

From protocol 1.3 the server sends notices: warnings and notes that do not fail the statement. They
can arrive with any reply, during `COPY`, or while the connection is idle. `notices()` drains the
ones received, or `set_notice_handler` passes each to a function as it arrives. `Connection`,
`AsyncConnection` and `AsyncClient` all collect them; an older server sends none.

```rust
conn.execute("DROP TABLE IF EXISTS scratch")?;
for notice in conn.notices() {
    println!("{} {}: {}", notice.severity, notice.code, notice.message);
}
conn.set_notice_handler(Some(Box::new(|n| eprintln!("server: {n}"))));
```

## Two-phase commit

```rust
let mut tx = conn.start_transaction()?;
tx.execute("UPDATE accounts SET balance = balance - 10 WHERE id = 1")?;
tx.prepare("transfer-42")?;              // PREPARE TRANSACTION 'transfer-42'

// later, from this or another connection, outside a transaction:
for pending in conn.prepared_transactions()? {
    println!("{} prepared at {} by {}", pending.gid, pending.prepared, pending.owner);
}
conn.commit_prepared("transfer-42")?;    // or rollback_prepared
```

The id is sent as a quoted literal; an empty id, one over 200 bytes, or one with a NUL character is
refused. `AsyncConnection` has `prepare_transaction`, `commit_prepared`, `rollback_prepared` and
`prepared_transactions`.

## Status & roadmap

Supported today: trust + SCRAM auth, **TLS 1.3** (feature `tls`), simple & extended
(parameterized/prepared) queries, a per-connection statement cache with automatic preparing,
streamed results, server-side cursors, batches and pipelines, all value types in text or binary
results, transactions (closure or guard, isolation levels, savepoints, two-phase commit), notices,
SQLSTATE error helpers, connection pooling with timeouts and cleanup on return, a shared pipelined
async client, statement timeouts, TCP keepalive, client certificates, `tracing` events,
cancellation, **`COPY` FROM/TO** in text and binary (raw bytes or rows, sync **and** async), safe SQL
composition, composite types, the ORM builders, typed queries with `#[derive(FromRow)]`,
migrations, and a full **async** API on Tokio (features
`async` / `async-tls`).

## Repository layout

| path | crate |
| --- | --- |
| `src/` | `nusadb`, the driver: `wire/` (protocol, binary values, SCRAM), `transport/` (sockets, TLS), `connection/` (the connection and what runs on it), `aio/` (async), `types/` (values and conversions), `bensin/` (the ORM) |
| `macros/` | `nusadb-macros`: `#[derive(FromRow)]`, `migrations!` and `#[derive(Model)]`; a proc-macro crate must be a crate of its own |

## Testing

The integration tests boot a real `nusadb-server`. Point them at one with `NUSADB_SERVER_BIN`; without
it they skip cleanly.

```bash
NUSADB_SERVER_BIN=/path/to/nusadb-server cargo test --all-features
```

`tests/server_queue.rs` needs a server at its connection limit. It starts one from
`NUSADB_SERVER_BIN` with `--max-connections 2`, or uses the server at `NUSADB_QUEUE_URL`, which must
run with `--max-connections 2` and have no other clients:

```bash
docker run -d --rm -p 5679:5678 nusadb/nusadb --listen 0.0.0.0:5678 --data-dir /var/lib/nusadb --max-connections 2
NUSADB_QUEUE_URL=nusadb://nusadb-root@127.0.0.1:5679/nusadb cargo test --all-features --test server_queue
```

## License

Apache-2.0.
