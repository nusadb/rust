# Changelog

## 0.1.6

### Fixed

- `AsyncPool::get` and `Pool::get` no longer wait forever when the server keeps a new connection in
  its queue. The acquire timeout used to bound only the wait for a free place in the pool; opening
  the connection after that had no limit, and a server at its `--max-connections` limit (25 by
  default) holds a further connection in its queue until another one ends. The acquire timeout now
  bounds the whole of `get()`: waiting for a free place, cleaning a returned connection, opening a
  new one until the server is ready for queries, and the checkout test. Past it `get()` returns
  `Error::Pool` saying which of these ran out of time, gives back its place in the pool and closes
  the connection it was opening.
- `connect_timeout` now bounds the whole of opening a connection, sync and async: the TCP connect,
  the TLS handshake, the startup and authentication exchange and the session settings, until the
  server is ready for queries. It used to bound only the TCP connect. Past it the connect fails with
  an `Error::Io` of kind `TimedOut`. The connection a `CancelHandle` opens is bounded the same way.

### Changed

- With `connect_timeout` set, the sync connect tries the host's addresses within that one timeout
  together; it used to give each address the full timeout.
- A zero acquire timeout now fails a checkout that has to talk to the server: one that opens a new
  connection, runs the checkout test, or (in `AsyncPool`) cleans a returned connection. Each of
  these is part of the timeout now.
- The pool docs and the README say that a pool larger than the server's `--max-connections`
  waits in the server's queue, and what each of the two timeouts covers.

With neither timeout set (`connect_timeout: None` and `acquire_timeout(None)`), nothing changes. The
default acquire timeout is 30 seconds, so a default pool now gives up on a queued connection after
30 seconds instead of waiting forever.

## 0.1.5

### Changed

- `execute_many` outside a transaction is now one transaction: when it returns an error, none of
  its rows is applied, the rows before the failing one included. Before, each row that ran ahead of
  the error stayed committed. The driver sends its own `BEGIN` with the first batch of rows and its
  `COMMIT` with the last, so the call takes no extra round trip, and it rolls back on an error. This
  holds on every server version. Inside a transaction nothing changes: the call is part of it.
- That transaction of its own runs again from the first row when it loses a write conflict or a
  deadlock (`40001`, `40P01`), as the server retried each row before: up to 50 more attempts with a
  short random pause, the server's own budget for one statement. The driver keeps the rendered rows
  to send them again, up to 8 MiB; a larger batch, a call inside your transaction, a broken
  connection and any other error are not retried. The count is that of the attempt that went
  through.
- The `run_pipeline` and `Pipeline` docs say what each server does with the statements before a
  failure. NusaDB 0.1.0-beta.25 and later run the statements before one `Sync` as one transaction,
  so a failure takes them back; older servers keep each one that ran. The driver still sends
  exactly what was queued, so wrap a pipeline in a transaction for all or nothing on every server.

## 0.1.4

### Added

- The Bensin ORM is part of the driver, as `nusadb::bensin` behind the new feature `bensin`:
  `nusadb = { version = "…", features = ["bensin"] }` is all it takes. It replaces the separate
  `bensin` crate (0.1.0), which gets no further releases; code moves from `bensin::` to
  `nusadb::bensin::` and works the same.
- `nusadb-macros` 0.1.1: `#[derive(Model)]` generates code for `nusadb::bensin`.

## 0.1.3

Nothing here changes the behaviour or the API of 0.1.2: every change is an addition.

### Added

- `query_as`, `query_one_as`, `query_opt_as` and `query_scalar` on `Connection` and
  `AsyncConnection`: run a statement and read its rows as a `FromRow` type. `FromRow` is
  implemented for tuples of up to 12 `FromSql` values and for `Row`.
- Feature `derive`: `#[derive(FromRow)]` (by column name; `rename`, `rename_all`, `default`, `skip`,
  `flatten`) and `nusadb::migrations!("dir")`, from the new `nusadb-macros` crate.
- `nusadb::migrate`: `Migrator` applies `<version>_<name>.sql` scripts once each, in order, each in
  its own transaction, recorded with a checksum in `_nusadb_migrations`; it refuses to run when an
  applied script was edited.
- `Row::columns` and `Row::index_of`.
- `Error::RowNotFound`, for a query that must return a row and returned none.
- The Bensin ORM, in `bensin/`, published as its own crate.

### Changed

- The sources are grouped into modules (`wire/`, `transport/`, `connection/`, `aio/`, `types/`).
  Only paths inside the crate moved; the public API is the same.
- The integration tests make their TLS certificates and keys at run time; none are kept in the
  repository.
## 0.1.2

### Changes that can break a build or change behaviour

Read these before upgrading from 0.1.1.

- `Config` has two new public fields, `binary_results` (default `false`) and `prepare_threshold`
  (default `Some(5)`). Code that builds a `Config` field by field must add `..Default::default()`
  (or start from `Config::from_url`).
- The driver asks for protocol minor 3. An array column now reports its element type as
  `TypeTag::ArrayOf(element)`, in `QueryResult::column_types` and in `Value::Typed`, where 0.1.1
  reported `TypeTag::Array`. Code that matches on `TypeTag::Array` should use
  `TypeTag::is_array()`, which covers both. A 1.1 server still reports `TypeTag::Array`.
- `TypeTag` (non-exhaustive) has new variants for the types the server added (`Macaddr`, `Inet`,
  `Cidr`, `Bit`, `Varbit`, `Range`, `Macaddr8`, `Geometry`, `Tsvector`, `Tsquery`, `Xml`) and
  `ArrayOf`. 0.1.1 read a column of these types as `TypeTag::Unknown` and its values as
  `Value::Text`; they are now `Value::Typed` with their own tag. `row.get::<String>()` reads both.
- `Error` (non-exhaustive) has two new variants, `Usage` and `Pipeline`.
- `query_params` prepares SQL it has run five times and runs it as a prepared statement from then
  on. Results are the same; set `prepare_threshold: None` for the 0.1.1 behaviour.
- The statement cache closes the least recently used statement when full; 0.1.1 closed the oldest.
- `poll_notification(Some(Duration::ZERO))` returns at once when nothing is buffered; 0.1.1 could
  block.
- A pooled connection returned to its pool drops its notices and its notice handler.

### Added

- Types: `std::net::IpAddr` (and `Ipv4Addr`, `Ipv6Addr`) for `INET`, `IpNet` (an address with its
  prefix) and `Cidr` (a validated network), `MacAddr` for `MACADDR` and `MACADDR8`, `BitString` for
  `BIT` and `VARBIT`, `Range<T>` for every range type (`i32`, `i64`, and with features `Decimal`,
  `NaiveDate`, `NaiveDateTime`, `DateTime<Utc>`), and `Geometry`, `TsVector`, `TsQuery`, `Xml` as
  tagged text. Each binds with its own type tag.
- Arrays decode at their element type: `Vec<T>` for the `chrono` types, `Uuid` and `Decimal`, and
  `Vec<Value>` / `Value::array_elements`. The same `Vec`s bind as array parameters.
- `execute_many`, pipelined in chunks of 256, re-parsing only when the parameter types change.
- `Pipeline` and `run_pipeline`: statements sent together with one result each, and
  `Error::Pipeline` naming the statement that failed.
- Server-side cursors: `declare_cursor` / `declare_cursor_with` with `CursorOptions` (scroll, hold,
  rows per round trip), `fetch`, `fetch_one`, `fetch_all`, iteration, `scroll` and `close`
  (`AsyncCursor` on the async connection).
- `copy_in_rows` / `copy_out_rows` (text format) and `copy_in_binary` / `copy_out_binary` (the binary
  stream, with each column's type and strict checking). The format byte of `CopyInResponse` /
  `CopyOutResponse` is read, and a server without it still works.
- Binary results: `Config::binary_results`, `set_binary_results` and `query_binary`. Every type
  decodes to the same value as in text.
- `nusadb::sql`: quoted identifiers and literals, and `Sql` with `format` and `join`. The ORM quotes
  through it and refuses a name with a NUL character.
- Automatic preparing (`Config::prepare_threshold`, `set_prepare_threshold`), with one retry when
  the server no longer has a statement.
- Composite types: `composite_type`, `CompositeType`, `Record`, `FromRecord` and `split_record`.
- Notices (protocol 1.3): `Notice`, `notices()` and `set_notice_handler` on `Connection`,
  `AsyncConnection` and `AsyncClient`.
- Two-phase commit: `Transaction::prepare`, `prepare_transaction`, `commit_prepared`,
  `rollback_prepared` and `prepared_transactions`.
- URL keys `binary_results` and `prepare_threshold`.

### Fixed

- A `COPY` statement that copies the other way from the call (`copy_in` with `TO STDOUT`) is now
  ended cleanly with `Error::Usage`; 0.1.1 broke the connection.

## 0.1.1

### Changes that can break a build or change behaviour

Read these before upgrading from 0.1.0.

- `Config` has two new public fields, `keepalive` and `statement_timeout`, and `TlsConfig` has
  `client_cert_pem` and `client_key_pem`. Code that builds either struct field by field must add
  `..Default::default()` (or start from `Config::from_url`).
- `ToSql` now requires `Sync`, so async calls holding parameters can run inside `tokio::spawn`.
  A `ToSql` implementation for a type that is not `Sync` no longer compiles.
- Parameters are sent with their declared type. A `&str` binds as `TEXT` even when it looks like a
  number; bind an integer type to compare with an `INT` column.
- `commit()` returns `Error::TransactionRolledBack` when a statement in the transaction had failed
  and the server rolled it back at `COMMIT`. 0.1.0 reported success and the work was lost.
- A pool checkout now gives up after 30 seconds with `Error::Pool` when every connection is in
  use; 0.1.0 waited without limit. `PoolOptions::acquire_timeout(None)` waits without limit.
- Pools reset a returned connection by default (`RESET ALL` and `UNLISTEN *`, then the config's
  session settings again). Turn it off with `PoolOptions::reset_on_return(false)`.
- ORM names are split on dots: `app.users` is the table `users` in schema `app`. A name that
  really contains a dot must be written in double quotes (`"odd.name"`, which is
  `"\"odd.name\""` in a Rust string). `count` and the other aggregates on a query with `DISTINCT`,
  `GROUP BY`, `HAVING` or set operations now run over its result rows, so `count` counts groups.
  An `Update` with no `set` is refused instead of sent.
- The default user and password are `nusadb-root` (0.1.0 used `nusa-root`, which the server
  does not create).
- A URL's `?key=value` part is read as connection settings, and an unknown key is an error. In
  0.1.0 it ended up in the database name.
- A connection that broke (a failed read or write, a reply that could not be read, a `COPY` cut
  short, an async call cancelled part way) now refuses further statements; open a new one. Pools
  drop such connections.

### Added

- Parameter type declarations on the wire, so values bind as exactly their Rust type.
- More Rust types for parameters and results: every integer width, `f32`, arrays (`Vec<T>`,
  `Vec<Option<T>>`), and with features `chrono`, `uuid`, `json` (`Json<T>` for any serde type) and
  `decimal`.
- Transactions as a guard that rolls back on drop, with isolation levels
  (`build_transaction().isolation(..).begin()`), and `transaction_status()`.
- `sqlstate` constants and error helpers: `code`, `is_retryable`, `is_constraint_violation`,
  `is_cancelled`, `is_connection_error`.
- `PoolOptions`: acquire timeout, idle timeout, max lifetime, test on checkout, reset on return,
  for both pools; a returned connection inside a transaction is rolled back.
- `prepare_cached`, `close_prepared`, and `query_stream` for reading large results a batch at a
  time (sync and async).
- `AsyncClient`: one connection shared by many tasks, with pipelined calls.
- Connection settings in the URL (`connect_timeout`, `statement_timeout`, `keepalive`, `tls`,
  `tls_ca`, `tls_cert`, `tls_key`), bracketed IPv6 hosts, TCP keepalive, and client certificates.
- ORM: qualified names, the full predicate set on `Update` and `Delete`, `DEFAULT VALUES`,
  `on_conflict_do_nothing` / `on_conflict_update`, and `_async` terminals.
- Feature `tracing`: a `DEBUG` event per statement and connect, without parameter values.

### Fixed

- Cancelling a query over TLS.
- A `%` followed by a non-ASCII character in a URL panicked; malformed percent-encoding is now an
  error.
- With a connect timeout, only the first address of the host was tried.
- A notification poll that timed out could cut a message in half.

## 0.1.0

First release.
