# Changelog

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
