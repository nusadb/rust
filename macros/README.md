# nusadb-macros

Derive and function-like macros for the [`nusadb`](../README.md) driver and the
[Bensin](../bensin/README.md) ORM. Do not depend on this crate directly: use them through those
crates.

- `#[derive(FromRow)]` and `nusadb::migrations!("dir")`: `nusadb` with the `derive` feature.
- `#[derive(Model)]`: `bensin`.

## License

Apache-2.0.
