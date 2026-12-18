# nusadb-macros

The macros of the [`nusadb`](../README.md) driver. Do not depend on this crate directly: use them
through `nusadb`.

- `#[derive(FromRow)]` and `nusadb::migrations!("dir")`: feature `derive`.
- `#[derive(Model)]`, for the Bensin ORM: feature `bensin`.

## License

Apache-2.0.
