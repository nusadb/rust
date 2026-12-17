# Changelog

## 0.1.0

The first release.

- `#[derive(Model)]`: a struct mapped to a table, with typed column constants.
- Queries: `filter` (`eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `like`, `ilike`, `between`, `is_in`, `
  `not_in`, `is_null`, `is_not_null`, `and`, `or`, `not`, `Expr::raw`), `order_by`, `limit`, `offset`,
  `distinct`, inner and left joins, `all`, `first`, `one`, `count`, `exists`, bulk `update` and `delete`.
- Rows: `insert`, `insert_many`, `update`, `upsert`, `delete`, `find_by_key`.
- Relations: `children`, `parent` and `load_children` (one query for all parents).
- `create_table` and `drop_table` from the struct.
- Feature `async`: every call again with an `_async` suffix on `nusadb::AsyncConnection`.
