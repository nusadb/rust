//! # Bensin: a typed ORM for NusaDB
//!
//! Bensin maps Rust structs to NusaDB tables on top of the [`nusadb`] driver. A struct with
//! `#[derive(Model)]` gets:
//!
//! - typed column constants (`User::EMAIL`), so a filter on the wrong type does not compile;
//! - queries: [`Model::find`] → [`Query`] (`filter`, `order_by`, `limit`, joins, `count`,
//!   `exists`, bulk `update` and `delete`);
//! - row methods: [`Model::insert`], [`Model::update`], [`Model::upsert`], [`Model::delete`],
//!   [`Model::find_by_key`], [`Model::insert_many`];
//! - relations: [`Model::children`], [`Model::parent`] and [`load_children`] (one query for all
//!   parents, not one per parent);
//! - schema: [`Model::create_table`] and [`Model::drop_table`] from the struct;
//! - with the `async` feature, every call again with an `_async` suffix on
//!   [`nusadb::AsyncConnection`].
//!
//! Every value is sent as a `$n` parameter, never pasted into the SQL.
//!
//! ```no_run
//! use bensin::{Model, prelude::*};
//!
//! #[derive(Model, Debug, Clone)]
//! #[bensin(table = "users")]
//! struct User {
//!     #[bensin(primary_key, auto)]
//!     id: i64,
//!     name: String,
//!     #[bensin(unique)]
//!     email: String,
//!     age: Option<i32>,
//! }
//!
//! # fn main() -> nusadb::Result<()> {
//! let mut conn = nusadb::Connection::connect("nusadb://nusadb-root@127.0.0.1:5678/nusadb")?;
//! User::create_table(&mut conn)?;
//!
//! let ann = User { id: 0, name: "Ann".into(), email: "ann@example.com".into(), age: Some(31) }
//!     .insert(&mut conn)?; // the server assigns id
//!
//! let adults = User::find()
//!     .filter(User::AGE.gte(18).and(User::NAME.like("A%")))
//!     .order_by(User::NAME.asc())
//!     .all(&mut conn)?;
//!
//! User::find().filter(User::ID.eq(ann.id)).update().set(User::AGE, Some(32)).run(&mut conn)?;
//! # Ok(()) }
//! ```
//!
//! ## Attributes
//!
//! On the struct: `#[bensin(table = "name")]` (default: the struct name in snake_case) and
//! `#[bensin(rename_all = "snake_case")]` (the rules `nusadb::FromRow` takes).
//!
//! On a field:
//! - `primary_key`: the key column; exactly one field has it.
//! - `auto`: the server fills it (an identity key, a default): left out of `INSERT` and `UPDATE`,
//!   read back after them. An `auto` integer key is created as an identity column.
//! - `column = "name"`: the column's name, when it differs from the field's.
//! - `unique`, `references = "table"` or `references = "table(column)"`: for `create_table`.
//! - `sql_type = "VARCHAR(80)"`: the column's type for `create_table`, instead of the one
//!   [`SqlType`] gives the field's Rust type.
//! - `default`: read `Default::default()` when a result has no such column.
//! - `skip`: not a column; always `Default::default()`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod expr;
mod model;
mod query;
mod relation;
mod schema;

pub use expr::{Column, Expr, Order};
#[cfg(feature = "async")]
pub use model::ModelAsync;
pub use model::{ColumnDef, Model};
pub use query::{Query, UpdateQuery};
pub use relation::load_children;
#[cfg(feature = "async")]
pub use relation::load_children_async;
pub use schema::SqlType;

/// `#[derive(Model)]`: map a struct to a table. See the crate documentation for the attributes.
pub use nusadb_macros::Model;

/// What a model file usually needs: `use bensin::prelude::*;`.
pub mod prelude {
    #[cfg(feature = "async")]
    pub use crate::ModelAsync;
    pub use crate::{Column, Expr, Model, Order, Query};
    pub use nusadb::{Connection, Error, FromRow, Result, Value};
}

/// For the derive's generated code only; not a stable API.
#[doc(hidden)]
pub mod __private {
    pub use nusadb;
}
