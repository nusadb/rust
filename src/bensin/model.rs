//! The [`Model`] trait: one struct, one table.

use crate::orm::{quote_ident, quote_name};
use crate::{Connection, Error, FromRow, Result, Value};

use crate::bensin::expr::{Expr, Fragment};
use crate::bensin::query::{rows, run, Query};
use crate::bensin::Column;

/// A column as `#[derive(Model)]` describes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnDef {
    /// The column's name.
    pub name: &'static str,
    /// Its SQL type, for `CREATE TABLE`.
    pub sql_type: &'static str,
    /// Whether it may be NULL (the field is an `Option`).
    pub nullable: bool,
    /// Whether it is the primary key.
    pub primary_key: bool,
    /// Whether the server fills it: left out of `INSERT` and `UPDATE`.
    pub auto: bool,
    /// Whether `CREATE TABLE` makes it `UNIQUE`.
    pub unique: bool,
    /// The `table` or `table(column)` it references, for `CREATE TABLE`.
    pub references: Option<&'static str>,
}

/// A struct mapped to a table. Derive it with `#[derive(Model)]`; the provided methods do the rest.
pub trait Model: FromRow + Sized {
    /// The primary key's Rust type.
    type Key;
    /// The table's name (it may be qualified: `app.users`).
    const TABLE: &'static str;
    /// The primary key column's name.
    const PRIMARY_KEY: &'static str;
    /// Every column, in field order.
    const COLUMNS: &'static [ColumnDef];

    /// This row's primary key, as a value.
    fn key(&self) -> Value;

    /// Every column's value in this row, in field order.
    fn values(&self) -> Vec<(&'static str, Value)>;

    /// A query over the whole table.
    #[must_use]
    fn find() -> Query<Self> {
        Query::new()
    }

    /// The rows of model `C` whose column `fk` holds this row's key (a one-to-many relation).
    #[must_use]
    fn children<C: Model, T>(&self, fk: Column<C, T>) -> Query<C> {
        Query::new().filter(key_is(fk.qualified_name(), self.key()))
    }

    /// The row of model `P` whose key this row holds in its column `fk` (the other side of
    /// [`Model::children`]). `None` when the column is NULL or no such row exists.
    ///
    /// # Errors
    /// A server error.
    fn parent<P: Model, T>(&self, fk: Column<Self, T>, conn: &mut Connection) -> Result<Option<P>> {
        match parent_query::<Self, P, T>(self, fk) {
            Some(q) => q.first(conn),
            None => Ok(None),
        }
    }

    /// The row whose primary key is `key`, or `None`.
    ///
    /// # Errors
    /// A server error.
    fn find_by_key(key: impl Into<Value>, conn: &mut Connection) -> Result<Option<Self>> {
        by_key::<Self>(key.into()).first(conn)
    }

    /// Insert this row and return it as stored, with what the server filled in (`auto` columns).
    ///
    /// # Errors
    /// A server error, such as a broken constraint.
    fn insert(&self, conn: &mut Connection) -> Result<Self> {
        one_row(run(conn, &insert_sql(std::slice::from_ref(self))?)?)
    }

    /// Insert several rows in one statement and return them as stored, in order.
    ///
    /// # Errors
    /// A server error; then no row is inserted.
    fn insert_many(items: &[Self], conn: &mut Connection) -> Result<Vec<Self>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        rows(&run(conn, &insert_sql(items)?)?)
    }

    /// Write every column but the key and the `auto` ones to the row with this key, and return it
    /// as stored. [`Error::RowNotFound`] when no row has the key.
    ///
    /// # Errors
    /// A server error, or [`Error::RowNotFound`].
    fn update(&self, conn: &mut Connection) -> Result<Self> {
        one_row(run(conn, &update_sql(self)?)?)
    }

    /// Insert this row, or, when one with the same key exists, overwrite its other columns. The
    /// key is written as given, even when it is `auto`.
    ///
    /// # Errors
    /// A server error.
    fn upsert(&self, conn: &mut Connection) -> Result<Self> {
        one_row(run(conn, &upsert_sql(self))?)
    }

    /// Delete the row with this key; whether there was one.
    ///
    /// # Errors
    /// A server error.
    fn delete(&self, conn: &mut Connection) -> Result<bool> {
        Ok(by_key::<Self>(self.key()).delete(conn)? > 0)
    }

    /// The `CREATE TABLE` statement for this model.
    #[must_use]
    fn create_table_sql() -> String {
        crate::bensin::schema::create_table_sql::<Self>()
    }

    /// Create the table.
    ///
    /// # Errors
    /// A server error, such as a table that exists already.
    fn create_table(conn: &mut Connection) -> Result<()> {
        conn.execute(&Self::create_table_sql()).map(|_| ())
    }

    /// Drop the table, if it exists.
    ///
    /// # Errors
    /// A server error.
    fn drop_table(conn: &mut Connection) -> Result<()> {
        conn.execute(&format!("DROP TABLE IF EXISTS {}", quote_name(Self::TABLE)))
            .map(|_| ())
    }
}

/// The async forms of [`Model`]'s methods (feature `async`); every model has them.
#[cfg(feature = "async")]
pub trait ModelAsync: Model + Send + Sync {
    /// Async [`Model::find_by_key`].
    fn find_by_key_async(
        key: impl Into<Value>,
        conn: &mut crate::AsyncConnection,
    ) -> impl std::future::Future<Output = Result<Option<Self>>> + Send {
        let q = by_key::<Self>(key.into());
        async move { q.first_async(conn).await }
    }

    /// Async [`Model::insert`].
    fn insert_async(
        &self,
        conn: &mut crate::AsyncConnection,
    ) -> impl std::future::Future<Output = Result<Self>> + Send {
        let sql = insert_sql(std::slice::from_ref(self));
        async move { one_row(crate::bensin::query::run_async(conn, &sql?).await?) }
    }

    /// Async [`Model::insert_many`].
    fn insert_many_async(
        items: &[Self],
        conn: &mut crate::AsyncConnection,
    ) -> impl std::future::Future<Output = Result<Vec<Self>>> + Send {
        let sql = (!items.is_empty()).then(|| insert_sql(items));
        async move {
            match sql {
                None => Ok(Vec::new()),
                Some(sql) => rows(&crate::bensin::query::run_async(conn, &sql?).await?),
            }
        }
    }

    /// Async [`Model::update`].
    fn update_async(
        &self,
        conn: &mut crate::AsyncConnection,
    ) -> impl std::future::Future<Output = Result<Self>> + Send {
        let sql = update_sql(self);
        async move { one_row(crate::bensin::query::run_async(conn, &sql?).await?) }
    }

    /// Async [`Model::upsert`].
    fn upsert_async(
        &self,
        conn: &mut crate::AsyncConnection,
    ) -> impl std::future::Future<Output = Result<Self>> + Send {
        let sql = upsert_sql(self);
        async move { one_row(crate::bensin::query::run_async(conn, &sql).await?) }
    }

    /// Async [`Model::delete`].
    fn delete_async(
        &self,
        conn: &mut crate::AsyncConnection,
    ) -> impl std::future::Future<Output = Result<bool>> + Send {
        let q = by_key::<Self>(self.key());
        async move { Ok(q.delete_async(conn).await? > 0) }
    }

    /// Async [`Model::parent`].
    fn parent_async<P: Model + Send, T>(
        &self,
        fk: Column<Self, T>,
        conn: &mut crate::AsyncConnection,
    ) -> impl std::future::Future<Output = Result<Option<P>>> + Send {
        let q = parent_query::<Self, P, T>(self, fk);
        async move {
            match q {
                Some(q) => q.first_async(conn).await,
                None => Ok(None),
            }
        }
    }

    /// Async [`Model::create_table`].
    fn create_table_async(
        conn: &mut crate::AsyncConnection,
    ) -> impl std::future::Future<Output = Result<()>> + Send {
        let sql = Self::create_table_sql();
        async move { conn.execute(&sql).await.map(|_| ()) }
    }

    /// Async [`Model::drop_table`].
    fn drop_table_async(
        conn: &mut crate::AsyncConnection,
    ) -> impl std::future::Future<Output = Result<()>> + Send {
        let sql = format!("DROP TABLE IF EXISTS {}", quote_name(Self::TABLE));
        async move { conn.execute(&sql).await.map(|_| ()) }
    }
}

#[cfg(feature = "async")]
impl<M: Model + Send + Sync> ModelAsync for M {}

impl<M: Model, T> Column<M, T> {
    pub(crate) fn qualified_name(&self) -> String {
        self.qualified()
    }
}

/// `<qualified column> = <value>`.
pub(crate) fn key_is(column: String, key: Value) -> Expr {
    let mut f = Fragment::default();
    f.sql(format!("{column} = ")).param(key);
    Expr(f)
}

fn by_key<M: Model>(key: Value) -> Query<M> {
    let column = format!("{}.{}", quote_name(M::TABLE), quote_ident(M::PRIMARY_KEY));
    Query::new().filter(key_is(column, key))
}

fn parent_query<C: Model, P: Model, T>(child: &C, fk: Column<C, T>) -> Option<Query<P>> {
    let value = child
        .values()
        .into_iter()
        .find(|(name, _)| *name == fk.name())
        .map(|(_, v)| v)?;
    (value != Value::Null).then(|| by_key::<P>(value))
}

fn one_row<M: Model>(result: crate::QueryResult) -> Result<M> {
    result
        .rows
        .first()
        .ok_or(Error::RowNotFound)
        .and_then(M::from_row)
}

fn def<M: Model>(name: &str) -> Option<&'static ColumnDef> {
    M::COLUMNS.iter().find(|c| c.name == name)
}

/// `INSERT INTO t (non-auto columns) VALUES (…), (…) RETURNING *`.
pub(crate) fn insert_sql<M: Model>(items: &[M]) -> Result<Fragment> {
    let columns: Vec<&'static str> = M::COLUMNS
        .iter()
        .filter(|c| !c.auto)
        .map(|c| c.name)
        .collect();
    let mut f = Fragment::default();
    if columns.is_empty() {
        if items.len() != 1 {
            return Err(Error::Usage(
                "insert_many on a model whose every column is auto".to_owned(),
            ));
        }
        f.sql(format!(
            "INSERT INTO {} DEFAULT VALUES RETURNING *",
            quote_name(M::TABLE)
        ));
        return Ok(f);
    }
    let names: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
    f.sql(format!(
        "INSERT INTO {} ({}) VALUES ",
        quote_name(M::TABLE),
        names.join(", ")
    ));
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            f.sql(", ");
        }
        f.sql("(");
        let mut first = true;
        for (name, value) in item.values() {
            if def::<M>(name).is_some_and(|c| c.auto) {
                continue;
            }
            if !first {
                f.sql(", ");
            }
            first = false;
            f.param(value);
        }
        f.sql(")");
    }
    f.sql(" RETURNING *");
    Ok(f)
}

/// `UPDATE t SET <columns but the key and auto ones> WHERE key = $n RETURNING *`.
fn update_sql<M: Model>(item: &M) -> Result<Fragment> {
    let mut f = Fragment::default();
    f.sql(format!("UPDATE {} SET ", quote_name(M::TABLE)));
    let mut any = false;
    for (name, value) in item.values() {
        if def::<M>(name).is_some_and(|c| c.auto || c.primary_key) {
            continue;
        }
        if any {
            f.sql(", ");
        }
        any = true;
        f.sql(format!("{} = ", quote_ident(name))).param(value);
    }
    if !any {
        return Err(Error::Usage(
            "update on a model with no column besides the key and auto ones".to_owned(),
        ));
    }
    f.sql(format!(" WHERE {} = ", quote_ident(M::PRIMARY_KEY)))
        .param(item.key())
        .sql(" RETURNING *");
    Ok(f)
}

/// `INSERT … ON CONFLICT (key) DO UPDATE SET c = EXCLUDED.c … RETURNING *`.
fn upsert_sql<M: Model>(item: &M) -> Fragment {
    let mut names = Vec::new();
    let mut values = Vec::new();
    let mut sets = Vec::new();
    for (name, value) in item.values() {
        let column = def::<M>(name);
        if column.is_some_and(|c| c.auto && !c.primary_key) {
            continue;
        }
        let quoted = quote_ident(name);
        if !column.is_some_and(|c| c.primary_key) {
            sets.push(format!("{quoted} = EXCLUDED.{quoted}"));
        }
        names.push(quoted);
        values.push(value);
    }
    let mut f = Fragment::default();
    f.sql(format!(
        "INSERT INTO {} ({}) VALUES (",
        quote_name(M::TABLE),
        names.join(", ")
    ));
    for (i, v) in values.into_iter().enumerate() {
        if i > 0 {
            f.sql(", ");
        }
        f.param(v);
    }
    let key = quote_ident(M::PRIMARY_KEY);
    if sets.is_empty() {
        f.sql(format!(") ON CONFLICT ({key}) DO NOTHING RETURNING *"));
    } else {
        f.sql(format!(
            ") ON CONFLICT ({key}) DO UPDATE SET {} RETURNING *",
            sets.join(", ")
        ));
    }
    f
}
