//! Reading, changing and deleting the rows of one model: [`Query`] and [`UpdateQuery`].

use std::marker::PhantomData;

use crate::orm::{quote_ident, quote_name};
use crate::{Connection, Error, QueryResult, Result, ToSql, Value};

use crate::bensin::expr::{Expr, Fragment, Order};
use crate::bensin::{Column, Model};

/// Run a rendered statement on a connection.
pub(crate) fn run(conn: &mut Connection, f: &Fragment) -> Result<QueryResult> {
    let (sql, params) = f.render();
    let refs: Vec<&dyn ToSql> = params.iter().map(|v| v as &dyn ToSql).collect();
    conn.query_params(&sql, &refs)
}

/// Async [`run`].
#[cfg(feature = "async")]
pub(crate) async fn run_async(
    conn: &mut crate::AsyncConnection,
    f: &Fragment,
) -> Result<QueryResult> {
    let (sql, params) = f.render();
    let refs: Vec<&dyn ToSql> = params.iter().map(|v| v as &dyn ToSql).collect();
    conn.query_params(&sql, &refs).await
}

pub(crate) fn rows<M: Model>(result: &QueryResult) -> Result<Vec<M>> {
    result.rows.iter().map(M::from_row).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinKind {
    Inner,
    Left,
}

/// A `SELECT` of model `M`'s rows: start one with [`Model::find`].
///
/// ```ignore
/// let adults = User::find()
///     .filter(User::AGE.gte(18))
///     .order_by(User::NAME.asc())
///     .limit(20)
///     .all(&mut conn)?;
/// ```
#[derive(Debug)]
pub struct Query<M> {
    filter: Option<Expr>,
    joins: Vec<(JoinKind, &'static str, Expr)>,
    order: Vec<Order>,
    limit: Option<u64>,
    offset: Option<u64>,
    distinct: bool,
    _model: PhantomData<fn() -> M>,
}

impl<M> Clone for Query<M> {
    fn clone(&self) -> Self {
        Self {
            filter: self.filter.clone(),
            joins: self.joins.clone(),
            order: self.order.clone(),
            limit: self.limit,
            offset: self.offset,
            distinct: self.distinct,
            _model: PhantomData,
        }
    }
}

impl<M: Model> Default for Query<M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M: Model> Query<M> {
    /// Every row of the table.
    #[must_use]
    pub fn new() -> Self {
        Self {
            filter: None,
            joins: Vec::new(),
            order: Vec::new(),
            limit: None,
            offset: None,
            distinct: false,
            _model: PhantomData,
        }
    }

    /// Keep only the rows where `expr` holds. Called again, both conditions must hold.
    #[must_use]
    pub fn filter(mut self, expr: Expr) -> Self {
        self.filter = Some(match self.filter.take() {
            Some(prev) => prev.and(expr),
            None => expr,
        });
        self
    }

    /// Join model `N`'s table on `on`, keeping only rows with a match. Filter on `N`'s columns as
    /// on `M`'s; the rows read are still `M`'s.
    #[must_use]
    pub fn inner_join<N: Model>(mut self, on: Expr) -> Self {
        self.joins.push((JoinKind::Inner, N::TABLE, on));
        self
    }

    /// Join model `N`'s table on `on`, keeping rows of `M` with no match too.
    #[must_use]
    pub fn left_join<N: Model>(mut self, on: Expr) -> Self {
        self.joins.push((JoinKind::Left, N::TABLE, on));
        self
    }

    /// Sort by `order`; called again, by the next key after the earlier ones.
    #[must_use]
    pub fn order_by(mut self, order: Order) -> Self {
        self.order.push(order);
        self
    }

    /// At most `n` rows.
    #[must_use]
    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(n);
        self
    }

    /// Skip the first `n` rows.
    #[must_use]
    pub fn offset(mut self, n: u64) -> Self {
        self.offset = Some(n);
        self
    }

    /// Each row once, even when a join matches it more than once.
    #[must_use]
    pub fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }

    fn push_from_where(&self, f: &mut Fragment) {
        f.sql(format!(" FROM {}", quote_name(M::TABLE)));
        for (kind, table, on) in &self.joins {
            let word = match kind {
                JoinKind::Inner => " INNER JOIN ",
                JoinKind::Left => " LEFT JOIN ",
            };
            f.sql(format!("{word}{} ON ", quote_name(table)))
                .append(&on.0);
        }
        if let Some(filter) = &self.filter {
            f.sql(" WHERE ").append(&filter.0);
        }
    }

    fn tail(&self, f: &mut Fragment) {
        if !self.order.is_empty() {
            let keys: Vec<&str> = self.order.iter().map(|o| o.0.as_str()).collect();
            f.sql(format!(" ORDER BY {}", keys.join(", ")));
        }
        // NusaDB takes LIMIT and OFFSET as constants; the values are integers, so inline is safe.
        if let Some(n) = self.limit {
            f.sql(format!(" LIMIT {n}"));
        }
        if let Some(n) = self.offset {
            f.sql(format!(" OFFSET {n}"));
        }
    }

    pub(crate) fn select(&self) -> Fragment {
        let mut f = Fragment::default();
        let distinct = if self.distinct { "DISTINCT " } else { "" };
        f.sql(format!("SELECT {distinct}{}.*", quote_name(M::TABLE)));
        self.push_from_where(&mut f);
        self.tail(&mut f);
        f
    }

    fn count_sql(&self) -> Fragment {
        let mut inner = self.clone();
        inner.order.clear();
        let mut f = Fragment::default();
        if self.distinct || self.limit.is_some() || self.offset.is_some() {
            f.sql("SELECT count(*) FROM (")
                .append(&self.select())
                .sql(") AS counted");
        } else {
            f.sql("SELECT count(*)");
            inner.push_from_where(&mut f);
        }
        f
    }

    fn delete_sql(&self) -> Result<Fragment> {
        if !self.joins.is_empty() || self.limit.is_some() || self.offset.is_some() {
            return Err(Error::Usage(
                "delete takes a filter only, not a join, limit or offset".to_owned(),
            ));
        }
        let mut f = Fragment::default();
        f.sql(format!("DELETE FROM {}", quote_name(M::TABLE)));
        if let Some(filter) = &self.filter {
            f.sql(" WHERE ").append(&filter.0);
        }
        Ok(f)
    }

    /// The `SELECT` statement and its parameters, as it would be sent.
    #[must_use]
    pub fn to_sql(&self) -> (String, Vec<Value>) {
        self.select().render()
    }

    /// Every matching row.
    ///
    /// # Errors
    /// A server error, or a row that does not read as `M`.
    pub fn all(&self, conn: &mut Connection) -> Result<Vec<M>> {
        rows(&run(conn, &self.select())?)
    }

    /// The first matching row, or `None`.
    ///
    /// # Errors
    /// As [`Query::all`].
    pub fn first(&self, conn: &mut Connection) -> Result<Option<M>> {
        let q = self.clone().limit(1);
        Ok(rows(&run(conn, &q.select())?)?.into_iter().next())
    }

    /// The first matching row; [`Error::RowNotFound`] when there is none.
    ///
    /// # Errors
    /// As [`Query::all`], or [`Error::RowNotFound`].
    pub fn one(&self, conn: &mut Connection) -> Result<M> {
        self.first(conn)?.ok_or(Error::RowNotFound)
    }

    /// The number of matching rows.
    ///
    /// # Errors
    /// A server error.
    pub fn count(&self, conn: &mut Connection) -> Result<i64> {
        run(conn, &self.count_sql())?
            .rows
            .first()
            .ok_or(Error::RowNotFound)?
            .get(0)
    }

    /// Whether any row matches.
    ///
    /// # Errors
    /// A server error.
    pub fn exists(&self, conn: &mut Connection) -> Result<bool> {
        Ok(self.first_key(conn)?.is_some())
    }

    fn first_key_sql(&self) -> Fragment {
        let mut f = Fragment::default();
        f.sql(format!(
            "SELECT {}.{}",
            quote_name(M::TABLE),
            quote_ident(M::PRIMARY_KEY)
        ));
        self.push_from_where(&mut f);
        f.sql(" LIMIT 1");
        f
    }

    fn first_key(&self, conn: &mut Connection) -> Result<Option<Value>> {
        Ok(run(conn, &self.first_key_sql())?
            .rows
            .first()
            .and_then(|r| r.value(0).cloned()))
    }

    /// Delete every matching row; returns how many. Without a filter it empties the table.
    ///
    /// # Errors
    /// A server error, or [`Error::Usage`] on a query with a join, limit or offset.
    pub fn delete(&self, conn: &mut Connection) -> Result<u64> {
        Ok(run(conn, &self.delete_sql()?)?.affected())
    }

    /// Change the matching rows: add assignments with [`UpdateQuery::set`], then run it.
    #[must_use]
    pub fn update(self) -> UpdateQuery<M> {
        UpdateQuery {
            filter: self.filter,
            bad: !self.joins.is_empty() || self.limit.is_some() || self.offset.is_some(),
            sets: Vec::new(),
            _model: PhantomData,
        }
    }
}

#[cfg(feature = "async")]
impl<M: Model> Query<M> {
    /// Async [`Query::all`].
    ///
    /// # Errors
    /// As [`Query::all`].
    pub async fn all_async(&self, conn: &mut crate::AsyncConnection) -> Result<Vec<M>> {
        rows(&run_async(conn, &self.select()).await?)
    }

    /// Async [`Query::first`].
    ///
    /// # Errors
    /// As [`Query::first`].
    pub async fn first_async(&self, conn: &mut crate::AsyncConnection) -> Result<Option<M>> {
        let q = self.clone().limit(1);
        Ok(rows(&run_async(conn, &q.select()).await?)?
            .into_iter()
            .next())
    }

    /// Async [`Query::one`].
    ///
    /// # Errors
    /// As [`Query::one`].
    pub async fn one_async(&self, conn: &mut crate::AsyncConnection) -> Result<M> {
        self.first_async(conn).await?.ok_or(Error::RowNotFound)
    }

    /// Async [`Query::count`].
    ///
    /// # Errors
    /// As [`Query::count`].
    pub async fn count_async(&self, conn: &mut crate::AsyncConnection) -> Result<i64> {
        run_async(conn, &self.count_sql())
            .await?
            .rows
            .first()
            .ok_or(Error::RowNotFound)?
            .get(0)
    }

    /// Async [`Query::exists`].
    ///
    /// # Errors
    /// As [`Query::exists`].
    pub async fn exists_async(&self, conn: &mut crate::AsyncConnection) -> Result<bool> {
        Ok(!run_async(conn, &self.first_key_sql())
            .await?
            .rows
            .is_empty())
    }

    /// Async [`Query::delete`].
    ///
    /// # Errors
    /// As [`Query::delete`].
    pub async fn delete_async(&self, conn: &mut crate::AsyncConnection) -> Result<u64> {
        Ok(run_async(conn, &self.delete_sql()?).await?.affected())
    }
}

/// An `UPDATE` of the rows a [`Query`] matches; from [`Query::update`].
#[derive(Debug)]
pub struct UpdateQuery<M> {
    filter: Option<Expr>,
    bad: bool,
    sets: Vec<(&'static str, Value)>,
    _model: PhantomData<fn() -> M>,
}

impl<M> Clone for UpdateQuery<M> {
    fn clone(&self) -> Self {
        Self {
            filter: self.filter.clone(),
            bad: self.bad,
            sets: self.sets.clone(),
            _model: PhantomData,
        }
    }
}

impl<M: Model> UpdateQuery<M> {
    /// Set `column` to `value`.
    #[must_use]
    pub fn set<T: Into<Value>, V: Into<T>>(mut self, column: Column<M, T>, value: V) -> Self {
        self.sets.push((column.name(), value.into().into()));
        self
    }

    fn sql(&self) -> Result<Fragment> {
        if self.bad {
            return Err(Error::Usage(
                "update takes a filter only, not a join, limit or offset".to_owned(),
            ));
        }
        if self.sets.is_empty() {
            return Err(Error::Usage("update has nothing to set".to_owned()));
        }
        let mut f = Fragment::default();
        f.sql(format!("UPDATE {} SET ", quote_name(M::TABLE)));
        for (i, (col, v)) in self.sets.iter().enumerate() {
            if i > 0 {
                f.sql(", ");
            }
            f.sql(format!("{} = ", quote_ident(col))).param(v.clone());
        }
        if let Some(filter) = &self.filter {
            f.sql(" WHERE ").append(&filter.0);
        }
        Ok(f)
    }

    /// The statement and its parameters, as it would be sent.
    ///
    /// # Errors
    /// As [`UpdateQuery::run`], before anything is sent.
    pub fn to_sql(&self) -> Result<(String, Vec<Value>)> {
        Ok(self.sql()?.render())
    }

    /// Run it; returns how many rows changed.
    ///
    /// # Errors
    /// A server error, or [`Error::Usage`] with nothing to set, or on a query with a join, limit
    /// or offset.
    pub fn run(&self, conn: &mut Connection) -> Result<u64> {
        Ok(run(conn, &self.sql()?)?.affected())
    }

    /// Async [`UpdateQuery::run`].
    ///
    /// # Errors
    /// As [`UpdateQuery::run`].
    #[cfg(feature = "async")]
    pub async fn run_async(&self, conn: &mut crate::AsyncConnection) -> Result<u64> {
        Ok(run_async(conn, &self.sql()?).await?.affected())
    }
}
