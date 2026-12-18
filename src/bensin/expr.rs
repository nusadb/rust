//! Typed columns and the conditions built from them.

use std::marker::PhantomData;

use crate::orm::{quote_ident, quote_name};
use crate::Value;

use crate::bensin::Model;

/// One piece of SQL: literal text, or a value bound as a `$n` parameter.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Part {
    Sql(String),
    Param(Value),
}

/// SQL text with its parameters kept apart, numbered only when the statement is finished.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Fragment(pub(crate) Vec<Part>);

impl Fragment {
    pub(crate) fn sql(&mut self, s: impl Into<String>) -> &mut Self {
        self.0.push(Part::Sql(s.into()));
        self
    }

    pub(crate) fn param(&mut self, v: Value) -> &mut Self {
        self.0.push(Part::Param(v));
        self
    }

    pub(crate) fn append(&mut self, other: &Fragment) -> &mut Self {
        self.0.extend(other.0.iter().cloned());
        self
    }

    /// The SQL with `$1..$n` placeholders, and the values in that order.
    pub(crate) fn render(&self) -> (String, Vec<Value>) {
        let mut sql = String::new();
        let mut params = Vec::new();
        for part in &self.0 {
            match part {
                Part::Sql(s) => sql.push_str(s),
                Part::Param(v) => {
                    params.push(v.clone());
                    sql.push('$');
                    sql.push_str(&params.len().to_string());
                }
            }
        }
        (sql, params)
    }
}

/// A column of model `M` holding Rust type `T`. The `Model` derive makes one constant per field,
/// named after it in capitals (`User::EMAIL`).
pub struct Column<M, T> {
    name: &'static str,
    _types: PhantomData<fn() -> (M, T)>,
}

impl<M, T> Clone for Column<M, T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<M, T> Copy for Column<M, T> {}

impl<M, T> std::fmt::Debug for Column<M, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Column").field(&self.name).finish()
    }
}

impl<M, T> Column<M, T> {
    /// The column named `name`. The derive calls this; you rarely need to.
    #[must_use]
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            _types: PhantomData,
        }
    }

    /// The same column, seen as nullable: to compare a key with a foreign key that may be NULL,
    /// as in `Team::ID.nullable().eq_col(Player::TEAM_ID)`.
    #[must_use]
    pub const fn nullable(self) -> Column<M, Option<T>> {
        Column::new(self.name)
    }

    /// The column's name, unquoted.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        self.name
    }
}

impl<M: Model, T> Column<M, T> {
    /// `"table"."column"`.
    pub(crate) fn qualified(&self) -> String {
        format!("{}.{}", quote_name(M::TABLE), quote_ident(self.name))
    }

    fn compare<V: Into<T>>(self, op: &str, v: V) -> Expr
    where
        T: Into<Value>,
    {
        let mut f = Fragment::default();
        f.sql(format!("{} {op} ", self.qualified()))
            .param(v.into().into());
        Expr(f)
    }

    /// `column = value`. For NULL use [`Column::is_null`]: `= NULL` matches nothing.
    pub fn eq<V: Into<T>>(self, v: V) -> Expr
    where
        T: Into<Value>,
    {
        self.compare("=", v)
    }

    /// `column <> value`.
    pub fn ne<V: Into<T>>(self, v: V) -> Expr
    where
        T: Into<Value>,
    {
        self.compare("<>", v)
    }

    /// `column > value`.
    pub fn gt<V: Into<T>>(self, v: V) -> Expr
    where
        T: Into<Value>,
    {
        self.compare(">", v)
    }

    /// `column >= value`.
    pub fn gte<V: Into<T>>(self, v: V) -> Expr
    where
        T: Into<Value>,
    {
        self.compare(">=", v)
    }

    /// `column < value`.
    pub fn lt<V: Into<T>>(self, v: V) -> Expr
    where
        T: Into<Value>,
    {
        self.compare("<", v)
    }

    /// `column <= value`.
    pub fn lte<V: Into<T>>(self, v: V) -> Expr
    where
        T: Into<Value>,
    {
        self.compare("<=", v)
    }

    /// `column LIKE pattern` (`%` any run, `_` one character).
    #[must_use]
    pub fn like(self, pattern: &str) -> Expr {
        let mut f = Fragment::default();
        f.sql(format!("{} LIKE ", self.qualified()))
            .param(Value::Text(pattern.to_owned()));
        Expr(f)
    }

    /// `column ILIKE pattern`, ignoring case.
    #[must_use]
    pub fn ilike(self, pattern: &str) -> Expr {
        let mut f = Fragment::default();
        f.sql(format!("{} ILIKE ", self.qualified()))
            .param(Value::Text(pattern.to_owned()));
        Expr(f)
    }

    /// `column BETWEEN low AND high`.
    pub fn between<V: Into<T>>(self, low: V, high: V) -> Expr
    where
        T: Into<Value>,
    {
        let mut f = Fragment::default();
        f.sql(format!("{} BETWEEN ", self.qualified()))
            .param(low.into().into())
            .sql(" AND ")
            .param(high.into().into());
        Expr(f)
    }

    /// `column IN (…)`. An empty list matches no row.
    pub fn is_in<V: Into<T>>(self, values: impl IntoIterator<Item = V>) -> Expr
    where
        T: Into<Value>,
    {
        self.list("IN", "FALSE", values)
    }

    /// `column NOT IN (…)`. An empty list matches every row.
    pub fn not_in<V: Into<T>>(self, values: impl IntoIterator<Item = V>) -> Expr
    where
        T: Into<Value>,
    {
        self.list("NOT IN", "TRUE", values)
    }

    fn list<V: Into<T>>(self, op: &str, empty: &str, values: impl IntoIterator<Item = V>) -> Expr
    where
        T: Into<Value>,
    {
        let values: Vec<Value> = values.into_iter().map(|v| v.into().into()).collect();
        let mut f = Fragment::default();
        if values.is_empty() {
            f.sql(empty);
            return Expr(f);
        }
        f.sql(format!("{} {op} (", self.qualified()));
        for (i, v) in values.into_iter().enumerate() {
            if i > 0 {
                f.sql(", ");
            }
            f.param(v);
        }
        f.sql(")");
        Expr(f)
    }

    /// `column IS NULL`.
    #[must_use]
    pub fn is_null(self) -> Expr {
        let mut f = Fragment::default();
        f.sql(format!("{} IS NULL", self.qualified()));
        Expr(f)
    }

    /// `column IS NOT NULL`.
    #[must_use]
    pub fn is_not_null(self) -> Expr {
        let mut f = Fragment::default();
        f.sql(format!("{} IS NOT NULL", self.qualified()));
        Expr(f)
    }

    /// `column = other` across two models, for a join. Both columns hold the same Rust type.
    #[must_use]
    pub fn eq_col<N: Model>(self, other: Column<N, T>) -> Expr {
        let mut f = Fragment::default();
        f.sql(format!("{} = {}", self.qualified(), other.qualified()));
        Expr(f)
    }

    /// Sort by this column, smallest first.
    #[must_use]
    pub fn asc(self) -> Order {
        Order(format!("{} ASC", self.qualified()))
    }

    /// Sort by this column, largest first.
    #[must_use]
    pub fn desc(self) -> Order {
        Order(format!("{} DESC", self.qualified()))
    }
}

/// A condition for `WHERE` or a join's `ON`. Combine them with [`Expr::and`], [`Expr::or`] and
/// [`Expr::not`].
#[derive(Debug, Clone, PartialEq)]
pub struct Expr(pub(crate) Fragment);

impl Expr {
    /// Raw SQL with `?` marking each parameter in `params`, in order: the escape hatch for what the
    /// typed columns do not cover. `?` is the only marker; write the SQL without other `?`s.
    ///
    /// # Errors
    /// [`Error::Usage`](crate::Error::Usage) when the number of `?`s and of `params` differ.
    pub fn raw(sql: &str, params: Vec<Value>) -> crate::Result<Self> {
        let pieces: Vec<&str> = sql.split('?').collect();
        if pieces.len() - 1 != params.len() {
            return Err(crate::Error::Usage(format!(
                "Expr::raw: {} markers for {} parameters",
                pieces.len() - 1,
                params.len()
            )));
        }
        let mut f = Fragment::default();
        let mut params = params.into_iter();
        for (i, piece) in pieces.iter().enumerate() {
            if i > 0 {
                f.param(params.next().unwrap_or(Value::Null));
            }
            f.sql(*piece);
        }
        Ok(Self(f))
    }

    fn join(self, op: &str, other: Expr) -> Expr {
        let mut f = Fragment::default();
        f.sql("(")
            .append(&self.0)
            .sql(format!(") {op} ("))
            .append(&other.0)
            .sql(")");
        Expr(f)
    }

    /// Both conditions.
    #[must_use]
    pub fn and(self, other: Expr) -> Expr {
        self.join("AND", other)
    }

    /// Either condition.
    #[must_use]
    pub fn or(self, other: Expr) -> Expr {
        self.join("OR", other)
    }

    /// The opposite condition.
    #[must_use]
    #[allow(clippy::should_implement_trait)]
    pub fn not(self) -> Expr {
        let mut f = Fragment::default();
        f.sql("NOT (").append(&self.0).sql(")");
        Expr(f)
    }
}

/// A sort key for `ORDER BY`, from [`Column::asc`] or [`Column::desc`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Order(pub(crate) String);
