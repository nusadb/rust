//! A lightweight, native query-builder ORM over [`Connection`] (and, with the `async` feature,
//! [`AsyncConnection`](crate::AsyncConnection)). It emits NusaDB's own SQL (double-quoted
//! identifiers, `$n` parameters, constant `LIMIT`/`OFFSET`, `RETURNING *`) and decodes rows into
//! user types via [`FromRow`].
//!
//! [`Select`] covers projection (`columns`/`select_raw`/`distinct`), joins (`inner_join`/
//! `left_join`/`right_join`/`full_join`/`cross_join`), `group_by` + `having`, `order_by`,
//! `limit`/`offset`, set operations (`union`/`union_all`/`intersect`/`except`), and the aggregate
//! terminals (`count`/`sum`/`avg`/`min`/`max`). [`Select`], [`Update`] and [`Delete`] share the
//! predicates `filter`/`gt`/`gte`/`lt`/`lte`/`ne`/`like`/`ilike`/`between`/`is_null`/`is_not_null`/
//! `where_in`/`where_not_in`/`where_raw`. [`Insert`] adds `ON CONFLICT` handling.
//!
//! Table and column names may be qualified: `app.users` and `users.id` quote each part on its own.
//! Wrap a part in double quotes to keep a dot inside it (`"odd.name"`). It is a thin convenience
//! layer; drop to raw SQL any time with [`Connection::query`] / [`Connection::query_params`].

use crate::connection::{Connection, QueryResult, Row};
use crate::error::{Error, Result};
use crate::value::{ToSql, Value};

/// Convert common Rust values into a [`Value`] for the builders' parameter lists.
macro_rules! value_from {
    ($($t:ty => $variant:expr),* $(,)?) => {$(
        impl From<$t> for Value {
            fn from(v: $t) -> Self { $variant(v) }
        }
    )*};
}
value_from! {
    bool => Value::Bool,
    i64 => Value::Int,
    f64 => Value::Float,
    String => Value::Text,
    Vec<u8> => Value::Bytes,
}

macro_rules! value_from_int {
    ($($t:ty),*) => {$(
        impl From<$t> for Value {
            fn from(v: $t) -> Self { Self::Int(i64::from(v)) }
        }
    )*};
}
value_from_int!(i8, i16, i32, u8, u16, u32);

impl From<u64> for Value {
    /// An `INT`, or a `NUMERIC` past `i64::MAX` so it is never wrapped.
    fn from(v: u64) -> Self {
        i64::try_from(v).map_or_else(|_| Self::Numeric(v.to_string()), Self::Int)
    }
}
impl From<f32> for Value {
    fn from(v: f32) -> Self {
        Self::Float(f64::from(v))
    }
}
impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Self::Text(v.to_owned())
    }
}
impl From<&[u8]> for Value {
    fn from(v: &[u8]) -> Self {
        Self::Bytes(v.to_vec())
    }
}
impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        v.map_or(Self::Null, Into::into)
    }
}

/// A value of a type whose text rendering cannot fail, as the [`Value`] it binds as.
#[cfg(any(
    feature = "chrono",
    feature = "uuid",
    feature = "decimal",
    feature = "json"
))]
fn typed_value<T: ToSql>(v: &T) -> Value {
    let Some(text) = v.to_sql_text() else {
        return Value::Null;
    };
    let text = String::from_utf8_lossy(&text).into_owned();
    match v.type_tag() {
        crate::TypeTag::Numeric => Value::Numeric(text),
        tag => Value::Typed { tag, text },
    }
}

macro_rules! value_from_typed {
    ($feature:literal; $($t:ty),*) => {$(
        #[cfg(feature = $feature)]
        impl From<$t> for Value {
            fn from(v: $t) -> Self { typed_value(&v) }
        }
    )*};
}
value_from_typed!("chrono"; chrono::NaiveDate, chrono::NaiveTime, chrono::NaiveDateTime,
    chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::FixedOffset>);
value_from_typed!("uuid"; uuid::Uuid);
value_from_typed!("decimal"; rust_decimal::Decimal);
value_from_typed!("json"; serde_json::Value);

/// Map a result [`Row`] into a Rust value. Implement this for your structs (or use
/// [`QueryResult`]/[`Row`] directly).
pub trait FromRow: Sized {
    /// Build `Self` from a row, or fail with a conversion error.
    fn from_row(row: &Row) -> Result<Self>;
}

/// Quote an SQL identifier (double-quote, doubling any embedded quote).
#[must_use]
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quote a possibly qualified name (`schema.table`, `table.column`): each `.`-separated part is
/// quoted on its own. A part written in double quotes is kept as written, so `"odd.name"` stays one
/// identifier. A quoted part that is never closed makes the whole name one identifier, so the
/// output is always balanced, whatever the input.
#[must_use]
pub fn quote_name(name: &str) -> String {
    split_name(name).unwrap_or_else(|| quote_ident(name))
}

/// [`quote_name`]'s split, or `None` when a quoted part is not closed.
fn split_name(name: &str) -> Option<String> {
    let mut out = String::with_capacity(name.len() + 4);
    let mut chars = name.chars().peekable();
    loop {
        if chars.peek() == Some(&'"') {
            // A quoted part: copy it through its closing quote (`""` is an escaped quote).
            out.push(chars.next().unwrap_or('"'));
            let mut closed = false;
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        out.push(chars.next().unwrap_or('"'));
                    } else {
                        closed = true;
                        break;
                    }
                }
            }
            if !closed {
                return None;
            }
        } else {
            let mut part = String::new();
            while let Some(&c) = chars.peek() {
                if c == '.' {
                    break;
                }
                part.push(c);
                chars.next();
            }
            out.push_str(&quote_ident(&part));
        }
        match chars.next() {
            Some('.') => out.push('.'),
            Some(c) => {
                // Text after a quoted part: keep it in the same identifier rather than drop it.
                let rest: String = std::iter::once(c).chain(chars).collect();
                out.push_str(&quote_ident(&rest));
                return Some(out);
            }
            None => return Some(out),
        }
    }
}

/// The last part of a possibly qualified name, quoted (`users.id` becomes `"id"`).
fn unqualified(name: &str) -> String {
    let quoted = quote_name(name);
    let mut in_quotes = false;
    let mut start = 0;
    for (i, c) in quoted.char_indices() {
        match c {
            '"' => in_quotes = !in_quotes,
            '.' if !in_quotes => start = i + 1,
            _ => {}
        }
    }
    quoted[start..].to_owned()
}

/// Coerce a scalar [`Value`] to `f64` for the numeric aggregate terminals. `avg` may come back as
/// `NUMERIC` (a string-backed value) rather than a native `FLOAT`, so fall back to parsing its text.
fn value_to_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Float(n) => Some(*n),
        Value::Int(n) => Some(*n as f64),
        _ => v.as_str().and_then(|s| s.parse::<f64>().ok()),
    }
}

/// Shift every `$n` placeholder in `sql` up by `offset`, so a set-operation operand's parameters
/// can follow the outer query's in the combined statement.
fn shift_placeholders(sql: &str, offset: usize) -> String {
    if offset == 0 {
        return sql.to_owned();
    }
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    // Inside a '...' literal or a "..." identifier (a doubled quote closes and reopens it, which
    // leaves the state as it should be): `$n` there is text, not a placeholder.
    let mut quote: Option<char> = None;
    while let Some(c) = chars.next() {
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
            out.push(c);
            continue;
        }
        if c == '\'' || c == '"' {
            quote = Some(c);
            out.push(c);
        } else if c == '$' && chars.peek().is_some_and(char::is_ascii_digit) {
            let mut num = String::new();
            while let Some(&d) = chars.peek() {
                if d.is_ascii_digit() {
                    num.push(d);
                    chars.next();
                } else {
                    break;
                }
            }
            let n: usize = num.parse().unwrap_or(0);
            out.push('$');
            out.push_str(&(n + offset).to_string());
        } else {
            out.push(c);
        }
    }
    out
}

fn param_refs(params: &[Value]) -> Vec<&dyn ToSql> {
    params.iter().map(|v| v as &dyn ToSql).collect()
}

fn run(conn: &mut Connection, sql: &str, params: &[Value]) -> Result<QueryResult> {
    if params.is_empty() {
        conn.query(sql)
    } else {
        conn.query_params(sql, &param_refs(params))
    }
}

#[cfg(feature = "async")]
async fn run_async(
    conn: &mut crate::AsyncConnection,
    sql: &str,
    params: &[Value],
) -> Result<QueryResult> {
    if params.is_empty() {
        conn.query(sql).await
    } else {
        conn.query_params(sql, &param_refs(params)).await
    }
}

/// The predicates shared by [`Select`], [`Update`] and [`Delete`]: each adds an ANDed `WHERE`
/// term, binding its values as parameters.
macro_rules! predicates {
    ($t:ty) => {
        impl $t {
            /// `column = value` (ANDed).
            #[must_use]
            pub fn filter(self, column: &str, value: impl Into<Value>) -> Self {
                self.cmp(column, "=", value)
            }

            /// `column > value` (ANDed).
            #[must_use]
            pub fn gt(self, column: &str, value: impl Into<Value>) -> Self {
                self.cmp(column, ">", value)
            }

            /// `column >= value` (ANDed).
            #[must_use]
            pub fn gte(self, column: &str, value: impl Into<Value>) -> Self {
                self.cmp(column, ">=", value)
            }

            /// `column < value` (ANDed).
            #[must_use]
            pub fn lt(self, column: &str, value: impl Into<Value>) -> Self {
                self.cmp(column, "<", value)
            }

            /// `column <= value` (ANDed).
            #[must_use]
            pub fn lte(self, column: &str, value: impl Into<Value>) -> Self {
                self.cmp(column, "<=", value)
            }

            /// `column <> value` (not equal, ANDed).
            #[must_use]
            pub fn ne(self, column: &str, value: impl Into<Value>) -> Self {
                self.cmp(column, "<>", value)
            }

            /// `column LIKE pattern` (ANDed).
            #[must_use]
            pub fn like(self, column: &str, pattern: impl Into<Value>) -> Self {
                self.cmp(column, "LIKE", pattern)
            }

            /// `column ILIKE pattern` (case-insensitive `LIKE`, ANDed).
            #[must_use]
            pub fn ilike(self, column: &str, pattern: impl Into<Value>) -> Self {
                self.cmp(column, "ILIKE", pattern)
            }

            /// `column BETWEEN low AND high` (inclusive, ANDed).
            #[must_use]
            pub fn between(
                mut self,
                column: &str,
                low: impl Into<Value>,
                high: impl Into<Value>,
            ) -> Self {
                self.params.push(low.into());
                let lo = self.params.len();
                self.params.push(high.into());
                let hi = self.params.len();
                self.wheres
                    .push(format!("{} BETWEEN ${lo} AND ${hi}", quote_name(column)));
                self
            }

            /// `column IS NULL` (ANDed).
            #[must_use]
            pub fn is_null(mut self, column: &str) -> Self {
                self.wheres.push(format!("{} IS NULL", quote_name(column)));
                self
            }

            /// `column IS NOT NULL` (ANDed).
            #[must_use]
            pub fn is_not_null(mut self, column: &str) -> Self {
                self.wheres
                    .push(format!("{} IS NOT NULL", quote_name(column)));
                self
            }

            /// `column IN (values...)` (ANDed). An empty list matches nothing (renders `FALSE`).
            #[must_use]
            pub fn where_in<V: Into<Value> + Clone>(self, column: &str, values: &[V]) -> Self {
                self.in_list(column, "IN", "FALSE", values)
            }

            /// `column NOT IN (values...)` (ANDed). An empty list excludes nothing (renders `TRUE`).
            #[must_use]
            pub fn where_not_in<V: Into<Value> + Clone>(self, column: &str, values: &[V]) -> Self {
                self.in_list(column, "NOT IN", "TRUE", values)
            }

            /// A raw predicate fragment (ANDed) with its own params, appended after the existing
            /// ones: number its placeholders to follow the parameters added so far.
            #[must_use]
            pub fn where_raw(mut self, fragment: &str, params: &[Value]) -> Self {
                self.wheres.push(fragment.to_owned());
                self.params.extend_from_slice(params);
                self
            }

            fn cmp(mut self, column: &str, op: &str, value: impl Into<Value>) -> Self {
                self.params.push(value.into());
                self.wheres.push(format!(
                    "{} {op} ${}",
                    quote_name(column),
                    self.params.len()
                ));
                self
            }

            fn in_list<V: Into<Value> + Clone>(
                mut self,
                column: &str,
                op: &str,
                empty: &str,
                values: &[V],
            ) -> Self {
                if values.is_empty() {
                    self.wheres.push(empty.to_owned());
                    return self;
                }
                let mut placeholders = Vec::with_capacity(values.len());
                for v in values {
                    self.params.push(v.clone().into());
                    placeholders.push(format!("${}", self.params.len()));
                }
                self.wheres.push(format!(
                    "{} {op} ({})",
                    quote_name(column),
                    placeholders.join(", ")
                ));
                self
            }
        }
    };
}

/// Append ` WHERE a AND b ...` when there are terms.
fn push_where(sql: &mut String, wheres: &[String]) {
    if !wheres.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&wheres.join(" AND "));
    }
}

/// `SELECT` builder.
#[derive(Debug, Clone)]
pub struct Select {
    table: String,
    columns: Vec<String>,
    distinct: bool,
    joins: Vec<String>,
    wheres: Vec<String>,
    params: Vec<Value>,
    group_by: Vec<String>,
    having: Vec<String>,
    set_ops: Vec<(&'static str, Box<Select>)>,
    order: Vec<String>,
    limit: Option<i64>,
    offset: Option<i64>,
}

predicates!(Select);

impl Select {
    /// Start a `SELECT * FROM table`.
    #[must_use]
    pub fn from(table: &str) -> Self {
        Self {
            table: table.to_owned(),
            columns: Vec::new(),
            distinct: false,
            joins: Vec::new(),
            wheres: Vec::new(),
            params: Vec::new(),
            group_by: Vec::new(),
            having: Vec::new(),
            set_ops: Vec::new(),
            order: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    /// Restrict the projection to these columns (default `*`). Each name is quoted.
    #[must_use]
    pub fn columns(mut self, cols: &[&str]) -> Self {
        self.columns = cols.iter().map(|c| quote_name(c)).collect();
        self
    }

    /// Project raw SQL expressions verbatim (no quoting), for aggregates and computed columns under
    /// `GROUP BY`, e.g. `.select_raw(&["category", "count(*) AS n"])`.
    #[must_use]
    pub fn select_raw(mut self, exprs: &[&str]) -> Self {
        self.columns = exprs.iter().map(|e| (*e).to_owned()).collect();
        self
    }

    /// Emit `SELECT DISTINCT` so duplicate result rows are collapsed.
    #[must_use]
    pub fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }

    /// Add an `INNER JOIN <table> ON <on>`. The `on` fragment is raw SQL: reference columns with
    /// table-qualified, quoted identifiers (e.g. `"orders"."user_id" = "users"."id"`) to avoid
    /// ambiguity, and pair with [`Select::columns`] to project specific columns when both sides
    /// share a name.
    #[must_use]
    pub fn inner_join(self, table: &str, on: &str) -> Self {
        self.join("INNER", table, on)
    }

    /// Add a `LEFT JOIN <table> ON <on>` (see [`Select::inner_join`] for the `on` form).
    #[must_use]
    pub fn left_join(self, table: &str, on: &str) -> Self {
        self.join("LEFT", table, on)
    }

    /// Add a `RIGHT JOIN <table> ON <on>` (see [`Select::inner_join`] for the `on` form).
    #[must_use]
    pub fn right_join(self, table: &str, on: &str) -> Self {
        self.join("RIGHT", table, on)
    }

    /// Add a `FULL JOIN <table> ON <on>` (see [`Select::inner_join`] for the `on` form).
    #[must_use]
    pub fn full_join(self, table: &str, on: &str) -> Self {
        self.join("FULL", table, on)
    }

    /// Add a `CROSS JOIN <table>` (cartesian product; no `ON` clause).
    #[must_use]
    pub fn cross_join(mut self, table: &str) -> Self {
        self.joins.push(format!("CROSS JOIN {}", quote_name(table)));
        self
    }

    fn join(mut self, kind: &str, table: &str, on: &str) -> Self {
        self.joins
            .push(format!("{kind} JOIN {} ON {on}", quote_name(table)));
        self
    }

    /// Order by a column (ascending unless `desc`).
    #[must_use]
    pub fn order_by(mut self, column: &str, desc: bool) -> Self {
        self.order.push(format!(
            "{} {}",
            quote_name(column),
            if desc { "DESC" } else { "ASC" }
        ));
        self
    }

    /// Limit the result (inlined as a constant; the server requires a constant `LIMIT`).
    #[must_use]
    pub fn limit(mut self, n: i64) -> Self {
        self.limit = Some(n);
        self
    }

    /// Skip the first `n` rows (inlined as a constant; the server requires a constant `OFFSET`).
    #[must_use]
    pub fn offset(mut self, n: i64) -> Self {
        self.offset = Some(n);
        self
    }

    /// Group rows by these columns (`GROUP BY`). Each name is quoted; pair with
    /// [`Select::select_raw`] to project the grouping columns and their aggregates.
    #[must_use]
    pub fn group_by(mut self, cols: &[&str]) -> Self {
        self.group_by = cols.iter().map(|c| quote_name(c)).collect();
        self
    }

    /// Add a `HAVING` predicate over the grouped rows (ANDed). The `fragment` is raw SQL (it usually
    /// references an aggregate, e.g. `count(*) > $1`); its own params are appended after the
    /// `WHERE` params, so call this after the `WHERE` builders.
    #[must_use]
    pub fn having(mut self, fragment: &str, params: &[Value]) -> Self {
        self.having.push(fragment.to_owned());
        self.params.extend_from_slice(params);
        self
    }

    /// Combine with another query via `UNION` (duplicate rows removed). `ORDER BY`/`LIMIT`/`OFFSET`
    /// on `self` apply to the whole combined result; on `other` they are not used.
    #[must_use]
    pub fn union(self, other: Select) -> Self {
        self.set_op("UNION", other)
    }

    /// Combine with another query via `UNION ALL` (duplicates kept).
    #[must_use]
    pub fn union_all(self, other: Select) -> Self {
        self.set_op("UNION ALL", other)
    }

    /// Rows present in both queries (`INTERSECT`).
    #[must_use]
    pub fn intersect(self, other: Select) -> Self {
        self.set_op("INTERSECT", other)
    }

    /// Rows in `self` but not in `other` (`EXCEPT`).
    #[must_use]
    pub fn except(self, other: Select) -> Self {
        self.set_op("EXCEPT", other)
    }

    fn set_op(mut self, op: &'static str, other: Select) -> Self {
        self.set_ops.push((op, Box::new(other)));
        self
    }

    /// Append ` FROM <table>`, every join, and the `WHERE` clause to `sql`.
    fn push_from_where(&self, sql: &mut String) {
        sql.push_str(" FROM ");
        sql.push_str(&quote_name(&self.table));
        for join in &self.joins {
            sql.push(' ');
            sql.push_str(join);
        }
        push_where(sql, &self.wheres);
    }

    /// Render the core `SELECT ... FROM ... WHERE ... GROUP BY ... HAVING ...` (no set operations,
    /// `ORDER BY`, `LIMIT` or `OFFSET`): the operand form used inside a set operation.
    fn build_core(&self) -> (String, Vec<Value>) {
        let cols = if self.columns.is_empty() {
            "*".to_owned()
        } else {
            self.columns.join(", ")
        };
        let mut sql = if self.distinct {
            format!("SELECT DISTINCT {cols}")
        } else {
            format!("SELECT {cols}")
        };
        self.push_from_where(&mut sql);
        if !self.group_by.is_empty() {
            sql.push_str(" GROUP BY ");
            sql.push_str(&self.group_by.join(", "));
        }
        if !self.having.is_empty() {
            sql.push_str(" HAVING ");
            sql.push_str(&self.having.join(" AND "));
        }
        (sql, self.params.clone())
    }

    /// The core query with its set operations, before `ORDER BY`/`LIMIT`/`OFFSET`.
    fn build_combined(&self) -> (String, Vec<Value>) {
        let (mut sql, mut params) = self.build_core();
        for (op, rhs) in &self.set_ops {
            let (rhs_sql, rhs_params) = rhs.build_combined();
            sql.push(' ');
            sql.push_str(op);
            sql.push(' ');
            sql.push_str(&shift_placeholders(&rhs_sql, params.len()));
            params.extend(rhs_params);
        }
        (sql, params)
    }

    /// Render to `(sql, params)`.
    #[must_use]
    pub fn build(&self) -> (String, Vec<Value>) {
        let (mut sql, params) = self.build_combined();
        if !self.order.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&self.order.join(", "));
        }
        if let Some(n) = self.limit {
            sql.push_str(&format!(" LIMIT {n}"));
        }
        if let Some(n) = self.offset {
            sql.push_str(&format!(" OFFSET {n}"));
        }
        (sql, params)
    }

    /// The SQL of an aggregate over this query's rows. A plain query aggregates its table under its
    /// joins and `WHERE`; one with `DISTINCT`, `GROUP BY`, `HAVING` or set operations is aggregated
    /// over its result rows (so `count` counts groups or distinct rows). `ORDER BY`, `LIMIT` and
    /// `OFFSET` are not applied.
    fn aggregate_sql(&self, func: &str, column: Option<&str>) -> (String, Vec<Value>) {
        let grouped = self.distinct
            || !self.group_by.is_empty()
            || !self.having.is_empty()
            || !self.set_ops.is_empty();
        if grouped {
            let arg = column.map_or_else(|| "*".to_owned(), unqualified);
            let (inner, params) = self.build_combined();
            (
                format!("SELECT {func}({arg}) FROM ({inner}) AS \"nusadb_rows\""),
                params,
            )
        } else {
            let arg = column.map_or_else(|| "*".to_owned(), quote_name);
            let mut sql = format!("SELECT {func}({arg})");
            self.push_from_where(&mut sql);
            (sql, self.params.clone())
        }
    }

    /// Execute and return the raw [`QueryResult`].
    pub fn fetch(&self, conn: &mut Connection) -> Result<QueryResult> {
        let (sql, params) = self.build();
        run(conn, &sql, &params)
    }

    /// Execute and map every row into `T`.
    pub fn fetch_as<T: FromRow>(&self, conn: &mut Connection) -> Result<Vec<T>> {
        rows_as(&self.fetch(conn)?)
    }

    /// Execute, returning the first row mapped into `T`, or `None`.
    pub fn fetch_one<T: FromRow>(&self, conn: &mut Connection) -> Result<Option<T>> {
        first_as(&self.fetch(conn)?)
    }

    fn aggregate(
        &self,
        func: &str,
        column: Option<&str>,
        conn: &mut Connection,
    ) -> Result<Option<Value>> {
        let (sql, params) = self.aggregate_sql(func, column);
        Ok(scalar(&run(conn, &sql, &params)?))
    }

    /// Count the rows the query returns, without `ORDER BY`/`LIMIT`/`OFFSET`. For a query with
    /// `DISTINCT`, `GROUP BY`, `HAVING` or set operations, that is its distinct rows or groups.
    pub fn count(&self, conn: &mut Connection) -> Result<i64> {
        Ok(count_of(self.aggregate("count", None, conn)?))
    }

    /// Sum of `column` (`SELECT sum(column)`), or `None` when there are no matching rows.
    pub fn sum(&self, column: &str, conn: &mut Connection) -> Result<Option<Value>> {
        self.aggregate("sum", Some(column), conn)
    }

    /// Arithmetic mean of `column` (`SELECT avg(column)`), or `None` when there are no matching rows.
    pub fn avg(&self, column: &str, conn: &mut Connection) -> Result<Option<f64>> {
        Ok(self
            .aggregate("avg", Some(column), conn)?
            .and_then(|v| value_to_f64(&v)))
    }

    /// Minimum of `column` (`SELECT min(column)`), or `None` when there are no matching rows.
    pub fn min(&self, column: &str, conn: &mut Connection) -> Result<Option<Value>> {
        self.aggregate("min", Some(column), conn)
    }

    /// Maximum of `column` (`SELECT max(column)`), or `None` when there are no matching rows.
    pub fn max(&self, column: &str, conn: &mut Connection) -> Result<Option<Value>> {
        self.aggregate("max", Some(column), conn)
    }
}

/// The async terminals (feature `async`): the same queries over an
/// [`AsyncConnection`](crate::AsyncConnection).
#[cfg(feature = "async")]
impl Select {
    /// [`Select::fetch`] on an async connection.
    pub async fn fetch_async(&self, conn: &mut crate::AsyncConnection) -> Result<QueryResult> {
        let (sql, params) = self.build();
        run_async(conn, &sql, &params).await
    }

    /// [`Select::fetch_as`] on an async connection.
    pub async fn fetch_as_async<T: FromRow>(
        &self,
        conn: &mut crate::AsyncConnection,
    ) -> Result<Vec<T>> {
        rows_as(&self.fetch_async(conn).await?)
    }

    /// [`Select::fetch_one`] on an async connection.
    pub async fn fetch_one_async<T: FromRow>(
        &self,
        conn: &mut crate::AsyncConnection,
    ) -> Result<Option<T>> {
        first_as(&self.fetch_async(conn).await?)
    }

    async fn aggregate_async(
        &self,
        func: &str,
        column: Option<&str>,
        conn: &mut crate::AsyncConnection,
    ) -> Result<Option<Value>> {
        let (sql, params) = self.aggregate_sql(func, column);
        Ok(scalar(&run_async(conn, &sql, &params).await?))
    }

    /// [`Select::count`] on an async connection.
    pub async fn count_async(&self, conn: &mut crate::AsyncConnection) -> Result<i64> {
        Ok(count_of(self.aggregate_async("count", None, conn).await?))
    }

    /// [`Select::sum`] on an async connection.
    pub async fn sum_async(
        &self,
        column: &str,
        conn: &mut crate::AsyncConnection,
    ) -> Result<Option<Value>> {
        self.aggregate_async("sum", Some(column), conn).await
    }

    /// [`Select::avg`] on an async connection.
    pub async fn avg_async(
        &self,
        column: &str,
        conn: &mut crate::AsyncConnection,
    ) -> Result<Option<f64>> {
        Ok(self
            .aggregate_async("avg", Some(column), conn)
            .await?
            .and_then(|v| value_to_f64(&v)))
    }

    /// [`Select::min`] on an async connection.
    pub async fn min_async(
        &self,
        column: &str,
        conn: &mut crate::AsyncConnection,
    ) -> Result<Option<Value>> {
        self.aggregate_async("min", Some(column), conn).await
    }

    /// [`Select::max`] on an async connection.
    pub async fn max_async(
        &self,
        column: &str,
        conn: &mut crate::AsyncConnection,
    ) -> Result<Option<Value>> {
        self.aggregate_async("max", Some(column), conn).await
    }
}

fn rows_as<T: FromRow>(result: &QueryResult) -> Result<Vec<T>> {
    result.rows.iter().map(T::from_row).collect()
}

fn first_as<T: FromRow>(result: &QueryResult) -> Result<Option<T>> {
    result.rows.first().map(T::from_row).transpose()
}

/// The single cell of an aggregate's result, `None` when it is `NULL` (e.g. `min` over no rows).
fn scalar(result: &QueryResult) -> Option<Value> {
    result
        .rows
        .first()
        .and_then(|r| r.value(0).cloned())
        .filter(|v| !v.is_null())
}

fn count_of(v: Option<Value>) -> i64 {
    v.and_then(|v| v.as_i64()).unwrap_or(0)
}

/// What an [`Insert`] does when a row conflicts with a unique key.
#[derive(Debug, Clone)]
enum OnConflict {
    Nothing {
        target: Vec<String>,
    },
    Update {
        target: Vec<String>,
        columns: Vec<String>,
    },
}

/// `INSERT` builder.
#[derive(Debug, Clone)]
pub struct Insert {
    table: String,
    columns: Vec<String>,
    values: Vec<Value>,
    on_conflict: Option<OnConflict>,
    returning: bool,
}

impl Insert {
    /// Start an `INSERT INTO table`. With no [`Insert::set`], the row takes every column's default
    /// (`DEFAULT VALUES`).
    #[must_use]
    pub fn into(table: &str) -> Self {
        Self {
            table: table.to_owned(),
            columns: Vec::new(),
            values: Vec::new(),
            on_conflict: None,
            returning: false,
        }
    }

    /// Set a `column = value` for the inserted row.
    #[must_use]
    pub fn set(mut self, column: &str, value: impl Into<Value>) -> Self {
        self.columns.push(quote_ident(column));
        self.values.push(value.into());
        self
    }

    /// Skip the row when it conflicts with a unique key: on any key when `target` is empty, else
    /// on the key over these columns (`ON CONFLICT ... DO NOTHING`).
    #[must_use]
    pub fn on_conflict_do_nothing(mut self, target: &[&str]) -> Self {
        self.on_conflict = Some(OnConflict::Nothing {
            target: target.iter().map(|c| quote_ident(c)).collect(),
        });
        self
    }

    /// When the row conflicts with the unique key over `target`, update the existing row's
    /// `columns` to the values this insert sets (`ON CONFLICT (target) DO UPDATE SET c =
    /// EXCLUDED.c`).
    #[must_use]
    pub fn on_conflict_update(mut self, target: &[&str], columns: &[&str]) -> Self {
        self.on_conflict = Some(OnConflict::Update {
            target: target.iter().map(|c| quote_ident(c)).collect(),
            columns: columns.iter().map(|c| quote_ident(c)).collect(),
        });
        self
    }

    /// Append `RETURNING *` so the inserted row comes back.
    #[must_use]
    pub fn returning(mut self) -> Self {
        self.returning = true;
        self
    }

    /// Render to `(sql, params)`.
    #[must_use]
    pub fn build(&self) -> (String, Vec<Value>) {
        let mut sql = format!("INSERT INTO {}", quote_name(&self.table));
        if self.columns.is_empty() {
            sql.push_str(" DEFAULT VALUES");
        } else {
            let placeholders: Vec<String> =
                (1..=self.values.len()).map(|i| format!("${i}")).collect();
            sql.push_str(&format!(
                " ({}) VALUES ({})",
                self.columns.join(", "),
                placeholders.join(", ")
            ));
        }
        match &self.on_conflict {
            None => {}
            Some(OnConflict::Nothing { target }) => {
                sql.push_str(" ON CONFLICT");
                if !target.is_empty() {
                    sql.push_str(&format!(" ({})", target.join(", ")));
                }
                sql.push_str(" DO NOTHING");
            }
            Some(OnConflict::Update { target, columns }) => {
                let sets: Vec<String> = columns
                    .iter()
                    .map(|c| format!("{c} = EXCLUDED.{c}"))
                    .collect();
                sql.push_str(&format!(
                    " ON CONFLICT ({}) DO UPDATE SET {}",
                    target.join(", "),
                    sets.join(", ")
                ));
            }
        }
        if self.returning {
            sql.push_str(" RETURNING *");
        }
        (sql, self.values.clone())
    }

    /// An `ON CONFLICT ... DO UPDATE` needs a key and at least one column to update.
    fn check(&self) -> Result<()> {
        if let Some(OnConflict::Update { target, columns }) = &self.on_conflict {
            if target.is_empty() || columns.is_empty() {
                return Err(Error::Config(
                    "on_conflict_update needs the key columns and at least one column to update"
                        .to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Execute; returns the [`QueryResult`] (rows present when `RETURNING *` was set).
    pub fn run(&self, conn: &mut Connection) -> Result<QueryResult> {
        self.check()?;
        let (sql, params) = self.build();
        run(conn, &sql, &params)
    }

    /// [`Insert::run`] on an async connection (feature `async`).
    #[cfg(feature = "async")]
    pub async fn run_async(&self, conn: &mut crate::AsyncConnection) -> Result<QueryResult> {
        self.check()?;
        let (sql, params) = self.build();
        run_async(conn, &sql, &params).await
    }
}

/// `UPDATE` builder.
#[derive(Debug, Clone)]
pub struct Update {
    table: String,
    sets: Vec<String>,
    params: Vec<Value>,
    wheres: Vec<String>,
    returning: bool,
}

predicates!(Update);

impl Update {
    /// Start an `UPDATE table`. Without a predicate it updates every row.
    #[must_use]
    pub fn table(table: &str) -> Self {
        Self {
            table: table.to_owned(),
            sets: Vec::new(),
            params: Vec::new(),
            wheres: Vec::new(),
            returning: false,
        }
    }

    /// Set `column = value`.
    #[must_use]
    pub fn set(mut self, column: &str, value: impl Into<Value>) -> Self {
        self.params.push(value.into());
        self.sets
            .push(format!("{} = ${}", quote_ident(column), self.params.len()));
        self
    }

    /// Append `RETURNING *`.
    #[must_use]
    pub fn returning(mut self) -> Self {
        self.returning = true;
        self
    }

    /// Render to `(sql, params)`.
    #[must_use]
    pub fn build(&self) -> (String, Vec<Value>) {
        let mut sql = format!(
            "UPDATE {} SET {}",
            quote_name(&self.table),
            self.sets.join(", ")
        );
        push_where(&mut sql, &self.wheres);
        if self.returning {
            sql.push_str(" RETURNING *");
        }
        (sql, self.params.clone())
    }

    fn check(&self) -> Result<()> {
        if self.sets.is_empty() {
            return Err(Error::Config(
                "an UPDATE needs at least one set(column, value)".to_owned(),
            ));
        }
        Ok(())
    }

    /// Execute; returns the [`QueryResult`].
    pub fn run(&self, conn: &mut Connection) -> Result<QueryResult> {
        self.check()?;
        let (sql, params) = self.build();
        run(conn, &sql, &params)
    }

    /// [`Update::run`] on an async connection (feature `async`).
    #[cfg(feature = "async")]
    pub async fn run_async(&self, conn: &mut crate::AsyncConnection) -> Result<QueryResult> {
        self.check()?;
        let (sql, params) = self.build();
        run_async(conn, &sql, &params).await
    }
}

/// `DELETE` builder.
#[derive(Debug, Clone)]
pub struct Delete {
    table: String,
    wheres: Vec<String>,
    params: Vec<Value>,
    returning: bool,
}

predicates!(Delete);

impl Delete {
    /// Start a `DELETE FROM table`. Without a predicate it deletes every row.
    #[must_use]
    pub fn from(table: &str) -> Self {
        Self {
            table: table.to_owned(),
            wheres: Vec::new(),
            params: Vec::new(),
            returning: false,
        }
    }

    /// Append `RETURNING *`.
    #[must_use]
    pub fn returning(mut self) -> Self {
        self.returning = true;
        self
    }

    /// Render to `(sql, params)`.
    #[must_use]
    pub fn build(&self) -> (String, Vec<Value>) {
        let mut sql = format!("DELETE FROM {}", quote_name(&self.table));
        push_where(&mut sql, &self.wheres);
        if self.returning {
            sql.push_str(" RETURNING *");
        }
        (sql, self.params.clone())
    }

    /// Execute; returns the [`QueryResult`].
    pub fn run(&self, conn: &mut Connection) -> Result<QueryResult> {
        let (sql, params) = self.build();
        run(conn, &sql, &params)
    }

    /// [`Delete::run`] on an async connection (feature `async`).
    #[cfg(feature = "async")]
    pub async fn run_async(&self, conn: &mut crate::AsyncConnection) -> Result<QueryResult> {
        let (sql, params) = self.build();
        run_async(conn, &sql, &params).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_renders_limit_then_offset() {
        let (sql, params) = Select::from("account")
            .filter("active", true)
            .order_by("balance", true)
            .limit(10)
            .offset(20)
            .build();
        assert_eq!(
            sql,
            "SELECT * FROM \"account\" WHERE \"active\" = $1 ORDER BY \"balance\" DESC LIMIT 10 OFFSET 20"
        );
        assert_eq!(params, vec![Value::Bool(true)]);
    }

    #[test]
    fn select_offset_without_limit() {
        let (sql, _) = Select::from("t").offset(5).build();
        assert_eq!(sql, "SELECT * FROM \"t\" OFFSET 5");
    }

    #[test]
    fn select_distinct_projection() {
        let (sql, _) = Select::from("t").distinct().columns(&["city"]).build();
        assert_eq!(sql, "SELECT DISTINCT \"city\" FROM \"t\"");
    }

    #[test]
    fn select_joins_render_between_from_and_where() {
        let (sql, params) = Select::from("orders")
            .columns(&["id"])
            .inner_join("users", "\"orders\".\"user_id\" = \"users\".\"id\"")
            .filter("status", "paid")
            .build();
        assert_eq!(
            sql,
            "SELECT \"id\" FROM \"orders\" INNER JOIN \"users\" ON \"orders\".\"user_id\" = \"users\".\"id\" WHERE \"status\" = $1"
        );
        assert_eq!(params, vec![Value::Text("paid".to_owned())]);
    }

    #[test]
    fn select_left_and_cross_join() {
        let (sql, _) = Select::from("a")
            .left_join("b", "\"a\".\"k\" = \"b\".\"k\"")
            .cross_join("c")
            .build();
        assert_eq!(
            sql,
            "SELECT * FROM \"a\" LEFT JOIN \"b\" ON \"a\".\"k\" = \"b\".\"k\" CROSS JOIN \"c\""
        );
    }

    #[test]
    fn select_comparison_operators_and_params() {
        let (sql, params) = Select::from("t")
            .gt("a", 1_i64)
            .lte("b", 2_i64)
            .ne("c", "x")
            .like("d", "p%")
            .build();
        assert_eq!(
            sql,
            "SELECT * FROM \"t\" WHERE \"a\" > $1 AND \"b\" <= $2 AND \"c\" <> $3 AND \"d\" LIKE $4"
        );
        assert_eq!(
            params,
            vec![
                Value::Int(1),
                Value::Int(2),
                Value::Text("x".to_owned()),
                Value::Text("p%".to_owned()),
            ]
        );
    }

    #[test]
    fn select_in_between_and_null() {
        let (sql, params) = Select::from("t")
            .where_in("id", &[1_i64, 2, 3])
            .between("age", 18_i64, 65)
            .is_null("deleted")
            .build();
        assert_eq!(
            sql,
            "SELECT * FROM \"t\" WHERE \"id\" IN ($1, $2, $3) AND \"age\" BETWEEN $4 AND $5 AND \"deleted\" IS NULL"
        );
        assert_eq!(params.len(), 5);
    }

    #[test]
    fn select_empty_in_lists() {
        let empty: [i64; 0] = [];
        let (sql_in, _) = Select::from("t").where_in("id", &empty).build();
        assert_eq!(sql_in, "SELECT * FROM \"t\" WHERE FALSE");
        let (sql_not, _) = Select::from("t").where_not_in("id", &empty).build();
        assert_eq!(sql_not, "SELECT * FROM \"t\" WHERE TRUE");
    }

    #[test]
    fn select_group_by_having_with_raw_projection() {
        let (sql, params) = Select::from("sales")
            .select_raw(&["region", "sum(amount) AS total"])
            .gt("amount", 0_i64)
            .group_by(&["region"])
            .having("sum(amount) > $2", &[Value::Int(1000)])
            .order_by("region", false)
            .build();
        assert_eq!(
            sql,
            "SELECT region, sum(amount) AS total FROM \"sales\" WHERE \"amount\" > $1 GROUP BY \"region\" HAVING sum(amount) > $2 ORDER BY \"region\" ASC"
        );
        assert_eq!(params, vec![Value::Int(0), Value::Int(1000)]);
    }

    #[test]
    fn select_union_renumbers_right_params() {
        let left = Select::from("a").columns(&["id"]).filter("kind", "x");
        let right = Select::from("b").columns(&["id"]).filter("kind", "y");
        let (sql, params) = left.union(right).order_by("id", false).build();
        assert_eq!(
            sql,
            "SELECT \"id\" FROM \"a\" WHERE \"kind\" = $1 UNION SELECT \"id\" FROM \"b\" WHERE \"kind\" = $2 ORDER BY \"id\" ASC"
        );
        assert_eq!(
            params,
            vec![Value::Text("x".to_owned()), Value::Text("y".to_owned())]
        );
    }

    #[test]
    fn shift_placeholders_only_touches_markers() {
        assert_eq!(
            shift_placeholders("a = $1 AND b = $2", 3),
            "a = $4 AND b = $5"
        );
        assert_eq!(shift_placeholders("no markers", 5), "no markers");
        assert_eq!(shift_placeholders("x = $1", 0), "x = $1");
        assert_eq!(
            shift_placeholders("a = '$1' AND \"$2\" = $1 AND b = 'it''s $1'", 2),
            "a = '$1' AND \"$2\" = $3 AND b = 'it''s $1'"
        );
    }

    #[test]
    fn quote_name_splits_qualified_names() {
        assert_eq!(quote_name("users"), "\"users\"");
        assert_eq!(quote_name("app.users"), "\"app\".\"users\"");
        assert_eq!(quote_name("a.b.c"), "\"a\".\"b\".\"c\"");
        assert_eq!(quote_name("\"odd.name\""), "\"odd.name\"");
        assert_eq!(quote_name("app.\"odd.name\""), "\"app\".\"odd.name\"");
        assert_eq!(quote_name("\"we\"\"ird\".t"), "\"we\"\"ird\".\"t\"");
        assert_eq!(quote_name("say\"hi"), "\"say\"\"hi\"");
        // Unclosed or bare quotes: one identifier, always balanced.
        assert_eq!(quote_name("\"x"), "\"\"\"x\"");
        assert_eq!(quote_name("a.\"x"), "\"a.\"\"x\"");
        assert_eq!(quote_name("\""), "\"\"\"\"");
        assert_eq!(quote_name("\"\""), "\"\"");
        let (sql, _) = Delete::from("t")
            .is_null("\"x")
            .is_null("b; DROP TABLE users; --")
            .build();
        assert_eq!(
            sql,
            "DELETE FROM \"t\" WHERE \"\"\"x\" IS NULL AND \"b; DROP TABLE users; --\" IS NULL"
        );
        assert_eq!(unqualified("users.id"), "\"id\"");
        assert_eq!(unqualified("app.\"odd.name\""), "\"odd.name\"");
    }

    #[test]
    fn qualified_tables_and_columns() {
        let (sql, _) = Select::from("app.users")
            .columns(&["users.id", "name"])
            .filter("users.id", 1_i64)
            .order_by("users.name", false)
            .build();
        assert_eq!(
            sql,
            "SELECT \"users\".\"id\", \"name\" FROM \"app\".\"users\" WHERE \"users\".\"id\" = $1 ORDER BY \"users\".\"name\" ASC"
        );
    }

    #[test]
    fn aggregates_over_grouped_queries_count_the_result_rows() {
        let (sql, _) = Select::from("t")
            .filter("a", 1_i64)
            .aggregate_sql("count", None);
        assert_eq!(sql, "SELECT count(*) FROM \"t\" WHERE \"a\" = $1");
        let (sql, params) = Select::from("t")
            .columns(&["k"])
            .filter("a", 1_i64)
            .group_by(&["k"])
            .order_by("k", false)
            .limit(3)
            .aggregate_sql("count", None);
        assert_eq!(
            sql,
            "SELECT count(*) FROM (SELECT \"k\" FROM \"t\" WHERE \"a\" = $1 GROUP BY \"k\") AS \"nusadb_rows\""
        );
        assert_eq!(params, vec![Value::Int(1)]);
        let (sql, params) = Select::from("a")
            .columns(&["a.v"])
            .filter("k", 1_i64)
            .union(Select::from("b").columns(&["v"]).filter("k", 2_i64))
            .aggregate_sql("sum", Some("a.v"));
        assert_eq!(
            sql,
            "SELECT sum(\"v\") FROM (SELECT \"a\".\"v\" FROM \"a\" WHERE \"k\" = $1 UNION SELECT \"v\" FROM \"b\" WHERE \"k\" = $2) AS \"nusadb_rows\""
        );
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn insert_defaults_and_conflicts() {
        assert_eq!(
            Insert::into("t").build().0,
            "INSERT INTO \"t\" DEFAULT VALUES"
        );
        let (sql, _) = Insert::into("app.t")
            .set("id", 1_i64)
            .set("name", "x")
            .on_conflict_update(&["id"], &["name"])
            .returning()
            .build();
        assert_eq!(
            sql,
            "INSERT INTO \"app\".\"t\" (\"id\", \"name\") VALUES ($1, $2) ON CONFLICT (\"id\") DO UPDATE SET \"name\" = EXCLUDED.\"name\" RETURNING *"
        );
        let (sql, _) = Insert::into("t")
            .set("id", 1_i64)
            .on_conflict_do_nothing(&[])
            .build();
        assert_eq!(
            sql,
            "INSERT INTO \"t\" (\"id\") VALUES ($1) ON CONFLICT DO NOTHING"
        );
        assert!(Insert::into("t")
            .set("id", 1_i64)
            .on_conflict_update(&["id"], &[])
            .check()
            .is_err());
    }

    #[test]
    fn update_and_delete_share_the_predicates() {
        let (sql, params) = Update::table("t")
            .set("v", 0_i64)
            .gt("v", 10_i64)
            .where_in("k", &["a", "b"])
            .build();
        assert_eq!(
            sql,
            "UPDATE \"t\" SET \"v\" = $1 WHERE \"v\" > $2 AND \"k\" IN ($3, $4)"
        );
        assert_eq!(params.len(), 4);
        assert!(Update::table("t").filter("k", 1_i64).check().is_err());
        let (sql, _) = Delete::from("t").is_null("v").lt("k", 3_i64).build();
        assert_eq!(sql, "DELETE FROM \"t\" WHERE \"v\" IS NULL AND \"k\" < $1");
    }

    #[test]
    fn more_rust_types_convert_to_values() {
        assert_eq!(Value::from(7_u8), Value::Int(7));
        assert_eq!(Value::from(u64::MAX), Value::Numeric(u64::MAX.to_string()));
        assert_eq!(Value::from(1.5_f32), Value::Float(1.5));
        assert_eq!(Value::from(&b"ab"[..]), Value::Bytes(b"ab".to_vec()));
    }
}
