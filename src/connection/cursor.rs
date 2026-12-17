//! Server-side cursors: a query declared on the server (`DECLARE ... CURSOR`) and read a few rows
//! at a time with `FETCH`, so a result of any size is never held whole on the client.

use std::collections::VecDeque;

use crate::connection::{quote_identifier, Connection, QueryResult, Row};
use crate::error::{Error, Result};
use crate::types::value::ToSql;
use crate::wire::protocol::{TransactionStatus, TypeTag};

/// How a cursor is declared and read. From [`CursorOptions::new`] (or `default()`): no scroll
/// clause, not held past its transaction, 2000 rows per round trip while iterating.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CursorOptions {
    pub(crate) scroll: Option<bool>,
    pub(crate) hold: bool,
    pub(crate) itersize: u32,
}

impl Default for CursorOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl CursorOptions {
    /// The defaults.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            scroll: None,
            hold: false,
            itersize: 2000,
        }
    }

    /// Declare the cursor `SCROLL` (`true`), so it can move backward, or `NO SCROLL` (`false`).
    #[must_use]
    pub const fn scroll(mut self, scroll: bool) -> Self {
        self.scroll = Some(scroll);
        self
    }

    /// Declare the cursor `WITH HOLD`, so it outlives its transaction and can be declared outside
    /// one. Without it the cursor ends with its transaction, and declaring it outside one fails
    /// with SQLSTATE `25P01`.
    #[must_use]
    pub const fn hold(mut self, hold: bool) -> Self {
        self.hold = hold;
        self
    }

    /// Rows per round trip while iterating (at least 1).
    #[must_use]
    pub const fn itersize(mut self, rows: u32) -> Self {
        self.itersize = if rows == 0 { 1 } else { rows };
        self
    }
}

/// Where [`Cursor::scroll`] moves from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrollMode {
    /// By a number of rows from the current position (negative moves back).
    Relative,
    /// To a row index, 0 for the first row.
    Absolute,
}

/// The `DECLARE` statement for a cursor.
pub(crate) fn declare_sql(quoted_name: &str, sql: &str, options: CursorOptions) -> String {
    let scroll = match options.scroll {
        None => "",
        Some(true) => "SCROLL ",
        Some(false) => "NO SCROLL ",
    };
    let hold = if options.hold { " WITH HOLD" } else { "" };
    format!("DECLARE {quoted_name} {scroll}CURSOR{hold} FOR {sql}")
}

/// The part of a cursor that does not depend on the connection: its name, its rows fetched but
/// not yet handed out, and its position.
pub(crate) struct CursorState {
    pub(crate) quoted: String,
    pub(crate) name: String,
    pub(crate) hold: bool,
    pub(crate) itersize: u32,
    /// Rows the server has sent that the caller has not taken yet.
    pub(crate) buffered: VecDeque<Row>,
    /// The index of the next row the caller gets.
    pub(crate) position: u64,
    pub(crate) columns: Vec<String>,
    pub(crate) column_types: Vec<TypeTag>,
    pub(crate) closed: bool,
}

impl CursorState {
    pub(crate) fn new(name: &str, options: CursorOptions) -> Self {
        Self {
            quoted: quote_identifier(name),
            name: name.to_owned(),
            hold: options.hold,
            itersize: options.itersize,
            buffered: VecDeque::new(),
            position: 0,
            columns: Vec::new(),
            column_types: Vec::new(),
            closed: false,
        }
    }

    pub(crate) fn check_open(&self) -> Result<()> {
        if self.closed {
            return Err(Error::Usage(format!("cursor {:?} is closed", self.name)));
        }
        Ok(())
    }

    /// `FETCH FORWARD n` (or `ALL`) from this cursor.
    pub(crate) fn fetch_sql(&self, count: Option<u64>) -> String {
        match count {
            Some(n) => format!("FETCH FORWARD {n} FROM {}", self.quoted),
            None => format!("FETCH FORWARD ALL FROM {}", self.quoted),
        }
    }

    /// `MOVE ABSOLUTE row` (from 1; 0 is before the first row).
    pub(crate) fn move_sql(&self, row: u64) -> String {
        format!("MOVE ABSOLUTE {row} IN {}", self.quoted)
    }

    pub(crate) fn close_sql(&self) -> String {
        format!("CLOSE {}", self.quoted)
    }

    /// Up to `n` buffered rows, handed out.
    pub(crate) fn take(&mut self, n: u64) -> Vec<Row> {
        let n = usize::try_from(n)
            .unwrap_or(usize::MAX)
            .min(self.buffered.len());
        self.position += n as u64;
        self.buffered.drain(..n).collect()
    }

    /// Keep the rows of a `FETCH`, and its columns once known.
    pub(crate) fn load(&mut self, result: QueryResult) {
        if !result.columns.is_empty() {
            self.columns = result.columns;
            self.column_types = result.column_types;
        }
        self.buffered.extend(result.rows);
    }

    /// The row a scroll lands on, or `None` when it would land before the first row.
    pub(crate) fn target(&self, value: i64, mode: ScrollMode) -> Option<u64> {
        match mode {
            ScrollMode::Absolute => u64::try_from(value).ok(),
            ScrollMode::Relative => self.position.checked_add_signed(value),
        }
    }

    /// Whether the cursor can still be closed on the server: a cursor without hold ended with
    /// its transaction, and a failed transaction refuses everything but a rollback.
    pub(crate) fn needs_close(&self, status: TransactionStatus) -> bool {
        !self.closed
            && match status {
                TransactionStatus::Failed => false,
                TransactionStatus::Idle => self.hold,
                TransactionStatus::InTransaction => true,
            }
    }
}

/// The count a `MOVE` reports: `1` when it landed on a row.
pub(crate) fn moved(result: &QueryResult) -> bool {
    result.affected() > 0
}

/// Whether a `CLOSE` failed only because the cursor was already gone.
pub(crate) fn already_closed(error: &Error) -> bool {
    error.code() == Some(crate::sqlstate::INVALID_CURSOR_NAME)
}

/// A server-side cursor from [`Connection::declare_cursor`]. Fetch rows with [`Cursor::fetch`],
/// [`Cursor::fetch_one`] and [`Cursor::fetch_all`], or iterate it (each round trip reads
/// [`CursorOptions::itersize`] rows). [`Cursor::scroll`] moves it. Close it with
/// [`Cursor::close`]; dropping it closes it too, ignoring errors.
///
/// Rows come in the text format whatever the connection's binary setting (a `FETCH` is a plain
/// statement); they decode to the same values.
pub struct Cursor<'c> {
    conn: &'c mut Connection,
    state: CursorState,
}

impl Connection {
    /// Declare a cursor named `name` over the query `sql` with `params` (`$1`, ...), with the
    /// default [`CursorOptions`]: it lives until its transaction ends, so open a transaction first
    /// (or use [`Self::declare_cursor_with`] and [`CursorOptions::hold`]).
    ///
    /// # Errors
    /// A server error: SQLSTATE `25P01` when no transaction is open, `42P03` when a cursor of that
    /// name is already open.
    pub fn declare_cursor(
        &mut self,
        name: &str,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<Cursor<'_>> {
        self.declare_cursor_with(name, sql, params, CursorOptions::new())
    }

    /// [`Self::declare_cursor`] with options: scrolling, holding past the transaction, and the
    /// rows read per round trip while iterating.
    ///
    /// # Errors
    /// As [`Self::declare_cursor`].
    pub fn declare_cursor_with(
        &mut self,
        name: &str,
        sql: &str,
        params: &[&dyn ToSql],
        options: CursorOptions,
    ) -> Result<Cursor<'_>> {
        crate::sql::quote_ident(name)?;
        let state = CursorState::new(name, options);
        let declare = declare_sql(&state.quoted, sql, options);
        if params.is_empty() {
            self.query(&declare)?;
        } else {
            self.run_unnamed(&declare, params, false)?;
        }
        Ok(Cursor { conn: self, state })
    }
}

impl Cursor<'_> {
    /// The cursor's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.state.name
    }

    /// The index of the next row a fetch returns (0 for the first row).
    #[must_use]
    pub fn position(&self) -> u64 {
        self.state.position
    }

    /// The result's column names, once a fetch has returned them.
    #[must_use]
    pub fn columns(&self) -> &[String] {
        &self.state.columns
    }

    /// The result's column types, once a fetch has returned them.
    #[must_use]
    pub fn column_types(&self) -> &[TypeTag] {
        &self.state.column_types
    }

    fn fetch_more(&mut self, count: Option<u64>) -> Result<()> {
        let result = self.conn.query(&self.state.fetch_sql(count))?;
        self.state.load(result);
        Ok(())
    }

    /// The next `n` rows (fewer at the end of the result).
    ///
    /// # Errors
    /// A server or I/O error, or [`Error::Usage`] on a closed cursor.
    pub fn fetch(&mut self, n: u64) -> Result<Vec<Row>> {
        self.state.check_open()?;
        let mut out = self.state.take(n);
        let wanted = n - out.len() as u64;
        if wanted > 0 {
            self.fetch_more(Some(wanted))?;
            out.extend(self.state.take(wanted));
        }
        Ok(out)
    }

    /// The next row, or `None` at the end.
    ///
    /// # Errors
    /// As [`Self::fetch`].
    pub fn fetch_one(&mut self) -> Result<Option<Row>> {
        Ok(self.fetch(1)?.pop())
    }

    /// Every row left.
    ///
    /// # Errors
    /// As [`Self::fetch`].
    pub fn fetch_all(&mut self) -> Result<Vec<Row>> {
        self.state.check_open()?;
        let mut out = self.state.take(u64::MAX);
        self.fetch_more(None)?;
        out.extend(self.state.take(u64::MAX));
        Ok(out)
    }

    /// Move to another row: by `value` rows from the current position, or to row index `value`.
    /// The next fetch starts there. Returns `false`, leaving the position where it was, when the
    /// row is outside the result. Moving back needs a cursor declared with
    /// [`CursorOptions::scroll`].
    ///
    /// # Errors
    /// A server or I/O error, or [`Error::Usage`] on a closed cursor.
    pub fn scroll(&mut self, value: i64, mode: ScrollMode) -> Result<bool> {
        self.state.check_open()?;
        let current = self.state.position;
        let Some(target) = self.state.target(value, mode) else {
            return Ok(false);
        };
        // Rows already read ahead are dropped: the server cursor moves to where the caller is.
        self.state.buffered.clear();
        // Positioned on row `target` (counting from 1), the next fetch returns index `target`.
        let landed = moved(&self.conn.query(&self.state.move_sql(target))?);
        if !landed && target != 0 {
            self.conn.query(&self.state.move_sql(current))?;
            return Ok(false);
        }
        self.state.position = target;
        Ok(true)
    }

    /// Close the cursor on the server. A cursor whose transaction already ended is closed
    /// already, and closing it again is not an error.
    ///
    /// # Errors
    /// A server or I/O error.
    pub fn close(mut self) -> Result<()> {
        self.close_on_server()
    }

    fn close_on_server(&mut self) -> Result<()> {
        let needed = self.state.needs_close(self.conn.transaction_status());
        self.state.closed = true;
        if !needed || self.conn.is_broken() {
            return Ok(());
        }
        match self.conn.query(&self.state.close_sql()) {
            Err(e) if already_closed(&e) => Ok(()),
            other => other.map(|_| ()),
        }
    }
}

impl Iterator for Cursor<'_> {
    type Item = Result<Row>;

    /// The next row, reading [`CursorOptions::itersize`] at a time.
    fn next(&mut self) -> Option<Result<Row>> {
        if self.state.closed {
            return None;
        }
        if self.state.buffered.is_empty() {
            let batch = u64::from(self.state.itersize);
            if let Err(e) = self.fetch_more(Some(batch)) {
                return Some(Err(e));
            }
        }
        self.state.take(1).pop().map(Ok)
    }
}

impl Drop for Cursor<'_> {
    fn drop(&mut self) {
        let _ = self.close_on_server();
    }
}

/// A server-side cursor on an async connection, from
/// [`AsyncConnection::declare_cursor`](crate::AsyncConnection::declare_cursor): the async twin
/// of [`Cursor`]. Read rows with [`AsyncCursor::next`] (a batch of
/// [`CursorOptions::itersize`] per round trip) or the fetch calls. A cursor dropped without
/// [`AsyncCursor::close`] is closed before the connection's next statement.
#[cfg(feature = "async")]
pub struct AsyncCursor<'c> {
    conn: &'c mut crate::AsyncConnection,
    state: CursorState,
}

#[cfg(feature = "async")]
impl crate::AsyncConnection {
    /// [`Connection::declare_cursor`] on an async connection.
    ///
    /// # Errors
    /// As [`Connection::declare_cursor`].
    pub async fn declare_cursor(
        &mut self,
        name: &str,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<AsyncCursor<'_>> {
        self.declare_cursor_with(name, sql, params, CursorOptions::new())
            .await
    }

    /// [`Connection::declare_cursor_with`] on an async connection.
    ///
    /// # Errors
    /// As [`Connection::declare_cursor`].
    pub async fn declare_cursor_with(
        &mut self,
        name: &str,
        sql: &str,
        params: &[&dyn ToSql],
        options: CursorOptions,
    ) -> Result<AsyncCursor<'_>> {
        crate::sql::quote_ident(name)?;
        let state = CursorState::new(name, options);
        let declare = declare_sql(&state.quoted, sql, options);
        if params.is_empty() {
            self.query(&declare).await?;
        } else {
            self.run_unnamed(&declare, params, false).await?;
        }
        Ok(AsyncCursor { conn: self, state })
    }
}

#[cfg(feature = "async")]
impl AsyncCursor<'_> {
    /// The cursor's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.state.name
    }

    /// The index of the next row a fetch returns (0 for the first row).
    #[must_use]
    pub fn position(&self) -> u64 {
        self.state.position
    }

    /// The result's column names, once a fetch has returned them.
    #[must_use]
    pub fn columns(&self) -> &[String] {
        &self.state.columns
    }

    /// The result's column types, once a fetch has returned them.
    #[must_use]
    pub fn column_types(&self) -> &[TypeTag] {
        &self.state.column_types
    }

    async fn fetch_more(&mut self, count: Option<u64>) -> Result<()> {
        let result = self.conn.query(&self.state.fetch_sql(count)).await?;
        self.state.load(result);
        Ok(())
    }

    /// The next `n` rows (fewer at the end of the result).
    ///
    /// # Errors
    /// As [`Cursor::fetch`].
    pub async fn fetch(&mut self, n: u64) -> Result<Vec<Row>> {
        self.state.check_open()?;
        let mut out = self.state.take(n);
        let wanted = n - out.len() as u64;
        if wanted > 0 {
            self.fetch_more(Some(wanted)).await?;
            out.extend(self.state.take(wanted));
        }
        Ok(out)
    }

    /// The next row, or `None` at the end.
    ///
    /// # Errors
    /// As [`Cursor::fetch`].
    pub async fn fetch_one(&mut self) -> Result<Option<Row>> {
        Ok(self.fetch(1).await?.pop())
    }

    /// Every row left.
    ///
    /// # Errors
    /// As [`Cursor::fetch`].
    pub async fn fetch_all(&mut self) -> Result<Vec<Row>> {
        self.state.check_open()?;
        let mut out = self.state.take(u64::MAX);
        self.fetch_more(None).await?;
        out.extend(self.state.take(u64::MAX));
        Ok(out)
    }

    /// The next row, reading [`CursorOptions::itersize`] rows per round trip; `None` at the end.
    pub async fn next(&mut self) -> Option<Result<Row>> {
        if self.state.closed {
            return None;
        }
        if self.state.buffered.is_empty() {
            let batch = u64::from(self.state.itersize);
            if let Err(e) = self.fetch_more(Some(batch)).await {
                return Some(Err(e));
            }
        }
        self.state.take(1).pop().map(Ok)
    }

    /// [`Cursor::scroll`] on an async connection.
    ///
    /// # Errors
    /// As [`Cursor::scroll`].
    pub async fn scroll(&mut self, value: i64, mode: ScrollMode) -> Result<bool> {
        self.state.check_open()?;
        let current = self.state.position;
        let Some(target) = self.state.target(value, mode) else {
            return Ok(false);
        };
        self.state.buffered.clear();
        let landed = moved(&self.conn.query(&self.state.move_sql(target)).await?);
        if !landed && target != 0 {
            self.conn.query(&self.state.move_sql(current)).await?;
            return Ok(false);
        }
        self.state.position = target;
        Ok(true)
    }

    /// Close the cursor on the server.
    ///
    /// # Errors
    /// As [`Cursor::close`].
    pub async fn close(mut self) -> Result<()> {
        let needed = self.state.needs_close(self.conn.transaction_status());
        self.state.closed = true;
        if !needed || self.conn.is_broken() {
            return Ok(());
        }
        match self.conn.query(&self.state.close_sql()).await {
            Err(e) if already_closed(&e) => Ok(()),
            other => other.map(|_| ()),
        }
    }
}

#[cfg(feature = "async")]
impl Drop for AsyncCursor<'_> {
    fn drop(&mut self) {
        if !self.state.closed {
            self.conn
                .pending_closes
                .push((self.state.close_sql(), self.state.hold));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declarations_and_positions() {
        let options = CursorOptions::new().scroll(true).hold(true);
        assert_eq!(
            declare_sql("\"c\"", "SELECT 1", options),
            "DECLARE \"c\" SCROLL CURSOR WITH HOLD FOR SELECT 1"
        );
        assert_eq!(
            declare_sql("\"c\"", "SELECT 1", CursorOptions::new().scroll(false)),
            "DECLARE \"c\" NO SCROLL CURSOR FOR SELECT 1"
        );
        let mut state = CursorState::new("my cur", options);
        assert_eq!(state.fetch_sql(Some(5)), "FETCH FORWARD 5 FROM \"my cur\"");
        assert_eq!(state.fetch_sql(None), "FETCH FORWARD ALL FROM \"my cur\"");
        assert_eq!(state.move_sql(3), "MOVE ABSOLUTE 3 IN \"my cur\"");
        state.position = 4;
        assert_eq!(state.target(-2, ScrollMode::Relative), Some(2));
        assert_eq!(state.target(-5, ScrollMode::Relative), None);
        assert_eq!(state.target(7, ScrollMode::Absolute), Some(7));
        assert_eq!(state.target(-1, ScrollMode::Absolute), None);
        assert!(state.needs_close(TransactionStatus::Idle));
        assert!(!state.needs_close(TransactionStatus::Failed));
        let plain = CursorState::new("c", CursorOptions::new());
        assert!(!plain.needs_close(TransactionStatus::Idle));
        assert!(plain.needs_close(TransactionStatus::InTransaction));
        assert_eq!(CursorOptions::new().itersize(0).itersize, 1);
    }
}
