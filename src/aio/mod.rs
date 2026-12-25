//! Async API on the [Tokio](https://tokio.rs) runtime (feature `async`). [`AsyncConnection`] mirrors
//! the sync [`Connection`](crate::Connection) (handshake with trust or SCRAM-SHA-256, simple and
//! extended (parameterized / prepared) queries, transactions), and [`AsyncPool`] pools them. With the
//! `async-tls` feature, connections can run over implicit TLS 1.3 (tokio-rustls).
//!
//! The framing codec, SCRAM math, value decoding, and result assembly are shared with the sync path;
//! only the I/O is async.

#[cfg(feature = "async")]
pub(crate) mod client;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

use crate::connection::copy;
use crate::connection::notice::{decode_notice, Notice, NoticeHandler, NoticeSink};
use crate::connection::pipeline::{self, Pipeline};
use crate::connection::pool::{acquire_timed_out, PoolOptions, CHECKING, OPENING, WAITING};
use crate::connection::{
    bind_frame, check_copy_format, close_statement, connect_timed_out, copy_count, decode_error,
    decode_notification, describe_portal, execute_portal, fill_rows, param_tags, parse_frame,
    quote_identifier, quote_literal, session_sql, set_keepalive, wrong_direction, CancelHandle,
    Config, Notification, Prepared, QueryResult, ResultAccumulator, Row, StreamState, StreamStep,
    COPY_BINARY, COPY_TEXT, STATEMENT_CACHE_SIZE,
};
use crate::error::{Error, Result};
use crate::types::value::{ToSql, Value};
use crate::wire::protocol::{
    self, auth, backend, frontend, Frame, Reader, TransactionStatus, TypeTag, Writer, HEADER_LEN,
    MAX_FRAME_LEN, PROTOCOL_MAGIC, PROTOCOL_MAJOR, PROTOCOL_MINOR, SCRAM_MECHANISM,
};
use crate::wire::scram::Scram;

/// How many distinct SQL texts a connection counts toward the prepare threshold before it starts
/// counting afresh.
const USE_COUNT_LIMIT: usize = 4096;

/// The async byte transport: a Tokio TCP socket or (feature `async-tls`) a tokio-rustls TLS stream.
pub(crate) enum AsyncTransport {
    Plain(TcpStream),
    #[cfg(feature = "async-tls")]
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl tokio::io::AsyncRead for AsyncTransport {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            #[cfg(feature = "async-tls")]
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for AsyncTransport {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            #[cfg(feature = "async-tls")]
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => std::pin::Pin::new(s).poll_flush(cx),
            #[cfg(feature = "async-tls")]
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            #[cfg(feature = "async-tls")]
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

pub(crate) async fn read_frame<R: tokio::io::AsyncRead + Unpin>(r: &mut R) -> Result<Frame> {
    let mut header = [0u8; HEADER_LEN];
    r.read_exact(&mut header).await?;
    let kind = header[0];
    let total = u32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if total < HEADER_LEN as u32 {
        return Err(Error::Protocol(format!("malformed frame: len {total} < 5")));
    }
    if total > MAX_FRAME_LEN {
        return Err(Error::Protocol(format!(
            "frame too large: {total} > {MAX_FRAME_LEN}"
        )));
    }
    let mut payload = vec![0u8; (total - HEADER_LEN as u32) as usize];
    r.read_exact(&mut payload).await?;
    Ok(Frame { kind, payload })
}

pub(crate) async fn write_frames<W: tokio::io::AsyncWrite + Unpin>(
    w: &mut W,
    frames: &[u8],
) -> Result<()> {
    w.write_all(frames).await?;
    w.flush().await?;
    Ok(())
}

/// An async connection to a NusaDB server.
pub struct AsyncConnection {
    stream: BufReader<AsyncTransport>,
    /// The connection's address and TLS settings, for [`CancelHandle`].
    cancel_target: Config,
    backend_pid: u32,
    backend_secret: u32,
    stmt_counter: u64,
    /// The SQL and parameter type tags each named statement was last parsed with.
    parsed: std::collections::HashMap<String, (String, Vec<u8>)>,
    /// Statements [`AsyncConnection::prepare_cached`] keeps, by SQL, oldest first.
    stmt_cache: std::collections::HashMap<String, Prepared>,
    stmt_cache_order: VecDeque<String>,
    /// A row stream was dropped before its end: the exchange still needs a `Sync`, sent before
    /// the next message.
    unsettled: bool,
    /// A COPY is under way: cleared by the `ReadyForQuery` that ends it, so a COPY call cancelled
    /// part way leaves it set.
    copying: bool,
    notifications: VecDeque<Notification>,
    /// Notices received, or the handler they go to.
    notices: NoticeSink,
    /// The transaction status the last `ReadyForQuery` reported.
    txn_status: TransactionStatus,
    /// Set when reading or writing the socket failed: the connection's state is unknown.
    broken: bool,
    /// Ask for binary results on extended-protocol statements.
    binary: bool,
    /// Prepare a parameterized SQL text after this many runs.
    prepare_threshold: Option<u32>,
    /// How many times each parameterized SQL text has run, toward the threshold.
    use_counts: std::collections::HashMap<String, u32>,
    /// Cursors dropped without `close`: each `CLOSE` and whether the cursor was held, sent before
    /// the next statement.
    pub(crate) pending_closes: Vec<(String, bool)>,
}

impl AsyncConnection {
    /// Open a connection from a `nusadb://…` (or `nusadbs://…` for TLS) URL.
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_config(&Config::from_url(url)?).await
    }

    /// Open a connection from an explicit [`Config`].
    ///
    /// With [`Config::connect_timeout`] set, the whole of opening the connection must fit in it:
    /// the TCP connect, the TLS handshake, the startup and authentication exchange, and the
    /// session settings, until the server is ready for queries. A server at its connection limit
    /// keeps a new connection waiting in its queue; past the timeout this returns an
    /// [`Error::Io`] of kind [`std::io::ErrorKind::TimedOut`].
    pub async fn connect_config(config: &Config) -> Result<Self> {
        let started = crate::connection::trace::start();
        let result = match config.connect_timeout {
            Some(timeout) => tokio::time::timeout(timeout, Self::connect_untraced(config))
                .await
                .unwrap_or_else(|_| Err(connect_timed_out(config))),
            None => Self::connect_untraced(config).await,
        };
        crate::connection::trace::connected(
            &config.host,
            config.port,
            &config.database,
            started,
            &result,
        );
        result
    }

    async fn connect_untraced(config: &Config) -> Result<Self> {
        let tcp = TcpStream::connect((config.host.as_str(), config.port)).await?;
        tcp.set_nodelay(true).ok();
        set_keepalive(&socket2::SockRef::from(&tcp), config.keepalive)?;
        let transport = build_async_transport(tcp, config).await?;
        let mut conn = Self {
            stream: BufReader::new(transport),
            cancel_target: Config {
                password: None,
                ..config.clone()
            },
            backend_pid: 0,
            backend_secret: 0,
            stmt_counter: 0,
            parsed: std::collections::HashMap::new(),
            stmt_cache: std::collections::HashMap::new(),
            stmt_cache_order: VecDeque::new(),
            unsettled: false,
            copying: false,
            notifications: VecDeque::new(),
            notices: NoticeSink::default(),
            txn_status: TransactionStatus::Idle,
            broken: false,
            binary: config.binary_results,
            prepare_threshold: config.prepare_threshold,
            use_counts: std::collections::HashMap::new(),
            pending_closes: Vec::new(),
        };
        conn.handshake(config).await?;
        conn.apply_session().await?;
        Ok(conn)
    }

    /// Apply the session settings the [`Config`] asks for, at connect and after a pool reset.
    async fn apply_session(&mut self) -> Result<()> {
        if let Some(sql) = session_sql(&self.cancel_target) {
            self.query(&sql).await?;
        }
        Ok(())
    }

    async fn send(&mut self, frames: &[u8]) -> Result<()> {
        if self.copying {
            // A COPY call was cancelled part way: the server is still inside it.
            self.broken = true;
            return Err(broken_connection());
        }
        if self.unsettled {
            self.unsettled = false;
            self.sync_and_drain().await?;
        }
        self.close_dropped_cursors().await?;
        if frames.is_empty() {
            return Ok(());
        }
        self.write(frames).await
    }

    /// Close the cursors dropped since the last statement, as the sync cursor's drop does at
    /// once. Errors are ignored, as they are there: the cursor may already be gone.
    async fn close_dropped_cursors(&mut self) -> Result<()> {
        while let Some((sql, hold)) = self.pending_closes.pop() {
            let needed = match self.txn_status {
                TransactionStatus::Failed => false,
                TransactionStatus::Idle => hold,
                TransactionStatus::InTransaction => true,
            };
            if needed {
                self.write(&Writer::new().str(&sql).frame(frontend::QUERY))
                    .await?;
                while self.recv().await?.kind != backend::READY {}
            }
        }
        Ok(())
    }

    async fn write(&mut self, frames: &[u8]) -> Result<()> {
        self.begin_io()?;
        let sent = write_frames(self.stream.get_mut(), frames).await;
        self.broken = sent.is_err();
        sent
    }

    /// Mark the connection broken for the length of one read or write, so a call cancelled part
    /// way through (its future dropped by a timeout or `select!`) leaves it broken rather than
    /// out of step with the server.
    fn begin_io(&mut self) -> Result<()> {
        if self.broken {
            return Err(broken_connection());
        }
        self.broken = true;
        Ok(())
    }

    /// Read one frame, transparently buffering asynchronous `NotificationResponse` frames (see the
    /// sync [`Connection::notifications`](crate::Connection::notifications) for the rationale).
    async fn recv(&mut self) -> Result<Frame> {
        loop {
            self.begin_io()?;
            let frame = read_frame(&mut self.stream).await?;
            self.broken = false;
            if frame.kind == backend::READY {
                self.copying = false;
                if let Some(status) = TransactionStatus::from_ready(&frame.payload) {
                    self.txn_status = status;
                }
            }
            if frame.kind == backend::NOTIFICATION_RESPONSE {
                self.notifications.push_back(decode_notification(&frame)?);
                continue;
            }
            if frame.kind == backend::NOTICE {
                self.notices.deliver(decode_notice(&frame.payload)?);
                continue;
            }
            return Ok(frame);
        }
    }

    async fn handshake(&mut self, config: &Config) -> Result<()> {
        let startup = Writer::new()
            .u32(PROTOCOL_MAGIC)
            .u16(PROTOCOL_MAJOR)
            .u16(PROTOCOL_MINOR)
            .str(&config.user)
            .str(&config.database)
            .frame(frontend::STARTUP);
        self.send(&startup).await?;

        // Authentication: a single top-level message: either an immediate AuthOk (trust) or an
        // AuthSASL that begins SCRAM. `scram` drives the rest of the SASL exchange and consumes its
        // trailing AuthOk, so exactly one auth frame is read here before the post-auth stream.
        let frame = self.recv().await?;
        match frame.kind {
            backend::AUTH => {
                let mut r = Reader::new(&frame.payload);
                match r.u32()? {
                    auth::OK => {}
                    auth::SASL => self.scram(config).await?,
                    other => {
                        return Err(Error::Protocol(format!("unexpected auth sub-code {other}")))
                    }
                }
            }
            backend::ERROR => return Err(decode_error(&frame.payload)),
            other => {
                return Err(Error::Protocol(format!(
                    "unexpected message {:?} during auth",
                    other as char
                )))
            }
        }

        loop {
            let frame = self.recv().await?;
            match frame.kind {
                backend::BACKEND_KEY => {
                    let mut r = Reader::new(&frame.payload);
                    self.backend_pid = r.u32()?;
                    self.backend_secret = r.u32()?;
                }
                // Runtime parameters announced at startup carry nothing the driver needs.
                backend::PARAMETER_STATUS => {}
                backend::READY => return Ok(()),
                backend::ERROR => return Err(decode_error(&frame.payload)),
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected message {:?} after auth",
                        other as char
                    )))
                }
            }
        }
    }

    async fn scram(&mut self, config: &Config) -> Result<()> {
        let password = config
            .password
            .as_deref()
            .ok_or_else(|| Error::Auth("server requires a password (SCRAM)".to_owned()))?;
        let (mut state, client_first) = Scram::start(&config.user, password)?;
        let initial = Writer::new()
            .str(SCRAM_MECHANISM)
            .u32(client_first.len() as u32)
            .raw(client_first.as_bytes())
            .frame(frontend::SASL_INITIAL);
        self.send(&initial).await?;

        let frame = self.recv().await?;
        let server_first = expect_auth_sub(frame, auth::SASL_CONTINUE)?;
        let client_final = state.client_final(&server_first)?;
        let response = Writer::new()
            .raw(client_final.as_bytes())
            .frame(frontend::SASL_RESPONSE);
        self.send(&response).await?;

        let frame = self.recv().await?;
        let server_final = expect_auth_sub(frame, auth::SASL_FINAL)?;
        if !state.verify(&server_final) {
            return Err(Error::Auth(
                "server signature verification failed".to_owned(),
            ));
        }
        let frame = self.recv().await?;
        let _ = expect_auth_sub(frame, auth::OK)?;
        Ok(())
    }

    async fn collect(&mut self, binary: bool) -> Result<QueryResult> {
        let mut acc = ResultAccumulator::new(binary);
        loop {
            let frame = self.recv().await?;
            // Anything but the server's own error leaves the rest of the response unread.
            let pushed = acc
                .push(&frame)
                .inspect_err(|e| self.broken |= !matches!(e, Error::Server { .. }))?;
            if let Some(result) = pushed {
                return Ok(result);
            }
        }
    }

    /// Run a simple (text) query with no parameters.
    pub async fn query(&mut self, sql: &str) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let result = self.query_untraced(sql).await;
        crate::connection::trace::finished("query", sql, started, &result);
        result
    }

    async fn query_untraced(&mut self, sql: &str) -> Result<QueryResult> {
        let frame = Writer::new().str(sql).frame(frontend::QUERY);
        self.send(&frame).await?;
        self.collect(false).await
    }

    /// Run a query with positional `$1..$n` parameters (extended protocol, one-shot unnamed statement).
    pub async fn query_params(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let result = self.query_params_untraced(sql, params).await;
        crate::connection::trace::finished("query_params", sql, started, &result);
        result
    }

    async fn query_params_untraced(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<QueryResult> {
        self.run_params(sql, params, self.binary).await
    }

    /// [`Self::query_params`] with the result in the binary format (§11.2), whatever the
    /// connection's [`Config::binary_results`]. The values are the same as in text.
    ///
    /// # Errors
    /// As [`Self::query_params`].
    pub async fn query_binary(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let result = self.run_params(sql, params, true).await;
        crate::connection::trace::finished("query_binary", sql, started, &result);
        result
    }

    /// Run a parameterized statement, prepared once it has run often enough.
    async fn run_params(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
        binary: bool,
    ) -> Result<QueryResult> {
        let Some(stmt) = self.auto_statement(sql).await else {
            return self.run_unnamed(sql, params, binary).await;
        };
        match self.run_prepared(&stmt, params, binary).await {
            // The server no longer has the statement: prepare it again and run it once more,
            // unless that error failed a transaction.
            Err(e)
                if e.code() == Some(crate::sqlstate::INVALID_SQL_STATEMENT_NAME)
                    && self.txn_status != TransactionStatus::Failed =>
            {
                self.parsed.remove(stmt.name());
                self.run_prepared(&stmt, params, binary).await
            }
            other => other,
        }
    }

    /// Run a statement as the unnamed statement, parsed and run in one exchange.
    pub(crate) async fn run_unnamed(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
        binary: bool,
    ) -> Result<QueryResult> {
        let encoded: Vec<Option<Vec<u8>>> = params
            .iter()
            .map(|p| p.try_to_sql_text())
            .collect::<Result<_>>()?;
        let mut batch = parse_frame("", sql, &param_tags(params));
        batch.extend_from_slice(&bind_frame("", "", &encoded, binary));
        batch.extend_from_slice(&describe_portal(""));
        batch.extend_from_slice(&execute_portal("", 0));
        batch.extend_from_slice(&Writer::new().frame(frontend::SYNC));
        self.send(&batch).await?;
        self.collect(binary).await
    }

    /// The cached statement to run `sql` as, once it has run [`Config::prepare_threshold`] times.
    /// A new one is registered without a round trip: its first run parses it.
    async fn auto_statement(&mut self, sql: &str) -> Option<Prepared> {
        let threshold = self.prepare_threshold?;
        if let Some(stmt) = self.cached(sql) {
            return Some(stmt);
        }
        if self.txn_status == TransactionStatus::Failed {
            return None;
        }
        if !self.use_counts.contains_key(sql) && self.use_counts.len() >= USE_COUNT_LIMIT {
            self.use_counts.clear();
        }
        let count = self.use_counts.entry(sql.to_owned()).or_insert(0);
        *count += 1;
        if *count < threshold {
            return None;
        }
        self.use_counts.remove(sql);
        self.stmt_counter += 1;
        let stmt = Prepared::new(format!("nusadb_stmt_{}", self.stmt_counter), sql.to_owned());
        self.cache_statement(stmt.clone()).await;
        Some(stmt)
    }

    /// The statement cached for `sql`, marked as the most recently used.
    fn cached(&mut self, sql: &str) -> Option<Prepared> {
        let stmt = self.stmt_cache.get(sql)?.clone();
        if self.stmt_cache_order.back().map(String::as_str) != Some(sql) {
            self.stmt_cache_order.retain(|s| s != sql);
            self.stmt_cache_order.push_back(sql.to_owned());
        }
        Some(stmt)
    }

    /// Keep `stmt` in the statement cache, closing the least recently used one past
    /// [`STATEMENT_CACHE_SIZE`].
    async fn cache_statement(&mut self, stmt: Prepared) {
        self.stmt_cache.insert(stmt.sql().to_owned(), stmt.clone());
        self.stmt_cache_order.push_back(stmt.sql().to_owned());
        while self.stmt_cache_order.len() > STATEMENT_CACHE_SIZE {
            if let Some(oldest) = self.stmt_cache_order.pop_front() {
                if let Some(evicted) = self.stmt_cache.remove(&oldest) {
                    if self.parsed.contains_key(evicted.name()) {
                        // The new statement is ready either way; a failed close only leaves the
                        // old one allocated on the server (and marks the connection broken on I/O).
                        let _ = self.close_prepared(&evicted).await;
                    }
                }
            }
        }
    }

    /// Ask for binary results (§11.2) on this connection's extended-protocol statements from now
    /// on, or text again (see [`Config::binary_results`]).
    pub fn set_binary_results(&mut self, binary: bool) {
        self.binary = binary;
    }

    /// Prepare repeated parameterized SQL after `threshold` runs from now on, or never with
    /// `None` (see [`Config::prepare_threshold`]).
    pub fn set_prepare_threshold(&mut self, threshold: Option<u32>) {
        self.prepare_threshold = threshold;
        if threshold.is_none() {
            self.use_counts.clear();
        }
    }

    /// [`Connection::execute_many`](crate::Connection::execute_many) on an async connection:
    /// `sql` once per row of parameters, pipelined, returning the affected-row total. Outside a
    /// transaction the call is one transaction: when it returns an error, none of its rows is
    /// applied, and when it loses a write conflict it runs again as the sync call does.
    ///
    /// # Errors
    /// As [`Connection::execute_many`](crate::Connection::execute_many).
    pub async fn execute_many<I, R, P>(&mut self, sql: &str, rows: I) -> Result<u64>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[P]>,
        P: ToSql,
    {
        let started = crate::connection::trace::start();
        let result = self.execute_many_untraced(sql, rows).await;
        crate::connection::trace::finished("execute_many", sql, started, &result);
        result
    }

    async fn execute_many_untraced<I, R, P>(&mut self, sql: &str, rows: I) -> Result<u64>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[P]>,
        P: ToSql,
    {
        // Outside a transaction the call brings its own, opened and committed with its first and
        // last chunks, and runs again when it loses a write conflict (see the sync twin).
        let own = self.txn_status == TransactionStatus::Idle;
        let mut chunks = pipeline::BatchChunks::new(rows.into_iter(), own);
        let mut retries = 0;
        loop {
            match self.execute_many_once(sql, &mut chunks, own).await {
                Err(e)
                    if own
                        && retries < pipeline::BATCH_RETRIES
                        && pipeline::retryable(&e)
                        && chunks.replayable()
                        && self.txn_status == TransactionStatus::Idle
                        && !self.broken =>
                {
                    retries += 1;
                    tokio::time::sleep(pipeline::retry_pause(retries)).await;
                }
                done => return done,
            }
        }
    }

    /// One attempt of an `execute_many`: every chunk from the first, inside `BEGIN` and `COMMIT`
    /// when `own`. Each chunk is rendered before any await, so the rows need not be `Send`.
    async fn execute_many_once<I, R, P>(
        &mut self,
        sql: &str,
        chunks: &mut pipeline::BatchChunks<I, P>,
        own: bool,
    ) -> Result<u64>
    where
        I: Iterator<Item = R>,
        R: AsRef<[P]>,
        P: ToSql,
    {
        let mut begun = false;
        let mut total = 0;
        let mut i = 0;
        while chunks.has(i) {
            let failure = chunks.get(i).failure.take();
            let failure = match (own, failure) {
                // The call fails whatever the server says: send nothing more of it.
                (true, Some(failure)) => return Err(self.end_own_batch(begun, failure).await),
                (_, failure) => failure,
            };
            // The next chunk is rendered first, so the last one is known when it is sent.
            let last = failure.is_some() || !chunks.has(i + 1);
            chunks.sending(i);
            let frames =
                pipeline::batch_frames(sql, &chunks.get(i).rows, own && !begun, own && last);
            begun |= own;
            let mut reader = pipeline::BatchReader::default();
            self.send(&frames).await?;
            loop {
                let frame = self.recv().await?;
                match reader.push(&frame) {
                    Ok(true) => break,
                    Ok(false) => {}
                    Err(e) => {
                        self.broken = true;
                        return Err(e);
                    }
                }
            }
            total += reader.affected;
            if let Some(error) = reader.failure.or(failure) {
                return Err(self.end_own_batch(begun, error).await);
            }
            i += 1;
        }
        Ok(total)
    }

    /// The error that ends an `execute_many`, after rolling back the transaction the call opened
    /// for itself (`begun`) when that is still open and the connection can still say so.
    async fn end_own_batch(&mut self, begun: bool, error: Error) -> Error {
        if begun && self.txn_status != TransactionStatus::Idle && !self.broken {
            // The error that ended the call is the one to report.
            let _ = self.query("ROLLBACK").await;
        }
        error
    }

    /// [`Connection::run_pipeline`](crate::Connection::run_pipeline) on an async connection.
    ///
    /// # Errors
    /// As [`Connection::run_pipeline`](crate::Connection::run_pipeline).
    pub async fn run_pipeline(&mut self, pipeline: &Pipeline) -> Result<Vec<QueryResult>> {
        let started = crate::connection::trace::start();
        let result = self.run_pipeline_untraced(pipeline).await;
        crate::connection::trace::finished("run_pipeline", "", started, &result);
        result
    }

    async fn run_pipeline_untraced(&mut self, pipeline: &Pipeline) -> Result<Vec<QueryResult>> {
        let mut completed = Vec::with_capacity(pipeline.len());
        for chunk in pipeline.chunks() {
            let binary = self.binary;
            self.send(&pipeline::pipeline_frames(chunk, binary)).await?;
            let mut reader = pipeline::PipelineReader::new(binary);
            loop {
                let frame = self.recv().await?;
                match reader.push(&frame) {
                    Ok(true) => break,
                    Ok(false) => {}
                    Err(e) => {
                        self.broken = true;
                        return Err(e);
                    }
                }
            }
            let (results, failure) = reader.finish();
            pipeline::settle_chunk(&mut completed, results, failure)?;
        }
        Ok(completed)
    }

    /// Prepare a statement for repeated execution. Reuse it with [`Self::query_prepared`].
    pub async fn prepare(&mut self, sql: &str) -> Result<Prepared> {
        let started = crate::connection::trace::start();
        let result = self.prepare_untraced(sql).await;
        crate::connection::trace::finished("prepare", sql, started, &result);
        result
    }

    async fn prepare_untraced(&mut self, sql: &str) -> Result<Prepared> {
        self.stmt_counter += 1;
        let name = format!("nusadb_stmt_{}", self.stmt_counter);
        let mut batch = parse_frame(&name, sql, &[]);
        batch.extend_from_slice(&Writer::new().frame(frontend::SYNC));
        self.send(&batch).await?;
        self.collect(false).await?;
        self.parsed
            .insert(name.clone(), (sql.to_owned(), Vec::new()));
        Ok(Prepared::new(name, sql.to_owned()))
    }

    /// Execute a previously [`Self::prepare`]d statement with parameters.
    pub async fn query_prepared(
        &mut self,
        stmt: &Prepared,
        params: &[&dyn ToSql],
    ) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let result = self.query_prepared_untraced(stmt, params).await;
        crate::connection::trace::finished("query_prepared", stmt.sql(), started, &result);
        result
    }

    async fn query_prepared_untraced(
        &mut self,
        stmt: &Prepared,
        params: &[&dyn ToSql],
    ) -> Result<QueryResult> {
        self.run_prepared(stmt, params, self.binary).await
    }

    async fn run_prepared(
        &mut self,
        stmt: &Prepared,
        params: &[&dyn ToSql],
        binary: bool,
    ) -> Result<QueryResult> {
        let encoded: Vec<Option<Vec<u8>>> = params
            .iter()
            .map(|p| p.try_to_sql_text())
            .collect::<Result<_>>()?;
        // Parse again under the same name when these parameters declare different types.
        // Compared with the SQL too: a statement prepared on another connection under the same
        // name is parsed here rather than run as this connection's own.
        let parsed = (stmt.sql().to_owned(), param_tags(params));
        let mut batch = Vec::new();
        if self.parsed.get(stmt.name()) != Some(&parsed) {
            batch = parse_frame(stmt.name(), &parsed.0, &parsed.1);
            self.parsed.insert(stmt.name().to_owned(), parsed);
        }
        batch.extend_from_slice(&bind_frame("", stmt.name(), &encoded, binary));
        batch.extend_from_slice(&describe_portal(""));
        batch.extend_from_slice(&execute_portal("", 0));
        batch.extend_from_slice(&Writer::new().frame(frontend::SYNC));
        self.send(&batch).await?;
        // A failed exchange may have failed at the Parse: forget it, so the next use parses again.
        self.collect(binary)
            .await
            .inspect_err(|_| _ = self.parsed.remove(stmt.name()))
    }

    /// Free a prepared statement on the server. Using it afterwards on this connection prepares it
    /// again.
    ///
    /// # Errors
    /// A server or I/O error.
    pub async fn close_prepared(&mut self, stmt: &Prepared) -> Result<()> {
        self.parsed.remove(stmt.name());
        if self
            .stmt_cache
            .get(stmt.sql())
            .is_some_and(|c| c.name() == stmt.name())
        {
            self.stmt_cache.remove(stmt.sql());
            self.stmt_cache_order.retain(|sql| sql != stmt.sql());
        }
        let mut batch = close_statement(stmt.name());
        batch.extend_from_slice(&Writer::new().frame(frontend::SYNC));
        self.send(&batch).await?;
        self.collect(false).await.map(|_| ())
    }

    /// [`Self::prepare`], reusing the statement this connection already prepared for the same SQL.
    /// Up to [`STATEMENT_CACHE_SIZE`] statements are kept; past that the least recently used is
    /// closed.
    ///
    /// # Errors
    /// A server or I/O error.
    pub async fn prepare_cached(&mut self, sql: &str) -> Result<Prepared> {
        if let Some(stmt) = self.cached(sql) {
            return Ok(stmt);
        }
        let stmt = self.prepare(sql).await?;
        self.cache_statement(stmt.clone()).await;
        Ok(stmt)
    }

    /// Run a query and read its rows a batch at a time (1024 rows per round trip), so a result of
    /// any size is never held whole. The connection is busy until the stream ends or is dropped.
    ///
    /// # Errors
    /// A server or I/O error while starting the query; errors while reading come from the stream.
    pub async fn query_stream(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<AsyncRowStream<'_>> {
        self.query_stream_with(sql, params, 1024).await
    }

    /// [`Self::query_stream`] reading `batch_rows` rows per round trip (at least 1).
    ///
    /// # Errors
    /// As [`Self::query_stream`].
    pub async fn query_stream_with(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
        batch_rows: u32,
    ) -> Result<AsyncRowStream<'_>> {
        let encoded: Vec<Option<Vec<u8>>> = params
            .iter()
            .map(|p| p.try_to_sql_text())
            .collect::<Result<_>>()?;
        let batch_rows = batch_rows.max(1);
        let binary = self.binary;
        let mut batch = parse_frame("", sql, &param_tags(params));
        batch.extend_from_slice(&bind_frame("", "", &encoded, binary));
        batch.extend_from_slice(&describe_portal(""));
        batch.extend_from_slice(&execute_portal("", batch_rows));
        self.send(&batch).await?;
        let mut stream = AsyncRowStream {
            conn: self,
            state: StreamState::new(binary),
            batch: batch_rows,
        };
        stream.fetch(false).await?;
        Ok(stream)
    }

    /// Finish a row stream that was dropped part way, if there is one.
    pub(crate) async fn settle(&mut self) -> Result<()> {
        if self.unsettled {
            self.unsettled = false;
            self.sync_and_drain().await?;
        }
        Ok(())
    }

    /// End an extended-query exchange: `Sync`, then read through `ReadyForQuery`.
    async fn sync_and_drain(&mut self) -> Result<()> {
        self.write(&Writer::new().frame(frontend::SYNC)).await?;
        loop {
            if self.recv().await?.kind == backend::READY {
                return Ok(());
            }
        }
    }

    /// Run a statement and return its affected/returned row count.
    pub async fn execute(&mut self, sql: &str) -> Result<u64> {
        Ok(self.query(sql).await?.affected())
    }

    /// Open a transaction (`BEGIN`).
    pub async fn begin(&mut self) -> Result<()> {
        self.query("BEGIN").await.map(|_| ())
    }

    /// Commit the open transaction (`COMMIT`).
    ///
    /// # Errors
    /// [`Error::TransactionRolledBack`] when a statement in it had failed, so the server rolled
    /// it back instead of committing (its work is gone); otherwise a server or I/O error.
    pub async fn commit(&mut self) -> Result<()> {
        crate::connection::transaction::committed(&self.query("COMMIT").await?.tag)
    }

    /// Roll back the open transaction (`ROLLBACK`).
    pub async fn rollback(&mut self) -> Result<()> {
        self.query("ROLLBACK").await.map(|_| ())
    }

    /// Establish a savepoint in the open transaction (`SAVEPOINT name`), the async mirror of
    /// [`Connection::savepoint`](crate::Connection::savepoint).
    pub async fn savepoint(&mut self, name: &str) -> Result<()> {
        self.query(&format!("SAVEPOINT {}", quote_identifier(name)))
            .await
            .map(|_| ())
    }

    /// Roll back to a savepoint (`ROLLBACK TO SAVEPOINT name`); the transaction stays open.
    pub async fn rollback_to_savepoint(&mut self, name: &str) -> Result<()> {
        self.query(&format!("ROLLBACK TO SAVEPOINT {}", quote_identifier(name)))
            .await
            .map(|_| ())
    }

    /// Release (forget) a savepoint (`RELEASE SAVEPOINT name`), keeping its work.
    pub async fn release_savepoint(&mut self, name: &str) -> Result<()> {
        self.query(&format!("RELEASE SAVEPOINT {}", quote_identifier(name)))
            .await
            .map(|_| ())
    }

    /// Subscribe to asynchronous notifications on `channel` (`LISTEN channel`), the async mirror of
    /// [`Connection::listen`](crate::Connection::listen).
    pub async fn listen(&mut self, channel: &str) -> Result<()> {
        self.query(&format!("LISTEN {}", quote_identifier(channel)))
            .await
            .map(|_| ())
    }

    /// Stop listening on `channel` (`UNLISTEN channel`).
    pub async fn unlisten(&mut self, channel: &str) -> Result<()> {
        self.query(&format!("UNLISTEN {}", quote_identifier(channel)))
            .await
            .map(|_| ())
    }

    /// Stop listening on every channel (`UNLISTEN *`).
    pub async fn unlisten_all(&mut self) -> Result<()> {
        self.query("UNLISTEN *").await.map(|_| ())
    }

    /// Send a notification on `channel` with an optional `payload` (`NOTIFY channel[, 'payload']`).
    pub async fn notify(&mut self, channel: &str, payload: Option<&str>) -> Result<()> {
        let sql = match payload {
            Some(p) => format!("NOTIFY {}, {}", quote_identifier(channel), quote_literal(p)),
            None => format!("NOTIFY {}", quote_identifier(channel)),
        };
        self.query(&sql).await.map(|_| ())
    }

    /// Drain the notifications already received (buffered while reading other responses). Does not
    /// touch the socket.
    pub fn notifications(&mut self) -> Vec<Notification> {
        self.notifications.drain(..).collect()
    }

    /// Wait up to `timeout` for the next notification (a buffered one is returned immediately;
    /// `None` on timeout). `timeout` of `None` waits indefinitely. Only meaningful after
    /// [`AsyncConnection::listen`].
    pub async fn poll_notification(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<Option<Notification>> {
        let deadline = timeout.map(|t| tokio::time::Instant::now() + t);
        loop {
            if let Some(note) = self.notifications.pop_front() {
                return Ok(Some(note));
            }
            // Wait for the first byte without consuming any, so a timeout never cuts a frame in
            // half.
            if let Some(deadline) = deadline {
                use tokio::io::AsyncBufReadExt as _;
                match tokio::time::timeout_at(deadline, self.stream.fill_buf()).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => {
                        self.broken = true;
                        return Err(e.into());
                    }
                    Err(_) => return Ok(None),
                }
            }
            self.begin_io()?;
            let frame = read_frame(&mut self.stream).await?;
            self.broken = false;
            match frame.kind {
                backend::NOTIFICATION_RESPONSE => {
                    self.notifications.push_back(decode_notification(&frame)?);
                }
                // A notice the server sent while the connection was idle.
                backend::NOTICE => self.notices.deliver(decode_notice(&frame.payload)?),
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected message {:?} while polling for notifications",
                        other as char
                    )))
                }
            }
        }
    }

    /// Drain the notices received so far (see
    /// [`Connection::notices`](crate::Connection::notices)).
    pub fn notices(&mut self) -> Vec<Notice> {
        self.notices.drain()
    }

    /// Hand every notice to `handler` as it arrives instead of keeping it (see
    /// [`Connection::set_notice_handler`](crate::Connection::set_notice_handler)).
    pub fn set_notice_handler(&mut self, handler: Option<NoticeHandler>) {
        self.notices.set_handler(handler);
    }

    /// Bulk-load a table via `COPY <table> FROM STDIN` (§12.1), the async mirror of
    /// [`Connection::copy_in`](crate::Connection::copy_in). Streams `source`'s bytes (in the
    /// statement's format) as `CopyData` frames and returns the number of rows loaded.
    ///
    /// On a read error from `source` the driver sends `CopyFail`, drains to `ReadyForQuery`, and
    /// returns the I/O error, leaving the connection usable. A refused COPY surfaces as
    /// [`Error::Server`].
    pub async fn copy_in<R: tokio::io::AsyncRead + Unpin>(
        &mut self,
        sql: &str,
        source: &mut R,
    ) -> Result<u64> {
        self.send(&[]).await?;
        self.copying = true;
        let loaded = self.copy_in_exchange(sql, source).await;
        self.end_copy();
        loaded
    }

    async fn copy_in_exchange<R: tokio::io::AsyncRead + Unpin>(
        &mut self,
        sql: &str,
        source: &mut R,
    ) -> Result<u64> {
        self.start_copy_in(sql, None).await?;
        let mut buf = vec![0u8; copy::CHUNK_BYTES];
        loop {
            match source.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    self.write(&Writer::new().raw(&buf[..n]).frame(frontend::COPY_DATA))
                        .await?;
                }
                Err(e) => {
                    self.fail_copy("nusadb: client read error during COPY")
                        .await;
                    return Err(Error::Io(e));
                }
            }
        }
        self.write(&Writer::new().frame(frontend::COPY_DONE))
            .await?;
        self.finish_copy().await
    }

    /// [`Connection::copy_in_rows`](crate::Connection::copy_in_rows) on an async connection:
    /// rows in the text format, each value written as it binds.
    ///
    /// # Errors
    /// As [`Connection::copy_in_rows`](crate::Connection::copy_in_rows).
    pub async fn copy_in_rows<I, R, P>(&mut self, sql: &str, rows: I) -> Result<u64>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[P]>,
        P: ToSql,
    {
        let mut rows = rows.into_iter();
        self.copy_in_fill(sql, COPY_TEXT, |buf| {
            fill_rows(buf, &mut rows, |row, out| copy::text_row(row, out))
        })
        .await
    }

    /// [`Connection::copy_in_binary`](crate::Connection::copy_in_binary) on an async connection:
    /// rows in the binary stream format, each value in its column type's binary layout.
    ///
    /// # Errors
    /// As [`Connection::copy_in_binary`](crate::Connection::copy_in_binary).
    pub async fn copy_in_binary<I, R, P>(
        &mut self,
        sql: &str,
        types: &[TypeTag],
        rows: I,
    ) -> Result<u64>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[P]>,
        P: ToSql,
    {
        let mut rows = rows.into_iter();
        let mut header = Some(copy::binary_header());
        let mut trailer = Some(copy::binary_trailer());
        self.copy_in_fill(sql, COPY_BINARY, |buf| {
            if let Some(header) = header.take() {
                buf.extend_from_slice(&header);
            }
            let more = fill_rows(buf, &mut rows, |row, out| copy::binary_row(row, types, out))?;
            if !more {
                if let Some(trailer) = trailer.take() {
                    buf.extend_from_slice(&trailer);
                }
            }
            Ok(more)
        })
        .await
    }

    /// A row load: `fill` renders the next chunk (synchronously, so the rows need not be `Send`).
    async fn copy_in_fill(
        &mut self,
        sql: &str,
        format: u8,
        mut fill: impl FnMut(&mut Vec<u8>) -> Result<bool>,
    ) -> Result<u64> {
        self.send(&[]).await?;
        self.copying = true;
        let loaded = async {
            self.start_copy_in(sql, Some(format)).await?;
            let mut buf = Vec::with_capacity(copy::CHUNK_BYTES);
            loop {
                buf.clear();
                match fill(&mut buf) {
                    Ok(more) => {
                        if !buf.is_empty() {
                            self.write(&Writer::new().raw(&buf).frame(frontend::COPY_DATA))
                                .await?;
                        }
                        if !more {
                            break;
                        }
                    }
                    Err(e) => {
                        self.fail_copy("nusadb: client read error during COPY")
                            .await;
                        return Err(e);
                    }
                }
            }
            self.write(&Writer::new().frame(frontend::COPY_DONE))
                .await?;
            self.finish_copy().await
        }
        .await;
        self.end_copy();
        loaded
    }

    /// Send a COPY ... FROM STDIN and wait for the server to start it, checking its format.
    async fn start_copy_in(&mut self, sql: &str, format: Option<u8>) -> Result<()> {
        self.write(&Writer::new().str(sql).frame(frontend::QUERY))
            .await?;
        let announced = self.await_copy_start(backend::COPY_IN).await?;
        if let Err(e) = check_copy_format(format, announced) {
            self.fail_copy("nusadb: COPY format does not match the call")
                .await;
            return Err(e);
        }
        Ok(())
    }

    /// End a COPY load the server is waiting on (`CopyFail`) and read through its reply.
    async fn fail_copy(&mut self, message: &str) {
        let _ = self
            .write(&Writer::new().str(message).frame(frontend::COPY_FAIL))
            .await;
        self.drain_to_ready().await;
    }

    /// Bulk-export a table via `COPY <table> TO STDOUT` (§12.2), the async mirror of
    /// [`Connection::copy_out`](crate::Connection::copy_out). Writes every `CopyData` chunk into
    /// `sink` (raw bytes in the statement's format) and returns the number of rows exported.
    pub async fn copy_out<W: tokio::io::AsyncWrite + Unpin>(
        &mut self,
        sql: &str,
        sink: &mut W,
    ) -> Result<u64> {
        self.send(&[]).await?;
        self.copying = true;
        let exported = self.copy_out_exchange(sql, sink).await;
        self.end_copy();
        exported
    }

    async fn copy_out_exchange<W: tokio::io::AsyncWrite + Unpin>(
        &mut self,
        sql: &str,
        sink: &mut W,
    ) -> Result<u64> {
        self.start_copy_out(sql, None).await?;
        loop {
            let frame = self.recv().await?;
            match frame.kind {
                backend::COPY_DATA => sink.write_all(&frame.payload).await?,
                backend::COPY_DONE => break,
                backend::ERROR => {
                    let err = decode_error(&frame.payload);
                    self.drain_to_ready().await;
                    return Err(err);
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected message {:?} during COPY TO STDOUT",
                        other as char
                    )))
                }
            }
        }
        self.finish_copy().await
    }

    /// [`Connection::copy_out_rows`](crate::Connection::copy_out_rows) on an async connection.
    ///
    /// # Errors
    /// As [`Connection::copy_out_rows`](crate::Connection::copy_out_rows).
    pub async fn copy_out_rows(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let mut rows = copy::TextRows::default();
        self.copy_out_into(sql, COPY_TEXT, |chunk| rows.push(chunk))
            .await?;
        rows.finish()
    }

    /// [`Connection::copy_out_binary`](crate::Connection::copy_out_binary) on an async
    /// connection.
    ///
    /// # Errors
    /// As [`Connection::copy_out_binary`](crate::Connection::copy_out_binary).
    pub async fn copy_out_binary(
        &mut self,
        sql: &str,
        types: &[TypeTag],
    ) -> Result<Vec<Vec<Value>>> {
        let mut rows = copy::BinaryRows::new(types);
        self.copy_out_into(sql, COPY_BINARY, |chunk| rows.push(chunk))
            .await?;
        rows.finish()
    }

    /// A row export: every chunk goes to `sink`; an error from it is held until the server has
    /// finished, so the connection stays in step.
    async fn copy_out_into(
        &mut self,
        sql: &str,
        format: u8,
        mut sink: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<u64> {
        self.send(&[]).await?;
        self.copying = true;
        let exported = async {
            self.start_copy_out(sql, Some(format)).await?;
            let mut held: Option<Error> = None;
            loop {
                let frame = self.recv().await?;
                match frame.kind {
                    backend::COPY_DATA => {
                        if held.is_none() {
                            held = sink(&frame.payload).err();
                        }
                    }
                    backend::COPY_DONE => break,
                    backend::ERROR => {
                        let err = decode_error(&frame.payload);
                        self.drain_to_ready().await;
                        return Err(err);
                    }
                    other => {
                        return Err(Error::Protocol(format!(
                            "unexpected message {:?} during COPY TO STDOUT",
                            other as char
                        )))
                    }
                }
            }
            let count = self.finish_copy().await?;
            held.map_or(Ok(count), Err)
        }
        .await;
        self.end_copy();
        exported
    }

    /// Send a COPY ... TO STDOUT and wait for the server to start it, checking its format.
    async fn start_copy_out(&mut self, sql: &str, format: Option<u8>) -> Result<()> {
        self.write(&Writer::new().str(sql).frame(frontend::QUERY))
            .await?;
        let announced = self.await_copy_start(backend::COPY_OUT).await?;
        if let Err(e) = check_copy_format(format, announced) {
            self.drain_to_ready().await;
            return Err(e);
        }
        Ok(())
    }

    /// Read frames until the expected `CopyInResponse`/`CopyOutResponse` arrives and return the
    /// format it announces, surfacing a refused COPY (`Error` then `ReadyForQuery`) with the
    /// connection left ready. A COPY in the other direction is ended and refused.
    async fn await_copy_start(&mut self, expected: u8) -> Result<Option<u8>> {
        let mut err: Option<Error> = None;
        loop {
            let frame = self.recv().await?;
            match frame.kind {
                k if k == expected => return Ok(protocol::copy_format(&frame.payload)),
                backend::COPY_IN => {
                    self.fail_copy("nusadb: COPY direction does not match the call")
                        .await;
                    return Err(wrong_direction(expected));
                }
                backend::COPY_OUT => {
                    self.drain_to_ready().await;
                    return Err(wrong_direction(expected));
                }
                backend::ERROR => err = Some(decode_error(&frame.payload)),
                backend::READY => {
                    return Err(err.unwrap_or_else(|| {
                        Error::Protocol("COPY: server did not start the copy".to_owned())
                    }))
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected message {:?} starting COPY",
                        other as char
                    )))
                }
            }
        }
    }

    /// Drain the tail of a COPY exchange to `ReadyForQuery`, returning the `COPY <n>` row count.
    async fn finish_copy(&mut self) -> Result<u64> {
        let mut tag = String::new();
        let mut err: Option<Error> = None;
        loop {
            let frame = self.recv().await?;
            match frame.kind {
                backend::COMMAND_COMPLETE => tag = Reader::new(&frame.payload).str()?,
                backend::COPY_DONE => {}
                backend::ERROR => err = Some(decode_error(&frame.payload)),
                backend::READY => {
                    if let Some(e) = err {
                        return Err(e);
                    }
                    return Ok(copy_count(&tag));
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "unexpected message {:?} finishing COPY",
                        other as char
                    )))
                }
            }
        }
    }

    /// Best-effort resync: read and discard frames until `ReadyForQuery`.
    async fn drain_to_ready(&mut self) {
        while let Ok(frame) = self.recv().await {
            if frame.kind == backend::READY {
                break;
            }
        }
    }

    /// This connection's `(pid, secret)` for out-of-band cancellation (§13).
    #[must_use]
    pub fn cancel_handle(&self) -> CancelHandle {
        CancelHandle::new(&self.cancel_target, self.backend_pid, self.backend_secret)
    }

    /// The socket (with anything already buffered from it), the cancel key, and the
    /// notifications received so far: what an [`AsyncClient`](crate::AsyncClient) takes over.
    pub(crate) fn into_parts(
        self,
    ) -> (
        BufReader<AsyncTransport>,
        CancelHandle,
        VecDeque<Notification>,
        NoticeSink,
    ) {
        let cancel = self.cancel_handle();
        (self.stream, cancel, self.notifications, self.notices)
    }

    /// Whether extended-protocol results come in the binary format.
    pub(crate) fn binary_results(&self) -> bool {
        self.binary
    }

    /// Where this connection's transaction stands, as of the last statement it ran.
    #[must_use]
    pub fn transaction_status(&self) -> TransactionStatus {
        self.txn_status
    }

    /// Whether this connection is inside a transaction (open or failed).
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        self.txn_status != TransactionStatus::Idle
    }

    /// Whether reading or writing the socket has failed, the server's reply could not be read, or
    /// a call was cancelled part way through. A broken connection's state is unknown; drop it
    /// rather than reuse it.
    #[must_use]
    pub fn is_broken(&self) -> bool {
        self.broken || self.copying
    }

    /// A COPY that ended before the server's `ReadyForQuery` left the exchange part way.
    fn end_copy(&mut self) {
        if self.copying {
            self.copying = false;
            self.broken = true;
        }
    }

    /// Politely close the connection (`Terminate`).
    pub async fn close(mut self) {
        if !self.broken {
            let _ = self.send(&Writer::new().frame(frontend::TERMINATE)).await;
        }
    }
}

/// The rows of a query, read a batch at a time (see [`AsyncConnection::query_stream`]). Call
/// [`Self::next`] until it returns `None`; an error ends it. Dropping it before the end is fine:
/// the connection finishes the exchange before its next statement.
pub struct AsyncRowStream<'c> {
    conn: &'c mut AsyncConnection,
    state: StreamState,
    batch: u32,
}

impl AsyncRowStream<'_> {
    /// The next row, `None` after the last.
    pub async fn next(&mut self) -> Option<Result<Row>> {
        loop {
            if let Some(row) = self.state.buffered.pop_front() {
                return Some(Ok(row));
            }
            if self.state.done || self.state.stopped {
                return None;
            }
            if let Err(e) = self.fetch(true).await {
                self.state.stopped = true;
                return Some(Err(e));
            }
        }
    }

    /// The result's column names.
    #[must_use]
    pub fn columns(&self) -> &[String] {
        &self.state.columns
    }

    /// The result's column types.
    #[must_use]
    pub fn column_types(&self) -> &[TypeTag] {
        &self.state.types
    }

    /// The command tag (`SELECT n`), once every row has been read.
    #[must_use]
    pub fn tag(&self) -> Option<&str> {
        self.state.tag.as_deref()
    }

    async fn fetch(&mut self, ask: bool) -> Result<()> {
        if ask {
            self.conn.write(&execute_portal("", self.batch)).await?;
        }
        loop {
            let frame = self.conn.recv().await?;
            match self.state.push(&frame)? {
                StreamStep::More => {}
                StreamStep::Suspended => return Ok(()),
                StreamStep::Complete => {
                    self.conn.sync_and_drain().await?;
                    self.state.done = true;
                    return Ok(());
                }
                StreamStep::Failed(error) => {
                    self.conn.sync_and_drain().await?;
                    self.state.done = true;
                    return Err(error);
                }
            }
        }
    }
}

impl Drop for AsyncRowStream<'_> {
    fn drop(&mut self) {
        if !self.state.done {
            self.conn.unsettled = true;
        }
    }
}

fn broken_connection() -> Error {
    Error::Protocol(
        "the connection is broken (a read or write failed or was cancelled part way); open a new one"
            .to_owned(),
    )
}

fn expect_auth_sub(frame: Frame, expect: u32) -> Result<String> {
    if frame.kind == backend::ERROR {
        return Err(decode_error(&frame.payload));
    }
    if frame.kind != backend::AUTH {
        return Err(Error::Protocol(format!(
            "expected auth message, got {:?}",
            frame.kind as char
        )));
    }
    let mut r = Reader::new(&frame.payload);
    let sub = r.u32()?;
    if sub != expect {
        return Err(Error::Protocol(format!(
            "expected auth sub-code {expect}, got {sub}"
        )));
    }
    let rest = r.rest()?;
    String::from_utf8(rest.to_vec())
        .map_err(|_| Error::Protocol("invalid UTF-8 in SASL message".to_owned()))
}

async fn build_async_transport(tcp: TcpStream, config: &Config) -> Result<AsyncTransport> {
    let Some(tls) = &config.tls else {
        return Ok(AsyncTransport::Plain(tcp));
    };
    #[cfg(feature = "async-tls")]
    {
        let client_config = crate::transport::tls::client_config(tls)?;
        let server_name = crate::transport::tls::server_name(&config.host)?;
        let connector = tokio_rustls::TlsConnector::from(client_config);
        let stream = connector
            .connect(server_name, tcp)
            .await
            .map_err(|e| Error::Protocol(format!("TLS handshake failed: {e}")))?;
        Ok(AsyncTransport::Tls(Box::new(stream)))
    }
    #[cfg(not(feature = "async-tls"))]
    {
        let _ = tls;
        Err(Error::Config(
            "TLS requested but the `async-tls` feature is not enabled".to_owned(),
        ))
    }
}

/// An async connection pool: [`AsyncPool::get`] awaits a free connection (up to the pool's size,
/// the whole checkout within [`PoolOptions::acquire_timeout`]), opening one on demand, and returns
/// it to the pool on drop. As with [`Pool`](crate::Pool), a pool larger than the server's
/// `--max-connections` limit can wait in the server's queue for a new connection; the acquire
/// timeout bounds that wait too. A returned connection is cleaned before its next use: one left inside a transaction is
/// rolled back, and with [`PoolOptions::reset_on_return`] its session is reset; a broken one, or one
/// past [`PoolOptions::idle_timeout`] or [`PoolOptions::max_lifetime`], is closed instead.
#[derive(Clone)]
pub struct AsyncPool {
    config: Arc<Config>,
    options: Arc<PoolOptions>,
    sem: Arc<tokio::sync::Semaphore>,
    idle: Arc<std::sync::Mutex<Vec<AsyncIdle>>>,
}

/// An idle pooled connection, its age, and whether it must be cleaned before it is used again.
struct AsyncIdle {
    conn: AsyncConnection,
    opened: std::time::Instant,
    since: std::time::Instant,
    dirty: bool,
}

impl AsyncPool {
    /// Create a pool of up to `max_size` connections (created lazily) with the default
    /// [`PoolOptions`]. `max_size` is clamped to >= 1.
    pub fn new(config: Config, max_size: usize) -> Result<Self> {
        Ok(Self::with_options(config, PoolOptions::new(max_size)))
    }

    /// Create a pool with `options`.
    #[must_use]
    pub fn with_options(config: Config, options: PoolOptions) -> Self {
        let max_size = options.max_size();
        Self {
            config: Arc::new(config),
            options: Arc::new(options),
            sem: Arc::new(tokio::sync::Semaphore::new(max_size)),
            idle: Arc::new(std::sync::Mutex::new(Vec::with_capacity(max_size))),
        }
    }

    /// Check out a connection, awaiting a free slot when the pool is saturated.
    ///
    /// The acquire timeout bounds the whole call: waiting for a free slot, cleaning a returned
    /// connection, opening a new one (until the server is ready for queries) and the checkout
    /// test. A server at its `--max-connections` limit keeps a new connection waiting in its
    /// queue, so a pool larger than that limit can wait on the server rather than on the pool;
    /// the acquire timeout ends that wait too. A connection that was not ready in time is closed
    /// and its slot given back.
    ///
    /// # Errors
    /// [`Error::Pool`] when no connection is ready within the acquire timeout; a connection error
    /// when opening a new one fails, or when it does not open within the config's connect
    /// timeout, if that ends first.
    pub async fn get(&self) -> Result<AsyncPooled> {
        let Some(limit) = self.options.acquire_timeout else {
            return self.checkout(&AtomicU8::new(WAITING)).await;
        };
        // What the checkout was doing when the time ran out, for the error.
        let stage = AtomicU8::new(WAITING);
        match tokio::time::timeout(limit, self.checkout(&stage)).await {
            Ok(result) => result,
            Err(_) => Err(acquire_timed_out(
                stage.load(Ordering::Relaxed),
                limit,
                self.options.max_size(),
            )),
        }
    }

    /// [`Self::get`] without its time limit; `stage` records what it is doing.
    async fn checkout(&self, stage: &AtomicU8) -> Result<AsyncPooled> {
        let permit = Arc::clone(&self.sem)
            .acquire_owned()
            .await
            .map_err(|_| Error::Pool("pool closed".to_owned()))?;
        stage.store(CHECKING, Ordering::Relaxed);
        // Close every connection that has outlived its limits, not only the ones checked out.
        let expired: Vec<AsyncIdle> = self.idle.lock().map_or_else(
            |_| Vec::new(),
            |mut idle| {
                let (old, keep) = std::mem::take(&mut *idle)
                    .into_iter()
                    .partition(|i| self.options.expired(i.opened, i.since));
                *idle = keep;
                old
            },
        );
        for idle in expired {
            idle.conn.close().await;
        }
        loop {
            let next = self.idle.lock().ok().and_then(|mut idle| idle.pop());
            let Some(idle) = next else {
                stage.store(OPENING, Ordering::Relaxed);
                let conn = AsyncConnection::connect_config(&self.config).await?;
                return Ok(AsyncPooled {
                    conn: Some(conn),
                    opened: std::time::Instant::now(),
                    options: Arc::clone(&self.options),
                    idle: Arc::clone(&self.idle),
                    _permit: permit,
                });
            };
            stage.store(CHECKING, Ordering::Relaxed);
            if self.options.expired(idle.opened, idle.since) {
                idle.conn.close().await;
                continue;
            }
            let mut conn = idle.conn;
            if idle.dirty && !clean_async(&mut conn, self.options.reset_on_return).await {
                continue;
            }
            if self.options.test_on_checkout && conn.query("SELECT 1").await.is_err() {
                continue;
            }
            return Ok(AsyncPooled {
                conn: Some(conn),
                opened: idle.opened,
                options: Arc::clone(&self.options),
                idle: Arc::clone(&self.idle),
                _permit: permit,
            });
        }
    }

    /// How many connections are idle in the pool.
    #[must_use]
    pub fn idle(&self) -> usize {
        self.idle.lock().map_or(0, |idle| idle.len())
    }
}

/// Roll back an open transaction and, when asked, reset the session. `false` when the connection
/// could not be cleaned and must be dropped.
async fn clean_async(conn: &mut AsyncConnection, reset: bool) -> bool {
    if conn.unsettled {
        conn.unsettled = false;
        if conn.sync_and_drain().await.is_err() {
            return false;
        }
    }
    if conn.in_transaction() && conn.query("ROLLBACK").await.is_err() {
        return false;
    }
    // The reset also clears the settings the connection's config applies; apply them again.
    if reset
        && (conn.query("RESET ALL").await.is_err()
            || conn.query("UNLISTEN *").await.is_err()
            || conn.apply_session().await.is_err())
    {
        return false;
    }
    // Notifications and notices for the last user, and the handler it set, are not the next
    // user's.
    let _ = conn.notifications();
    conn.notices.reset();
    true
}

/// A connection checked out of an [`AsyncPool`]; returns to the pool on drop. Derefs to
/// [`AsyncConnection`], so call its async methods directly.
pub struct AsyncPooled {
    conn: Option<AsyncConnection>,
    opened: std::time::Instant,
    options: Arc<PoolOptions>,
    idle: Arc<std::sync::Mutex<Vec<AsyncIdle>>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl AsyncPooled {
    /// Drop this connection instead of returning it to the pool; the pool opens a fresh one when
    /// needed.
    pub fn discard(mut self) {
        self.conn.take();
    }
}

impl std::ops::Deref for AsyncPooled {
    type Target = AsyncConnection;
    fn deref(&self) -> &AsyncConnection {
        self.conn.as_ref().expect("connection present until drop")
    }
}

impl std::ops::DerefMut for AsyncPooled {
    fn deref_mut(&mut self) -> &mut AsyncConnection {
        self.conn.as_mut().expect("connection present until drop")
    }
}

impl Drop for AsyncPooled {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else {
            return;
        };
        let too_old = self
            .options
            .max_lifetime
            .is_some_and(|l| self.opened.elapsed() >= l);
        if conn.is_broken() || too_old {
            return;
        }
        // Cleaning needs a round trip, which a drop cannot await: the next checkout does it.
        let dirty = conn.in_transaction() || self.options.reset_on_return;
        if let Ok(mut idle) = self.idle.lock() {
            idle.push(AsyncIdle {
                conn,
                opened: self.opened,
                since: std::time::Instant::now(),
                dirty,
            });
        }
    }
}
