//! Async API on the [Tokio](https://tokio.rs) runtime (feature `async`). [`AsyncConnection`] mirrors
//! the sync [`Connection`](crate::Connection) (handshake with trust or SCRAM-SHA-256, simple and
//! extended (parameterized / prepared) queries, transactions), and [`AsyncPool`] pools them. With the
//! `async-tls` feature, connections can run over implicit TLS 1.3 (tokio-rustls).
//!
//! The framing codec, SCRAM math, value decoding, and result assembly are shared with the sync path;
//! only the I/O is async.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

use crate::connection::{
    bind_frame, close_statement, copy_count, decode_error, decode_notification, describe_portal,
    execute_portal, param_tags, parse_frame, quote_identifier, quote_literal, session_sql,
    set_keepalive, CancelHandle, Config, Notification, Prepared, QueryResult, ResultAccumulator,
    Row, StreamState, StreamStep, STATEMENT_CACHE_SIZE,
};
use crate::error::{Error, Result};
use crate::pool::PoolOptions;
use crate::protocol::{
    auth, backend, frontend, Frame, Reader, TransactionStatus, TypeTag, Writer, HEADER_LEN,
    MAX_FRAME_LEN, PROTOCOL_MAGIC, PROTOCOL_MAJOR, PROTOCOL_MINOR, SCRAM_MECHANISM,
};
use crate::scram::Scram;
use crate::value::ToSql;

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
    /// The transaction status the last `ReadyForQuery` reported.
    txn_status: TransactionStatus,
    /// Set when reading or writing the socket failed: the connection's state is unknown.
    broken: bool,
}

impl AsyncConnection {
    /// Open a connection from a `nusadb://…` (or `nusadbs://…` for TLS) URL.
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_config(&Config::from_url(url)?).await
    }

    /// Open a connection from an explicit [`Config`].
    pub async fn connect_config(config: &Config) -> Result<Self> {
        let started = crate::trace::start();
        let result = Self::connect_untraced(config).await;
        crate::trace::connected(
            &config.host,
            config.port,
            &config.database,
            started,
            &result,
        );
        result
    }

    async fn connect_untraced(config: &Config) -> Result<Self> {
        let connect = TcpStream::connect((config.host.as_str(), config.port));
        let tcp = match config.connect_timeout {
            Some(timeout) => tokio::time::timeout(timeout, connect).await.map_err(|_| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "connect timed out",
                ))
            })??,
            None => connect.await?,
        };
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
            txn_status: TransactionStatus::Idle,
            broken: false,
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
        if frames.is_empty() {
            return Ok(());
        }
        self.write(frames).await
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

    async fn collect(&mut self) -> Result<QueryResult> {
        let mut acc = ResultAccumulator::new();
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
        let started = crate::trace::start();
        let result = self.query_untraced(sql).await;
        crate::trace::finished("query", sql, started, &result);
        result
    }

    async fn query_untraced(&mut self, sql: &str) -> Result<QueryResult> {
        let frame = Writer::new().str(sql).frame(frontend::QUERY);
        self.send(&frame).await?;
        self.collect().await
    }

    /// Run a query with positional `$1..$n` parameters (extended protocol, one-shot unnamed statement).
    pub async fn query_params(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<QueryResult> {
        let started = crate::trace::start();
        let result = self.query_params_untraced(sql, params).await;
        crate::trace::finished("query_params", sql, started, &result);
        result
    }

    async fn query_params_untraced(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<QueryResult> {
        let encoded: Vec<Option<Vec<u8>>> = params
            .iter()
            .map(|p| p.try_to_sql_text())
            .collect::<Result<_>>()?;
        let mut batch = parse_frame("", sql, &param_tags(params));
        batch.extend_from_slice(&bind_frame("", "", &encoded));
        batch.extend_from_slice(&describe_portal(""));
        batch.extend_from_slice(&execute_portal("", 0));
        batch.extend_from_slice(&Writer::new().frame(frontend::SYNC));
        self.send(&batch).await?;
        self.collect().await
    }

    /// Prepare a statement for repeated execution. Reuse it with [`Self::query_prepared`].
    pub async fn prepare(&mut self, sql: &str) -> Result<Prepared> {
        let started = crate::trace::start();
        let result = self.prepare_untraced(sql).await;
        crate::trace::finished("prepare", sql, started, &result);
        result
    }

    async fn prepare_untraced(&mut self, sql: &str) -> Result<Prepared> {
        self.stmt_counter += 1;
        let name = format!("nusadb_stmt_{}", self.stmt_counter);
        let mut batch = parse_frame(&name, sql, &[]);
        batch.extend_from_slice(&Writer::new().frame(frontend::SYNC));
        self.send(&batch).await?;
        self.collect().await?;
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
        let started = crate::trace::start();
        let result = self.query_prepared_untraced(stmt, params).await;
        crate::trace::finished("query_prepared", stmt.sql(), started, &result);
        result
    }

    async fn query_prepared_untraced(
        &mut self,
        stmt: &Prepared,
        params: &[&dyn ToSql],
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
        batch.extend_from_slice(&bind_frame("", stmt.name(), &encoded));
        batch.extend_from_slice(&describe_portal(""));
        batch.extend_from_slice(&execute_portal("", 0));
        batch.extend_from_slice(&Writer::new().frame(frontend::SYNC));
        self.send(&batch).await?;
        // A failed exchange may have failed at the Parse: forget it, so the next use parses again.
        self.collect()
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
        self.collect().await.map(|_| ())
    }

    /// [`Self::prepare`], reusing the statement this connection already prepared for the same SQL.
    /// Up to [`STATEMENT_CACHE_SIZE`] statements are kept; past that the oldest is closed.
    ///
    /// # Errors
    /// A server or I/O error.
    pub async fn prepare_cached(&mut self, sql: &str) -> Result<Prepared> {
        if let Some(stmt) = self.stmt_cache.get(sql) {
            return Ok(stmt.clone());
        }
        let stmt = self.prepare(sql).await?;
        self.stmt_cache.insert(sql.to_owned(), stmt.clone());
        self.stmt_cache_order.push_back(sql.to_owned());
        while self.stmt_cache_order.len() > STATEMENT_CACHE_SIZE {
            if let Some(oldest) = self.stmt_cache_order.pop_front() {
                if let Some(evicted) = self.stmt_cache.remove(&oldest) {
                    // The new statement is ready either way; a failed close only leaves the old
                    // one allocated on the server (and marks the connection broken on I/O).
                    let _ = self.close_prepared(&evicted).await;
                }
            }
        }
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
        let mut batch = parse_frame("", sql, &param_tags(params));
        batch.extend_from_slice(&bind_frame("", "", &encoded));
        batch.extend_from_slice(&describe_portal(""));
        batch.extend_from_slice(&execute_portal("", batch_rows));
        self.send(&batch).await?;
        let mut stream = AsyncRowStream {
            conn: self,
            state: StreamState::new(),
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
        crate::transaction::committed(&self.query("COMMIT").await?.tag)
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
        if let Some(note) = self.notifications.pop_front() {
            return Ok(Some(note));
        }
        // Wait for the first byte without consuming any, so a timeout never cuts a frame in half.
        if let Some(dur) = timeout {
            use tokio::io::AsyncBufReadExt as _;
            match tokio::time::timeout(dur, self.stream.fill_buf()).await {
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
        if frame.kind == backend::NOTIFICATION_RESPONSE {
            Ok(Some(decode_notification(&frame)?))
        } else {
            Err(Error::Protocol(format!(
                "unexpected message {:?} while polling for notifications",
                frame.kind as char
            )))
        }
    }

    /// Bulk-load a table via `COPY <table> FROM STDIN` (§12.1), the async mirror of
    /// [`Connection::copy_in`](crate::Connection::copy_in). Streams `source`'s text-format bytes
    /// (tab-delimited, `\N` for NULL) as `CopyData` frames and returns the number of rows loaded.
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
        self.write(&Writer::new().str(sql).frame(frontend::QUERY))
            .await?;
        self.await_copy_start(backend::COPY_IN).await?;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            match source.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    self.write(&Writer::new().raw(&buf[..n]).frame(frontend::COPY_DATA))
                        .await?;
                }
                Err(e) => {
                    let _ = self
                        .write(
                            &Writer::new()
                                .str("nusadb: client read error during COPY")
                                .frame(frontend::COPY_FAIL),
                        )
                        .await;
                    self.drain_to_ready().await;
                    return Err(Error::Io(e));
                }
            }
        }
        self.write(&Writer::new().frame(frontend::COPY_DONE))
            .await?;
        self.finish_copy().await
    }

    /// Bulk-export a table via `COPY <table> TO STDOUT` (§12.2), the async mirror of
    /// [`Connection::copy_out`](crate::Connection::copy_out). Writes every `CopyData` chunk into
    /// `sink` (raw text-format bytes) and returns the number of rows exported.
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
        self.write(&Writer::new().str(sql).frame(frontend::QUERY))
            .await?;
        self.await_copy_start(backend::COPY_OUT).await?;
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

    /// Read frames until the expected `CopyInResponse`/`CopyOutResponse` arrives, surfacing a refused
    /// COPY (`Error` then `ReadyForQuery`) with the connection left ready.
    async fn await_copy_start(&mut self, expected: u8) -> Result<()> {
        let mut err: Option<Error> = None;
        loop {
            let frame = self.recv().await?;
            match frame.kind {
                k if k == expected => return Ok(()),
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
    ) {
        let cancel = self.cancel_handle();
        (self.stream, cancel, self.notifications)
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
        let client_config = crate::tls::client_config(tls)?;
        let server_name = crate::tls::server_name(&config.host)?;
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
/// at most [`PoolOptions::acquire_timeout`]), opening one on demand, and returns it to the pool on
/// drop. A returned connection is cleaned before its next use: one left inside a transaction is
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
    /// # Errors
    /// [`Error::Pool`] when no connection frees up within the acquire timeout; a connection error
    /// when opening a new one fails.
    pub async fn get(&self) -> Result<AsyncPooled> {
        let acquire = Arc::clone(&self.sem).acquire_owned();
        let permit = match self.options.acquire_timeout {
            Some(limit) => tokio::time::timeout(limit, acquire).await.map_err(|_| {
                Error::Pool(format!(
                    "no connection became free within {limit:?} (pool size {})",
                    self.options.max_size()
                ))
            })?,
            None => acquire.await,
        }
        .map_err(|_| Error::Pool("pool closed".to_owned()))?;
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
                let conn = AsyncConnection::connect_config(&self.config).await?;
                return Ok(AsyncPooled {
                    conn: Some(conn),
                    opened: std::time::Instant::now(),
                    options: Arc::clone(&self.options),
                    idle: Arc::clone(&self.idle),
                    _permit: permit,
                });
            };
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
    let _ = conn.notifications();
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
