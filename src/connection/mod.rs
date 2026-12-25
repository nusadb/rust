//! A single connection to a NusaDB server: TCP + handshake (trust or SCRAM-SHA-256), simple and
//! extended (parameterized / prepared) queries, and transaction control.

pub(crate) mod copy;
pub(crate) mod cursor;
pub(crate) mod notice;
pub(crate) mod pipeline;
pub(crate) mod pool;
pub(crate) mod trace;
pub(crate) mod transaction;
pub(crate) mod twophase;

use std::collections::VecDeque;
use std::io::BufReader;
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::connection::notice::{decode_notice, Notice, NoticeHandler, NoticeSink};
use crate::connection::pipeline::Pipeline;
use crate::error::{Error, Result};
use crate::transport::tls::TlsConfig;
use crate::transport::Transport;
use crate::types::value::{ToSql, Value};
use crate::wire::protocol::{
    self, auth, backend, frontend, Frame, Reader, TransactionStatus, TypeTag, Writer,
    PROTOCOL_MAGIC, PROTOCOL_MAJOR, PROTOCOL_MINOR, SCRAM_MECHANISM,
};
use crate::wire::scram::Scram;

/// How to reach and authenticate to a server.
#[derive(Debug, Clone)]
pub struct Config {
    /// Host (default `127.0.0.1`).
    pub host: String,
    /// TCP port (default `5678`).
    pub port: u16,
    /// Authenticating role.
    pub user: String,
    /// Password for SCRAM, or `None` for a trust-on-startup server.
    pub password: Option<String>,
    /// Target database (default `nusadb`).
    pub database: String,
    /// The longest opening a connection may take, or `None` for no limit: the TCP connect (all
    /// the host's addresses together), the TLS handshake, the startup and authentication
    /// exchange, and the session settings, until the server is ready for queries. A server at its
    /// `--max-connections` limit keeps a new connection waiting in its queue, and this ends that
    /// wait too, with an [`Error::Io`] of kind [`std::io::ErrorKind::TimedOut`]. It also bounds
    /// the connection a [`CancelHandle`] opens.
    pub connect_timeout: Option<Duration>,
    /// TLS settings, or `None` for a plaintext connection. Requires the `tls` feature to take effect
    /// (a `Some` value without the feature is a [`Error::Config`] at connect time).
    pub tls: Option<TlsConfig>,
    /// Send TCP keepalive probes once the connection has been idle this long, so a dead server or
    /// a dropped network path is noticed. `None` leaves the operating system's default.
    pub keepalive: Option<Duration>,
    /// Have the server cancel any statement that runs longer than this (it fails with SQLSTATE
    /// `57014`). Set for the session at connect, and again after a pool resets the session.
    /// `None` keeps the server's setting.
    pub statement_timeout: Option<Duration>,
    /// Ask for results in the binary format (§11.2) on every statement sent through the extended
    /// protocol (anything with parameters, prepared statements, streams and pipelines). Values
    /// decode the same either way; binary skips the text parsing of numbers, dates and times.
    /// Simple [`Connection::query`] calls and cursor fetches stay in text. Default `false`.
    pub binary_results: bool,
    /// Prepare a parameterized statement on the server once the same SQL has run this many times
    /// through [`Connection::query_params`], and run it as a prepared statement from then on
    /// (kept in the statement cache, [`STATEMENT_CACHE_SIZE`] at most). `None` never prepares on
    /// its own. Default `Some(5)`.
    pub prepare_threshold: Option<u32>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port: 5678,
            user: "nusadb-root".to_owned(),
            password: Some("nusadb-root".to_owned()),
            database: "nusadb".to_owned(),
            connect_timeout: None,
            tls: None,
            keepalive: None,
            statement_timeout: None,
            binary_results: false,
            prepare_threshold: Some(DEFAULT_PREPARE_THRESHOLD),
        }
    }
}

/// The default [`Config::prepare_threshold`].
pub const DEFAULT_PREPARE_THRESHOLD: u32 = 5;

impl Config {
    /// Parse a `nusadb://[user[:password]@]host[:port][/database][?key=value&...]` URL into a
    /// [`Config`]. The `nusadbs://` scheme enables TLS (with public-root verification). An IPv6
    /// host goes in brackets (`nusadb://[::1]:5678/db`); percent-encode reserved characters in
    /// the user, password and database.
    ///
    /// Query keys:
    ///
    /// | key | value |
    /// |---|---|
    /// | `connect_timeout`, `statement_timeout`, `keepalive` | a duration: `30` (seconds), `500ms`, `30s`, `5min`, `1h` |
    /// | `tls` | `disable`, `require` (verify against the public roots), or `insecure` (no verification; tests only) |
    /// | `tls_ca` | path of a PEM file of CA certificates to trust instead of the public roots |
    /// | `tls_cert`, `tls_key` | paths of the PEM client certificate and key, for a server that requires one |
    /// | `binary_results` | `true` or `false`: results in the binary format |
    /// | `prepare_threshold` | runs before a statement is prepared, or `none` to never prepare on its own |
    ///
    /// # Errors
    /// [`Error::Config`] on a malformed URL, an unknown key or value, or a file that cannot be
    /// read.
    pub fn from_url(url: &str) -> Result<Self> {
        let mut cfg = Self::default();
        let rest = if let Some(rest) = url.strip_prefix("nusadbs://") {
            cfg.tls = Some(TlsConfig::with_public_roots());
            rest
        } else {
            url.strip_prefix("nusadb://").ok_or_else(|| {
                Error::Config("URL must start with nusadb:// or nusadbs://".to_owned())
            })?
        };
        let (rest, query) = match rest.split_once('?') {
            Some((rest, query)) => (rest, Some(query)),
            None => (rest, None),
        };
        // The host cannot hold an `@`, so the last one ends the user and password.
        let (authority, hostpart) = match rest.rsplit_once('@') {
            Some((auth, host)) => (Some(auth), host),
            None => (None, rest),
        };
        if let Some(auth) = authority {
            let (user, pass) = match auth.split_once(':') {
                Some((u, p)) => (u, Some(p)),
                None => (auth, None),
            };
            if !user.is_empty() {
                cfg.user = decode_pct(user)?;
            }
            cfg.password = pass.map(decode_pct).transpose()?;
        }
        let (host_port, db) = match hostpart.split_once('/') {
            Some((hp, db)) => (hp, Some(db)),
            None => (hostpart, None),
        };
        let (host, port) = split_host_port(host_port)?;
        if !host.is_empty() {
            cfg.host = host.to_owned();
        }
        if let Some(port) = port {
            cfg.port = port
                .parse()
                .map_err(|_| Error::Config(format!("invalid port {port:?}")))?;
        }
        if let Some(db) = db.filter(|db| !db.is_empty()) {
            cfg.database = decode_pct(db)?;
        }
        if let Some(query) = query {
            cfg.apply_query(query)?;
        }
        Ok(cfg)
    }

    fn apply_query(&mut self, query: &str) -> Result<()> {
        let mut tls_mode = None;
        let mut ca = None;
        let mut client_cert = None;
        let mut client_key = None;
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let value = decode_pct(value)?;
            match key {
                "connect_timeout" => self.connect_timeout = Some(positive(key, &value)?),
                "statement_timeout" => self.statement_timeout = Some(parse_duration(key, &value)?),
                "keepalive" => self.keepalive = Some(positive(key, &value)?),
                "tls" => match value.as_str() {
                    "disable" | "require" | "insecure" => tls_mode = Some(value),
                    other => {
                        return Err(Error::Config(format!(
                            "tls must be disable, require or insecure, not {other:?}"
                        )))
                    }
                },
                "tls_ca" => ca = Some(read_file(key, &value)?),
                "tls_cert" => client_cert = Some(read_file(key, &value)?),
                "tls_key" => client_key = Some(read_file(key, &value)?),
                "binary_results" => {
                    self.binary_results = match value.as_str() {
                        "true" | "1" | "on" => true,
                        "false" | "0" | "off" => false,
                        other => {
                            return Err(Error::Config(format!(
                                "binary_results must be true or false, not {other:?}"
                            )))
                        }
                    }
                }
                "prepare_threshold" => {
                    self.prepare_threshold = match value.as_str() {
                        "none" | "off" => None,
                        n => Some(n.parse().map_err(|_| {
                            Error::Config(format!(
                                "prepare_threshold must be a count or none, not {n:?}"
                            ))
                        })?),
                    }
                }
                other => return Err(Error::Config(format!("unknown URL parameter {other:?}"))),
            }
        }
        if client_cert.is_some() != client_key.is_some() {
            return Err(Error::Config("tls_cert and tls_key go together".to_owned()));
        }
        let wants_tls_files = ca.is_some() || client_cert.is_some();
        // The keys combine the same way in any order; contradictions are errors.
        match tls_mode.as_deref() {
            Some("disable") if wants_tls_files => {
                return Err(Error::Config(
                    "tls=disable contradicts tls_ca / tls_cert".to_owned(),
                ))
            }
            Some("disable") => {
                self.tls = None;
                return Ok(());
            }
            Some("insecure") if ca.is_some() => {
                return Err(Error::Config(
                    "tls=insecure skips verification, so tls_ca would be ignored".to_owned(),
                ))
            }
            Some("insecure") => self.tls = Some(TlsConfig::danger_insecure()),
            Some(_) => {
                self.tls.get_or_insert_with(TlsConfig::default);
            }
            None if wants_tls_files => {
                self.tls.get_or_insert_with(TlsConfig::default);
            }
            None => {}
        }
        if let Some(tls) = self.tls.as_mut() {
            if ca.is_some() {
                tls.ca_cert_pem = ca;
            }
            if client_cert.is_some() {
                tls.client_cert_pem = client_cert;
                tls.client_key_pem = client_key;
            }
        }
        Ok(())
    }
}

/// A duration that must be more than zero.
fn positive(key: &str, value: &str) -> Result<Duration> {
    let duration = parse_duration(key, value)?;
    if duration.is_zero() {
        return Err(Error::Config(format!("{key} must be more than zero")));
    }
    Ok(duration)
}

/// Split `host[:port]`, where an IPv6 host is written in brackets (`[::1]:5678`).
fn split_host_port(host_port: &str) -> Result<(&str, Option<&str>)> {
    if let Some(bracketed) = host_port.strip_prefix('[') {
        let (host, after) = bracketed
            .split_once(']')
            .ok_or_else(|| Error::Config(format!("unclosed [ in host {host_port:?}")))?;
        return match after {
            "" => Ok((host, None)),
            port => port
                .strip_prefix(':')
                .map(|p| (host, Some(p)))
                .ok_or_else(|| Error::Config(format!("unexpected {port:?} after the host"))),
        };
    }
    match host_port.split_once(':') {
        Some((host, port)) if !port.contains(':') => Ok((host, Some(port))),
        Some(_) => Err(Error::Config(format!(
            "an IPv6 host goes in brackets, as in [::1]:5678 (got {host_port:?})"
        ))),
        None => Ok((host_port, None)),
    }
}

/// A duration in a URL: a number of seconds, or a number with `ms`, `s`, `min` or `h`.
fn parse_duration(key: &str, value: &str) -> Result<Duration> {
    let split = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (digits, unit) = value.split_at(split);
    let n: u64 = digits
        .parse()
        .map_err(|_| Error::Config(format!("{key}: invalid duration {value:?}")))?;
    let duration = match unit {
        "" | "s" => Duration::from_secs(n),
        "ms" => Duration::from_millis(n),
        "min" => n
            .checked_mul(60)
            .map(Duration::from_secs)
            .unwrap_or(Duration::MAX),
        "h" => n
            .checked_mul(3600)
            .map(Duration::from_secs)
            .unwrap_or(Duration::MAX),
        _ => {
            return Err(Error::Config(format!(
                "{key}: invalid duration {value:?} (use ms, s, min or h)"
            )))
        }
    };
    Ok(duration)
}

fn read_file(key: &str, path: &str) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| Error::Config(format!("{key}: reading {path:?}: {e}")))
}

/// Percent-decoding for URL components (`%XX`). A `%` not followed by two hex digits is an error,
/// as is a result that is not UTF-8.
fn decode_pct(s: &str) -> Result<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = bytes
                .get(i + 1..i + 3)
                .and_then(|h| std::str::from_utf8(h).ok())
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .ok_or_else(|| Error::Config("invalid percent-encoding in the URL".to_owned()))?;
            out.push(hex);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| Error::Config("percent-encoding in the URL is not UTF-8".to_owned()))
}

/// One result row: its column values, plus a shared handle to the column names for by-name access.
#[derive(Debug, Clone)]
pub struct Row {
    columns: Arc<Vec<String>>,
    values: Vec<Value>,
}

impl Row {
    /// The number of columns.
    #[must_use]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether the row has no columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Borrow the raw [`Value`] at `idx`.
    #[must_use]
    pub fn value(&self, idx: usize) -> Option<&Value> {
        self.values.get(idx)
    }

    /// All raw values.
    #[must_use]
    pub fn values(&self) -> &[Value] {
        &self.values
    }

    /// Read column `idx` into `T`.
    pub fn get<T: crate::types::value::FromSql>(&self, idx: usize) -> Result<T> {
        let v = self
            .values
            .get(idx)
            .ok_or_else(|| Error::Conversion(format!("column index {idx} out of range")))?;
        T::from_sql(v)
    }

    /// Read the column named `name` into `T`.
    pub fn get_by_name<T: crate::types::value::FromSql>(&self, name: &str) -> Result<T> {
        let idx = self
            .columns
            .iter()
            .position(|c| c == name)
            .ok_or_else(|| Error::Conversion(format!("no column named {name:?}")))?;
        self.get(idx)
    }

    /// The column names, in order.
    #[must_use]
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// The position of the column named `name`, if the row has one.
    #[must_use]
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c == name)
    }
}

/// The outcome of a query: column metadata, the rows, and the server's completion tag.
#[derive(Debug, Clone)]
pub struct QueryResult {
    /// Output column names, in order.
    pub columns: Vec<String>,
    /// Per-column declared type (1.1). All [`TypeTag::Unknown`] against a 1.0 server.
    pub column_types: Vec<TypeTag>,
    /// The result rows.
    pub rows: Vec<Row>,
    /// The `CommandComplete` tag (e.g. `"SELECT 3"`, `"INSERT 1"`).
    pub tag: String,
}

impl QueryResult {
    /// The affected/returned row count parsed from the trailing number of the command tag, if any.
    #[must_use]
    pub fn affected(&self) -> u64 {
        self.tag
            .rsplit(' ')
            .next()
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    }
}

/// A prepared statement: a name the server holds a parsed plan under, reusable across executions.
#[derive(Debug, Clone)]
pub struct Prepared {
    name: String,
    sql: String,
}

impl Prepared {
    pub(crate) fn new(name: String, sql: String) -> Self {
        Self { name, sql }
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn sql(&self) -> &str {
        &self.sql
    }
}

/// The overall format byte of a text `COPY` (§12).
pub(crate) const COPY_TEXT: u8 = 0;
/// The overall format byte of a binary `COPY` (§12.4).
pub(crate) const COPY_BINARY: u8 = 1;

/// Refuse a `COPY` whose format the server announced as other than the call writes or reads.
pub(crate) fn check_copy_format(wanted: Option<u8>, announced: Option<u8>) -> Result<()> {
    match (wanted, announced) {
        (Some(w), Some(a)) if w != a => Err(Error::Usage(if w == COPY_BINARY {
            "this call needs a binary COPY (WITH (FORMAT binary))".to_owned()
        } else {
            "this call needs a text COPY (no FORMAT binary)".to_owned()
        })),
        _ => Ok(()),
    }
}

/// The error for a `COPY` statement that copies the other way.
pub(crate) fn wrong_direction(expected: u8) -> Error {
    Error::Usage(if expected == backend::COPY_IN {
        "copy_in needs COPY ... FROM STDIN".to_owned()
    } else {
        "copy_out needs COPY ... TO STDOUT".to_owned()
    })
}

/// Encode rows into `buf` until it holds a chunk's worth; `false` once `rows` is spent.
pub(crate) fn fill_rows<I, R, P>(
    buf: &mut Vec<u8>,
    rows: &mut I,
    mut encode: impl FnMut(&[P], &mut Vec<u8>) -> Result<()>,
) -> Result<bool>
where
    I: Iterator<Item = R>,
    R: AsRef<[P]>,
{
    while buf.len() < copy::CHUNK_BYTES {
        match rows.next() {
            Some(row) => encode(row.as_ref(), buf)?,
            None => return Ok(false),
        }
    }
    Ok(true)
}

/// The type tags of `params`, in order, for a `Parse` (§10.1); empty when none declares a type.
pub(crate) fn param_tags(params: &[&dyn ToSql]) -> Vec<u8> {
    let tags: Vec<u8> = params.iter().map(|p| p.type_tag().to_byte()).collect();
    if tags.iter().all(|&t| t == 0) {
        Vec::new()
    } else {
        tags
    }
}

/// A `Parse` frame: statement `name`, its `sql`, and its parameters' declared type tags.
pub(crate) fn parse_frame(name: &str, sql: &str, tags: &[u8]) -> Vec<u8> {
    let mut w = Writer::new();
    w.str(name).str(sql);
    // A statement has at most u16::MAX parameters on the wire; more is a malformed statement the
    // server refuses, so the count is clamped rather than wrapped.
    w.u16(u16::try_from(tags.len()).unwrap_or(u16::MAX));
    w.raw(&tags[..tags.len().min(usize::from(u16::MAX))]);
    w.frame(frontend::PARSE)
}

/// A live connection to a NusaDB server.
/// An asynchronous `LISTEN`/`NOTIFY` notification delivered by the server (§ pub/sub). Collected by
/// the connection while it is idle and returned from [`Connection::notifications`] /
/// [`Connection::poll_notification`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notification {
    /// Backend pid of the connection that issued the `NOTIFY`.
    pub pid: u32,
    /// The channel the notification was sent on.
    pub channel: String,
    /// The payload (empty string when `NOTIFY` carried none).
    pub payload: String,
}

/// A synchronous connection to a NusaDB server.
pub struct Connection {
    stream: BufReader<Transport>,
    /// The connection's address and TLS settings, for [`CancelHandle`].
    cancel_target: Config,
    backend_pid: u32,
    backend_secret: u32,
    stmt_counter: u64,
    /// A COPY is under way: cleared by the `ReadyForQuery` that ends it.
    copying: bool,
    /// The SQL and parameter type tags each named statement was last parsed with.
    parsed: std::collections::HashMap<String, (String, Vec<u8>)>,
    /// Statements [`Connection::prepare_cached`] keeps, by SQL, oldest first.
    stmt_cache: std::collections::HashMap<String, Prepared>,
    stmt_cache_order: VecDeque<String>,
    /// Notifications received (buffered) while reading other frames; drained by `notifications()`.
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
}

impl Connection {
    /// Open a connection from a `nusadb://…` (or `nusadbs://…` for TLS) URL.
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_config(&Config::from_url(url)?)
    }

    /// Open a connection from an explicit [`Config`].
    ///
    /// With [`Config::connect_timeout`] set, the whole of opening the connection must fit in it:
    /// the TCP connect, the TLS handshake, the startup and authentication exchange, and the
    /// session settings, until the server is ready for queries. A server at its connection limit
    /// keeps a new connection waiting in its queue; past the timeout this returns an
    /// [`Error::Io`] of kind [`std::io::ErrorKind::TimedOut`].
    pub fn connect_config(config: &Config) -> Result<Self> {
        Self::open(config, None)
    }

    /// Open a connection that must be ready by `limit`, as well as within the config's connect
    /// timeout. A pool uses it to keep a checkout within its acquire timeout.
    pub(crate) fn open(config: &Config, limit: Option<Instant>) -> Result<Self> {
        let started = crate::connection::trace::start();
        let result = Self::open_untraced(config, limit);
        crate::connection::trace::connected(
            &config.host,
            config.port,
            &config.database,
            started,
            &result,
        );
        result
    }

    fn open_untraced(config: &Config, limit: Option<Instant>) -> Result<Self> {
        let deadline = earliest(config.connect_timeout.map(|t| Instant::now() + t), limit);
        Self::open_by(config, deadline).map_err(|e| match deadline {
            Some(deadline) if Instant::now() >= deadline && e.is_timeout() => {
                connect_timed_out(config)
            }
            _ => e,
        })
    }

    fn open_by(config: &Config, deadline: Option<Instant>) -> Result<Self> {
        let tcp = tcp_connect(config, deadline)?;
        tcp.set_nodelay(true).ok();
        set_keepalive(&socket2::SockRef::from(&tcp), config.keepalive)?;
        let mut transport = build_transport(tcp, config)?;
        transport.set_deadline(deadline)?;
        let mut conn = Self {
            stream: BufReader::new(transport),
            cancel_target: Config {
                password: None,
                ..config.clone()
            },
            backend_pid: 0,
            backend_secret: 0,
            stmt_counter: 0,
            copying: false,
            parsed: std::collections::HashMap::new(),
            stmt_cache: std::collections::HashMap::new(),
            stmt_cache_order: VecDeque::new(),
            notifications: VecDeque::new(),
            notices: NoticeSink::default(),
            txn_status: TransactionStatus::Idle,
            broken: false,
            binary: config.binary_results,
            prepare_threshold: config.prepare_threshold,
            use_counts: std::collections::HashMap::new(),
        };
        conn.handshake(config)?;
        conn.apply_session()?;
        conn.set_deadline(None)?;
        Ok(conn)
    }

    /// Apply the session settings the [`Config`] asks for. Run at connect, and again after a
    /// pool resets the session.
    pub(crate) fn apply_session(&mut self) -> Result<()> {
        if let Some(sql) = session_sql(&self.cancel_target) {
            self.query(&sql)?;
        }
        Ok(())
    }

    fn send(&mut self, frame: &[u8]) -> Result<()> {
        if self.broken {
            return Err(Error::Protocol(
                "the connection is broken (a read or write failed or a reply could not be read); open a new one"
                    .to_owned(),
            ));
        }
        let sent = protocol::write_frame(self.stream.get_mut(), frame);
        if sent.is_err() {
            self.broken = true;
        }
        sent
    }

    /// Read one frame off the wire, transparently buffering any asynchronous `NotificationResponse`
    /// (`LISTEN`/`NOTIFY`) frames. Because the server delivers notifications while the connection is
    /// idle, a pending one can lead the next query's response. Every read path goes through here so
    /// they are collected for `notifications()` rather than mistaken for an unexpected message.
    fn recv(&mut self) -> Result<Frame> {
        loop {
            let frame =
                protocol::read_frame(&mut self.stream).inspect_err(|_| self.broken = true)?;
            if frame.kind == backend::READY {
                self.copying = false;
                if let Some(status) = TransactionStatus::from_ready(&frame.payload) {
                    self.txn_status = status;
                }
            }
            if frame.kind == backend::NOTIFICATION_RESPONSE {
                let note = decode_notification(&frame)?;
                self.notifications.push_back(note);
                continue;
            }
            if frame.kind == backend::NOTICE {
                self.notices.deliver(decode_notice(&frame.payload)?);
                continue;
            }
            return Ok(frame);
        }
    }

    fn handshake(&mut self, config: &Config) -> Result<()> {
        // Startup.
        let startup = Writer::new()
            .u32(PROTOCOL_MAGIC)
            .u16(PROTOCOL_MAJOR)
            .u16(PROTOCOL_MINOR)
            .str(&config.user)
            .str(&config.database)
            .frame(frontend::STARTUP);
        self.send(&startup)?;

        // Authentication: a single top-level message: either an immediate AuthOk (trust) or an
        // AuthSASL that begins SCRAM. `scram` drives the rest of the SASL exchange and consumes its
        // trailing AuthOk, so exactly one auth frame is read here before the post-auth stream.
        let frame = self.recv()?;
        match frame.kind {
            backend::AUTH => {
                let mut r = Reader::new(&frame.payload);
                match r.u32()? {
                    auth::OK => {}
                    auth::SASL => self.scram(config)?,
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

        // Post-auth: BackendKeyData (K) and any ParameterStatus (S) frames, then ReadyForQuery (Z).
        loop {
            let frame = self.recv()?;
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

    fn scram(&mut self, config: &Config) -> Result<()> {
        let password = config
            .password
            .as_deref()
            .ok_or_else(|| Error::Auth("server requires a password (SCRAM)".to_owned()))?;
        let (mut state, client_first) = Scram::start(&config.user, password)?;

        // SASLInitialResponse: [mechanism:Str][data_len:u32][data:bytes].
        let initial = Writer::new()
            .str(SCRAM_MECHANISM)
            .u32(client_first.len() as u32)
            .raw(client_first.as_bytes())
            .frame(frontend::SASL_INITIAL);
        self.send(&initial)?;

        // AuthSaslContinue (R, sub-code 11): [11][server-first bytes].
        let frame = self.recv()?;
        let server_first = self.expect_auth_sub(frame, auth::SASL_CONTINUE)?;
        let client_final = state.client_final(&server_first)?;

        // SASLResponse: [client-final bytes] (raw, frame-delimited).
        let response = Writer::new()
            .raw(client_final.as_bytes())
            .frame(frontend::SASL_RESPONSE);
        self.send(&response)?;

        // AuthSaslFinal (R, sub-code 12): [12][server-final bytes]; verify mutual auth.
        let frame = self.recv()?;
        let server_final = self.expect_auth_sub(frame, auth::SASL_FINAL)?;
        if !state.verify(&server_final) {
            return Err(Error::Auth(
                "server signature verification failed".to_owned(),
            ));
        }
        // AuthOk (R, sub-code 0).
        let frame = self.recv()?;
        let _ = self.expect_auth_sub(frame, auth::OK)?;
        Ok(())
    }

    fn expect_auth_sub(&self, frame: Frame, expect: u32) -> Result<String> {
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

    /// Run a simple (text) query with no parameters.
    pub fn query(&mut self, sql: &str) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let result = self.query_untraced(sql);
        crate::connection::trace::finished("query", sql, started, &result);
        result
    }

    fn query_untraced(&mut self, sql: &str) -> Result<QueryResult> {
        let frame = Writer::new().str(sql).frame(frontend::QUERY);
        self.send(&frame)?;
        self.collect(false)
    }

    /// Run a query with positional `$1..$n` parameters (extended protocol; one-shot unnamed statement).
    pub fn query_params(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let result = self.query_params_untraced(sql, params);
        crate::connection::trace::finished("query_params", sql, started, &result);
        result
    }

    fn query_params_untraced(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<QueryResult> {
        self.run_params(sql, params, self.binary)
    }

    /// [`Self::query_params`] with the result in the binary format (§11.2), whatever the
    /// connection's [`Config::binary_results`]. The values are the same as in text.
    ///
    /// # Errors
    /// As [`Self::query_params`].
    pub fn query_binary(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let result = self.run_params(sql, params, true);
        crate::connection::trace::finished("query_binary", sql, started, &result);
        result
    }

    /// Run a parameterized statement, prepared once it has run often enough.
    fn run_params(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
        binary: bool,
    ) -> Result<QueryResult> {
        match self.auto_statement(sql) {
            Some(stmt) => {
                let first = self.run_prepared(&stmt, params, binary);
                match first {
                    // The server no longer has the statement: prepare it again and run it once
                    // more, unless that error failed a transaction.
                    Err(e)
                        if e.code() == Some(crate::sqlstate::INVALID_SQL_STATEMENT_NAME)
                            && self.txn_status != TransactionStatus::Failed =>
                    {
                        self.parsed.remove(stmt.name());
                        self.run_prepared(&stmt, params, binary)
                    }
                    other => other,
                }
            }
            None => self.run_unnamed(sql, params, binary),
        }
    }

    /// Run a statement as the unnamed statement, parsed and run in one exchange.
    pub(crate) fn run_unnamed(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
        binary: bool,
    ) -> Result<QueryResult> {
        let encoded: Vec<Option<Vec<u8>>> = params
            .iter()
            .map(|p| p.try_to_sql_text())
            .collect::<Result<_>>()?;
        self.send(&parse_frame("", sql, &param_tags(params)))?;
        self.send(&bind_frame("", "", &encoded, binary))?;
        self.send(&describe_portal(""))?;
        self.send(&execute_portal("", 0))?;
        self.send(&Writer::new().frame(frontend::SYNC))?;
        self.collect(binary)
    }

    /// The cached statement to run `sql` as, once it has run [`Config::prepare_threshold`] times.
    /// A new one is registered without a round trip: its first run parses it.
    fn auto_statement(&mut self, sql: &str) -> Option<Prepared> {
        let threshold = self.prepare_threshold?;
        if let Some(stmt) = self.cached(sql) {
            return Some(stmt);
        }
        if self.txn_status == TransactionStatus::Failed {
            return None;
        }
        if !self.use_counts.contains_key(sql) && self.use_counts.len() >= USE_COUNT_LIMIT {
            // Many distinct texts, each run a few times: start counting afresh.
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
        self.cache_statement(stmt.clone());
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
    fn cache_statement(&mut self, stmt: Prepared) {
        self.stmt_cache.insert(stmt.sql().to_owned(), stmt.clone());
        self.stmt_cache_order.push_back(stmt.sql().to_owned());
        while self.stmt_cache_order.len() > STATEMENT_CACHE_SIZE {
            if let Some(oldest) = self.stmt_cache_order.pop_front() {
                if let Some(evicted) = self.stmt_cache.remove(&oldest) {
                    // A statement only registered, never run, has nothing to close.
                    if self.parsed.contains_key(evicted.name()) {
                        // The new statement is ready either way; a failed close only leaves the
                        // old one allocated on the server (and marks the connection broken on I/O).
                        let _ = self.close_prepared(&evicted);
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
    /// `None` (see [`Config::prepare_threshold`]). Statements already prepared stay cached.
    pub fn set_prepare_threshold(&mut self, threshold: Option<u32>) {
        self.prepare_threshold = threshold;
        if threshold.is_none() {
            self.use_counts.clear();
        }
    }

    /// Prepare a statement once for repeated execution (extended protocol). Reuse it with
    /// [`Self::query_prepared`].
    pub fn prepare(&mut self, sql: &str) -> Result<Prepared> {
        let started = crate::connection::trace::start();
        let result = self.prepare_untraced(sql);
        crate::connection::trace::finished("prepare", sql, started, &result);
        result
    }

    fn prepare_untraced(&mut self, sql: &str) -> Result<Prepared> {
        self.stmt_counter += 1;
        let name = format!("nusadb_stmt_{}", self.stmt_counter);
        self.send(&parse_frame(&name, sql, &[]))?;
        self.send(&Writer::new().frame(frontend::SYNC))?;
        // Drain to ReadyForQuery, surfacing any parse error.
        self.collect(false)?;
        self.parsed
            .insert(name.clone(), (sql.to_owned(), Vec::new()));
        Ok(Prepared::new(name, sql.to_owned()))
    }

    /// Free a prepared statement on the server. Using it afterwards on this connection prepares it
    /// again.
    ///
    /// # Errors
    /// A server or I/O error.
    pub fn close_prepared(&mut self, stmt: &Prepared) -> Result<()> {
        self.parsed.remove(stmt.name());
        if self
            .stmt_cache
            .get(stmt.sql())
            .is_some_and(|c| c.name() == stmt.name())
        {
            self.stmt_cache.remove(stmt.sql());
            self.stmt_cache_order.retain(|sql| sql != stmt.sql());
        }
        self.send(&close_statement(stmt.name()))?;
        self.send(&Writer::new().frame(frontend::SYNC))?;
        self.collect(false).map(|_| ())
    }

    /// [`Self::prepare`], reusing the statement this connection already prepared for the same SQL.
    /// Up to [`STATEMENT_CACHE_SIZE`] statements are kept; past that the least recently used is
    /// closed.
    ///
    /// # Errors
    /// A server or I/O error.
    pub fn prepare_cached(&mut self, sql: &str) -> Result<Prepared> {
        if let Some(stmt) = self.cached(sql) {
            return Ok(stmt);
        }
        let stmt = self.prepare(sql)?;
        self.cache_statement(stmt.clone());
        Ok(stmt)
    }

    /// Run a query and read its rows a batch at a time (1024 rows per round trip), so a result of
    /// any size is never held whole. The connection is busy until the stream ends or is dropped.
    ///
    /// # Errors
    /// A server or I/O error while starting the query; errors while reading come from the stream.
    pub fn query_stream(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<RowStream<'_>> {
        self.query_stream_with(sql, params, 1024)
    }

    /// [`Self::query_stream`] reading `batch_rows` rows per round trip (at least 1).
    ///
    /// # Errors
    /// As [`Self::query_stream`].
    pub fn query_stream_with(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
        batch_rows: u32,
    ) -> Result<RowStream<'_>> {
        let encoded: Vec<Option<Vec<u8>>> = params
            .iter()
            .map(|p| p.try_to_sql_text())
            .collect::<Result<_>>()?;
        let binary = self.binary;
        self.send(&parse_frame("", sql, &param_tags(params)))?;
        self.send(&bind_frame("", "", &encoded, binary))?;
        self.send(&describe_portal(""))?;
        self.send(&execute_portal("", batch_rows.max(1)))?;
        let mut stream = RowStream {
            conn: self,
            state: StreamState::new(binary),
            batch: batch_rows.max(1),
        };
        stream.fetch(false)?;
        Ok(stream)
    }

    /// End an extended-query exchange: `Sync`, then read through `ReadyForQuery`.
    fn sync_and_drain(&mut self) -> Result<()> {
        self.send(&Writer::new().frame(frontend::SYNC))?;
        loop {
            if self.recv()?.kind == backend::READY {
                return Ok(());
            }
        }
    }

    /// Execute a previously [`Self::prepare`]d statement with parameters.
    pub fn query_prepared(
        &mut self,
        stmt: &Prepared,
        params: &[&dyn ToSql],
    ) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let result = self.query_prepared_untraced(stmt, params);
        crate::connection::trace::finished("query_prepared", stmt.sql(), started, &result);
        result
    }

    fn query_prepared_untraced(
        &mut self,
        stmt: &Prepared,
        params: &[&dyn ToSql],
    ) -> Result<QueryResult> {
        self.run_prepared(stmt, params, self.binary)
    }

    fn run_prepared(
        &mut self,
        stmt: &Prepared,
        params: &[&dyn ToSql],
        binary: bool,
    ) -> Result<QueryResult> {
        let encoded: Vec<Option<Vec<u8>>> = params
            .iter()
            .map(|p| p.try_to_sql_text())
            .collect::<Result<_>>()?;
        // The statement's parameter types are declared when it is parsed; parse it again under the
        // same name when these parameters declare different ones.
        // Compared with the SQL too: a statement prepared on another connection under the same
        // name is parsed here rather than run as this connection's own.
        let tags = param_tags(params);
        let parsed = (stmt.sql().to_owned(), tags);
        if self.parsed.get(stmt.name()) != Some(&parsed) {
            self.send(&parse_frame(stmt.name(), &parsed.0, &parsed.1))?;
            self.parsed.insert(stmt.name().to_owned(), parsed);
        }
        let portal = "";
        self.send(&bind_frame(portal, stmt.name(), &encoded, binary))?;
        self.send(&describe_portal(portal))?;
        self.send(&execute_portal(portal, 0))?;
        self.send(&Writer::new().frame(frontend::SYNC))?;
        // A failed exchange may have failed at the Parse: forget it, so the next use parses again.
        self.collect(binary)
            .inspect_err(|_| _ = self.parsed.remove(stmt.name()))
    }

    /// Run a statement and return the affected/returned row count (parsed from its command tag).
    pub fn execute(&mut self, sql: &str) -> Result<u64> {
        Ok(self.query(sql)?.affected())
    }

    /// Run `sql` once for each row of parameters in `rows`, and return the total of the rows the
    /// statements affected. The executions are pipelined: up to 256 go out before their replies
    /// are read, and the statement is parsed again only when a row's parameter types differ from
    /// the row before.
    ///
    /// The first error stops the batch and is returned; the server skips the rest of its chunk
    /// and no later chunk is sent. Outside a transaction the call is one transaction: it applies
    /// every row or, when it returns an error, none of them, the rows before the failing one
    /// included. That holds for a server error, for a row whose values cannot be rendered and on
    /// every server version, and costs no extra round trip: the `BEGIN` and `COMMIT` go with the
    /// first and last chunks. Inside a transaction the call is part of it, and a server error
    /// leaves it failed, as any failed statement does. To keep each row that succeeds, run one
    /// statement per row instead.
    ///
    /// When that transaction of its own loses a write conflict or a deadlock (SQLSTATE `40001` or
    /// `40P01`) and is rolled back on a usable connection, the call runs again from its first row,
    /// as the server does for a single statement outside a transaction: up to 50 more attempts,
    /// each after a random pause below 0.2 ms doubled per attempt and capped at 5 ms. The rows are
    /// read once, so the call keeps them to send again; a batch whose rendered parameters pass
    /// 8 MiB is not kept, and so not retried. The count returned is that of the attempt that went
    /// through. Nothing is retried inside a transaction of yours.
    ///
    /// ```no_run
    /// # fn demo(conn: &mut nusadb::Connection) -> nusadb::Result<()> {
    /// let rows: Vec<[&dyn nusadb::ToSql; 2]> = vec![[&1_i64, &"ann"], [&2_i64, &"bob"]];
    /// let inserted = conn.execute_many("INSERT INTO users VALUES ($1, $2)", &rows)?;
    /// assert_eq!(inserted, 2);
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    /// The first server error, a parameter that cannot be rendered, or an I/O error.
    pub fn execute_many<I, R, P>(&mut self, sql: &str, rows: I) -> Result<u64>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[P]>,
        P: ToSql,
    {
        let started = crate::connection::trace::start();
        let result = self.execute_many_untraced(sql, rows);
        crate::connection::trace::finished("execute_many", sql, started, &result);
        result
    }

    fn execute_many_untraced<I, R, P>(&mut self, sql: &str, rows: I) -> Result<u64>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[P]>,
        P: ToSql,
    {
        // Outside a transaction the call brings its own, so that it is all or nothing whatever the
        // server version (from 0.1.0-beta.25 on, the server alone would take back only the failing
        // chunk). When that transaction loses a write conflict, the whole call runs again.
        let own = self.txn_status == TransactionStatus::Idle;
        let mut chunks = pipeline::BatchChunks::new(rows.into_iter(), own);
        let mut retries = 0;
        loop {
            match self.execute_many_once(sql, &mut chunks, own) {
                Err(e)
                    if own
                        && retries < pipeline::BATCH_RETRIES
                        && pipeline::retryable(&e)
                        && chunks.replayable()
                        && self.txn_status == TransactionStatus::Idle
                        && !self.broken =>
                {
                    retries += 1;
                    std::thread::sleep(pipeline::retry_pause(retries));
                }
                done => return done,
            }
        }
    }

    /// One attempt of an `execute_many`: every chunk from the first, inside `BEGIN` and `COMMIT`
    /// when `own`.
    fn execute_many_once<I, R, P>(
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
                (true, Some(failure)) => return Err(self.end_own_batch(begun, failure)),
                (_, failure) => failure,
            };
            // The next chunk is rendered first, so the last one is known when it is sent.
            let last = failure.is_some() || !chunks.has(i + 1);
            chunks.sending(i);
            let frames =
                pipeline::batch_frames(sql, &chunks.get(i).rows, own && !begun, own && last);
            begun |= own;
            self.send(&frames)?;
            let mut reader = pipeline::BatchReader::default();
            loop {
                let frame = self.recv()?;
                if reader.push(&frame).inspect_err(|_| self.broken = true)? {
                    break;
                }
            }
            total += reader.affected;
            if let Some(error) = reader.failure.or(failure) {
                return Err(self.end_own_batch(begun, error));
            }
            i += 1;
        }
        Ok(total)
    }

    /// The error that ends an `execute_many`, after rolling back the transaction the call opened
    /// for itself (`begun`) when that is still open and the connection can still say so.
    fn end_own_batch(&mut self, begun: bool, error: Error) -> Error {
        if begun && self.txn_status != TransactionStatus::Idle && !self.broken {
            // The error that ended the call is the one to report.
            let _ = self.query("ROLLBACK");
        }
        error
    }

    /// Run every statement of `pipeline` and return their results, in order. The statements go
    /// out together (up to 256 before their replies are read, then a `Sync`) and the server
    /// answers each in turn. What a failure leaves of the statements before it outside a
    /// transaction depends on the server version; see [`Pipeline`].
    ///
    /// # Errors
    /// [`Error::Pipeline`] when a statement fails: it names the statement and holds the results
    /// of the ones before it; the ones after it did not run. An I/O error otherwise.
    pub fn run_pipeline(&mut self, pipeline: &Pipeline) -> Result<Vec<QueryResult>> {
        let started = crate::connection::trace::start();
        let result = self.run_pipeline_untraced(pipeline);
        crate::connection::trace::finished("run_pipeline", "", started, &result);
        result
    }

    fn run_pipeline_untraced(&mut self, pipeline: &Pipeline) -> Result<Vec<QueryResult>> {
        let mut completed = Vec::with_capacity(pipeline.len());
        for chunk in pipeline.chunks() {
            self.send(&pipeline::pipeline_frames(chunk, self.binary))?;
            let mut reader = pipeline::PipelineReader::new(self.binary);
            loop {
                let frame = self.recv()?;
                if reader.push(&frame).inspect_err(|_| self.broken = true)? {
                    break;
                }
            }
            let (results, failure) = reader.finish();
            pipeline::settle_chunk(&mut completed, results, failure)?;
        }
        Ok(completed)
    }

    /// Bulk-load a table via `COPY <table> FROM STDIN` (§12.1). Sends the COPY statement, then
    /// streams `source`'s bytes (already in the statement's format: for text, tab-delimited with
    /// `\N` for NULL, matching the statement's `WITH` options) as `CopyData` frames, finishing
    /// with `CopyDone`. Returns the number of rows loaded.
    ///
    /// On a read error from `source` the driver sends `CopyFail`, drains to `ReadyForQuery`, and
    /// returns the I/O error, leaving the connection usable. A COPY the server refuses (bad SQL, an
    /// RLS-protected table) surfaces as [`Error::Server`].
    pub fn copy_in<R: std::io::Read>(&mut self, sql: &str, source: &mut R) -> Result<u64> {
        self.copy_in_with(sql, None, |buf| {
            buf.resize(copy::CHUNK_BYTES, 0);
            match source.read(buf) {
                Ok(n) => {
                    buf.truncate(n);
                    Ok(n > 0)
                }
                Err(e) => Err(Error::Io(e)),
            }
        })
    }

    /// Bulk-load rows via `COPY ... FROM STDIN` in the text format. Each row is a slice of values,
    /// each written as it binds as a parameter (`None` is `NULL`, a `Vec` an array, bytes as
    /// `\x` hex), with tabs, newlines and backslashes escaped. `rows` is read lazily, so an
    /// iterator streams a load of any size. Returns the number of rows loaded.
    ///
    /// The statement must use the text format with the default delimiter and `NULL` marker. A row
    /// that cannot be written ends the COPY with nothing loaded and returns the error; the
    /// connection stays usable.
    ///
    /// # Errors
    /// A value that cannot be rendered, [`Error::Usage`] for a binary `COPY`, or a server error.
    pub fn copy_in_rows<I, R, P>(&mut self, sql: &str, rows: I) -> Result<u64>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[P]>,
        P: ToSql,
    {
        let mut rows = rows.into_iter();
        self.copy_in_with(sql, Some(COPY_TEXT), |buf| {
            fill_rows(buf, &mut rows, |row, out| copy::text_row(row, out))
        })
    }

    /// Bulk-load rows via a binary `COPY ... FROM STDIN` (`WITH (FORMAT binary)`), in the stream
    /// format of §12.4. `types` gives each column's type, in the order the statement lists the
    /// columns; every row has one value per column, written in that type's binary layout. A value
    /// whose text is not of its column's type (`"abc"` for an `INT`) is refused here, before it
    /// is sent. Returns the number of rows loaded.
    ///
    /// # Errors
    /// [`Error::Usage`] for a row of the wrong width or a text-format `COPY`,
    /// [`Error::Conversion`] for a value its column type cannot hold, or a server error. Either
    /// way nothing is loaded and the connection stays usable.
    pub fn copy_in_binary<I, R, P>(&mut self, sql: &str, types: &[TypeTag], rows: I) -> Result<u64>
    where
        I: IntoIterator<Item = R>,
        R: AsRef<[P]>,
        P: ToSql,
    {
        let mut rows = rows.into_iter();
        let mut header = Some(copy::binary_header());
        let mut trailer = Some(copy::binary_trailer());
        self.copy_in_with(sql, Some(COPY_BINARY), |buf| {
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
    }

    /// The load side of every COPY: send the statement, check the server's format against
    /// `format` (when both are known), then send what `fill` puts in the buffer until it reports
    /// the end.
    fn copy_in_with(
        &mut self,
        sql: &str,
        format: Option<u8>,
        fill: impl FnMut(&mut Vec<u8>) -> Result<bool>,
    ) -> Result<u64> {
        self.copying = true;
        let loaded = self.copy_in_exchange(sql, format, fill);
        self.end_copy();
        loaded
    }

    fn copy_in_exchange(
        &mut self,
        sql: &str,
        format: Option<u8>,
        mut fill: impl FnMut(&mut Vec<u8>) -> Result<bool>,
    ) -> Result<u64> {
        self.send(&Writer::new().str(sql).frame(frontend::QUERY))?;
        let server_format = self.await_copy_start(backend::COPY_IN)?;
        if let Err(e) = check_copy_format(format, server_format) {
            self.fail_copy("nusadb: COPY format does not match the call");
            return Err(e);
        }
        let mut buf = Vec::with_capacity(copy::CHUNK_BYTES);
        loop {
            buf.clear();
            match fill(&mut buf) {
                Ok(more) => {
                    if !buf.is_empty() {
                        self.send(&Writer::new().raw(&buf).frame(frontend::COPY_DATA))?;
                    }
                    if !more {
                        break;
                    }
                }
                Err(e) => {
                    // Abort the load but keep the connection in protocol sync.
                    self.fail_copy("nusadb: client read error during COPY");
                    return Err(e);
                }
            }
        }
        self.send(&Writer::new().frame(frontend::COPY_DONE))?;
        self.finish_copy()
    }

    /// End a COPY load the server is waiting on (`CopyFail`) and read through its reply.
    fn fail_copy(&mut self, message: &str) {
        let _ = self.send(&Writer::new().str(message).frame(frontend::COPY_FAIL));
        self.drain_to_ready();
    }

    /// Bulk-export a table via `COPY <table> TO STDOUT` (§12.2). Sends the COPY statement, then
    /// writes every `CopyData` chunk the server streams into `sink` (raw bytes in the statement's
    /// format). Returns the number of rows exported.
    ///
    /// A failed write to `sink` ends the export part way; the connection is then broken.
    pub fn copy_out<W: std::io::Write>(&mut self, sql: &str, sink: &mut W) -> Result<u64> {
        self.copy_out_with(sql, None, false, |chunk| {
            sink.write_all(chunk).map_err(Error::Io)
        })
    }

    /// Export via `COPY ... TO STDOUT` in the text format, as rows: each field's text, `None` for
    /// `NULL`, with the format's escapes decoded. The statement must use the text format with the
    /// default delimiter and `NULL` marker. For an export too large to hold, use
    /// [`Self::copy_out`].
    ///
    /// # Errors
    /// [`Error::Usage`] for a binary `COPY`, [`Error::Conversion`] for a field that is not UTF-8,
    /// or a server error. The connection stays usable.
    pub fn copy_out_rows(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let mut rows = copy::TextRows::default();
        self.copy_out_with(sql, Some(COPY_TEXT), true, |chunk| rows.push(chunk))?;
        rows.finish()
    }

    /// Export via a binary `COPY ... TO STDOUT` (`WITH (FORMAT binary)`), reading the stream of
    /// §12.4 into rows of [`Value`]s, each field decoded at the type `types` gives its column. The
    /// stream is checked strictly: its signature, no flags, one field per type in every row, each
    /// field at its type's width, the trailer, and nothing after it.
    ///
    /// # Errors
    /// [`Error::Usage`] for a text-format `COPY`, [`Error::Conversion`] for a malformed stream or
    /// field, or a server error. The connection stays usable.
    pub fn copy_out_binary(&mut self, sql: &str, types: &[TypeTag]) -> Result<Vec<Vec<Value>>> {
        let mut rows = copy::BinaryRows::new(types);
        self.copy_out_with(sql, Some(COPY_BINARY), true, |chunk| rows.push(chunk))?;
        rows.finish()
    }

    /// The export side of every COPY. With `drain_on_error`, an error from `sink` is held until
    /// the server has finished, so the connection stays in step; without it the export stops at
    /// once and the connection is left broken.
    fn copy_out_with(
        &mut self,
        sql: &str,
        format: Option<u8>,
        drain_on_error: bool,
        sink: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<u64> {
        self.copying = true;
        let exported = self.copy_out_exchange(sql, format, drain_on_error, sink);
        self.end_copy();
        exported
    }

    /// A COPY that ended before the server's `ReadyForQuery` left the exchange part way.
    fn end_copy(&mut self) {
        if self.copying {
            self.copying = false;
            self.broken = true;
        }
    }

    fn copy_out_exchange(
        &mut self,
        sql: &str,
        format: Option<u8>,
        drain_on_error: bool,
        mut sink: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<u64> {
        self.send(&Writer::new().str(sql).frame(frontend::QUERY))?;
        let server_format = self.await_copy_start(backend::COPY_OUT)?;
        if let Err(e) = check_copy_format(format, server_format) {
            self.drain_to_ready();
            return Err(e);
        }
        let mut held: Option<Error> = None;
        loop {
            let frame = self.recv()?;
            match frame.kind {
                backend::COPY_DATA if held.is_none() => {
                    if let Err(e) = sink(&frame.payload) {
                        if !drain_on_error {
                            return Err(e);
                        }
                        held = Some(e);
                    }
                }
                backend::COPY_DATA => {}
                backend::COPY_DONE => break,
                backend::ERROR => {
                    let err = decode_error(&frame.payload);
                    self.drain_to_ready();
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
        let count = self.finish_copy()?;
        match held {
            Some(e) => Err(e),
            None => Ok(count),
        }
    }

    /// Read frames until the expected `CopyInResponse`/`CopyOutResponse` arrives, and return the
    /// format it announces (`None` from a server that does not send one). A COPY the server
    /// refuses comes back as `Error` then `ReadyForQuery`; surface that error, connection left
    /// ready. A COPY in the other direction is ended and refused with [`Error::Usage`].
    fn await_copy_start(&mut self, expected: u8) -> Result<Option<u8>> {
        let mut err: Option<Error> = None;
        loop {
            let frame = self.recv()?;
            match frame.kind {
                k if k == expected => return Ok(protocol::copy_format(&frame.payload)),
                backend::COPY_IN => {
                    self.fail_copy("nusadb: COPY direction does not match the call");
                    return Err(wrong_direction(expected));
                }
                backend::COPY_OUT => {
                    self.drain_to_ready();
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

    /// Drain the tail of a COPY exchange to `ReadyForQuery`, returning the row count parsed from the
    /// `COPY <n>` command tag (or a server error).
    fn finish_copy(&mut self) -> Result<u64> {
        let mut tag = String::new();
        let mut err: Option<Error> = None;
        loop {
            let frame = self.recv()?;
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
    fn drain_to_ready(&mut self) {
        while let Ok(frame) = self.recv() {
            if frame.kind == backend::READY {
                break;
            }
        }
    }

    /// Open a transaction (`BEGIN`).
    pub fn begin(&mut self) -> Result<()> {
        self.query("BEGIN").map(|_| ())
    }

    /// Commit the open transaction (`COMMIT`).
    ///
    /// # Errors
    /// [`Error::TransactionRolledBack`] when a statement in it had failed, so the server rolled
    /// it back instead of committing (its work is gone); otherwise a server or I/O error.
    pub fn commit(&mut self) -> Result<()> {
        crate::connection::transaction::committed(&self.query("COMMIT")?.tag)
    }

    /// Roll back the open transaction (`ROLLBACK`).
    pub fn rollback(&mut self) -> Result<()> {
        self.query("ROLLBACK").map(|_| ())
    }

    /// Establish a savepoint in the open transaction (`SAVEPOINT name`): a named marker you can
    /// later roll back to without ending the transaction.
    pub fn savepoint(&mut self, name: &str) -> Result<()> {
        self.query(&format!("SAVEPOINT {}", quote_identifier(name)))
            .map(|_| ())
    }

    /// Roll back to a savepoint (`ROLLBACK TO SAVEPOINT name`); the transaction stays open.
    pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<()> {
        self.query(&format!("ROLLBACK TO SAVEPOINT {}", quote_identifier(name)))
            .map(|_| ())
    }

    /// Release (forget) a savepoint (`RELEASE SAVEPOINT name`), keeping its work.
    pub fn release_savepoint(&mut self, name: &str) -> Result<()> {
        self.query(&format!("RELEASE SAVEPOINT {}", quote_identifier(name)))
            .map(|_| ())
    }

    /// Subscribe to asynchronous notifications on `channel` (`LISTEN channel`). After this, any
    /// `NOTIFY channel` from another connection on the same database is delivered here; collect them
    /// with [`Connection::notifications`] / [`Connection::poll_notification`].
    pub fn listen(&mut self, channel: &str) -> Result<()> {
        self.query(&format!("LISTEN {}", quote_identifier(channel)))
            .map(|_| ())
    }

    /// Stop listening on `channel` (`UNLISTEN channel`).
    pub fn unlisten(&mut self, channel: &str) -> Result<()> {
        self.query(&format!("UNLISTEN {}", quote_identifier(channel)))
            .map(|_| ())
    }

    /// Stop listening on every channel (`UNLISTEN *`).
    pub fn unlisten_all(&mut self) -> Result<()> {
        self.query("UNLISTEN *").map(|_| ())
    }

    /// Send a notification on `channel` with an optional `payload` (`NOTIFY channel[, 'payload']`).
    /// Listeners on the same database, including this connection if it listens, receive it.
    pub fn notify(&mut self, channel: &str, payload: Option<&str>) -> Result<()> {
        let sql = match payload {
            Some(p) => format!("NOTIFY {}, {}", quote_identifier(channel), quote_literal(p)),
            None => format!("NOTIFY {}", quote_identifier(channel)),
        };
        self.query(&sql).map(|_| ())
    }

    /// Drain the notifications already received (buffered while reading other responses). Does not
    /// touch the socket; call [`Connection::poll_notification`] to wait for new ones.
    pub fn notifications(&mut self) -> Vec<Notification> {
        self.notifications.drain(..).collect()
    }

    /// Wait up to `timeout` for the next notification (a buffered one is returned immediately;
    /// `None` on timeout). `timeout` of `None` blocks until one arrives. Only meaningful after
    /// [`Connection::listen`]; the server pushes notifications while the connection is idle.
    pub fn poll_notification(&mut self, timeout: Option<Duration>) -> Result<Option<Notification>> {
        let deadline = timeout.map(|t| std::time::Instant::now() + t);
        loop {
            if let Some(note) = self.notifications.pop_front() {
                return Ok(Some(note));
            }
            let wait = match deadline {
                None => None,
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(std::time::Instant::now());
                    if left.is_zero() {
                        return Ok(None);
                    }
                    Some(left)
                }
            };
            let frame = match self.wait_frame(wait)? {
                Some(frame) => frame,
                None => return Ok(None),
            };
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

    /// Wait up to `wait` (`None`: without limit) for a frame from an idle connection; `None` when
    /// none began in time.
    fn wait_frame(&mut self, wait: Option<Duration>) -> Result<Option<Frame>> {
        // Wait for the first byte without consuming any, so a timeout never cuts a frame in half.
        self.stream.get_ref().tcp().set_read_timeout(wait).ok();
        let ready = std::io::BufRead::fill_buf(&mut self.stream).map(|_| ());
        // Restore blocking reads so ordinary queries are unaffected.
        self.stream.get_ref().tcp().set_read_timeout(None).ok();
        let result = ready.map_err(Error::from).and_then(|()| {
            protocol::read_frame(&mut self.stream).inspect_err(|_| self.broken = true)
        });
        match result {
            Ok(frame) => Ok(Some(frame)),
            Err(Error::Io(e))
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                Ok(None)
            }
            Err(e) => {
                self.broken = true;
                Err(e)
            }
        }
    }

    /// Drain the notices received so far (protocol 1.3: warnings and notes the server sent with a
    /// reply or while idle). With a handler set, notices go to it instead and none are kept here.
    pub fn notices(&mut self) -> Vec<Notice> {
        self.notices.drain()
    }

    /// Hand every notice to `handler` as it arrives, instead of keeping it for
    /// [`Self::notices`]; `None` goes back to keeping them. The handler runs on the thread
    /// reading the reply, so keep it short.
    pub fn set_notice_handler(&mut self, handler: Option<NoticeHandler>) {
        self.notices.set_handler(handler);
    }

    /// Forget queued notices and the handler, for a pool handing the connection on.
    pub(crate) fn reset_notices(&mut self) {
        self.notices.reset();
    }

    /// Start a transaction at the session's default isolation level, as a guard that rolls it back
    /// if dropped without [`commit`](crate::Transaction::commit).
    ///
    /// # Errors
    /// Fails when a transaction is already in progress, or on a server or I/O error.
    pub fn start_transaction(&mut self) -> Result<crate::Transaction<'_>> {
        self.build_transaction().begin()
    }

    /// Set a transaction's options (its isolation level) before starting it.
    pub fn build_transaction(&mut self) -> crate::TransactionBuilder<'_> {
        crate::TransactionBuilder::new(self)
    }

    /// Run `work` inside a transaction: `BEGIN`, then `COMMIT` on `Ok` or `ROLLBACK` on `Err`
    /// (the error is returned). A rollback failure after a work error surfaces the original error.
    pub fn transaction<T, F>(&mut self, work: F) -> Result<T>
    where
        F: FnOnce(&mut Self) -> Result<T>,
    {
        self.begin()?;
        match work(self) {
            Ok(value) => {
                self.commit()?;
                Ok(value)
            }
            Err(e) => {
                let _ = self.rollback();
                Err(e)
            }
        }
    }

    /// This connection's `(pid, secret)` for out-of-band cancellation (§13).
    #[must_use]
    pub fn cancel_handle(&self) -> CancelHandle {
        CancelHandle::new(&self.cancel_target, self.backend_pid, self.backend_secret)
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

    /// Bound every read of the socket (`None` for no bound); a read past it fails and breaks the
    /// connection.
    pub(crate) fn set_read_timeout(&self, timeout: Option<Duration>) {
        self.stream.get_ref().tcp().set_read_timeout(timeout).ok();
    }

    /// Make every read and write fail once `deadline` has passed (`None` lifts the limit). A
    /// read or write past it breaks the connection.
    pub(crate) fn set_deadline(&mut self, deadline: Option<Instant>) -> Result<()> {
        Ok(self.stream.get_mut().set_deadline(deadline)?)
    }

    /// Whether reading or writing the socket has failed or the server's reply could not be read.
    /// A broken connection's state is unknown; drop it rather than reuse it.
    #[must_use]
    pub fn is_broken(&self) -> bool {
        self.broken
    }

    /// Politely close the connection (`Terminate`). Errors are ignored; the socket closes regardless.
    pub fn close(mut self) {
        if !self.broken {
            let _ = self.send(&Writer::new().frame(frontend::TERMINATE));
        }
    }

    /// Drain the backend response stream until `ReadyForQuery`, assembling a [`QueryResult`].
    fn collect(&mut self, binary: bool) -> Result<QueryResult> {
        let mut acc = ResultAccumulator::new(binary);
        loop {
            let frame = self.recv()?;
            // Anything but the server's own error leaves the rest of the response unread.
            let pushed = acc
                .push(&frame)
                .inspect_err(|e| self.broken |= !matches!(e, Error::Server { .. }))?;
            if let Some(result) = pushed {
                return Ok(result);
            }
        }
    }
}

/// Accumulates the backend response stream into a [`QueryResult`], one frame at a time. Shared by the
/// sync and async result loops so the wire-decoding logic lives in exactly one place.
pub(crate) struct ResultAccumulator {
    columns: Vec<String>,
    types: Vec<TypeTag>,
    col_arc: Arc<Vec<String>>,
    rows: Vec<Row>,
    tag: String,
    error: Option<Error>,
    binary: bool,
}

impl ResultAccumulator {
    pub(crate) fn new(binary: bool) -> Self {
        Self {
            binary,
            columns: Vec::new(),
            types: Vec::new(),
            col_arc: Arc::new(Vec::new()),
            rows: Vec::new(),
            tag: String::new(),
            error: None,
        }
    }

    /// Fold one frame in. Returns `Ok(Some(result))` at `ReadyForQuery` (or the server error), or
    /// `Ok(None)` to keep reading.
    pub(crate) fn push(&mut self, frame: &Frame) -> Result<Option<QueryResult>> {
        match frame.kind {
            backend::ROW_DESCRIPTION => {
                let mut r = Reader::new(&frame.payload);
                let n = r.u16()? as usize;
                self.columns = Vec::with_capacity(n);
                self.types = Vec::with_capacity(n);
                for _ in 0..n {
                    self.columns.push(r.str()?);
                    self.types.push(TypeTag::Unknown);
                }
                self.col_arc = Arc::new(self.columns.clone());
            }
            backend::ROW_DESCRIPTION_TYPED => {
                let mut r = Reader::new(&frame.payload);
                let n = r.u16()? as usize;
                self.columns = Vec::with_capacity(n);
                self.types = Vec::with_capacity(n);
                for _ in 0..n {
                    self.columns.push(r.str()?);
                    self.types.push(TypeTag::from_byte(r.u8()?));
                }
                self.col_arc = Arc::new(self.columns.clone());
            }
            backend::DATA_ROW => {
                let mut r = Reader::new(&frame.payload);
                let fields = r.fields()?;
                let mut values = Vec::with_capacity(fields.len());
                for (i, field) in fields.into_iter().enumerate() {
                    let tag = self.types.get(i).copied().unwrap_or(TypeTag::Unknown);
                    values.push(Value::decode_field(field, tag, self.binary)?);
                }
                self.rows.push(Row {
                    columns: Arc::clone(&self.col_arc),
                    values,
                });
            }
            backend::COMMAND_COMPLETE => {
                let mut r = Reader::new(&frame.payload);
                self.tag = r.str()?;
            }
            backend::ERROR => {
                self.error = Some(decode_error(&frame.payload));
            }
            backend::READY => {
                if let Some(e) = self.error.take() {
                    return Err(e);
                }
                return Ok(Some(QueryResult {
                    columns: std::mem::take(&mut self.columns),
                    column_types: std::mem::take(&mut self.types),
                    rows: std::mem::take(&mut self.rows),
                    tag: std::mem::take(&mut self.tag),
                }));
            }
            // Extended-query control replies: acknowledged, no state to add.
            backend::PARSE_COMPLETE
            | backend::BIND_COMPLETE
            | backend::CLOSE_COMPLETE
            | backend::PARAMETER_DESCRIPTION
            | backend::NO_DATA
            | backend::PORTAL_SUSPENDED => {}
            other => {
                return Err(Error::Protocol(format!(
                    "unexpected message {:?} in result stream",
                    other as char
                )))
            }
        }
        Ok(None)
    }
}

/// How many statements [`Connection::prepare_cached`] and automatic preparing keep per connection.
pub const STATEMENT_CACHE_SIZE: usize = 256;

/// How many distinct SQL texts a connection counts toward [`Config::prepare_threshold`] before it
/// starts counting afresh.
const USE_COUNT_LIMIT: usize = 4096;

/// A `Close` frame for statement `name`.
pub(crate) fn close_statement(name: &str) -> Vec<u8> {
    Writer::new().u8(b'S').str(name).frame(frontend::CLOSE)
}

/// What one frame of a row stream meant.
pub(crate) enum StreamStep {
    /// Keep reading.
    More,
    /// The batch is complete; more rows remain.
    Suspended,
    /// The query is complete; `Sync` ends the exchange.
    Complete,
    /// The server reported an error; `Sync` ends the exchange.
    Failed(Error),
}

/// The decoding side of a row stream, shared by the sync and async streams.
pub(crate) struct StreamState {
    pub(crate) columns: Arc<Vec<String>>,
    pub(crate) types: Vec<TypeTag>,
    pub(crate) buffered: VecDeque<Row>,
    pub(crate) tag: Option<String>,
    /// The exchange is over: the server has sent `ReadyForQuery`.
    pub(crate) done: bool,
    /// The stream has handed out an error and yields nothing more.
    pub(crate) stopped: bool,
    /// The rows come in the binary format.
    pub(crate) binary: bool,
}

impl StreamState {
    pub(crate) fn new(binary: bool) -> Self {
        Self {
            binary,
            columns: Arc::new(Vec::new()),
            types: Vec::new(),
            buffered: VecDeque::new(),
            tag: None,
            done: false,
            stopped: false,
        }
    }

    pub(crate) fn push(&mut self, frame: &Frame) -> Result<StreamStep> {
        match frame.kind {
            backend::ROW_DESCRIPTION | backend::ROW_DESCRIPTION_TYPED => {
                let typed = frame.kind == backend::ROW_DESCRIPTION_TYPED;
                let mut r = Reader::new(&frame.payload);
                let n = r.u16()? as usize;
                let mut names = Vec::with_capacity(n);
                let mut types = Vec::with_capacity(n);
                for _ in 0..n {
                    names.push(r.str()?);
                    types.push(if typed {
                        TypeTag::from_byte(r.u8()?)
                    } else {
                        TypeTag::Unknown
                    });
                }
                self.columns = Arc::new(names);
                self.types = types;
            }
            backend::DATA_ROW => {
                let mut r = Reader::new(&frame.payload);
                let fields = r.fields()?;
                let mut values = Vec::with_capacity(fields.len());
                for (i, field) in fields.into_iter().enumerate() {
                    let tag = self.types.get(i).copied().unwrap_or(TypeTag::Unknown);
                    values.push(Value::decode_field(field, tag, self.binary)?);
                }
                self.buffered.push_back(Row {
                    columns: Arc::clone(&self.columns),
                    values,
                });
            }
            backend::PORTAL_SUSPENDED => return Ok(StreamStep::Suspended),
            backend::COMMAND_COMPLETE => {
                self.tag = Some(Reader::new(&frame.payload).str()?);
                return Ok(StreamStep::Complete);
            }
            backend::ERROR => return Ok(StreamStep::Failed(decode_error(&frame.payload))),
            backend::PARSE_COMPLETE | backend::BIND_COMPLETE | backend::NO_DATA => {}
            other => {
                return Err(Error::Protocol(format!(
                    "unexpected message {:?} in a row stream",
                    other as char
                )))
            }
        }
        Ok(StreamStep::More)
    }
}

/// The rows of a query, read a batch at a time (see [`Connection::query_stream`]). An iterator of
/// `Result<Row>`; an error ends it. Dropping it before the end leaves the connection ready for
/// its next statement (a stream leaked with `mem::forget` does not, and the connection must be
/// dropped).
pub struct RowStream<'c> {
    conn: &'c mut Connection,
    state: StreamState,
    batch: u32,
}

impl RowStream<'_> {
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

    /// Read the next batch (the first call also reads the row description). `ask` sends the
    /// `Execute` for it; the first batch's was sent with the query.
    fn fetch(&mut self, ask: bool) -> Result<()> {
        if ask {
            self.conn.send(&execute_portal("", self.batch))?;
        }
        loop {
            let frame = self.conn.recv()?;
            match self.state.push(&frame)? {
                StreamStep::More => {}
                StreamStep::Suspended => return Ok(()),
                StreamStep::Complete => {
                    self.conn.sync_and_drain()?;
                    self.state.done = true;
                    return Ok(());
                }
                StreamStep::Failed(error) => {
                    self.conn.sync_and_drain()?;
                    self.state.done = true;
                    return Err(error);
                }
            }
        }
    }
}

impl Iterator for RowStream<'_> {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Result<Row>> {
        loop {
            if let Some(row) = self.state.buffered.pop_front() {
                return Some(Ok(row));
            }
            if self.state.done || self.state.stopped {
                return None;
            }
            if let Err(e) = self.fetch(true) {
                self.state.stopped = true;
                return Some(Err(e));
            }
        }
    }
}

impl Drop for RowStream<'_> {
    fn drop(&mut self) {
        // Rows left unread: end the exchange so the connection is ready for its next statement.
        if !self.state.done && !self.conn.is_broken() {
            let _ = self.conn.sync_and_drain();
        }
    }
}

/// The TCP connection to `config`'s host: every resolved address in turn, as a plain connect does,
/// all of them within `deadline` when there is one.
fn tcp_connect(config: &Config, deadline: Option<Instant>) -> Result<TcpStream> {
    let Some(deadline) = deadline else {
        return Ok(TcpStream::connect((config.host.as_str(), config.port))?);
    };
    connect_any(
        (config.host.as_str(), config.port).to_socket_addrs()?,
        deadline,
    )?
    .ok_or_else(|| Error::Config(format!("could not resolve host {:?}", config.host)))
}

/// Connect to the first of `addrs` that answers before `deadline`; `None` when there are none.
fn connect_any(
    addrs: impl Iterator<Item = std::net::SocketAddr>,
    deadline: Instant,
) -> Result<Option<TcpStream>> {
    let mut last = None;
    for addr in addrs {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into());
        }
        match TcpStream::connect_timeout(&addr, left) {
            Ok(tcp) => return Ok(Some(tcp)),
            Err(e) => last = Some(e),
        }
    }
    last.map_or(Ok(None), |e| Err(e.into()))
}

/// The earlier of two optional deadlines.
pub(crate) fn earliest<T: Ord>(a: Option<T>, b: Option<T>) -> Option<T> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The error for a connection that was not ready for queries in time.
pub(crate) fn connect_timed_out(config: &Config) -> Error {
    Error::Io(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!(
            "timed out connecting to {}:{} before the server was ready for queries \
             (a server at its connection limit keeps new connections waiting in its queue)",
            config.host, config.port
        ),
    ))
}

/// The statement that applies `config`'s session settings, if it asks for any.
pub(crate) fn session_sql(config: &Config) -> Option<String> {
    config
        .statement_timeout
        // Whole milliseconds, rounded up: a sub-millisecond timeout must not become `0` (no
        // timeout at all).
        .map(|t| {
            format!(
                "SET statement_timeout = '{}ms'",
                t.as_nanos().div_ceil(1_000_000)
            )
        })
}

/// Turn TCP keepalive on with probes after `idle`, or leave the OS default for `None`.
pub(crate) fn set_keepalive(socket: &socket2::SockRef<'_>, idle: Option<Duration>) -> Result<()> {
    if let Some(idle) = idle {
        socket.set_tcp_keepalive(&socket2::TcpKeepalive::new().with_time(idle))?;
    }
    Ok(())
}

/// A connection's cancellation key, usable from another connection to abort an in-flight statement.
#[derive(Debug, Clone)]
pub struct CancelHandle {
    /// Where the connection is, and its TLS settings: the cancel request travels the same way.
    /// Holds no credentials.
    target: Config,
    pid: u32,
    secret: u32,
}

impl CancelHandle {
    /// A handle for the connection that `config` reached and whose key is `(pid, secret)`.
    pub(crate) fn new(config: &Config, pid: u32, secret: u32) -> Self {
        Self {
            target: Config {
                host: config.host.clone(),
                port: config.port,
                user: String::new(),
                password: None,
                database: String::new(),
                connect_timeout: config.connect_timeout,
                tls: config.tls.clone(),
                ..Config::default()
            },
            pid,
            secret,
        }
    }

    /// Open a fresh connection, over TLS when the original connection uses it, and request
    /// cancellation of the target's in-flight statement (§13). Best-effort: a wrong or stale key
    /// cancels nothing.
    pub fn cancel(&self) -> Result<()> {
        let deadline = self.target.connect_timeout.map(|t| Instant::now() + t);
        let tcp = tcp_connect(&self.target, deadline)?;
        let mut stream = build_transport(tcp, &self.target)?;
        stream.set_deadline(deadline)?;
        let frame = Writer::new()
            .u32(self.pid)
            .u32(self.secret)
            .frame(frontend::CANCEL);
        std::io::Write::write_all(&mut stream, &frame)?;
        std::io::Write::flush(&mut stream)?;
        Ok(())
    }
}

/// Wrap a connected TCP socket in the configured [`Transport`]: plaintext, or (with the `tls`
/// feature) an implicit TLS 1.3 client stream handshaked before any frame is sent (§5.1).
fn build_transport(tcp: TcpStream, config: &Config) -> Result<Transport> {
    let Some(tls) = &config.tls else {
        return Ok(Transport::plain(tcp));
    };
    #[cfg(feature = "tls")]
    {
        let client_config = crate::transport::tls::client_config(tls)?;
        let server_name = crate::transport::tls::server_name(&config.host)?;
        let conn = rustls::ClientConnection::new(client_config, server_name)
            .map_err(|e| Error::Protocol(format!("TLS handshake setup: {e}")))?;
        Ok(Transport::tls(rustls::StreamOwned::new(conn, tcp)))
    }
    #[cfg(not(feature = "tls"))]
    {
        let _ = tls;
        Err(Error::Config(
            "TLS requested but the `tls` feature is not enabled".to_owned(),
        ))
    }
}

/// Quotes a savepoint or channel identifier so an arbitrary name is emitted safely (see
/// [`crate::sql`]). The server folds a quoted identifier to its literal value, so the same quoting
/// matches across `SAVEPOINT`/`ROLLBACK TO`/`RELEASE`.
pub(crate) fn quote_identifier(name: &str) -> String {
    crate::sql::quote_ident_unchecked(name)
}

/// Quotes a string as a SQL literal (`'…'`, doubling embedded `'`), used for a `NOTIFY` payload so
/// arbitrary text is sent safely.
pub(crate) fn quote_literal(text: &str) -> String {
    crate::sql::quote_string(text)
}

/// Decode a `NotificationResponse` frame (`[pid:u32][channel:str][payload:str]`).
pub(crate) fn decode_notification(frame: &Frame) -> Result<Notification> {
    let mut r = Reader::new(&frame.payload);
    Ok(Notification {
        pid: r.u32()?,
        channel: r.str()?,
        payload: r.str()?,
    })
}

pub(crate) fn bind_frame(
    portal: &str,
    statement: &str,
    params: &[Option<Vec<u8>>],
    binary: bool,
) -> Vec<u8> {
    // [portal][statement][params:Fields][fmt_count:u16][format:u16]*: no formats means every
    // column is text; one format applies to every column (§10.3).
    let mut w = Writer::new();
    w.str(portal).str(statement).fields(params);
    if binary {
        w.u16(1).u16(1);
    } else {
        w.u16(0);
    }
    w.frame(frontend::BIND)
}

pub(crate) fn describe_portal(portal: &str) -> Vec<u8> {
    Writer::new().u8(b'P').str(portal).frame(frontend::DESCRIBE)
}

pub(crate) fn execute_portal(portal: &str, max_rows: u32) -> Vec<u8> {
    Writer::new()
        .str(portal)
        .u32(max_rows)
        .frame(frontend::EXECUTE)
}

/// Parse the row count from a `COPY <n>` command tag (`0` if absent/unparseable).
pub(crate) fn copy_count(tag: &str) -> u64 {
    tag.rsplit(' ')
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

pub(crate) fn decode_error(payload: &[u8]) -> Error {
    let mut r = Reader::new(payload);
    let code = r.str().unwrap_or_else(|_| "XX000".to_owned());
    let message = r
        .str()
        .unwrap_or_else(|_| "unknown server error".to_owned());
    Error::Server { code, message }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keepalive_is_set_on_the_socket() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let tcp = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let socket = socket2::SockRef::from(&tcp);
        set_keepalive(&socket, None).unwrap();
        assert!(!socket.keepalive().unwrap());
        set_keepalive(&socket, Some(Duration::from_secs(42))).unwrap();
        assert!(socket.keepalive().unwrap());
        assert_eq!(
            socket.tcp_keepalive_time().unwrap(),
            Duration::from_secs(42)
        );
    }

    #[test]
    fn a_connect_tries_each_address_until_one_answers() {
        let open = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        };
        let addrs = vec![closed, open.local_addr().unwrap()];
        let soon = || Instant::now() + Duration::from_secs(2);
        let tcp = connect_any(addrs.into_iter(), soon()).unwrap().unwrap();
        assert_eq!(tcp.peer_addr().unwrap(), open.local_addr().unwrap());
        assert!(connect_any(vec![closed].into_iter(), soon()).is_err());
        assert!(connect_any(std::iter::empty(), soon()).unwrap().is_none());
        // Past the deadline no address is tried.
        let err = connect_any(vec![open.local_addr().unwrap()].into_iter(), Instant::now())
            .err()
            .unwrap();
        assert!(err.is_timeout(), "{err:?}");
    }

    #[test]
    fn the_earlier_deadline_wins() {
        assert_eq!(earliest(Some(3), Some(2)), Some(2));
        assert_eq!(earliest(Some(3), None), Some(3));
        assert_eq!(earliest(None, Some(2)), Some(2));
        assert_eq!(earliest::<u8>(None, None), None);
    }

    /// A server that accepts connections and never answers, as one that keeps them in its queue.
    fn silent_server() -> (Config, std::net::TcpListener) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let config = Config {
            host: "127.0.0.1".to_owned(),
            port: listener.local_addr().unwrap().port(),
            password: None,
            ..Config::default()
        };
        (config, listener)
    }

    #[test]
    fn an_earlier_limit_ends_the_connect_first() {
        let (config, _listener) = silent_server();
        let config = Config {
            connect_timeout: Some(Duration::from_secs(30)),
            ..config
        };
        let started = Instant::now();
        let limit = Instant::now() + Duration::from_millis(200);
        let err = Connection::open(&config, Some(limit)).err().unwrap();
        assert!(err.is_timeout(), "{err:?}");
        assert!(err.to_string().contains("ready for queries"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn session_settings_render_as_one_statement() {
        assert_eq!(session_sql(&Config::default()), None);
        let config = Config {
            statement_timeout: Some(Duration::from_secs(2)),
            ..Config::default()
        };
        assert_eq!(
            session_sql(&config).as_deref(),
            Some("SET statement_timeout = '2000ms'")
        );
        let tiny = Config {
            statement_timeout: Some(Duration::from_micros(500)),
            ..Config::default()
        };
        assert_eq!(
            session_sql(&tiny).as_deref(),
            Some("SET statement_timeout = '1ms'"),
            "a sub-millisecond timeout must not turn into none"
        );
    }
}
