//! A connection many tasks share (feature `async`). [`AsyncClient`] is a cheap, cloneable handle:
//! every call goes into one queue, a writer task sends each request as soon as it is queued
//! (without waiting for earlier replies, so concurrent calls are pipelined), and a reader task
//! hands each reply back to its caller in order.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncWriteExt as _, BufReader};
use tokio::sync::{mpsc, oneshot};

use crate::aio::{read_frame, write_frames, AsyncConnection, AsyncTransport};
use crate::connection::notice::{decode_notice, Notice, NoticeHandler, NoticeSink};
use crate::connection::{
    bind_frame, decode_notification, describe_portal, execute_portal, param_tags, parse_frame,
    CancelHandle, Config, Notification, QueryResult, ResultAccumulator,
};
use crate::error::{Error, Result};
use crate::types::value::ToSql;
use crate::wire::protocol::{backend, frontend, Writer};

type Reply = oneshot::Sender<Result<QueryResult>>;

/// One request: its frames (ending in a message the server answers with `ReadyForQuery`) and
/// where its result goes.
struct Request {
    frames: Vec<u8>,
    /// The reply's rows come in the binary format.
    binary: bool,
    reply: Reply,
}

/// Where a reply goes, and how its rows are encoded.
struct Pending {
    binary: bool,
    reply: Reply,
}

struct Shared {
    requests: mpsc::UnboundedSender<Request>,
    notifications: Arc<Mutex<VecDeque<Notification>>>,
    notices: Arc<Mutex<NoticeSink>>,
    broken: Arc<AtomicBool>,
    cancel: CancelHandle,
    /// Ask for binary results, as the connection it was made from did.
    binary: bool,
}

/// One connection shared by many tasks. Clone it freely: every clone uses the same connection,
/// and calls made at the same time are pipelined (sent back to back, replies read in order).
///
/// A caller that stops waiting (a timeout, a `select!`) leaves the connection in step: its reply
/// is still read, then dropped. Its statement still runs (and an `INSERT` still commits), since
/// it may already have been sent.
///
/// The connection's session is shared too. A transaction, `SET`, or `LISTEN` from one task
/// applies to every task using it, and statements from other tasks would run inside an open
/// transaction. Run transactions on an [`AsyncConnection`] (or one from an
/// [`AsyncPool`](crate::AsyncPool)) instead. `COPY` and row streams are not offered here, and a
/// `COPY` statement sent through [`AsyncClient::query`] breaks the client for every task.
///
/// The connection closes when the last clone is dropped. Must be created inside a Tokio
/// runtime (it spawns its reader and writer tasks).
#[derive(Clone)]
pub struct AsyncClient {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for AsyncClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncClient")
            .field("broken", &self.is_broken())
            .finish_non_exhaustive()
    }
}

impl AsyncClient {
    /// Connect from a `nusadb://` URL (see [`Config::from_url`]).
    ///
    /// # Errors
    /// As [`AsyncConnection::connect`].
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_config(&Config::from_url(url)?).await
    }

    /// Connect from an explicit [`Config`].
    ///
    /// # Errors
    /// As [`AsyncConnection::connect_config`].
    pub async fn connect_config(config: &Config) -> Result<Self> {
        Self::from_connection(AsyncConnection::connect_config(config).await?).await
    }

    /// Share an open connection. A row stream it dropped part way is finished first.
    ///
    /// # Errors
    /// [`Error::Config`] when the connection is broken or inside a transaction (its session would
    /// be shared), or an I/O error finishing a dropped row stream.
    pub async fn from_connection(mut conn: AsyncConnection) -> Result<Self> {
        if conn.is_broken() {
            return Err(Error::Config(
                "cannot share a broken connection; open a new one".to_owned(),
            ));
        }
        if conn.in_transaction() {
            return Err(Error::Config(
                "cannot share a connection inside a transaction".to_owned(),
            ));
        }
        conn.settle().await?;
        let binary = conn.binary_results();
        let (stream, cancel, notifications, notices) = conn.into_parts();
        let notifications = Arc::new(Mutex::new(notifications));
        let notices = Arc::new(Mutex::new(notices));
        let broken = Arc::new(AtomicBool::new(false));
        let (requests, request_rx) = mpsc::unbounded_channel();
        let (pending, pending_rx) = mpsc::unbounded_channel();
        let (read_half, write_half) = tokio::io::split(stream);
        tokio::spawn(write_loop(
            write_half,
            request_rx,
            pending,
            Arc::clone(&broken),
        ));
        tokio::spawn(read_loop(
            read_half,
            pending_rx,
            Arc::clone(&notifications),
            Arc::clone(&notices),
            Arc::clone(&broken),
        ));
        Ok(Self {
            shared: Arc::new(Shared {
                requests,
                notifications,
                notices,
                broken,
                cancel,
                binary,
            }),
        })
    }

    async fn request(&self, frames: Vec<u8>, binary: bool) -> Result<QueryResult> {
        if self.is_broken() {
            return Err(broken());
        }
        let (reply, result) = oneshot::channel();
        self.shared
            .requests
            .send(Request {
                frames,
                binary,
                reply,
            })
            .map_err(|_| broken())?;
        result.await.unwrap_or_else(|_| Err(broken()))
    }

    /// Run a simple (text) query with no parameters.
    ///
    /// # Errors
    /// A server error, or [`Error::Protocol`] once the connection is broken.
    pub async fn query(&self, sql: &str) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let result = self
            .request(Writer::new().str(sql).frame(frontend::QUERY), false)
            .await;
        crate::connection::trace::finished("query", sql, started, &result);
        result
    }

    /// Run a query with positional `$1..$n` parameters.
    ///
    /// # Errors
    /// A parameter that cannot be rendered, a server error, or [`Error::Protocol`] once the
    /// connection is broken.
    pub async fn query_params(&self, sql: &str, params: &[&dyn ToSql]) -> Result<QueryResult> {
        let started = crate::connection::trace::start();
        let binary = self.shared.binary;
        let result = match encode(sql, params, binary) {
            Ok(frames) => self.request(frames, binary).await,
            Err(e) => Err(e),
        };
        crate::connection::trace::finished("query_params", sql, started, &result);
        result
    }

    /// Run a statement and return its affected/returned row count.
    ///
    /// # Errors
    /// As [`Self::query`].
    pub async fn execute(&self, sql: &str) -> Result<u64> {
        Ok(self.query(sql).await?.affected())
    }

    /// Notifications for this connection's `LISTEN`s, read so far (drain them regularly: they are
    /// kept until read). They are collected while replies are read, so one arrives here once a later call's reply has been read; to wait for
    /// notifications, use [`AsyncConnection::poll_notification`] on a connection of its own.
    #[must_use]
    pub fn notifications(&self) -> Vec<Notification> {
        self.shared
            .notifications
            .lock()
            .map(|mut n| n.drain(..).collect())
            .unwrap_or_default()
    }

    /// Drain the notices read so far (protocol 1.3), from any task's statements. Like
    /// notifications, they are collected while replies are read.
    #[must_use]
    pub fn notices(&self) -> Vec<Notice> {
        self.shared
            .notices
            .lock()
            .map(|mut n| n.drain())
            .unwrap_or_default()
    }

    /// Hand every notice to `handler` as it arrives instead of keeping it for
    /// [`Self::notices`]. It runs on the client's reader task, so keep it short and never block
    /// in it.
    pub fn set_notice_handler(&self, handler: Option<NoticeHandler>) {
        if let Ok(mut notices) = self.shared.notices.lock() {
            notices.set_handler(handler);
        }
    }

    /// A handle that cancels whatever statement the connection is running.
    #[must_use]
    pub fn cancel_handle(&self) -> CancelHandle {
        self.shared.cancel.clone()
    }

    /// Whether the connection has failed; every call then returns an error. Open a new client.
    #[must_use]
    pub fn is_broken(&self) -> bool {
        self.shared.broken.load(Ordering::Acquire)
    }
}

fn broken() -> Error {
    Error::Protocol("the shared connection is broken; open a new client".to_owned())
}

/// The extended-query frames of one parameterized statement, ending in `Sync`.
fn encode(sql: &str, params: &[&dyn ToSql], binary: bool) -> Result<Vec<u8>> {
    let encoded: Vec<Option<Vec<u8>>> = params
        .iter()
        .map(|p| p.try_to_sql_text())
        .collect::<Result<_>>()?;
    let mut frames = parse_frame("", sql, &param_tags(params));
    frames.extend_from_slice(&bind_frame("", "", &encoded, binary));
    frames.extend_from_slice(&describe_portal(""));
    frames.extend_from_slice(&execute_portal("", 0));
    frames.extend_from_slice(&Writer::new().frame(frontend::SYNC));
    Ok(frames)
}

/// Send each request as it is queued, then hand its reply slot to the reader. The reader takes
/// slots in the order the requests were written, so it always knows whose reply comes next; a
/// reply that arrives before its slot waits in the socket.
async fn write_loop(
    mut socket: tokio::io::WriteHalf<BufReader<AsyncTransport>>,
    mut requests: mpsc::UnboundedReceiver<Request>,
    pending: mpsc::UnboundedSender<Pending>,
    broken: Arc<AtomicBool>,
) {
    while let Some(request) = requests.recv().await {
        if broken.load(Ordering::Acquire) {
            let _ = request.reply.send(Err(self::broken()));
            continue;
        }
        if write_frames(&mut socket, &request.frames).await.is_err() {
            // Part of the request may have gone out, so nothing after it can be trusted. Earlier
            // replies are still read; this caller learns now.
            broken.store(true, Ordering::Release);
            let _ = request.reply.send(Err(self::broken()));
            continue;
        }
        let next = Pending {
            binary: request.binary,
            reply: request.reply,
        };
        if let Err(mpsc::error::SendError(next)) = pending.send(next) {
            let _ = next.reply.send(Err(self::broken()));
            break;
        }
    }
    // Every clone is gone: end the session.
    if !broken.load(Ordering::Acquire) {
        let _ = socket
            .write_all(&Writer::new().frame(frontend::TERMINATE))
            .await;
        let _ = socket.flush().await;
    }
}

/// Read replies in request order, handing each to its caller.
async fn read_loop(
    mut socket: tokio::io::ReadHalf<BufReader<AsyncTransport>>,
    mut pending: mpsc::UnboundedReceiver<Pending>,
    notifications: Arc<Mutex<VecDeque<Notification>>>,
    notices: Arc<Mutex<NoticeSink>>,
    broken: Arc<AtomicBool>,
) {
    while let Some(Pending { binary, reply }) = pending.recv().await {
        match read_reply(&mut socket, &notifications, &notices, binary).await {
            Ok(result) => {
                // The caller may have stopped waiting; its reply is dropped.
                let _ = reply.send(result);
            }
            Err(error) => {
                broken.store(true, Ordering::Release);
                let _ = reply.send(Err(error));
                pending.close();
                while let Some(next) = pending.recv().await {
                    let _ = next.reply.send(Err(self::broken()));
                }
                return;
            }
        }
    }
}

/// Read one request's reply through its `ReadyForQuery`. The outer error means the connection
/// is out of step (a read failed or the reply could not be read); a server error is the inner
/// one.
async fn read_reply(
    socket: &mut tokio::io::ReadHalf<BufReader<AsyncTransport>>,
    notifications: &Mutex<VecDeque<Notification>>,
    notices: &Mutex<NoticeSink>,
    binary: bool,
) -> Result<Result<QueryResult>> {
    let mut acc = ResultAccumulator::new(binary);
    loop {
        let frame = read_frame(socket).await?;
        if frame.kind == backend::NOTIFICATION_RESPONSE {
            let note = decode_notification(&frame)?;
            if let Ok(mut queue) = notifications.lock() {
                queue.push_back(note);
            }
            continue;
        }
        if frame.kind == backend::NOTICE {
            let notice = decode_notice(&frame.payload)?;
            if let Ok(mut sink) = notices.lock() {
                sink.deliver(notice);
            }
            continue;
        }
        match acc.push(&frame) {
            Ok(Some(result)) => return Ok(Ok(result)),
            Ok(None) => {}
            // The server's own error arrives with its `ReadyForQuery`: still in step.
            Err(error @ Error::Server { .. }) => return Ok(Err(error)),
            Err(error) => return Err(error),
        }
    }
}
