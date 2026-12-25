//! A thread-safe connection pool. [`Pool::get`] hands out a [`PooledConnection`] that returns the
//! connection to the pool on drop; checkout waits (up to [`PoolOptions::acquire_timeout`]) when every
//! connection is in use.
//!
//! The server limits how many connections it serves at once (`--max-connections`, 25 by default)
//! and keeps any further connection waiting in its queue until one ends. A pool larger than that
//! limit, or pools on several hosts that add up past it, can therefore wait on the server rather
//! than on the pool. [`PoolOptions::acquire_timeout`] bounds that wait as well; keep the pool sizes
//! within the server's limit so it does not happen.
//!
//! A connection comes back clean: a broken one is dropped, one left inside a transaction is rolled
//! back (and dropped if that fails), and its session settings and `LISTEN` subscriptions are reset
//! (see [`PoolOptions::reset_on_return`]). Connections past [`PoolOptions::idle_timeout`] or
//! [`PoolOptions::max_lifetime`] are closed instead of reused.

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::connection::{Config, Connection};
use crate::error::{Error, Result};

/// How a pool sizes, ages and checks its connections.
#[derive(Debug, Clone)]
pub struct PoolOptions {
    pub(crate) max_size: usize,
    pub(crate) acquire_timeout: Option<Duration>,
    pub(crate) idle_timeout: Option<Duration>,
    pub(crate) max_lifetime: Option<Duration>,
    pub(crate) test_on_checkout: bool,
    pub(crate) reset_on_return: bool,
}

impl PoolOptions {
    /// Up to `max_size` connections (at least 1), opened as needed; a checkout waits at most 30
    /// seconds for one to free up, and a returned connection's session is reset.
    #[must_use]
    pub fn new(max_size: usize) -> Self {
        Self {
            max_size: max_size.max(1),
            acquire_timeout: Some(Duration::from_secs(30)),
            idle_timeout: None,
            max_lifetime: None,
            test_on_checkout: false,
            reset_on_return: true,
        }
    }

    /// The longest a checkout may take, or `None` to wait forever. It covers the whole checkout:
    /// waiting for a free connection, opening a new one until the server is ready for queries
    /// (which can mean waiting in the queue of a server at its `--max-connections` limit), and
    /// the checkout test. Past it the checkout fails with [`Error::Pool`], gives back the place
    /// it took and closes any connection it was opening. A zero timeout therefore fails a
    /// checkout that has to talk to the server (open a connection, run the checkout test, or
    /// clean a connection an `AsyncPool` got back).
    ///
    /// [`Config::connect_timeout`] still bounds each new connection on its own, so the shorter
    /// of the two ends the opening of a connection: the acquire timeout with [`Error::Pool`], the
    /// connect timeout with the connection's error.
    #[must_use]
    pub fn acquire_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.acquire_timeout = timeout;
        self
    }

    /// Close a connection that has been idle in the pool this long.
    #[must_use]
    pub fn idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Close a connection this long after it was opened, at its next return or checkout.
    #[must_use]
    pub fn max_lifetime(mut self, lifetime: Option<Duration>) -> Self {
        self.max_lifetime = lifetime;
        self
    }

    /// Run a trivial statement on a connection before handing it out, replacing it if that fails
    /// (one round trip per checkout).
    #[must_use]
    pub fn test_on_checkout(mut self, test: bool) -> Self {
        self.test_on_checkout = test;
        self
    }

    /// Reset a returned connection's session (`RESET ALL`, `UNLISTEN *`) so the next user starts
    /// from the defaults (two round trips per return). On by default; turn it off when every user
    /// of the pool leaves the session as it found it.
    #[must_use]
    pub fn reset_on_return(mut self, reset: bool) -> Self {
        self.reset_on_return = reset;
        self
    }

    /// The most connections the pool opens.
    #[must_use]
    pub fn max_size(&self) -> usize {
        self.max_size
    }

    /// Whether a connection opened at `opened` and idle since `idle_since` should be closed.
    pub(crate) fn expired(&self, opened: Instant, idle_since: Instant) -> bool {
        self.max_lifetime.is_some_and(|l| opened.elapsed() >= l)
            || self.idle_timeout.is_some_and(|t| idle_since.elapsed() >= t)
    }
}

/// An idle connection with its age.
struct Idle {
    conn: Connection,
    opened: Instant,
    since: Instant,
}

struct Inner {
    idle: Vec<Idle>,
    open: usize,
}

/// A pool of NusaDB connections sharing one [`Config`].
#[derive(Clone)]
pub struct Pool {
    config: Arc<Config>,
    options: Arc<PoolOptions>,
    state: Arc<(Mutex<Inner>, Condvar)>,
}

impl Pool {
    /// Create a pool of up to `max_size` connections (created lazily on demand) with the default
    /// [`PoolOptions`]. `max_size` is clamped to at least 1.
    pub fn new(config: Config, max_size: usize) -> Result<Self> {
        Ok(Self::with_options(config, PoolOptions::new(max_size)))
    }

    /// Create a pool with `options`.
    #[must_use]
    pub fn with_options(config: Config, options: PoolOptions) -> Self {
        let max_size = options.max_size;
        Self {
            config: Arc::new(config),
            options: Arc::new(options),
            state: Arc::new((
                Mutex::new(Inner {
                    idle: Vec::with_capacity(max_size),
                    open: 0,
                }),
                Condvar::new(),
            )),
        }
    }

    /// Check out a connection: an idle one, or a new one while the pool is under its size, else
    /// wait for one to be returned.
    ///
    /// The acquire timeout bounds the whole call: waiting for a free connection, opening a new
    /// one (until the server is ready for queries) and the checkout test. A server at its
    /// `--max-connections` limit keeps a new connection waiting in its queue, so a pool larger
    /// than that limit can wait on the server rather than on the pool; the acquire timeout ends
    /// that wait too. A connection that was not ready in time is closed and its place in the pool
    /// given back.
    ///
    /// # Errors
    /// [`Error::Pool`] when no connection is ready within the acquire timeout; a connection error
    /// when opening a new one fails, or when it does not open within the config's connect
    /// timeout, if that ends first.
    pub fn get(&self) -> Result<PooledConnection> {
        let deadline = self.options.acquire_timeout.map(|t| Instant::now() + t);
        let (lock, cvar) = &*self.state;
        let mut inner = lock.lock().map_err(|_| poisoned())?;
        // Close every connection that has outlived its limits, not only the ones checked out.
        let (expired, keep): (Vec<Idle>, Vec<Idle>) = std::mem::take(&mut inner.idle)
            .into_iter()
            .partition(|i| self.options.expired(i.opened, i.since));
        inner.idle = keep;
        if !expired.is_empty() {
            inner.open = inner.open.saturating_sub(expired.len());
            cvar.notify_all();
            drop(inner);
            for idle in expired {
                idle.conn.close();
            }
            inner = lock.lock().map_err(|_| poisoned())?;
        }
        loop {
            while let Some(idle) = inner.idle.pop() {
                if self.options.expired(idle.opened, idle.since) {
                    inner.open = inner.open.saturating_sub(1);
                    drop(inner);
                    idle.conn.close();
                    inner = lock.lock().map_err(|_| poisoned())?;
                    continue;
                }
                let mut conn = idle.conn;
                if self.options.test_on_checkout {
                    drop(inner);
                    if !checks_out(&mut conn, deadline) {
                        drop(conn);
                        self.release_slot();
                        if past(deadline) {
                            return Err(self.timed_out(CHECKING));
                        }
                        inner = lock.lock().map_err(|_| poisoned())?;
                        continue;
                    }
                }
                return Ok(PooledConnection {
                    conn: Some(conn),
                    opened: idle.opened,
                    pool: self.clone(),
                });
            }
            if past(deadline) {
                return Err(self.timed_out(WAITING));
            }
            if inner.open < self.options.max_size {
                inner.open += 1;
                // Release the lock while connecting (network I/O) so other threads progress.
                drop(inner);
                return match Connection::open(&self.config, deadline) {
                    Ok(conn) => Ok(PooledConnection {
                        conn: Some(conn),
                        opened: Instant::now(),
                        pool: self.clone(),
                    }),
                    Err(e) => {
                        self.release_slot();
                        if past(deadline) && e.is_timeout() {
                            Err(self.timed_out(OPENING))
                        } else {
                            Err(e)
                        }
                    }
                };
            }
            inner = match deadline {
                None => cvar.wait(inner).map_err(|_| poisoned())?,
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    cvar.wait_timeout(inner, left).map_err(|_| poisoned())?.0
                }
            };
        }
    }

    /// The [`Error::Pool`] for a checkout that ran out of time while at `stage`.
    fn timed_out(&self, stage: u8) -> Error {
        acquire_timed_out(
            stage,
            self.options.acquire_timeout.unwrap_or_default(),
            self.options.max_size,
        )
    }

    /// The maximum number of connections this pool will open.
    #[must_use]
    pub fn max_size(&self) -> usize {
        self.options.max_size
    }

    /// How many connections are open (idle or checked out).
    #[must_use]
    pub fn size(&self) -> usize {
        self.state.0.lock().map_or(0, |inner| inner.open)
    }

    /// How many connections are idle in the pool.
    #[must_use]
    pub fn idle(&self) -> usize {
        self.state.0.lock().map_or(0, |inner| inner.idle.len())
    }

    /// Take a returned connection back, clean, or close it.
    fn put_back(&self, mut conn: Connection, opened: Instant) {
        let keep = !conn.is_broken()
            && !self
                .options
                .max_lifetime
                .is_some_and(|l| opened.elapsed() >= l)
            && clean(&mut conn, self.options.reset_on_return);
        if !keep {
            if !conn.is_broken() {
                conn.close();
            }
            self.release_slot();
            return;
        }
        let (lock, cvar) = &*self.state;
        if let Ok(mut inner) = lock.lock() {
            inner.idle.push(Idle {
                conn,
                opened,
                since: Instant::now(),
            });
            cvar.notify_one();
        }
    }

    /// One fewer connection open: a waiter may open a new one.
    fn release_slot(&self) {
        let (lock, cvar) = &*self.state;
        if let Ok(mut inner) = lock.lock() {
            inner.open = inner.open.saturating_sub(1);
            cvar.notify_one();
        }
    }
}

/// Roll back an open transaction and, when asked, reset the session. `false` when the connection
/// could not be cleaned and must be closed.
fn clean(conn: &mut Connection, reset: bool) -> bool {
    // A drop must not hang on a stalled server: past this, the connection is dropped instead.
    conn.set_read_timeout(Some(CLEAN_TIMEOUT));
    let cleaned = clean_session(conn, reset);
    conn.set_read_timeout(None);
    cleaned
}

/// The longest cleaning a returned connection may wait on the server.
const CLEAN_TIMEOUT: Duration = Duration::from_secs(10);

fn clean_session(conn: &mut Connection, reset: bool) -> bool {
    if conn.in_transaction() && conn.query("ROLLBACK").is_err() {
        return false;
    }
    // The reset also clears the settings the connection's config applies; apply them again.
    if reset
        && (conn.query("RESET ALL").is_err()
            || conn.query("UNLISTEN *").is_err()
            || conn.apply_session().is_err())
    {
        return false;
    }
    // Notifications and notices delivered for the last user are not the next user's, and nor is
    // the notice handler the last user set.
    let _ = conn.notifications();
    conn.reset_notices();
    true
}

/// What a checkout is doing: waiting for a free connection, opening a new one, or cleaning and
/// testing an idle one.
pub(crate) const WAITING: u8 = 0;
pub(crate) const OPENING: u8 = 1;
pub(crate) const CHECKING: u8 = 2;

/// The [`Error::Pool`] for a checkout of a pool of `size` that ran out of its acquire timeout
/// `limit` while at `stage`.
pub(crate) fn acquire_timed_out(stage: u8, limit: Duration, size: usize) -> Error {
    let what = match stage {
        WAITING => "no connection became free",
        OPENING => "could not open a new connection",
        _ => "no working connection",
    };
    let why = if stage == OPENING {
        ": the server did not get it ready for queries in time (a server at its connection limit \
         keeps new connections waiting in its queue)"
    } else {
        ""
    };
    Error::Pool(format!(
        "{what} within the acquire timeout of {limit:?} (pool size {size}){why}"
    ))
}

/// Whether `deadline` is set and has passed.
fn past(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}

/// Run the checkout test, by `deadline` when there is one. `false` when the connection failed it
/// and must be closed.
fn checks_out(conn: &mut Connection, deadline: Option<Instant>) -> bool {
    if conn.set_deadline(deadline).is_err() {
        return false;
    }
    conn.query("SELECT 1").is_ok() && conn.set_deadline(None).is_ok()
}

fn poisoned() -> Error {
    Error::Pool("pool mutex poisoned".to_owned())
}

/// A connection checked out of a [`Pool`]. Derefs to [`Connection`]; returns to the pool on drop
/// unless [`PooledConnection::discard`] was called.
pub struct PooledConnection {
    conn: Option<Connection>,
    opened: Instant,
    pool: Pool,
}

impl PooledConnection {
    /// Close this connection instead of returning it to the pool (for instance after an error left
    /// it in a state you do not want reused). The pool may open a fresh one to replace it.
    pub fn discard(mut self) {
        if let Some(conn) = self.conn.take() {
            conn.close();
        }
        self.pool.release_slot();
    }
}

impl Deref for PooledConnection {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.conn.as_ref().expect("connection present until drop")
    }
}

impl DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Connection {
        self.conn.as_mut().expect("connection present until drop")
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool.put_back(conn, self.opened);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_checkout_that_ran_out_of_time_says_what_it_was_doing() {
        let limit = Duration::from_secs(2);
        let message = |stage| match acquire_timed_out(stage, limit, 4) {
            Error::Pool(message) => message,
            other => panic!("expected Error::Pool, got {other:?}"),
        };
        assert_eq!(
            message(WAITING),
            "no connection became free within the acquire timeout of 2s (pool size 4)"
        );
        let opening = message(OPENING);
        assert!(
            opening.starts_with("could not open a new connection within the acquire timeout of 2s"),
            "{opening}"
        );
        assert!(opening.contains("waiting in its queue"), "{opening}");
        assert!(message(CHECKING).starts_with("no working connection"));
    }

    #[test]
    fn a_deadline_is_past_only_once_reached() {
        assert!(!past(None));
        assert!(past(Some(Instant::now())));
        assert!(!past(Some(Instant::now() + Duration::from_secs(60))));
    }
}
