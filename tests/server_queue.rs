//! Timeouts against a real server at its connection limit, which keeps a new connection waiting
//! in its queue until a slot frees. The server allows two connections: either the one at
//! `NUSADB_QUEUE_URL` (started with `--max-connections 2` and nothing else connected to it), or
//! one started from `NUSADB_SERVER_BIN` with that flag. Without either the tests skip.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::{mpsc, Mutex};
use std::time::{Duration, Instant};

use nusadb::{Config, Connection, Error, Pool, PoolOptions};

/// The server's `--max-connections`.
const SLOTS: usize = 2;
/// How long a call may run past its own timeout before the test calls it stuck.
const MARGIN: Duration = Duration::from_secs(3);
/// The tests share a server at `NUSADB_QUEUE_URL`, and each one fills it: one at a time.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// The server to test against: its config, and the child process when the test started one.
fn queue_server() -> Option<(Config, Option<common::Server>)> {
    if let Ok(url) = std::env::var("NUSADB_QUEUE_URL") {
        return Some((Config::from_url(&url).unwrap(), None));
    }
    let server = common::Server::start_with(&["--max-connections", &SLOTS.to_string()])?;
    Some((server.config(), Some(server)))
}

/// Connections that take every slot of the server.
fn fill(config: &Config) -> Vec<Connection> {
    let config = Config {
        connect_timeout: Some(Duration::from_secs(10)),
        ..config.clone()
    };
    (0..SLOTS)
        .map(|_| Connection::connect_config(&config).unwrap())
        .collect()
}

fn release(held: Vec<Connection>) {
    for conn in held {
        conn.close();
    }
}

/// Run `call` on its own thread; panic when it has not returned within `limit` + [`MARGIN`].
fn within<T: Send + 'static>(limit: Duration, call: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(call());
    });
    rx.recv_timeout(limit + MARGIN)
        .unwrap_or_else(|_| panic!("still waiting after {:?}", limit + MARGIN))
}

fn assert_timed_out(err: &Error) {
    assert!(
        matches!(err, Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut),
        "{err:?}"
    );
}

#[test]
fn pool_get_returns_a_pool_error_when_the_server_queues_the_connection() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let Some((config, _server)) = queue_server() else {
        eprintln!("SKIP: no server (set NUSADB_QUEUE_URL or NUSADB_SERVER_BIN)");
        return;
    };
    let limit = Duration::from_secs(1);
    let pool = Pool::with_options(
        config.clone(),
        PoolOptions::new(SLOTS + 2).acquire_timeout(Some(limit)),
    );
    let held = fill(&config);
    let checkout = pool.clone();
    let (took, result) = within(limit, move || {
        let started = Instant::now();
        let result = checkout.get().map(|_| ());
        (started.elapsed(), result)
    });
    match result {
        Err(Error::Pool(message)) => assert!(message.contains("could not open"), "{message}"),
        other => panic!("expected Error::Pool, got {other:?}"),
    }
    assert!(took >= limit, "{took:?}");
    assert_eq!(pool.size(), 0, "the timed-out connection keeps no place");

    // Once a slot frees, the same pool checks out as before.
    release(held);
    let checkout = pool.clone();
    let value = within(limit, move || {
        let mut conn = checkout.get().unwrap();
        conn.query("SELECT 41 + 1").unwrap().rows[0].get::<i64>(0)
    });
    assert_eq!(value.unwrap(), 42);
    assert_eq!((pool.size(), pool.idle()), (1, 1));
}

#[test]
fn connect_timeout_ends_a_connect_the_server_queues() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let Some((config, _server)) = queue_server() else {
        eprintln!("SKIP: no server (set NUSADB_QUEUE_URL or NUSADB_SERVER_BIN)");
        return;
    };
    let limit = Duration::from_secs(1);
    let config = Config {
        connect_timeout: Some(limit),
        ..config
    };
    let mut held = fill(&config);
    let queued = config.clone();
    let (took, result) = within(limit, move || {
        let started = Instant::now();
        let result = Connection::connect_config(&queued);
        (started.elapsed(), result)
    });
    assert_timed_out(&result.err().unwrap());
    assert!(took >= limit, "{took:?}");

    // With a slot free the same config connects.
    held.pop().unwrap().close();
    let mut conn = within(limit, move || Connection::connect_config(&config).unwrap());
    let rows = conn.query("SELECT 1").unwrap().rows;
    assert_eq!(rows[0].get::<i64>(0).unwrap(), 1);
    release(held);
}

#[cfg(feature = "async")]
mod asynchronous {
    use super::*;
    use nusadb::{AsyncConnection, AsyncPool};

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn async_pool_get_returns_a_pool_error_when_the_server_queues_the_connection() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let Some((config, _server)) = queue_server() else {
            eprintln!("SKIP: no server (set NUSADB_QUEUE_URL or NUSADB_SERVER_BIN)");
            return;
        };
        let limit = Duration::from_secs(1);
        let held = fill(&config);
        runtime().block_on(async {
            let pool = AsyncPool::with_options(
                config.clone(),
                PoolOptions::new(SLOTS + 2).acquire_timeout(Some(limit)),
            );
            let started = Instant::now();
            let result = tokio::time::timeout(limit + MARGIN, pool.get())
                .await
                .unwrap_or_else(|_| panic!("still waiting after {:?}", limit + MARGIN));
            let took = started.elapsed();
            match result {
                Err(Error::Pool(message)) => {
                    assert!(message.contains("could not open"), "{message}")
                }
                Err(other) => panic!("expected Error::Pool, got {other:?}"),
                Ok(_) => panic!("expected Error::Pool, got a connection"),
            }
            assert!(took >= limit, "{took:?}");

            // Once a slot frees, the same pool checks out as before.
            release(held);
            let mut conn = tokio::time::timeout(limit + MARGIN, pool.get())
                .await
                .unwrap()
                .unwrap();
            let rows = conn.query("SELECT 41 + 1").await.unwrap().rows;
            assert_eq!(rows[0].get::<i64>(0).unwrap(), 42);
        });
    }

    #[test]
    fn async_connect_timeout_ends_a_connect_the_server_queues() {
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
        let Some((config, _server)) = queue_server() else {
            eprintln!("SKIP: no server (set NUSADB_QUEUE_URL or NUSADB_SERVER_BIN)");
            return;
        };
        let limit = Duration::from_secs(1);
        let config = Config {
            connect_timeout: Some(limit),
            ..config
        };
        let mut held = fill(&config);
        runtime().block_on(async {
            let started = Instant::now();
            let result =
                tokio::time::timeout(limit + MARGIN, AsyncConnection::connect_config(&config))
                    .await
                    .unwrap_or_else(|_| panic!("still waiting after {:?}", limit + MARGIN));
            assert_timed_out(&result.err().unwrap());
            assert!(started.elapsed() >= limit);

            // With a slot free the same config connects.
            held.pop().unwrap().close();
            let mut conn = AsyncConnection::connect_config(&config).await.unwrap();
            let rows = conn.query("SELECT 1").await.unwrap().rows;
            assert_eq!(rows[0].get::<i64>(0).unwrap(), 1);
        });
        release(held);
    }
}
