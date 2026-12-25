//! Connect and pool timeouts against servers that stop answering: one that accepts a connection
//! and never replies (as a server at its connection limit does with the connections it queues),
//! and one that completes the startup and then never answers a query. Each call runs under an
//! outer limit, so a call that ignores its own timeout fails the test instead of hanging it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use nusadb::{Config, Connection, Error, Pool, PoolOptions};

/// How long a call may run past its own timeout before the test calls it stuck.
const MARGIN: Duration = Duration::from_secs(3);

/// A server that accepts every connection and never sends a byte.
fn silent_server() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming() {
            held.push(stream);
        }
    });
    port
}

fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![kind];
    out.extend_from_slice(&((payload.len() + 5) as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn read_kind(stream: &mut TcpStream) -> Option<u8> {
    let mut header = [0_u8; 5];
    stream.read_exact(&mut header).ok()?;
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    let mut payload = vec![0_u8; len - 5];
    stream.read_exact(&mut payload).ok()?;
    Some(header[0])
}

/// A server that lets every connection in (trust) and then never answers a query.
fn server_that_stops_answering() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { continue };
            std::thread::spawn(move || {
                if read_kind(&mut s) != Some(b'S') {
                    return;
                }
                let mut key = 7_u32.to_be_bytes().to_vec();
                key.extend_from_slice(&9_u32.to_be_bytes());
                s.write_all(&frame(b'R', &0_u32.to_be_bytes())).unwrap();
                s.write_all(&frame(b'K', &key)).unwrap();
                s.write_all(&frame(b'Z', b"I")).unwrap();
                // Read and drop whatever comes next, answering nothing.
                while read_kind(&mut s).is_some() {}
            });
        }
    });
    port
}

fn config(port: u16) -> Config {
    Config {
        host: "127.0.0.1".to_owned(),
        port,
        user: "nusadb-root".to_owned(),
        password: None,
        database: "nusadb".to_owned(),
        ..Config::default()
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

fn expect_pool_error(err: &Error, says: &str) {
    match err {
        Error::Pool(message) => assert!(message.contains(says), "{message}"),
        other => panic!("expected Error::Pool, got {other:?}"),
    }
}

#[test]
fn a_connect_to_a_server_that_does_not_answer_ends_at_the_connect_timeout() {
    let limit = Duration::from_millis(300);
    let config = Config {
        connect_timeout: Some(limit),
        ..config(silent_server())
    };
    let (took, result) = within(limit, move || {
        let started = Instant::now();
        let result = Connection::connect_config(&config);
        (started.elapsed(), result)
    });
    let err = result.err().unwrap();
    assert!(
        matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut),
        "{err:?}"
    );
    assert!(took >= limit, "{took:?}");
}

#[cfg(feature = "tls")]
#[test]
fn the_connect_timeout_covers_the_tls_handshake() {
    let limit = Duration::from_millis(300);
    let config = Config {
        connect_timeout: Some(limit),
        tls: Some(nusadb::TlsConfig::danger_insecure()),
        ..config(silent_server())
    };
    let result = within(limit, move || Connection::connect_config(&config));
    let err = result.err().unwrap();
    assert!(
        matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut),
        "{err:?}"
    );
}

#[test]
fn a_pool_checkout_ends_at_the_acquire_timeout_while_the_server_does_not_answer() {
    let limit = Duration::from_millis(300);
    // No connect timeout: only the acquire timeout bounds the checkout.
    let pool = Pool::with_options(
        config(silent_server()),
        PoolOptions::new(2).acquire_timeout(Some(limit)),
    );
    let checkout = pool.clone();
    let (took, result) = within(limit, move || {
        let started = Instant::now();
        let result = checkout.get().map(|_| ());
        (started.elapsed(), result)
    });
    expect_pool_error(&result.unwrap_err(), "could not open a new connection");
    assert!(took >= limit, "{took:?}");
    // The place the checkout took is given back, and nothing is left open.
    assert_eq!((pool.size(), pool.idle()), (0, 0));
}

#[test]
fn the_shorter_connect_timeout_ends_a_pool_checkout_with_a_connection_error() {
    let pool = Pool::with_options(
        Config {
            connect_timeout: Some(Duration::from_millis(200)),
            ..config(silent_server())
        },
        PoolOptions::new(1).acquire_timeout(Some(Duration::from_secs(30))),
    );
    let checkout = pool.clone();
    let result = within(Duration::from_millis(200), move || {
        checkout.get().map(|_| ())
    });
    let err = result.unwrap_err();
    assert!(err.is_connection_error(), "{err:?}");
    assert_eq!(pool.size(), 0);
}

#[test]
fn the_checkout_test_ends_at_the_acquire_timeout() {
    let limit = Duration::from_millis(500);
    let pool = Pool::with_options(
        config(server_that_stops_answering()),
        PoolOptions::new(1)
            .acquire_timeout(Some(limit))
            .test_on_checkout(true)
            .reset_on_return(false),
    );
    // Opened, then returned idle: nothing is sent on return.
    drop(pool.get().unwrap());
    assert_eq!(pool.idle(), 1);
    let checkout = pool.clone();
    let result = within(limit, move || checkout.get().map(|_| ()));
    expect_pool_error(&result.unwrap_err(), "no working connection");
    assert_eq!((pool.size(), pool.idle()), (0, 0));
}

#[cfg(feature = "async")]
mod asynchronous {
    use super::*;
    use nusadb::{AsyncConnection, AsyncPool};

    /// Await `call`; panic when it has not returned within `limit` + [`MARGIN`].
    async fn within<T>(limit: Duration, call: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(limit + MARGIN, call)
            .await
            .unwrap_or_else(|_| panic!("still waiting after {:?}", limit + MARGIN))
    }

    #[tokio::test]
    async fn an_async_connect_to_a_server_that_does_not_answer_ends_at_the_connect_timeout() {
        let limit = Duration::from_millis(300);
        let config = Config {
            connect_timeout: Some(limit),
            ..config(silent_server())
        };
        let started = Instant::now();
        let err = within(limit, AsyncConnection::connect_config(&config))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut),
            "{err:?}"
        );
        assert!(started.elapsed() >= limit);
    }

    #[cfg(feature = "async-tls")]
    #[tokio::test]
    async fn the_async_connect_timeout_covers_the_tls_handshake() {
        let limit = Duration::from_millis(300);
        let config = Config {
            connect_timeout: Some(limit),
            tls: Some(nusadb::TlsConfig::danger_insecure()),
            ..config(silent_server())
        };
        let err = within(limit, AsyncConnection::connect_config(&config))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn an_async_pool_checkout_ends_at_the_acquire_timeout_while_the_server_does_not_answer() {
        let limit = Duration::from_millis(300);
        let pool = AsyncPool::with_options(
            config(silent_server()),
            PoolOptions::new(1).acquire_timeout(Some(limit)),
        );
        let started = Instant::now();
        let err = within(limit, pool.get()).await.err().unwrap();
        expect_pool_error(&err, "could not open a new connection");
        assert!(started.elapsed() >= limit);
        // The one slot was given back: the next checkout opens again rather than waiting for a
        // slot that a timed-out checkout kept.
        let err = within(limit, pool.get()).await.err().unwrap();
        expect_pool_error(&err, "could not open a new connection");
    }

    #[tokio::test]
    async fn the_async_checkout_test_ends_at_the_acquire_timeout() {
        let limit = Duration::from_millis(500);
        let pool = AsyncPool::with_options(
            config(server_that_stops_answering()),
            PoolOptions::new(1)
                .acquire_timeout(Some(limit))
                .test_on_checkout(true)
                .reset_on_return(false),
        );
        drop(pool.get().await.unwrap());
        assert_eq!(pool.idle(), 1);
        let err = within(limit, pool.get()).await.err().unwrap();
        expect_pool_error(&err, "no working connection");
        assert_eq!(pool.idle(), 0);
    }
}
