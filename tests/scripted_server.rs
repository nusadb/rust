//! Protocol-level checks against a scripted server: the messages the driver sends, where a real
//! server would accept either order and so cannot tell them apart.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::Duration;

use nusadb::{Config, Connection};

fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![kind];
    out.extend_from_slice(&((payload.len() + 5) as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn str_field(s: &str) -> Vec<u8> {
    let mut out = (s.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(s.as_bytes());
    out
}

fn read_kind(stream: &mut TcpStream) -> u8 {
    let mut header = [0_u8; 5];
    stream.read_exact(&mut header).unwrap();
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    let mut payload = vec![0_u8; len - 5];
    stream.read_exact(&mut payload).unwrap();
    header[0]
}

/// Serve one connection: answer a streamed query's first batch of one row with "rows remain",
/// then record every message the client sends until it runs a simple query.
fn scripted_server() -> (u16, mpsc::Receiver<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        assert_eq!(read_kind(&mut s), b'S');
        let mut key = 7_u32.to_be_bytes().to_vec();
        key.extend_from_slice(&9_u32.to_be_bytes());
        s.write_all(&frame(b'R', &0_u32.to_be_bytes())).unwrap();
        s.write_all(&frame(b'K', &key)).unwrap();
        s.write_all(&frame(b'Z', b"I")).unwrap();
        // Parse, Bind, Describe, Execute.
        while read_kind(&mut s) != b'E' {}
        let mut description = 1_u16.to_be_bytes().to_vec();
        description.extend_from_slice(&str_field("i"));
        let mut row = 1_u16.to_be_bytes().to_vec();
        row.push(1);
        row.extend_from_slice(&str_field("1"));
        s.write_all(&frame(b'T', &description)).unwrap();
        s.write_all(&frame(b'D', &row)).unwrap();
        s.write_all(&frame(b'z', &[])).unwrap();
        let mut seen = Vec::new();
        loop {
            let kind = read_kind(&mut s);
            seen.push(kind);
            match kind {
                b'Y' => s.write_all(&frame(b'Z', b"I")).unwrap(),
                b'Q' => {
                    s.write_all(&frame(b'C', &str_field("SELECT 0"))).unwrap();
                    s.write_all(&frame(b'Z', b"I")).unwrap();
                    break;
                }
                _ => {}
            }
        }
        tx.send(seen).unwrap();
    });
    (port, rx)
}

fn config(port: u16) -> Config {
    Config {
        host: "127.0.0.1".to_owned(),
        port,
        user: "nusadb-root".to_owned(),
        password: None,
        database: "nusadb".to_owned(),
        connect_timeout: Some(Duration::from_secs(5)),
        tls: None,
        ..Config::default()
    }
}

#[test]
fn a_stream_dropped_part_way_ends_its_exchange_before_the_next_statement() {
    let (port, seen) = scripted_server();
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let mut stream = conn.query_stream_with("SELECT i", &[], 1).unwrap();
    assert!(stream.next().unwrap().is_ok());
    drop(stream);
    conn.query("SELECT 1").unwrap();
    assert_eq!(seen.recv().unwrap(), b"YQ", "Sync, then the next statement");
}

#[cfg(feature = "async")]
#[tokio::test]
async fn an_async_stream_dropped_part_way_ends_its_exchange_before_the_next_statement() {
    let (port, seen) = scripted_server();
    let mut conn = nusadb::AsyncConnection::connect_config(&config(port))
        .await
        .unwrap();
    let mut stream = conn.query_stream_with("SELECT i", &[], 1).await.unwrap();
    assert!(stream.next().await.unwrap().is_ok());
    drop(stream);
    conn.query("SELECT 1").await.unwrap();
    assert_eq!(seen.recv().unwrap(), b"YQ", "Sync, then the next statement");
}

#[test]
fn an_unreadable_reply_breaks_the_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        assert_eq!(read_kind(&mut s), b'S');
        s.write_all(&frame(b'R', &0_u32.to_be_bytes())).unwrap();
        s.write_all(&frame(b'Z', b"I")).unwrap();
        assert_eq!(read_kind(&mut s), b'Q');
        // A message the driver does not know, then the rest of a reply.
        s.write_all(&frame(b'@', &[])).unwrap();
        s.write_all(&frame(b'C', &str_field("SELECT 0"))).unwrap();
        s.write_all(&frame(b'Z', b"I")).unwrap();
        let _ = read_kind(&mut s);
    });
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let err = conn.query("SELECT 1").unwrap_err();
    assert!(err.is_connection_error(), "{err:?}");
    assert!(conn.is_broken(), "the rest of the reply was left unread");
}

#[cfg(feature = "async")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_client_pipelines_concurrent_calls() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        assert_eq!(read_kind(&mut s), b'S');
        s.write_all(&frame(b'R', &0_u32.to_be_bytes())).unwrap();
        s.write_all(&frame(b'Z', b"I")).unwrap();
        // Both queries must arrive before either is answered.
        let both = read_kind(&mut s) == b'Q' && read_kind(&mut s) == b'Q';
        tx.send(both).unwrap();
        for _ in 0..2 {
            s.write_all(&frame(b'C', &str_field("SELECT 0"))).unwrap();
            s.write_all(&frame(b'Z', b"I")).unwrap();
        }
        let _ = read_kind(&mut s);
    });
    let client = nusadb::AsyncClient::connect_config(&config(port))
        .await
        .unwrap();
    let (a, b) = tokio::join!(client.query("SELECT 1"), client.query("SELECT 2"));
    assert!(
        rx.recv().unwrap(),
        "the second query waited for the first reply"
    );
    a.unwrap();
    b.unwrap();
}

#[cfg(feature = "async")]
#[tokio::test]
async fn a_shared_client_finishes_a_dropped_stream_first() {
    let (port, seen) = scripted_server();
    let mut conn = nusadb::AsyncConnection::connect_config(&config(port))
        .await
        .unwrap();
    let mut stream = conn.query_stream_with("SELECT i", &[], 1).await.unwrap();
    assert!(stream.next().await.unwrap().is_ok());
    drop(stream);
    let client = nusadb::AsyncClient::from_connection(conn).await.unwrap();
    client.query("SELECT 1").await.unwrap();
    assert_eq!(
        seen.recv().unwrap(),
        b"YQ",
        "Sync, then the client's statement"
    );
}
