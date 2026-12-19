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

// ---- a general scripted peer, for the 0.1.2 protocol paths ----

/// One accepted connection, read and written a frame at a time.
struct Peer {
    s: TcpStream,
    /// The protocol minor the client asked for in its Startup.
    minor: u16,
}

impl Peer {
    fn read(&mut self) -> (u8, Vec<u8>) {
        let mut header = [0_u8; 5];
        self.s.read_exact(&mut header).unwrap();
        let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        let mut payload = vec![0_u8; len - 5];
        self.s.read_exact(&mut payload).unwrap();
        (header[0], payload)
    }

    /// Read until `kind` arrives, returning every message seen (that one included).
    fn read_through(&mut self, kind: u8) -> Vec<(u8, Vec<u8>)> {
        let mut seen = Vec::new();
        loop {
            let msg = self.read();
            let done = msg.0 == kind;
            seen.push(msg);
            if done {
                return seen;
            }
        }
    }

    fn send(&mut self, kind: u8, payload: &[u8]) {
        self.s.write_all(&frame(kind, payload)).unwrap();
    }

    fn complete(&mut self, tag: &str) {
        self.send(b'C', &str_field(tag));
    }

    fn ready(&mut self, status: u8) {
        self.send(b'Z', &[status]);
    }

    fn notice(&mut self, severity: &str, code: &str, message: &str) {
        let mut payload = str_field(severity);
        payload.extend_from_slice(&str_field(code));
        payload.extend_from_slice(&str_field(message));
        self.send(b'N', &payload);
    }

    fn error(&mut self, code: &str, message: &str) {
        let mut payload = str_field(code);
        payload.extend_from_slice(&str_field(message));
        self.send(b'E', &payload);
    }

    /// A one-column typed row description.
    fn typed_column(&mut self, name: &str, tag: u8) {
        let mut payload = 1_u16.to_be_bytes().to_vec();
        payload.extend_from_slice(&str_field(name));
        payload.push(tag);
        self.send(b'y', &payload);
    }

    fn row(&mut self, fields: &[Option<&str>]) {
        let mut payload = (fields.len() as u16).to_be_bytes().to_vec();
        for field in fields {
            match field {
                None => payload.push(0),
                Some(text) => {
                    payload.push(1);
                    payload.extend_from_slice(&str_field(text));
                }
            }
        }
        self.send(b'D', &payload);
    }
}

/// The name in a Parse payload.
fn parse_name(payload: &[u8]) -> String {
    let len = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
    String::from_utf8(payload[4..4 + len].to_vec()).unwrap()
}

/// The SQL of a Query payload.
fn query_text(payload: &[u8]) -> String {
    parse_name(payload)
}

/// Serve one connection: accept the startup (trust), then hand the peer to `script`.
fn serve(script: impl FnOnce(&mut Peer) + Send + 'static) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let (s, _) = listener.accept().unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut peer = Peer { s, minor: 0 };
        let (kind, startup) = peer.read();
        assert_eq!(kind, b'S');
        peer.minor = u16::from_be_bytes([startup[6], startup[7]]);
        peer.send(b'R', &0_u32.to_be_bytes());
        // A notice during the handshake is collected like any other.
        if peer.minor >= 3 {
            peer.notice("NOTICE", "00000", "welcome");
        }
        peer.ready(b'I');
        script(&mut peer);
    });
    port
}

#[test]
fn arrays_from_a_minor_1_server_still_decode() {
    let (tx, rx) = mpsc::channel();
    let port = serve(move |peer| {
        tx.send(peer.minor).unwrap();
        peer.read_through(b'Q');
        // A 1.1 server: the plain ARRAY tag, no element type.
        peer.typed_column("a", 0x0F);
        peer.row(&[Some("{1,NULL,3}")]);
        peer.complete("SELECT 1");
        peer.ready(b'I');
        peer.read_through(b'Q');
        // A 1.0 server: no types at all.
        let mut untyped = 1_u16.to_be_bytes().to_vec();
        untyped.extend_from_slice(&str_field("a"));
        peer.send(b'T', &untyped);
        peer.row(&[Some("{4,5}")]);
        peer.complete("SELECT 1");
        peer.ready(b'I');
        let _ = peer.read();
    });
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    assert_eq!(rx.recv().unwrap(), 3, "the driver asks for minor 3");
    let typed = conn.query("SELECT a").unwrap();
    assert_eq!(typed.column_types, [nusadb::TypeTag::Array]);
    assert_eq!(
        typed.rows[0].get::<Vec<Option<i64>>>(0).unwrap(),
        vec![Some(1), None, Some(3)]
    );
    assert_eq!(
        typed.rows[0].value(0).unwrap().array_elements().unwrap(),
        vec![
            nusadb::Value::Text("1".to_owned()),
            nusadb::Value::Null,
            nusadb::Value::Text("3".to_owned())
        ]
    );
    let untyped = conn.query("SELECT a").unwrap();
    assert_eq!(untyped.rows[0].get::<Vec<i64>>(0).unwrap(), vec![4, 5]);
}

/// Answer one extended-query exchange (through its Sync) with a single INT row, and return the
/// message kinds and the name of any Parse.
fn answer_extended(peer: &mut Peer) -> (Vec<u8>, Option<String>) {
    let seen = peer.read_through(b'Y');
    let kinds: Vec<u8> = seen.iter().map(|m| m.0).collect();
    let name = seen.iter().find(|m| m.0 == b'P').map(|m| parse_name(&m.1));
    if kinds.contains(&b'P') {
        peer.send(b'1', &[]);
    }
    peer.send(b'2', &[]);
    peer.typed_column("n", 0x02);
    peer.row(&[Some("1")]);
    peer.complete("SELECT 1");
    peer.ready(b'I');
    (kinds, name)
}

#[test]
fn repeated_sql_is_prepared_once_it_reaches_the_threshold() {
    let (tx, rx) = mpsc::channel();
    let port = serve(move |peer| {
        for _ in 0..4 {
            tx.send(answer_extended(peer)).unwrap();
        }
        let _ = peer.read();
    });
    let mut conn = Connection::connect_config(&Config {
        prepare_threshold: Some(2),
        ..config(port)
    })
    .unwrap();
    for _ in 0..4 {
        conn.query_params("SELECT $1", &[&1_i64]).unwrap();
    }
    let runs: Vec<(Vec<u8>, Option<String>)> = rx.iter().take(4).collect();
    assert_eq!(runs[0], (b"PBDEY".to_vec(), Some(String::new())), "unnamed");
    assert_eq!(
        runs[1],
        (b"PBDEY".to_vec(), Some("nusadb_stmt_1".to_owned())),
        "the second run parses the named statement"
    );
    assert_eq!(runs[2], (b"BDEY".to_vec(), None), "then it is only bound");
    assert_eq!(runs[3], (b"BDEY".to_vec(), None));
}

#[test]
fn a_statement_the_server_lost_is_prepared_again_once() {
    let (tx, rx) = mpsc::channel();
    let port = serve(move |peer| {
        // Run 1 parses the named statement (threshold 1).
        tx.send(answer_extended(peer)).unwrap();
        // Run 2: the server no longer knows it.
        let seen = peer.read_through(b'Y');
        tx.send((seen.iter().map(|m| m.0).collect(), None)).unwrap();
        peer.error(
            "26000",
            "prepared statement \"nusadb_stmt_1\" does not exist",
        );
        peer.ready(b'I');
        // The retry parses it again.
        tx.send(answer_extended(peer)).unwrap();
        // Inside a failed transaction the error is returned, not retried.
        peer.read_through(b'Q');
        peer.complete("BEGIN");
        peer.ready(b'T');
        peer.read_through(b'Y');
        peer.error(
            "26000",
            "prepared statement \"nusadb_stmt_1\" does not exist",
        );
        peer.ready(b'E');
        let next = peer.read();
        tx.send((vec![next.0], Some(query_text(&next.1)))).unwrap();
        peer.complete("ROLLBACK");
        peer.ready(b'I');
        let _ = peer.read();
    });
    let mut conn = Connection::connect_config(&Config {
        prepare_threshold: Some(1),
        ..config(port)
    })
    .unwrap();
    conn.query_params("SELECT $1", &[&1_i64]).unwrap();
    let row = conn.query_params("SELECT $1", &[&1_i64]).unwrap();
    assert_eq!(row.rows[0].get::<i64>(0).unwrap(), 1, "the retry's result");
    assert_eq!(rx.recv().unwrap().1, Some("nusadb_stmt_1".to_owned()));
    assert_eq!(rx.recv().unwrap().0, b"BDEY", "bound without a parse");
    assert_eq!(
        rx.recv().unwrap(),
        (b"PBDEY".to_vec(), Some("nusadb_stmt_1".to_owned())),
        "parsed again"
    );
    conn.begin().unwrap();
    let err = conn.query_params("SELECT $1", &[&1_i64]).unwrap_err();
    assert_eq!(err.code(), Some("26000"));
    conn.rollback().unwrap();
    assert_eq!(
        rx.recv().unwrap(),
        (vec![b'Q'], Some("ROLLBACK".to_owned())),
        "no retry: the next thing sent is the rollback"
    );
}

#[test]
fn copy_from_a_server_without_the_format_byte() {
    let port = serve(|peer| {
        for payload in [&b"\x00\x02"[..], &[][..]] {
            peer.read_through(b'Q');
            // An older CopyInResponse: the column count only, or nothing.
            peer.send(b'G', payload);
            peer.read_through(b'c');
            peer.complete("COPY 2");
            peer.ready(b'I');
        }
        let _ = peer.read();
    });
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let rows: Vec<[i64; 2]> = vec![[1, 2], [3, 4]];
    assert_eq!(conn.copy_in_rows("COPY t FROM STDIN", &rows).unwrap(), 2);
    assert_eq!(conn.copy_in_rows("COPY t FROM STDIN", &rows).unwrap(), 2);
}

/// A server that sends notices everywhere they may arrive.
fn noisy_server() -> u16 {
    serve(|peer| {
        // In a simple query's reply.
        peer.read_through(b'Q');
        peer.notice("WARNING", "01000", "first");
        peer.typed_column("n", 0x02);
        peer.row(&[Some("1")]);
        peer.notice("NOTICE", "00000", "second");
        peer.complete("SELECT 1");
        peer.ready(b'I');
        // In an extended reply.
        peer.read_through(b'Y');
        peer.send(b'1', &[]);
        peer.notice("NOTICE", "00000", "third");
        peer.send(b'2', &[]);
        peer.typed_column("n", 0x02);
        peer.row(&[Some("2")]);
        peer.complete("SELECT 1");
        peer.ready(b'I');
        // During a COPY.
        peer.read_through(b'Q');
        peer.send(b'H', &[0, 0, 0]);
        peer.notice("NOTICE", "00000", "fourth");
        peer.send(b'd', b"1\n");
        peer.send(b'c', &[]);
        peer.complete("COPY 1");
        peer.ready(b'I');
        // While idle, then a notification.
        peer.notice("NOTICE", "00000", "fifth");
        let mut note = 7_u32.to_be_bytes().to_vec();
        note.extend_from_slice(&str_field("ch"));
        note.extend_from_slice(&str_field("hi"));
        peer.send(b'A', &note);
        // And an ordinary reply after it all.
        peer.read_through(b'Q');
        peer.complete("SELECT 0");
        peer.ready(b'I');
        let _ = peer.read();
    })
}

#[test]
fn notices_are_collected_from_every_kind_of_reply() {
    let port = noisy_server();
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    assert_eq!(conn.notices()[0].message, "welcome");
    assert_eq!(conn.query("SELECT 1").unwrap().rows.len(), 1);
    let notices = conn.notices();
    assert_eq!(
        notices
            .iter()
            .map(|n| (n.severity.as_str(), n.code.as_str(), n.message.as_str()))
            .collect::<Vec<_>>(),
        [("WARNING", "01000", "first"), ("NOTICE", "00000", "second")]
    );
    assert!(conn.notices().is_empty(), "drained");

    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let into = std::sync::Arc::clone(&seen);
    conn.set_notice_handler(Some(Box::new(move |n| {
        into.lock().unwrap().push(n.message.clone());
    })));
    assert_eq!(
        conn.query_params("SELECT $1", &[&2_i64]).unwrap().rows[0]
            .get::<i64>(0)
            .unwrap(),
        2
    );
    assert_eq!(*seen.lock().unwrap(), ["third"]);
    conn.set_notice_handler(None);
    assert_eq!(
        conn.copy_out_rows("COPY t TO STDOUT").unwrap(),
        vec![vec![Some("1".to_owned())]]
    );
    let note = conn
        .poll_notification(Some(Duration::from_secs(5)))
        .unwrap()
        .unwrap();
    assert_eq!(note.payload, "hi");
    let messages: Vec<String> = conn.notices().into_iter().map(|n| n.message).collect();
    assert_eq!(messages, ["fourth", "fifth"]);
    conn.query("SELECT 0").unwrap();
}

#[cfg(feature = "async")]
#[tokio::test]
async fn async_notices_are_collected_from_every_kind_of_reply() {
    let port = noisy_server();
    let mut conn = nusadb::AsyncConnection::connect_config(&config(port))
        .await
        .unwrap();
    assert_eq!(conn.notices()[0].message, "welcome");
    conn.query("SELECT 1").await.unwrap();
    assert_eq!(conn.notices().len(), 2);
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let into = std::sync::Arc::clone(&seen);
    conn.set_notice_handler(Some(Box::new(move |n| {
        into.lock().unwrap().push(n.message.clone());
    })));
    conn.query_params("SELECT $1", &[&2_i64]).await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["third"]);
    conn.set_notice_handler(None);
    assert_eq!(
        conn.copy_out_rows("COPY t TO STDOUT").await.unwrap().len(),
        1
    );
    let note = conn
        .poll_notification(Some(Duration::from_secs(5)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(note.payload, "hi");
    let messages: Vec<String> = conn.notices().into_iter().map(|n| n.message).collect();
    assert_eq!(messages, ["fourth", "fifth"]);
}

#[cfg(feature = "async")]
#[tokio::test]
async fn a_shared_client_collects_notices() {
    let port = serve(|peer| {
        for i in 0..2 {
            peer.read_through(b'Q');
            peer.notice("WARNING", "01000", &format!("w{i}"));
            peer.complete("SELECT 0");
            peer.ready(b'I');
        }
        let _ = peer.read();
    });
    let client = nusadb::AsyncClient::connect_config(&config(port))
        .await
        .unwrap();
    client.query("SELECT 0").await.unwrap();
    let notices = client.notices();
    assert_eq!(
        notices
            .iter()
            .map(|n| n.message.as_str())
            .collect::<Vec<_>>(),
        ["welcome", "w0"]
    );
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let into = std::sync::Arc::clone(&seen);
    client.set_notice_handler(Some(Box::new(move |n| {
        into.lock().unwrap().push(n.code.clone());
    })));
    client.query("SELECT 0").await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["01000"]);
    assert!(client.notices().is_empty());
}

/// A server for the two-phase commit helpers: it answers each statement and reports the SQL it
/// got.
fn two_phase_server() -> (u16, mpsc::Receiver<String>) {
    let (tx, rx) = mpsc::channel();
    let port = serve(move |peer| {
        let answer = |peer: &mut Peer, tag: &str, status: u8| {
            let (_, payload) = peer.read();
            tx.send(query_text(&payload)).unwrap();
            peer.complete(tag);
            peer.ready(status);
        };
        answer(peer, "BEGIN", b'T');
        answer(peer, "PREPARE TRANSACTION", b'I');
        answer(peer, "COMMIT PREPARED", b'I');
        answer(peer, "ROLLBACK PREPARED", b'I');
        // The list.
        let (_, payload) = peer.read();
        tx.send(query_text(&payload)).unwrap();
        let mut description = 4_u16.to_be_bytes().to_vec();
        for (name, tag) in [
            ("gid", 0x05_u8),
            ("prepared", 0x0B),
            ("owner", 0x05),
            ("database", 0x05),
        ] {
            description.extend_from_slice(&str_field(name));
            description.push(tag);
        }
        peer.send(b'y', &description);
        peer.row(&[
            Some("it's"),
            Some("2026-10-12 10:00:00+00"),
            Some("nusadb-root"),
            Some("nusadb"),
        ]);
        peer.complete("SELECT 1");
        peer.ready(b'I');
        // A transaction that had failed is rolled back at PREPARE TRANSACTION.
        answer(peer, "BEGIN", b'T');
        answer(peer, "ROLLBACK", b'I');
        let _ = peer.read();
    });
    (port, rx)
}

const TWO_PHASE_SQL: [&str; 7] = [
    "BEGIN",
    "PREPARE TRANSACTION 'it''s'",
    "COMMIT PREPARED 'it''s'",
    "ROLLBACK PREPARED 'x'",
    "SELECT gid, prepared, owner, database FROM nusadb_prepared_xacts ORDER BY gid",
    "BEGIN",
    "PREPARE TRANSACTION 'g'",
];

#[test]
fn two_phase_commit_sends_quoted_ids() {
    let (port, rx) = two_phase_server();
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let tx_guard = conn.start_transaction().unwrap();
    tx_guard.prepare("it's").unwrap();
    assert!(!conn.in_transaction());
    conn.commit_prepared("it's").unwrap();
    conn.rollback_prepared("x").unwrap();
    let list = conn.prepared_transactions().unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].gid, "it's");
    assert_eq!(list[0].owner, "nusadb-root");
    assert_eq!(list[0].database, "nusadb");
    assert_eq!(list[0].prepared, "2026-10-12 10:00:00+00");
    conn.begin().unwrap();
    assert!(matches!(
        conn.prepare_transaction("g"),
        Err(nusadb::Error::TransactionRolledBack(_))
    ));
    assert!(conn.prepare_transaction("").is_err());
    assert!(conn.commit_prepared("a\0b").is_err());
    let sent: Vec<String> = rx.iter().take(7).collect();
    assert_eq!(sent, TWO_PHASE_SQL);
}

#[cfg(feature = "async")]
#[tokio::test]
async fn async_two_phase_commit_sends_quoted_ids() {
    let (port, rx) = two_phase_server();
    let mut conn = nusadb::AsyncConnection::connect_config(&config(port))
        .await
        .unwrap();
    conn.begin().await.unwrap();
    conn.prepare_transaction("it's").await.unwrap();
    assert!(!conn.in_transaction());
    conn.commit_prepared("it's").await.unwrap();
    conn.rollback_prepared("x").await.unwrap();
    let list = conn.prepared_transactions().await.unwrap();
    assert_eq!(list[0].gid, "it's");
    conn.begin().await.unwrap();
    assert!(matches!(
        conn.prepare_transaction("g").await,
        Err(nusadb::Error::TransactionRolledBack(_))
    ));
    assert!(conn.rollback_prepared("").await.is_err());
    let sent: Vec<String> = rx.iter().take(7).collect();
    assert_eq!(sent, TWO_PHASE_SQL);
}

#[test]
fn the_statement_cache_closes_the_least_recently_used() {
    let (tx, rx) = mpsc::channel();
    let port = serve(move |peer| loop {
        let seen = peer.read_through(b'Y');
        for (kind, payload) in &seen {
            match kind {
                b'P' => peer.send(b'1', &[]),
                b'C' => {
                    // [target:u8][name:Str]
                    tx.send(parse_name(&payload[1..])).unwrap();
                    peer.send(b'3', &[]);
                }
                _ => {}
            }
        }
        peer.ready(b'I');
    });
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    for i in 0..nusadb::STATEMENT_CACHE_SIZE {
        conn.prepare_cached(&format!("SELECT {i}")).unwrap();
    }
    // Using the oldest makes it the most recent; the next one past the limit closes the second.
    conn.prepare_cached("SELECT 0").unwrap();
    conn.prepare_cached("SELECT new").unwrap();
    assert_eq!(rx.recv().unwrap(), "nusadb_stmt_2");
}

// ---- execute_many: its own transaction rides in its chunks ----

/// The SQL of a Parse payload: what follows the statement name.
fn parse_sql(payload: &[u8]) -> String {
    let len = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
    parse_name(&payload[4 + len..])
}

/// What a client sent during a scripted batch: per `Sync`, the SQL of each Parse; and the simple
/// queries, in order.
#[derive(Debug, Default)]
struct BatchSeen {
    chunks: Vec<Vec<String>>,
    queries: Vec<String>,
}

/// Answer extended-query chunks as a server does, failing the row execution numbered `fail_at`
/// (from 0 over the whole conversation, not counting `BEGIN` and `COMMIT`) with a unique
/// violation, until the client sends the simple query `SELECT 'done'`.
fn batch_server(fail_at: Option<usize>) -> (u16, mpsc::Receiver<BatchSeen>) {
    failing_batch_server(fail_at, "23505")
}

/// [`batch_server`], failing with the SQLSTATE `code`.
fn failing_batch_server(
    fail_at: Option<usize>,
    code: &'static str,
) -> (u16, mpsc::Receiver<BatchSeen>) {
    let (tx, rx) = mpsc::channel();
    let port = serve(move |peer| {
        let mut seen = BatchSeen::default();
        let mut chunk = Vec::new();
        let mut last_sql = String::new();
        let (mut rows, mut status, mut skipping) = (0_usize, b'I', false);
        loop {
            let (kind, payload) = peer.read();
            match kind {
                b'Y' => {
                    seen.chunks.push(std::mem::take(&mut chunk));
                    skipping = false;
                    peer.ready(status);
                }
                b'Q' => {
                    let sql = query_text(&payload);
                    seen.queries.push(sql.clone());
                    status = if sql == "BEGIN" { b'T' } else { b'I' };
                    peer.complete(&sql);
                    peer.ready(status);
                    if sql == "SELECT 'done'" {
                        break;
                    }
                }
                _ if skipping => {}
                b'P' => {
                    last_sql = parse_sql(&payload);
                    chunk.push(last_sql.clone());
                    peer.send(b'1', &[]);
                }
                b'B' => peer.send(b'2', &[]),
                b'E' => match last_sql.as_str() {
                    "BEGIN" => {
                        status = b'T';
                        peer.complete("BEGIN");
                    }
                    "COMMIT" => {
                        status = b'I';
                        peer.complete("COMMIT");
                    }
                    _ => {
                        if Some(rows) == fail_at {
                            peer.error(code, "the row was in the way");
                            skipping = true;
                            if status == b'T' {
                                status = b'E';
                            }
                        } else {
                            peer.complete("INSERT 0 1");
                        }
                        rows += 1;
                    }
                },
                _ => {}
            }
        }
        tx.send(seen).unwrap();
    });
    (port, rx)
}

#[test]
fn execute_many_opens_and_commits_its_transaction_without_a_round_trip() {
    let (port, rx) = batch_server(None);
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let rows: Vec<[i64; 1]> = (0..600).map(|i| [i]).collect();
    assert_eq!(
        conn.execute_many("INSERT INTO t VALUES ($1)", &rows)
            .unwrap(),
        600
    );
    assert!(!conn.in_transaction());
    conn.query("SELECT 'done'").unwrap();
    let seen = rx.recv().unwrap();
    // 600 rows in chunks of 256: three Syncs, as without the transaction, and no query of its own.
    assert_eq!(seen.chunks.len(), 3);
    assert_eq!(seen.queries, ["SELECT 'done'"]);
    assert_eq!(seen.chunks[0].first().map(String::as_str), Some("BEGIN"));
    assert_eq!(seen.chunks[2].last().map(String::as_str), Some("COMMIT"));
    let controls = seen
        .chunks
        .iter()
        .flatten()
        .filter(|sql| *sql == "BEGIN" || *sql == "COMMIT")
        .count();
    assert_eq!(controls, 2, "one BEGIN, one COMMIT");
}

#[test]
fn a_failing_execute_many_rolls_its_transaction_back() {
    // The failure in the second chunk: no COMMIT is sent, and the call rolls back what it opened.
    let (port, rx) = batch_server(Some(300));
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let rows: Vec<[i64; 1]> = (0..600).map(|i| [i]).collect();
    let err = conn
        .execute_many("INSERT INTO t VALUES ($1)", &rows)
        .unwrap_err();
    assert_eq!(err.code(), Some("23505"));
    assert!(!conn.in_transaction());
    conn.query("SELECT 'done'").unwrap();
    let seen = rx.recv().unwrap();
    assert_eq!(seen.chunks.len(), 2, "no chunk after the failing one");
    assert_eq!(seen.chunks[0].first().map(String::as_str), Some("BEGIN"));
    assert!(seen.chunks.iter().flatten().all(|sql| sql != "COMMIT"));
    assert_eq!(seen.queries, ["ROLLBACK", "SELECT 'done'"]);
}

#[test]
fn execute_many_inside_a_transaction_brings_none_of_its_own() {
    let (port, rx) = batch_server(None);
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    conn.begin().unwrap();
    let rows: Vec<[i64; 1]> = (0..3).map(|i| [i]).collect();
    assert_eq!(
        conn.execute_many("INSERT INTO t VALUES ($1)", &rows)
            .unwrap(),
        3
    );
    assert!(conn.in_transaction());
    conn.query("SELECT 'done'").unwrap();
    let seen = rx.recv().unwrap();
    assert_eq!(seen.chunks.len(), 1);
    assert!(seen.chunks[0]
        .iter()
        .all(|sql| sql != "BEGIN" && sql != "COMMIT"));
    assert_eq!(seen.queries, ["BEGIN", "SELECT 'done'"]);
}

// ---- execute_many: a write conflict runs its own transaction again ----

#[test]
fn a_write_conflict_runs_the_batch_again_from_its_first_row() {
    // Row 300 (in the second chunk) conflicts on the first attempt only.
    let (port, rx) = failing_batch_server(Some(300), "40001");
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let rows: Vec<[i64; 1]> = (0..600).map(|i| [i]).collect();
    assert_eq!(
        conn.execute_many("INSERT INTO t VALUES ($1)", &rows)
            .unwrap(),
        600,
        "the count of the attempt that went through"
    );
    assert!(!conn.in_transaction());
    conn.query("SELECT 'done'").unwrap();
    let seen = rx.recv().unwrap();
    // The first attempt: two chunks, then a ROLLBACK. The second: all three chunks, from BEGIN.
    assert_eq!(seen.chunks.len(), 5);
    assert_eq!(seen.queries, ["ROLLBACK", "SELECT 'done'"]);
    assert_eq!(seen.chunks[2].first().map(String::as_str), Some("BEGIN"));
    assert_eq!(seen.chunks[4].last().map(String::as_str), Some("COMMIT"));
    let rows_sent: usize = seen.chunks[2..]
        .iter()
        .map(|c| c.iter().filter(|sql| sql.starts_with("INSERT")).count())
        .sum();
    assert_eq!(rows_sent, 3, "the second attempt sent every chunk again");
}

#[test]
fn a_deadlock_is_retried_too_but_other_errors_are_not() {
    let (port, rx) = failing_batch_server(Some(0), "40P01");
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    assert_eq!(
        conn.execute_many("INSERT INTO t VALUES ($1)", [[1_i64], [2]])
            .unwrap(),
        2
    );
    conn.query("SELECT 'done'").unwrap();
    assert_eq!(rx.recv().unwrap().chunks.len(), 2);

    let (port, rx) = failing_batch_server(Some(0), "23505");
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let err = conn
        .execute_many("INSERT INTO t VALUES ($1)", [[1_i64], [2]])
        .unwrap_err();
    assert_eq!(err.code(), Some("23505"));
    conn.query("SELECT 'done'").unwrap();
    assert_eq!(rx.recv().unwrap().chunks.len(), 1, "sent once");
}

#[test]
fn a_conflict_inside_a_transaction_of_the_caller_is_not_retried() {
    let (port, rx) = failing_batch_server(Some(0), "40001");
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    conn.begin().unwrap();
    let err = conn
        .execute_many("INSERT INTO t VALUES ($1)", [[1_i64], [2]])
        .unwrap_err();
    assert_eq!(err.code(), Some("40001"));
    conn.query("SELECT 'done'").unwrap();
    let seen = rx.recv().unwrap();
    assert_eq!(seen.chunks.len(), 1, "sent once");
    assert_eq!(
        seen.queries,
        ["BEGIN", "SELECT 'done'"],
        "and not rolled back for the caller"
    );
}

#[test]
fn a_batch_too_large_to_keep_is_not_retried() {
    // 140 rows of 64 KiB: more rendered data than the driver keeps to send again.
    let (port, rx) = failing_batch_server(Some(0), "40001");
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let big = "x".repeat(64 << 10);
    let rows: Vec<[&str; 1]> = (0..140).map(|_| [big.as_str()]).collect();
    let err = conn
        .execute_many("INSERT INTO t VALUES ($1)", &rows)
        .unwrap_err();
    assert_eq!(err.code(), Some("40001"));
    assert!(!conn.in_transaction());
    conn.query("SELECT 'done'").unwrap();
    let seen = rx.recv().unwrap();
    assert_eq!(seen.chunks.len(), 1, "sent once");
    assert_eq!(seen.queries, ["ROLLBACK", "SELECT 'done'"]);
}

#[test]
fn the_retries_are_bounded() {
    // Every row conflicts: the call gives up after 1 + 50 attempts.
    let (tx, rx) = mpsc::channel();
    let port = serve(move |peer| {
        let mut attempts = 0;
        let mut status = b'I';
        loop {
            let (kind, payload) = peer.read();
            match kind {
                // After the error the server skips to the Sync.
                b'P' if status != b'E' => peer.send(b'1', &[]),
                b'B' if status != b'E' => peer.send(b'2', &[]),
                b'E' if status == b'I' => {
                    status = b'T';
                    attempts += 1;
                    peer.complete("BEGIN");
                }
                b'E' if status == b'T' => {
                    status = b'E';
                    peer.error("40001", "the row was in the way");
                }
                b'Y' => peer.ready(status),
                b'Q' => {
                    let sql = query_text(&payload);
                    status = b'I';
                    peer.complete(&sql);
                    peer.ready(b'I');
                    if sql == "SELECT 'done'" {
                        break;
                    }
                }
                _ => {}
            }
        }
        tx.send(attempts).unwrap();
    });
    let mut conn = Connection::connect_config(&config(port)).unwrap();
    let err = conn
        .execute_many("INSERT INTO t VALUES ($1)", [[1_i64], [2]])
        .unwrap_err();
    assert_eq!(err.code(), Some("40001"));
    assert!(!conn.in_transaction());
    conn.query("SELECT 'done'").unwrap();
    assert_eq!(rx.recv().unwrap(), 51);
}
