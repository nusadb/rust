//! Notices and two-phase commit against a real server. A server without them (older than protocol
//! 1.3, or without `PREPARE TRANSACTION`) makes these tests skip rather than fail.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::{Arc, Mutex};

use common::Server;
use nusadb::{Connection, Error, Notice};

/// Statements a server answers with a notice, tried in turn.
const NOISY: [&str; 2] = [
    "DROP TABLE IF EXISTS no_such_table_here",
    "DROP INDEX IF EXISTS no_such_index_here",
];

/// The notices the first noisy statement produced, or `None` when none did.
fn first_notices(conn: &mut Connection) -> Option<Vec<Notice>> {
    for sql in NOISY {
        conn.execute(sql).unwrap();
        let notices = conn.notices();
        if !notices.is_empty() {
            return Some(notices);
        }
    }
    None
}

#[test]
fn notices_from_a_real_server() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = Connection::connect_config(&server.config()).unwrap();
    let Some(notices) = first_notices(&mut conn) else {
        eprintln!("SKIP: this server sends no notices");
        return;
    };
    for notice in &notices {
        assert_eq!(notice.code.len(), 5, "{notice:?}");
        assert!(!notice.severity.is_empty() && !notice.message.is_empty());
    }
    // The handler gets them instead.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let into = Arc::clone(&seen);
    conn.set_notice_handler(Some(Box::new(move |n| {
        into.lock().unwrap().push(n.clone())
    })));
    for sql in NOISY {
        conn.execute(sql).unwrap();
    }
    assert!(!seen.lock().unwrap().is_empty());
    assert!(conn.notices().is_empty());
    // In an extended reply too.
    conn.set_notice_handler(None);
    conn.query_params(NOISY[0], &[]).unwrap();
    assert!(!conn.notices().is_empty());
}

/// Whether the server took `PREPARE TRANSACTION`; `false` means it does not have it.
fn supports_two_phase(result: &nusadb::Result<()>) -> bool {
    match result {
        Ok(()) => true,
        Err(e) if matches!(e.code(), Some("42601" | "0A000")) => false,
        Err(e) => panic!("PREPARE TRANSACTION failed: {e}"),
    }
}

#[test]
fn two_phase_commit_on_a_real_server() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = Connection::connect_config(&server.config()).unwrap();
    conn.execute("CREATE TABLE ledger (id INT PRIMARY KEY)")
        .unwrap();

    let mut tx = conn.start_transaction().unwrap();
    tx.execute("INSERT INTO ledger VALUES (1)").unwrap();
    let prepared = tx.prepare("move 'one'");
    if !supports_two_phase(&prepared) {
        eprintln!("SKIP: this server has no two-phase commit");
        return;
    }
    assert!(!conn.in_transaction());
    let pending = conn.prepared_transactions().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].gid, "move 'one'");
    assert_eq!(pending[0].database, "nusadb");
    assert!(!pending[0].owner.is_empty());
    let count = |conn: &mut Connection| -> i64 {
        conn.query("SELECT count(*) FROM ledger").unwrap().rows[0]
            .get(0)
            .unwrap()
    };
    assert_eq!(count(&mut conn), 0, "not committed yet");

    // Committed from another connection.
    let mut other = Connection::connect_config(&server.config()).unwrap();
    other.commit_prepared("move 'one'").unwrap();
    assert_eq!(count(&mut conn), 1);
    assert!(conn.prepared_transactions().unwrap().is_empty());

    // Rolled back instead.
    conn.begin().unwrap();
    conn.execute("INSERT INTO ledger VALUES (2)").unwrap();
    conn.prepare_transaction("two").unwrap();
    conn.rollback_prepared("two").unwrap();
    assert_eq!(count(&mut conn), 1);

    // Not inside a transaction block, and not for an id that is not there.
    conn.begin().unwrap();
    assert!(conn.commit_prepared("two").is_err());
    conn.rollback().unwrap();
    let err = conn.commit_prepared("never prepared").unwrap_err();
    assert!(matches!(err, Error::Server { .. }), "{err:?}");
}

#[cfg(feature = "async")]
#[tokio::test]
async fn async_notices_and_two_phase_on_a_real_server() {
    let Some(server) = Server::start() else {
        return;
    };
    let mut conn = nusadb::AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    conn.execute(NOISY[0]).await.unwrap();
    let noticed = !conn.notices().is_empty();
    conn.execute("CREATE TABLE ledger (id INT PRIMARY KEY)")
        .await
        .unwrap();
    conn.begin().await.unwrap();
    conn.execute("INSERT INTO ledger VALUES (1)").await.unwrap();
    let prepared = conn.prepare_transaction("async-one").await;
    if !supports_two_phase(&prepared) {
        eprintln!("SKIP: this server has no two-phase commit (notices seen: {noticed})");
        conn.rollback().await.unwrap();
        return;
    }
    assert_eq!(
        conn.prepared_transactions().await.unwrap()[0].gid,
        "async-one"
    );
    conn.commit_prepared("async-one").await.unwrap();
    let n: i64 = conn
        .query("SELECT count(*) FROM ledger")
        .await
        .unwrap()
        .rows[0]
        .get(0)
        .unwrap();
    assert_eq!(n, 1);

    // The shared client collects notices too.
    let client = nusadb::AsyncClient::from_connection(conn).await.unwrap();
    client.execute(NOISY[0]).await.unwrap();
    if noticed {
        assert!(!client.notices().is_empty());
    }
}
