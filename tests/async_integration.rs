//! Async integration tests (feature `async`) against a real `nusadb-server`. Skipped if the binary
//! is not found. Run with `cargo test --features async`.
#![cfg(feature = "async")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use nusadb::{AsyncConnection, AsyncPool, Config, Error, PoolOptions, TransactionStatus};

static UNIQ: AtomicU32 = AtomicU32::new(1000);

fn server_binary() -> Option<PathBuf> {
    let exe = if cfg!(windows) {
        "nusadb-server.exe"
    } else {
        "nusadb-server"
    };
    // An explicit binary first: `NUSADB_SERVER_BIN=/path/to/nusadb-server cargo test`.
    if let Some(bin) = std::env::var_os("NUSADB_SERVER_BIN").map(PathBuf::from) {
        return bin.exists().then_some(bin);
    }
    let mut bases: Vec<PathBuf> = Vec::new();
    if let Ok(td) = std::env::var("CARGO_TARGET_DIR") {
        bases.push(PathBuf::from(td));
    }
    bases.push(PathBuf::from("../../nusadb/target"));
    bases.push(PathBuf::from("../../target"));
    for base in bases {
        for profile in ["debug", "release"] {
            let candidate = base.join(profile).join(exe);
            if candidate.exists() {
                return Some(candidate);
            }
        }
    }
    None
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

struct Server {
    child: Child,
    port: u16,
    data_dir: PathBuf,
}

impl Server {
    fn start(bin: &PathBuf) -> Self {
        Self::start_with(bin, &[])
    }

    /// Boot the server with extra CLI args (e.g. `--auth-user USER:PASSWORD` to require SCRAM).
    fn start_with(bin: &PathBuf, extra_args: &[&str]) -> Self {
        // The port is free when picked but not reserved, so a test running alongside can take it
        // first; this server then fails to bind and exits. Seeing that, start again on another.
        for _ in 0..5 {
            let port = free_port();
            let uniq = UNIQ.fetch_add(1, Ordering::SeqCst);
            let data_dir =
                std::env::temp_dir().join(format!("turbo_ait_{}_{}", std::process::id(), uniq));
            std::fs::create_dir_all(&data_dir).unwrap();
            let child = Command::new(bin)
                .args([
                    "--listen",
                    &format!("127.0.0.1:{port}"),
                    "--data-dir",
                    data_dir.to_str().unwrap(),
                ])
                .args(extra_args)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("spawn nusadb-server");
            let mut server = Self {
                child,
                port,
                data_dir,
            };
            if server.wait_ready() {
                return server;
            }
        }
        panic!("nusadb-server did not start");
    }

    /// Wait until the port answers and this server, not another, is the one listening on it.
    fn wait_ready(&mut self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if self.child.try_wait().unwrap().is_some() {
                return false;
            }
            if TcpStream::connect(("127.0.0.1", self.port)).is_ok() {
                // Give the listener a beat to finish binding before the first real frame.
                std::thread::sleep(Duration::from_millis(150));
                return self.child.try_wait().unwrap().is_none();
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("server on port {} did not become ready", self.port);
    }

    fn config(&self) -> Config {
        Config {
            host: "127.0.0.1".to_owned(),
            port: self.port,
            user: "turbo".to_owned(),
            password: None,
            database: "nusadb".to_owned(),
            connect_timeout: Some(Duration::from_secs(5)),
            tls: None,
            ..Config::default()
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.data_dir);
    }
}

#[tokio::test]
async fn async_end_to_end() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .expect("connect");

    conn.execute("CREATE TABLE t (id INT NOT NULL, name TEXT, PRIMARY KEY (id))")
        .await
        .unwrap();

    let n = conn
        .query_params("INSERT INTO t VALUES ($1, $2)", &[&1_i64, &"alice"])
        .await
        .unwrap()
        .affected();
    assert_eq!(n, 1);

    let result = conn
        .query("SELECT id, name FROM t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].get::<i64>(0).unwrap(), 1);
    assert_eq!(result.rows[0].get::<String>(1).unwrap(), "alice");

    // prepared, reused
    let stmt = conn
        .prepare("SELECT name FROM t WHERE id = $1")
        .await
        .unwrap();
    let r = conn.query_prepared(&stmt, &[&1_i64]).await.unwrap();
    assert_eq!(r.rows[0].get::<String>(0).unwrap(), "alice");

    // transaction: commit then rollback
    conn.begin().await.unwrap();
    conn.query_params("INSERT INTO t VALUES ($1, $2)", &[&2_i64, &"bob"])
        .await
        .unwrap();
    conn.commit().await.unwrap();
    assert_eq!(
        conn.query("SELECT id FROM t WHERE id = 2")
            .await
            .unwrap()
            .rows
            .len(),
        1
    );

    conn.begin().await.unwrap();
    conn.query_params("INSERT INTO t VALUES ($1, $2)", &[&3_i64, &"ghost"])
        .await
        .unwrap();
    conn.rollback().await.unwrap();
    assert_eq!(
        conn.query("SELECT id FROM t WHERE id = 3")
            .await
            .unwrap()
            .rows
            .len(),
        0
    );

    // savepoints: partial rollback inside a transaction
    conn.execute("CREATE TABLE asp (id INT NOT NULL)")
        .await
        .unwrap();
    conn.begin().await.unwrap();
    conn.execute("INSERT INTO asp VALUES (1)").await.unwrap();
    conn.savepoint("sp1").await.unwrap();
    conn.execute("INSERT INTO asp VALUES (2)").await.unwrap();
    conn.rollback_to_savepoint("sp1").await.unwrap(); // undoes (2), keeps (1)
    conn.execute("INSERT INTO asp VALUES (3)").await.unwrap();
    conn.savepoint("sp2").await.unwrap();
    conn.execute("INSERT INTO asp VALUES (4)").await.unwrap();
    conn.release_savepoint("sp2").await.unwrap(); // keeps (4)
    conn.commit().await.unwrap();
    assert_eq!(
        conn.query("SELECT id FROM asp ORDER BY id")
            .await
            .unwrap()
            .rows
            .len(),
        3
    );

    // LISTEN/NOTIFY: self-delivery of an async notification
    conn.listen("aturbo_chan").await.unwrap();
    conn.notify("aturbo_chan", Some("hi")).await.unwrap();
    let note = conn
        .poll_notification(Some(Duration::from_secs(5)))
        .await
        .unwrap()
        .expect("expected a self-delivered notification");
    assert_eq!(note.channel, "aturbo_chan");
    assert_eq!(note.payload, "hi");

    // server error surfaces, connection survives
    assert!(conn.query("SELECT * FROM nope").await.is_err());
    assert_eq!(conn.query("SELECT 1").await.unwrap().rows.len(), 1);

    // advanced shapes transport fine
    conn.query("WITH x AS (SELECT id FROM t) SELECT count(*) FROM x")
        .await
        .unwrap();

    conn.close().await;

    // pool
    let pool = AsyncPool::new(server.config(), 4).unwrap();
    let mut c = pool.get().await.unwrap();
    assert_eq!(c.execute("SELECT 1").await.unwrap(), 1);
    drop(c);
    let mut c2 = pool.get().await.unwrap();
    assert_eq!(
        c2.query("SELECT count(*) FROM t").await.unwrap().rows.len(),
        1
    );
}

/// Async counterpart of the SCRAM auth regression (R&I user-QA D2): the async auth loop must also
/// `break` once the SASL exchange completes instead of reading the post-auth `BackendKeyData` ('K').
#[tokio::test]
async fn async_scram_auth() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start_with(&bin, &["--auth-user", "turbo:s3cret"]);

    let mut good = server.config();
    good.password = Some("s3cret".to_owned());
    let mut conn = AsyncConnection::connect_config(&good)
        .await
        .expect("SCRAM auth should succeed");
    assert_eq!(conn.query("SELECT 1").await.unwrap().rows.len(), 1);
    conn.close().await;

    let mut bad = server.config();
    bad.password = Some("wrong".to_owned());
    assert!(
        AsyncConnection::connect_config(&bad).await.is_err(),
        "wrong password must not authenticate"
    );
}

#[tokio::test]
async fn async_copy_in_and_out() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .expect("connect");

    conn.execute("CREATE TABLE copy_t (id INT NOT NULL, name TEXT, PRIMARY KEY (id))")
        .await
        .unwrap();

    // COPY FROM STDIN: tab-delimited rows, `\N` for NULL.
    let mut src: &[u8] = b"1\talice\n2\t\\N\n3\tcarol\n";
    let loaded = conn
        .copy_in("COPY copy_t FROM STDIN", &mut src)
        .await
        .expect("copy in");
    assert_eq!(loaded, 3, "COPY FROM loaded three rows");

    let rows = conn
        .query("SELECT id, name FROM copy_t ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows.rows.len(), 3);
    assert_eq!(
        rows.rows[1].get::<Option<String>>(1).unwrap(),
        None,
        "row 2's name is NULL"
    );

    // COPY TO STDOUT: bytes come back in the same text format.
    let mut out: Vec<u8> = Vec::new();
    let exported = conn
        .copy_out("COPY copy_t TO STDOUT", &mut out)
        .await
        .expect("copy out");
    assert_eq!(exported, 3, "COPY TO exported three rows");
    let text = String::from_utf8(out).unwrap();
    assert_eq!(
        text.lines().collect::<Vec<_>>(),
        vec!["1\talice", "2\t\\N", "3\tcarol"]
    );

    // A refused COPY errors and the connection stays usable.
    let mut empty: &[u8] = b"";
    assert!(
        conn.copy_in("COPY no_such_table FROM STDIN", &mut empty)
            .await
            .is_err(),
        "COPY into a missing table errors"
    );
    assert_eq!(
        conn.query("SELECT count(*) FROM copy_t")
            .await
            .unwrap()
            .rows
            .len(),
        1
    );

    conn.close().await;
}

async fn first_text(conn: &mut AsyncConnection, sql: &str) -> String {
    conn.query(sql).await.unwrap().rows[0].get(0).unwrap()
}

async fn first_int(conn: &mut AsyncConnection, sql: &str) -> i64 {
    conn.query(sql).await.unwrap().rows[0].get(0).unwrap()
}

#[tokio::test]
async fn async_status_commit_and_statement_cache() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    conn.execute("CREATE TABLE t (id INT NOT NULL, PRIMARY KEY (id))")
        .await
        .unwrap();
    conn.begin().await.unwrap();
    assert_eq!(conn.transaction_status(), TransactionStatus::InTransaction);
    conn.execute("INSERT INTO t VALUES (1)").await.unwrap();
    assert!(conn.execute("INSERT INTO t VALUES (1)").await.is_err());
    assert_eq!(conn.transaction_status(), TransactionStatus::Failed);
    let err = conn.commit().await.unwrap_err();
    assert!(matches!(err, Error::TransactionRolledBack(_)), "{err:?}");
    assert_eq!(conn.transaction_status(), TransactionStatus::Idle);
    assert_eq!(first_int(&mut conn, "SELECT count(*) FROM t").await, 0);

    let a = conn.prepare_cached("SELECT $1 + 1").await.unwrap();
    let b = conn.prepare_cached("SELECT $1 + 1").await.unwrap();
    assert_eq!(format!("{a:?}"), format!("{b:?}"));
    conn.close_prepared(&a).await.unwrap();
    let row = &conn.query_prepared(&a, &[&1_i64]).await.unwrap().rows[0];
    assert_eq!(row.get::<i64>(0).unwrap(), 2);
    let first = conn.prepare_cached("SELECT 0").await.unwrap();
    for i in 1..=nusadb::STATEMENT_CACHE_SIZE {
        conn.prepare_cached(&format!("SELECT {i}")).await.unwrap();
    }
    let again = conn.prepare_cached("SELECT 0").await.unwrap();
    assert_ne!(format!("{first:?}"), format!("{again:?}"), "evicted");
    let row = &conn.query_prepared(&first, &[]).await.unwrap().rows[0];
    assert_eq!(row.get::<i64>(0).unwrap(), 0);
}

#[tokio::test]
async fn async_row_stream() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    let sql = "SELECT i FROM generate_series(1, $1) AS g(i)";
    let mut stream = conn
        .query_stream_with(sql, &[&5000_i64], 100)
        .await
        .unwrap();
    assert_eq!(stream.columns(), ["i"]);
    let mut expected = 1_i64;
    while let Some(row) = stream.next().await {
        assert_eq!(row.unwrap().get::<i64>(0).unwrap(), expected);
        expected += 1;
    }
    assert_eq!((expected, stream.tag()), (5001, Some("SELECT 5000")));
    drop(stream);

    // Dropped part way: the connection finishes the exchange before its next statement.
    let mut stream = conn
        .query_stream_with(sql, &[&5000_i64], 100)
        .await
        .unwrap();
    stream.next().await.unwrap().unwrap();
    drop(stream);
    assert_eq!(first_int(&mut conn, "SELECT 7").await, 7);
    assert_eq!(conn.transaction_status(), TransactionStatus::Idle);

    let err = conn
        .query_stream("SELECT * FROM nosuch", &[])
        .await
        .err()
        .unwrap();
    assert_eq!(err.code(), Some(nusadb::sqlstate::UNDEFINED_TABLE));
    assert_eq!(first_int(&mut conn, "SELECT 8").await, 8);
}

#[tokio::test]
async fn async_pool_options_and_return_cleanup() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let pool = AsyncPool::with_options(
        server.config(),
        PoolOptions::new(1).acquire_timeout(Some(Duration::from_millis(300))),
    );
    {
        let mut conn = pool.get().await.unwrap();
        conn.execute("CREATE TABLE t (id INT NOT NULL, PRIMARY KEY (id))")
            .await
            .unwrap();
        let started = Instant::now();
        let err = pool.get().await.err().unwrap();
        assert!(matches!(err, Error::Pool(_)), "{err:?}");
        assert!(started.elapsed() >= Duration::from_millis(300));
        conn.execute("SET search_path TO app").await.unwrap();
        conn.begin().await.unwrap();
        conn.execute("INSERT INTO public.t VALUES (1)")
            .await
            .unwrap();
    }
    {
        let mut conn = pool.get().await.unwrap();
        assert!(!conn.in_transaction());
        assert_eq!(
            first_int(&mut conn, "SELECT count(*) FROM public.t").await,
            0
        );
        assert_eq!(
            first_text(&mut conn, "SHOW search_path").await,
            "\"$user\", public"
        );
        // Returned with a row stream dropped part way.
        let mut stream = conn
            .query_stream_with("SELECT i FROM generate_series(1, 1000) AS g(i)", &[], 10)
            .await
            .unwrap();
        stream.next().await.unwrap().unwrap();
    }
    {
        let mut conn = pool.get().await.unwrap();
        assert_eq!(first_int(&mut conn, "SELECT 9").await, 9);
        conn.discard();
    }
    assert_eq!(pool.idle(), 0);
    let mut conn = pool.get().await.unwrap();
    assert_eq!(first_int(&mut conn, "SELECT 10").await, 10);
}

#[tokio::test]
async fn async_cancelled_call_breaks_the_connection_and_the_pool_drops_it() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let slow = "SELECT count(*) FROM generate_series(1, 3000000) AS g(i)";
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    let cancelled = tokio::time::timeout(Duration::from_micros(50), conn.query(slow)).await;
    assert!(cancelled.is_err(), "the query must still be running");
    assert!(conn.is_broken());
    assert!(conn
        .query("SELECT 1")
        .await
        .unwrap_err()
        .is_connection_error());

    let pool = AsyncPool::with_options(server.config(), PoolOptions::new(1));
    {
        let mut conn = pool.get().await.unwrap();
        let cancelled = tokio::time::timeout(Duration::from_micros(50), conn.query(slow)).await;
        assert!(cancelled.is_err());
    }
    assert_eq!(pool.idle(), 0, "a broken connection is not pooled");
    let mut conn = pool.get().await.unwrap();
    assert_eq!(first_int(&mut conn, "SELECT 777").await, 777);
    assert_eq!(first_int(&mut conn, "SELECT 888").await, 888);
}

#[tokio::test]
async fn async_notification_poll_timeout_keeps_the_connection() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    conn.listen("ch").await.unwrap();
    let none = conn
        .poll_notification(Some(Duration::from_millis(50)))
        .await
        .unwrap();
    assert!(none.is_none());
    assert!(!conn.is_broken());
    assert_eq!(first_int(&mut conn, "SELECT 5").await, 5);
    let mut other = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    other.notify("ch", Some("hi")).await.unwrap();
    let note = conn
        .poll_notification(Some(Duration::from_secs(5)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(note.payload, "hi");
}

#[tokio::test]
async fn async_idle_timeout_closes_every_expired_connection() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let pool = AsyncPool::with_options(
        server.config(),
        PoolOptions::new(2).idle_timeout(Some(Duration::from_millis(150))),
    );
    let old = pool.get().await.unwrap();
    let fresh = pool.get().await.unwrap();
    drop(old);
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(fresh);
    assert_eq!(pool.idle(), 2);
    let _conn = pool.get().await.unwrap();
    assert_eq!(
        pool.idle(),
        0,
        "the expired connection under the fresh one is closed"
    );
}

/// An async source that never produces a byte.
struct Pending;

impl tokio::io::AsyncRead for Pending {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Pending
    }
}

#[tokio::test]
async fn async_copy_cancelled_part_way_breaks_the_connection() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let pool = AsyncPool::with_options(server.config(), PoolOptions::new(1));
    {
        let mut conn = pool.get().await.unwrap();
        conn.execute("CREATE TABLE c (id INT NOT NULL, PRIMARY KEY (id))")
            .await
            .unwrap();
        let mut source = Pending;
        let load = conn.copy_in("COPY c FROM STDIN", &mut source);
        assert!(tokio::time::timeout(Duration::from_millis(200), load)
            .await
            .is_err());
        assert!(conn.is_broken());
        assert!(conn
            .query("SELECT 1")
            .await
            .unwrap_err()
            .is_connection_error());
    }
    assert_eq!(pool.idle(), 0);
    let mut conn = pool.get().await.unwrap();
    assert_eq!(first_int(&mut conn, "SELECT count(*) FROM c").await, 0);
}

#[tokio::test]
async fn async_orm() {
    use nusadb::orm::{Delete, Insert, Select, Update};
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    conn.execute("CREATE TABLE t (id INT NOT NULL, v INT, PRIMARY KEY (id))")
        .await
        .unwrap();
    for id in 1..=4_i64 {
        Insert::into("t")
            .set("id", id)
            .set("v", id * 10)
            .run_async(&mut conn)
            .await
            .unwrap();
    }
    Update::table("t")
        .set("v", 0_i64)
        .filter("id", 4_i64)
        .run_async(&mut conn)
        .await
        .unwrap();
    Delete::from("t")
        .filter("id", 3_i64)
        .run_async(&mut conn)
        .await
        .unwrap();
    let q = Select::from("t").gt("v", 0_i64);
    assert_eq!(q.count_async(&mut conn).await.unwrap(), 2);
    assert_eq!(
        q.sum_async("v", &mut conn).await.unwrap(),
        Some(nusadb::Value::Int(30))
    );
    assert_eq!(q.avg_async("v", &mut conn).await.unwrap(), Some(15.0));
    let rows = q.order_by("id", true).fetch_async(&mut conn).await.unwrap();
    assert_eq!(rows.rows[0].get::<i64>(0).unwrap(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_client_shared_by_many_tasks() {
    use nusadb::AsyncClient;
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let mut server = Server::start(&bin);
    let client = AsyncClient::connect_config(&server.config()).await.unwrap();

    // Every task gets its own answer.
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..64_i64 {
        let client = client.clone();
        tasks.spawn(async move {
            let rows = client.query_params("SELECT $1 * 2", &[&i]).await.unwrap();
            (i, rows.rows[0].get::<i64>(0).unwrap())
        });
    }
    while let Some(done) = tasks.join_next().await {
        let (i, doubled) = done.unwrap();
        assert_eq!(doubled, i * 2);
    }

    // A failing statement fails only its own call.
    let (a, b, c) = tokio::join!(
        client.query("SELECT 1"),
        client.query("SELECT * FROM nosuch"),
        client.query("SELECT 3")
    );
    assert_eq!(a.unwrap().rows[0].get::<i64>(0).unwrap(), 1);
    assert_eq!(
        b.unwrap_err().code(),
        Some(nusadb::sqlstate::UNDEFINED_TABLE)
    );
    assert_eq!(c.unwrap().rows[0].get::<i64>(0).unwrap(), 3);

    // A caller that stops waiting leaves the connection in step for everyone else.
    let slow = client.query("SELECT count(*) FROM generate_series(1, 3000000) AS g(i)");
    assert!(tokio::time::timeout(Duration::from_millis(5), slow)
        .await
        .is_err());
    let rows = client.query("SELECT 5").await.unwrap();
    assert_eq!(rows.rows[0].get::<i64>(0).unwrap(), 5);
    assert!(!client.is_broken());

    // Notifications are collected as replies are read.
    client.execute("LISTEN ch").await.unwrap();
    let mut other = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    other.notify("ch", Some("hello")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    client.query("SELECT 1").await.unwrap();
    let notes = client.notifications();
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert_eq!(notes[0].payload, "hello");

    // The server goes away: calls fail, and the client says it is broken.
    let _ = server.child.kill();
    let _ = server.child.wait();
    assert!(client.query("SELECT 1").await.is_err());
    assert!(client.is_broken());
    assert!(client
        .query("SELECT 1")
        .await
        .unwrap_err()
        .is_connection_error());
}

/// The async calls can run inside `tokio::spawn`: their futures are `Send`.
#[allow(dead_code, reason = "compile-time check only")]
fn async_futures_are_send(conn: &mut AsyncConnection, client: &nusadb::AsyncClient) {
    fn send<T: Send>(_: T) {}
    let n = 1_i64;
    send(conn.query_params("SELECT $1", &[&n]));
    send(client.query_params("SELECT $1", &[&n]));
    send(client.query("SELECT 1"));
}

#[tokio::test]
async fn async_statement_timeout_survives_a_pool_reset() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let config = Config {
        statement_timeout: Some(Duration::from_millis(150)),
        ..server.config()
    };
    let pool = AsyncPool::with_options(config, PoolOptions::new(1));
    {
        let mut conn = pool.get().await.unwrap();
        assert_eq!(
            first_text(&mut conn, "SHOW statement_timeout").await,
            "150ms"
        );
        conn.execute("SET statement_timeout = '5s'").await.unwrap();
    }
    let mut conn = pool.get().await.unwrap();
    assert_eq!(
        first_text(&mut conn, "SHOW statement_timeout").await,
        "150ms"
    );
}

#[tokio::test]
async fn async_client_takes_only_a_connection_in_step() {
    use nusadb::AsyncClient;
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let slow = "SELECT count(*) FROM generate_series(1, 3000000) AS g(i)";

    // A connection with a reply still in flight is broken, and the client refuses it.
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(5), conn.query(slow))
            .await
            .is_err()
    );
    assert!(AsyncClient::from_connection(conn).await.is_err());

    // One inside a transaction would share it with every task: refused.
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    conn.begin().await.unwrap();
    assert!(AsyncClient::from_connection(conn).await.is_err());

    // A row stream dropped part way is finished first; the first caller gets its own reply.
    let mut conn = AsyncConnection::connect_config(&server.config())
        .await
        .unwrap();
    let mut stream = conn
        .query_stream_with("SELECT i FROM generate_series(1, 100) AS g(i)", &[], 10)
        .await
        .unwrap();
    stream.next().await.unwrap().unwrap();
    drop(stream);
    let client = AsyncClient::from_connection(conn).await.unwrap();
    let rows = client.query("SELECT 42").await.unwrap();
    assert_eq!(rows.rows[0].get::<i64>(0).unwrap(), 42);
}
