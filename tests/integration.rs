//! Integration tests for the `nusadb` driver against a real `nusadb-server`.
//!
//! Boots the compiled `nusadb-server` binary (run `cargo build -p nusadb-server` first) on an
//! ephemeral port with a temporary data dir, then exercises the driver end-to-end. If the binary is
//! not found the test is skipped (prints a notice and returns) rather than failing.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use nusadb::orm::{Delete, Insert, Select, Update};
use nusadb::{
    sqlstate, Config, Connection, Error, IsolationLevel, Pool, PoolOptions, TransactionStatus,
    TypeTag, Value,
};

static UNIQ: AtomicU32 = AtomicU32::new(0);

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
    // The engine workspace's target/, then this crate's own parent's.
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
                std::env::temp_dir().join(format!("turbo_it_{}_{}", std::process::id(), uniq));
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

#[test]
fn end_to_end() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).expect("connect");

    // --- DDL + simple query ---
    conn.execute("CREATE TABLE t (id INT NOT NULL, name TEXT, active BOOL, PRIMARY KEY (id))")
        .expect("create table");

    // --- parameterised insert (extended query) ---
    let n = conn
        .query_params(
            "INSERT INTO t VALUES ($1, $2, $3)",
            &[&1_i64, &"alice", &true],
        )
        .expect("insert 1")
        .affected();
    assert_eq!(n, 1, "one row inserted");
    conn.query_params(
        "INSERT INTO t VALUES ($1, $2, $3)",
        &[&2_i64, &"bob", &false],
    )
    .expect("insert 2");

    // --- typed metadata + native decoding (protocol 1.1) ---
    let result = conn
        .query("SELECT id, name, active FROM t ORDER BY id")
        .unwrap();
    assert_eq!(result.columns, ["id", "name", "active"]);
    assert_eq!(
        result.column_types,
        [TypeTag::Int, TypeTag::Text, TypeTag::Bool]
    );
    assert_eq!(result.rows.len(), 2);
    let id: i64 = result.rows[0].get(0).unwrap();
    let name: String = result.rows[0].get(1).unwrap();
    let active: bool = result.rows[0].get(2).unwrap();
    assert_eq!((id, name.as_str(), active), (1, "alice", true));

    // --- NULL round-trips as Option ---
    conn.query_params(
        "INSERT INTO t VALUES ($1, $2, $3)",
        &[&3_i64, &Option::<&str>::None, &true],
    )
    .expect("insert null");
    let r = conn.query("SELECT name FROM t WHERE id = 3").unwrap();
    let name: Option<String> = r.rows[0].get(0).unwrap();
    assert_eq!(name, None);

    // --- prepared statement, reused ---
    let stmt = conn.prepare("SELECT name FROM t WHERE id = $1").unwrap();
    let a = conn.query_prepared(&stmt, &[&1_i64]).unwrap();
    let b = conn.query_prepared(&stmt, &[&2_i64]).unwrap();
    assert_eq!(a.rows[0].get::<String>(0).unwrap(), "alice");
    assert_eq!(b.rows[0].get::<String>(0).unwrap(), "bob");

    // --- transaction: commit then rollback ---
    conn.transaction(|tx| {
        tx.query_params(
            "INSERT INTO t VALUES ($1, $2, $3)",
            &[&10_i64, &"dave", &true],
        )?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        conn.query("SELECT id FROM t WHERE id = 10")
            .unwrap()
            .rows
            .len(),
        1
    );

    let rolled: nusadb::Result<()> = conn.transaction(|tx| {
        tx.query_params(
            "INSERT INTO t VALUES ($1, $2, $3)",
            &[&11_i64, &"ghost", &false],
        )?;
        // A failing statement propagates its error, which makes `transaction` roll back.
        tx.query("SELECT * FROM definitely_not_a_table")?;
        Ok(())
    });
    assert!(rolled.is_err());
    assert_eq!(
        conn.query("SELECT id FROM t WHERE id = 11")
            .unwrap()
            .rows
            .len(),
        0
    );

    // --- savepoints: partial rollback inside a transaction ---
    conn.execute("CREATE TABLE sp (id INT NOT NULL)").unwrap();
    conn.begin().unwrap();
    conn.execute("INSERT INTO sp VALUES (1)").unwrap();
    conn.savepoint("sp1").unwrap();
    conn.execute("INSERT INTO sp VALUES (2)").unwrap();
    conn.rollback_to_savepoint("sp1").unwrap(); // undoes (2), keeps (1)
    conn.execute("INSERT INTO sp VALUES (3)").unwrap();
    conn.savepoint("sp2").unwrap();
    conn.execute("INSERT INTO sp VALUES (4)").unwrap();
    conn.release_savepoint("sp2").unwrap(); // keeps (4)
    conn.commit().unwrap();
    assert_eq!(
        conn.query("SELECT id FROM sp ORDER BY id")
            .unwrap()
            .rows
            .len(),
        3
    );

    // --- LISTEN/NOTIFY: self-delivery of an async notification ---
    conn.listen("turbo_chan").unwrap();
    conn.notify("turbo_chan", Some("hello")).unwrap();
    let note = conn
        .poll_notification(Some(Duration::from_secs(5)))
        .unwrap()
        .expect("expected a self-delivered notification");
    assert_eq!(note.channel, "turbo_chan");
    assert_eq!(note.payload, "hello");
    // After UNLISTEN, a further NOTIFY is not delivered (poll times out cleanly).
    conn.unlisten("turbo_chan").unwrap();
    conn.notify("turbo_chan", None).unwrap();
    assert!(conn
        .poll_notification(Some(Duration::from_millis(300)))
        .unwrap()
        .is_none());

    // --- server error surfaces and the connection survives ---
    let err = conn.query("SELECT * FROM no_such_table");
    assert!(matches!(err, Err(nusadb::Error::Server { .. })));
    assert_eq!(conn.query("SELECT 1").unwrap().rows.len(), 1);

    // --- advanced query shapes all transport + decode (driver is SQL-text) ---
    for sql in [
        "SELECT id, name FROM t t1 WHERE id IN (SELECT id FROM t WHERE active = true)",
        "WITH ids AS (SELECT id FROM t) SELECT count(*) FROM ids",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM t",
        "SELECT id FROM t WHERE id = 1 UNION SELECT id FROM t WHERE id = 2",
    ] {
        conn.query(sql)
            .unwrap_or_else(|e| panic!("advanced query failed: {sql}: {e}"));
    }

    // --- ORM builders ---
    Insert::into("t")
        .set("id", 20_i64)
        .set("name", "orm")
        .set("active", true)
        .run(&mut conn)
        .unwrap();
    let rows = Select::from("t")
        .columns(&["id", "name"])
        .filter("id", 20_i64)
        .limit(1)
        .fetch(&mut conn)
        .unwrap();
    assert_eq!(rows.rows[0].get::<String>(1).unwrap(), "orm");

    Update::table("t")
        .set("name", "orm2")
        .filter("id", 20_i64)
        .run(&mut conn)
        .unwrap();
    let v = Select::from("t")
        .filter("id", 20_i64)
        .fetch(&mut conn)
        .unwrap();
    assert_eq!(v.rows[0].get_by_name::<String>("name").unwrap(), "orm2");

    let deleted = Delete::from("t")
        .filter("id", 20_i64)
        .run(&mut conn)
        .unwrap();
    assert_eq!(deleted.tag, "DELETE 1");

    // --- ORM pagination, distinct, and aggregate terminals (t now holds ids 1, 2, 3, 10) ---
    let page = Select::from("t")
        .columns(&["id"])
        .order_by("id", false)
        .limit(2)
        .offset(1)
        .fetch(&mut conn)
        .unwrap();
    let page_ids: Vec<i64> = page.rows.iter().map(|r| r.get(0).unwrap()).collect();
    assert_eq!(page_ids, vec![2, 3], "LIMIT 2 OFFSET 1 over ordered ids");

    let actives = Select::from("t")
        .distinct()
        .columns(&["active"])
        .order_by("active", false)
        .fetch(&mut conn)
        .unwrap();
    let active_flags: Vec<bool> = actives.rows.iter().map(|r| r.get(0).unwrap()).collect();
    assert_eq!(active_flags, vec![false, true], "DISTINCT active");

    assert_eq!(Select::from("t").count(&mut conn).unwrap(), 4);
    assert_eq!(
        Select::from("t")
            .where_raw("active = true", &[])
            .count(&mut conn)
            .unwrap(),
        3,
        "count honours WHERE"
    );
    assert_eq!(
        Select::from("t")
            .min("id", &mut conn)
            .unwrap()
            .and_then(|v| v.as_i64()),
        Some(1)
    );
    assert_eq!(
        Select::from("t")
            .max("id", &mut conn)
            .unwrap()
            .and_then(|v| v.as_i64()),
        Some(10)
    );
    assert_eq!(
        Select::from("t")
            .sum("id", &mut conn)
            .unwrap()
            .and_then(|v| v.as_i64()),
        Some(16)
    );
    assert_eq!(Select::from("t").avg("id", &mut conn).unwrap(), Some(4.0));

    // --- ORM WHERE operators (t = {1:alice/true, 2:bob/false, 3:NULL/true, 10:dave/true}) ---
    let rows = |s: nusadb::orm::Select, c: &mut Connection| s.fetch(c).unwrap().rows.len();
    assert_eq!(
        rows(Select::from("t").gt("id", 2_i64), &mut conn),
        2,
        "id > 2 -> {{3,10}}"
    );
    assert_eq!(
        rows(Select::from("t").where_in("id", &[1_i64, 10]), &mut conn),
        2
    );
    assert_eq!(
        rows(
            Select::from("t").where_not_in("id", &[1_i64, 2, 3]),
            &mut conn
        ),
        1
    );
    assert_eq!(
        rows(Select::from("t").between("id", 2_i64, 3), &mut conn),
        2
    );
    assert_eq!(
        rows(Select::from("t").is_null("name"), &mut conn),
        1,
        "only id 3 has NULL name"
    );
    assert_eq!(rows(Select::from("t").is_not_null("name"), &mut conn), 3);
    assert_eq!(
        rows(Select::from("t").like("name", "a%"), &mut conn),
        1,
        "alice"
    );

    // --- GROUP BY + HAVING with a raw aggregate projection ---
    let grouped = Select::from("t")
        .select_raw(&["active", "count(*) AS n"])
        .group_by(&["active"])
        .having("count(*) >= $1", &[Value::Int(2)])
        .fetch(&mut conn)
        .unwrap();
    assert_eq!(
        grouped.rows.len(),
        1,
        "only the active=true group (3 rows) clears HAVING >= 2"
    );
    assert!(grouped.rows[0].get::<bool>(0).unwrap());
    assert_eq!(grouped.rows[0].get::<i64>(1).unwrap(), 3);

    // --- UNION combines two queries, renumbering the right operand's params ---
    let union = Select::from("t")
        .columns(&["id"])
        .filter("id", 1_i64)
        .union(Select::from("t").columns(&["id"]).filter("id", 2_i64))
        .order_by("id", false)
        .fetch(&mut conn)
        .unwrap();
    let union_ids: Vec<i64> = union.rows.iter().map(|r| r.get(0).unwrap()).collect();
    assert_eq!(union_ids, vec![1, 2]);

    // --- a sampling of value types decode to the right native form ---
    let typed = conn
        .query("SELECT true, 42, 1.5::float8, 'hi', DATE '2020-01-02', ARRAY[1,2,3]")
        .unwrap();
    let row = &typed.rows[0];
    assert!(row.get::<bool>(0).unwrap());
    assert_eq!(row.get::<i64>(1).unwrap(), 42);
    assert_eq!(row.get::<f64>(2).unwrap(), 1.5);
    assert_eq!(row.get::<String>(3).unwrap(), "hi");
    assert!(matches!(
        row.value(4),
        Some(Value::Typed {
            tag: TypeTag::Date,
            ..
        })
    ));
    // Protocol 1.2 reports the element type with the array.
    assert!(matches!(
        row.value(5),
        Some(Value::Typed {
            tag: TypeTag::ArrayOf(0x02),
            ..
        })
    ));
    assert_eq!(typed.column_types[5].element(), Some(TypeTag::Int));
    assert!(typed.column_types[5].is_array());

    conn.close();

    // --- connection pool ---
    let pool = Pool::new(server.config(), 4).unwrap();
    let mut c1 = pool.get().unwrap();
    assert_eq!(c1.query("SELECT count(*) FROM t").unwrap().rows.len(), 1);
    let mut c2 = pool.get().unwrap();
    assert_eq!(c2.execute("SELECT 1").unwrap(), 1);
    drop(c1);
    drop(c2);
}

/// Proves the driver transports the full SELECT surface (ORDER BY / DISTINCT / LIMIT / windows /
/// CTE / subquery / set ops / every JOIN flavour / LATERAL) to a real server via the raw text query
/// API. The driver is a SQL-text transport, so any query the server accepts decodes back as typed
/// rows; this guards that none of those shapes regress at the wire/decode boundary.
#[test]
fn query_surface() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).expect("connect");

    // --- fixture ---
    conn.execute("CREATE TABLE surf_a (id INT NOT NULL, grp TEXT, v INT)")
        .expect("create surf_a");
    for (id, grp, v) in [
        (1, "a", 10),
        (2, "a", 30),
        (3, "b", 20),
        (4, "b", 20),
        (5, "a", 10),
    ] {
        conn.query_params(
            "INSERT INTO surf_a VALUES ($1, $2, $3)",
            &[&(id as i64), &grp, &(v as i64)],
        )
        .unwrap_or_else(|e| panic!("seed surf_a ({id}): {e}"));
    }
    conn.execute("CREATE TABLE surf_b (id INT NOT NULL, a_id INT, tag TEXT)")
        .expect("create surf_b");
    for (id, a_id, tag) in [(10, 1, "p"), (11, 1, "q"), (12, 2, "r")] {
        conn.query_params(
            "INSERT INTO surf_b VALUES ($1, $2, $3)",
            &[&(id as i64), &(a_id as i64), &tag],
        )
        .unwrap_or_else(|e| panic!("seed surf_b ({id}): {e}"));
    }

    // Each entry: (label, sql, expected row count). Run via the raw text query API.
    let cases: &[(&str, &str, usize)] = &[
        ("A ORDER BY", "SELECT id FROM surf_a ORDER BY v DESC, id", 5),
        ("B DISTINCT", "SELECT DISTINCT v FROM surf_a ORDER BY v", 3),
        (
            "C DISTINCT ON",
            "SELECT DISTINCT ON (grp) grp, v FROM surf_a ORDER BY grp, v",
            2,
        ),
        ("D LIMIT", "SELECT id FROM surf_a ORDER BY id LIMIT 2", 2),
        (
            "E OFFSET",
            "SELECT id FROM surf_a ORDER BY id LIMIT 2 OFFSET 3",
            2,
        ),
        (
            "F GROUP/HAVING",
            "SELECT grp, count(*) FROM surf_a GROUP BY grp HAVING count(*) > 1 ORDER BY grp",
            2,
        ),
        (
            "G window",
            "SELECT id, row_number() OVER (PARTITION BY grp ORDER BY v) FROM surf_a ORDER BY id",
            5,
        ),
        (
            "H CTE",
            "WITH g AS (SELECT grp, count(*) c FROM surf_a GROUP BY grp) SELECT count(*) FROM g",
            1,
        ),
        (
            "I subquery IN",
            "SELECT id FROM surf_a WHERE v IN (SELECT max(v) FROM surf_a) ORDER BY id",
            1,
        ),
        (
            "J UNION",
            "SELECT id FROM surf_a WHERE id = 1 UNION SELECT id FROM surf_a WHERE id = 2",
            2,
        ),
        (
            "K INNER JOIN",
            "SELECT surf_a.grp, surf_b.tag FROM surf_a JOIN surf_b ON surf_a.id = surf_b.a_id \
             ORDER BY surf_b.id",
            3,
        ),
        (
            "L LEFT JOIN",
            "SELECT surf_a.grp, surf_b.tag FROM surf_a LEFT JOIN surf_b ON surf_a.id = surf_b.a_id \
             ORDER BY surf_a.id, surf_b.id",
            6,
        ),
        (
            "M RIGHT JOIN",
            "SELECT surf_a.grp, surf_b.tag FROM surf_a RIGHT JOIN surf_b \
             ON surf_a.id = surf_b.a_id ORDER BY surf_b.id",
            3,
        ),
        (
            "N FULL JOIN",
            "SELECT surf_a.grp, surf_b.tag FROM surf_a FULL JOIN surf_b ON surf_a.id = surf_b.a_id \
             ORDER BY surf_a.id, surf_b.id",
            6,
        ),
        (
            "O CROSS JOIN",
            "SELECT surf_a.id, surf_b.id FROM surf_a CROSS JOIN surf_b",
            15,
        ),
        (
            "P LATERAL",
            "SELECT surf_a.id, l.tag FROM surf_a JOIN LATERAL \
             (SELECT tag FROM surf_b WHERE surf_b.a_id = surf_a.id LIMIT 1) l ON true \
             ORDER BY surf_a.id",
            2,
        ),
    ];

    for (label, sql, want) in cases {
        let r = conn
            .query(sql)
            .unwrap_or_else(|e| panic!("[{label}] query errored: {sql}\n  -> {e}"));
        assert_eq!(
            r.rows.len(),
            *want,
            "[{label}] row count mismatch for: {sql}"
        );
    }

    conn.close();
}

/// Regression for the SCRAM auth loop dropping out one frame early (reported by R&I as user-QA
/// D2): the auth loop must `break` once `scram` completes the SASL exchange, rather than reading
/// the post-auth `BackendKeyData` ('K') as another auth message. The trust-mode tests above never
/// exercise SCRAM, so this boots a server that *requires* it.
#[test]
fn scram_auth() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start_with(&bin, &["--auth-user", "turbo:s3cret"]);

    // Correct password authenticates and the connection is immediately usable; this is the path
    // that failed with "unexpected message 'K' during auth" before the fix.
    let mut good = server.config();
    good.password = Some("s3cret".to_owned());
    let mut conn = Connection::connect_config(&good).expect("SCRAM auth should succeed");
    assert_eq!(conn.query("SELECT 1").unwrap().rows.len(), 1);
    conn.close();

    // Wrong password is rejected.
    let mut bad = server.config();
    bad.password = Some("wrong".to_owned());
    assert!(
        Connection::connect_config(&bad).is_err(),
        "wrong password must not authenticate"
    );

    // A server requiring auth rejects a passwordless connection rather than hanging.
    assert!(
        Connection::connect_config(&server.config()).is_err(),
        "missing password must not authenticate"
    );
}

#[test]
fn config_url_parsing() {
    let cfg = Config::from_url("nusadb://alice:secret@db.example:6000/shop").unwrap();
    assert_eq!(cfg.user, "alice");
    assert_eq!(cfg.password.as_deref(), Some("secret"));
    assert_eq!(cfg.host, "db.example");
    assert_eq!(cfg.port, 6000);
    assert_eq!(cfg.database, "shop");

    let bare = Config::from_url("nusadb://127.0.0.1:5678/nusadb").unwrap();
    assert_eq!(bare.user, "nusadb-root"); // default
    assert_eq!(bare.password.as_deref(), Some("nusadb-root")); // default
    assert_eq!(bare.host, "127.0.0.1");
    assert_eq!(bare.port, 5678);

    assert!(Config::from_url("other://x").is_err());

    // IPv6 in brackets, with and without a port; a bare IPv6 host is refused.
    let v6 = Config::from_url("nusadb://[::1]:7000/db").unwrap();
    assert_eq!((v6.host.as_str(), v6.port), ("::1", 7000));
    let v6 = Config::from_url("nusadb://[fe80::1]/db").unwrap();
    assert_eq!((v6.host.as_str(), v6.port), ("fe80::1", 5678));
    assert!(Config::from_url("nusadb://::1:7000/db").is_err());
    assert!(Config::from_url("nusadb://[::1/db").is_err());

    // Percent-encoding: reserved characters, an `@` in the password, and malformed escapes are
    // errors rather than panics.
    let enc = Config::from_url("nusadb://a%40b:p@ss%2Fw@h/my%20db").unwrap();
    assert_eq!(enc.user, "a@b");
    assert_eq!(enc.password.as_deref(), Some("p@ss/w"));
    assert_eq!(enc.database, "my db");
    assert_eq!(
        Config::from_url("nusadb://u:%E2%9C%93@h/db")
            .unwrap()
            .password
            .as_deref(),
        Some("\u{2713}")
    );
    for bad in [
        "nusadb://u:%é@h/db",
        "nusadb://u:%4@h/db",
        "nusadb://u:%zz@h/db",
        "nusadb://u:%ff@h/db",
    ] {
        assert!(Config::from_url(bad).is_err(), "{bad}");
    }
    assert_eq!(
        Config::from_url("nusadb://u:ab%41@h")
            .unwrap()
            .password
            .as_deref(),
        Some("abA")
    );

    // Query parameters.
    let q =
        Config::from_url("nusadb://h/db?connect_timeout=5&statement_timeout=1500ms&keepalive=2min")
            .unwrap();
    assert_eq!(q.database, "db");
    assert_eq!(q.connect_timeout, Some(Duration::from_secs(5)));
    assert_eq!(q.statement_timeout, Some(Duration::from_millis(1500)));
    assert_eq!(q.keepalive, Some(Duration::from_secs(120)));
    assert!(Config::from_url("nusadb://h/db?statement_timeout=fast").is_err());
    assert!(Config::from_url("nusadb://h/db?nope=1").is_err());
    assert!(Config::from_url("nusadbs://h/db?tls=disable")
        .unwrap()
        .tls
        .is_none());
    assert!(Config::from_url("nusadb://h/db?tls=require")
        .unwrap()
        .tls
        .is_some());
    assert!(
        Config::from_url("nusadb://h/db?tls=insecure")
            .unwrap()
            .tls
            .unwrap()
            .danger_accept_invalid_certs
    );
    let data = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/data");
    let ca = data.join("client-ca.pem");
    let cert = data.join("client-cert.pem");
    let key = data.join("client-key.pem");
    let files = Config::from_url(&format!(
        "nusadb://h/db?tls_ca={}&tls_cert={}&tls_key={}",
        ca.display(),
        cert.display(),
        key.display()
    ))
    .unwrap();
    let tls = files.tls.unwrap();
    assert_eq!(tls.ca_cert_pem.unwrap(), std::fs::read(&ca).unwrap());
    assert_eq!(tls.client_cert_pem.unwrap(), std::fs::read(&cert).unwrap());
    assert_eq!(tls.client_key_pem.unwrap(), std::fs::read(&key).unwrap());
    assert!(Config::from_url(&format!("nusadb://h/db?tls_cert={}", cert.display())).is_err());

    // The TLS keys mean the same in any order, and contradictions are errors.
    let ca_param = format!("tls_ca={}", ca.display());
    for query in [
        format!("tls=disable&{ca_param}"),
        format!("{ca_param}&tls=disable"),
        format!("{ca_param}&tls=insecure"),
        format!("tls=insecure&{ca_param}"),
    ] {
        assert!(
            Config::from_url(&format!("nusadb://h/db?{query}")).is_err(),
            "{query}"
        );
    }
    for query in [
        format!("tls=require&{ca_param}"),
        format!("{ca_param}&tls=require"),
    ] {
        let tls = Config::from_url(&format!("nusadb://h/db?{query}"))
            .unwrap()
            .tls
            .unwrap();
        assert!(
            tls.ca_cert_pem.is_some() && !tls.danger_accept_invalid_certs,
            "{query}"
        );
    }
    assert!(Config::from_url("nusadb://h/db?connect_timeout=0").is_err());
    assert!(Config::from_url("nusadb://h/db?keepalive=0").is_err());
    assert_eq!(
        Config::from_url("nusadb://h/db?statement_timeout=0")
            .unwrap()
            .statement_timeout,
        Some(Duration::ZERO)
    );
    // An error about the URL does not repeat the password.
    let err = Config::from_url("nusadb://u:hunter2%zz@h/db")
        .unwrap_err()
        .to_string();
    assert!(!err.contains("hunter2"), "{err}");
    assert!(Config::from_url("nusadb://h/db?tls_ca=/no/such/file").is_err());
}

#[test]
fn statement_timeout_from_the_config_survives_a_pool_reset() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let config = Config {
        statement_timeout: Some(Duration::from_millis(150)),
        keepalive: Some(Duration::from_secs(30)),
        ..server.config()
    };
    let slow = "SELECT count(*) FROM generate_series(1, 30000000) AS g(i)";
    let mut conn = Connection::connect_config(&config).unwrap();
    assert_eq!(text(&mut conn, "SHOW statement_timeout"), "150ms");
    let err = conn.query(slow).unwrap_err();
    assert!(err.is_cancelled(), "{err:?}");

    let pool = Pool::with_options(config, PoolOptions::new(1));
    drop(pool.get().unwrap());
    let mut conn = pool.get().unwrap();
    assert_eq!(text(&mut conn, "SHOW statement_timeout"), "150ms");
}

#[test]
fn a_connect_timeout_tries_every_address_of_the_host() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    // The server listens on 127.0.0.1 only; `localhost` may resolve to ::1 first.
    let config = Config {
        host: "localhost".to_owned(),
        connect_timeout: Some(Duration::from_secs(2)),
        ..server.config()
    };
    let mut conn = Connection::connect_config(&config).unwrap();
    assert_eq!(count(&mut conn, "SELECT 1"), 1);
}

#[cfg(feature = "tls")]
#[test]
fn a_client_certificate_reaches_a_server_that_requires_one() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let data = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/data");
    let path = |name: &str| data.join(name).to_str().unwrap().to_owned();
    let server = Server::start_with(
        &bin,
        &[
            "--tls-cert",
            &path("localhost-cert.pem"),
            "--tls-key",
            &path("localhost-key.pem"),
            "--tls-client-ca",
            &path("client-ca.pem"),
        ],
    );
    let without = Config {
        tls: Some(nusadb::TlsConfig::danger_insecure()),
        ..server.config()
    };
    assert!(
        Connection::connect_config(&without).is_err(),
        "no client certificate"
    );

    let with = Config {
        tls: Some(nusadb::TlsConfig::danger_insecure().with_client_cert(
            std::fs::read(path("client-cert.pem")).unwrap(),
            std::fs::read(path("client-key.pem")).unwrap(),
        )),
        ..server.config()
    };
    let mut conn = Connection::connect_config(&with).unwrap();
    assert_eq!(count(&mut conn, "SELECT 1"), 1);

    let url = format!(
        "nusadb://turbo@127.0.0.1:{}/nusadb?tls=insecure&tls_cert={}&tls_key={}",
        server.port,
        path("client-cert.pem"),
        path("client-key.pem")
    );
    let mut conn = Connection::connect(&url).unwrap();
    assert_eq!(count(&mut conn, "SELECT 2"), 2);
}

#[test]
fn copy_in_and_out() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).expect("connect");

    conn.execute("CREATE TABLE copy_t (id INT NOT NULL, name TEXT, PRIMARY KEY (id))")
        .expect("create table");

    // COPY FROM STDIN: tab-delimited rows, `\N` for NULL (the server's default text format).
    let data = "1\talice\n2\t\\N\n3\tcarol\n";
    let mut src = std::io::Cursor::new(data.as_bytes().to_vec());
    let loaded = conn
        .copy_in("COPY copy_t FROM STDIN", &mut src)
        .expect("copy in");
    assert_eq!(loaded, 3, "COPY FROM loaded three rows");

    // The rows landed and the NULL round-tripped.
    let rows = conn
        .query("SELECT id, name FROM copy_t ORDER BY id")
        .expect("select");
    assert_eq!(rows.rows.len(), 3);
    assert_eq!(rows.rows[0].get::<String>(1).unwrap(), "alice");
    assert_eq!(
        rows.rows[1].get::<Option<String>>(1).unwrap(),
        None,
        "row 2's name is NULL"
    );
    assert_eq!(rows.rows[2].get::<String>(1).unwrap(), "carol");

    // COPY TO STDOUT: bytes come back in the same text format.
    let mut out = Vec::new();
    let exported = conn
        .copy_out("COPY copy_t TO STDOUT", &mut out)
        .expect("copy out");
    assert_eq!(exported, 3, "COPY TO exported three rows");
    let text = String::from_utf8(out).expect("utf8");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines, vec!["1\talice", "2\t\\N", "3\tcarol"]);

    // A COPY the server refuses surfaces as an error, and the connection stays usable afterwards.
    let mut empty = std::io::Cursor::new(Vec::new());
    assert!(
        conn.copy_in("COPY no_such_table FROM STDIN", &mut empty)
            .is_err(),
        "COPY into a missing table errors"
    );
    let again = conn
        .query("SELECT count(*) FROM copy_t")
        .expect("connection usable after a refused COPY");
    assert_eq!(again.rows.len(), 1);

    conn.close();
}

#[test]
fn bytea_round_trip() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).expect("connect");

    conn.execute("CREATE TABLE bt (id INT NOT NULL, data BYTEA, PRIMARY KEY (id))")
        .expect("create table");

    // Bind raw bytes (sent as the BYTEA text form \x<hex>); read them back losslessly.
    let payload: Vec<u8> = vec![0xde, 0xad, 0xbe, 0xef, 0x00, 0x7f];
    conn.query_params("INSERT INTO bt VALUES ($1, $2)", &[&1_i64, &payload])
        .expect("insert bytes");
    conn.query_params(
        "INSERT INTO bt VALUES ($1, $2)",
        &[&2_i64, &Vec::<u8>::new()],
    )
    .expect("insert empty");
    conn.query_params(
        "INSERT INTO bt VALUES ($1, $2)",
        &[&3_i64, &Option::<Vec<u8>>::None],
    )
    .expect("insert null");

    let rows = conn
        .query("SELECT id, data FROM bt ORDER BY id")
        .expect("select");
    assert_eq!(rows.rows[0].get::<Vec<u8>>(1).unwrap(), payload);
    assert_eq!(rows.rows[1].get::<Vec<u8>>(1).unwrap(), Vec::<u8>::new());
    assert_eq!(rows.rows[2].get::<Option<Vec<u8>>>(1).unwrap(), None);

    conn.close();
}

#[test]
fn array_param_binding() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).expect("connect");

    conn.execute("CREATE TABLE pb (t TEXT[], n INT[])")
        .expect("create table");

    // A Vec<T> of scalars binds as a SQL array literal ({a,b}); special
    // characters are quoted so they round-trip.
    let texts: Vec<&str> = vec!["a", "b,c", "{x}"];
    let ints: Vec<i32> = vec![10, 20, 30];
    conn.query_params("INSERT INTO pb VALUES ($1, $2)", &[&texts, &ints])
        .expect("insert arrays");

    let rows = conn
        .query("SELECT t::text, n::text FROM pb")
        .expect("select");
    assert_eq!(rows.rows[0].get::<String>(0).unwrap(), r#"{a,"b,c","{x}"}"#);
    assert_eq!(rows.rows[0].get::<String>(1).unwrap(), "{10,20,30}");

    conn.close();
}

/// Every parameter binds as the type its Rust value declares: a `&str` that looks like a number
/// stays text (postal codes, phone numbers, string ids), through one-shot and prepared statements,
/// and a prepared statement executed with differently typed parameters is parsed again for them.
#[test]
fn parameters_bind_as_their_declared_type() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).expect("connect");
    conn.execute("CREATE TABLE codes (code TEXT, n INT, ratio FLOAT, ok BOOL, raw BYTEA)")
        .unwrap();
    for code in ["00123", "1e3", "007", "true", "abc"] {
        conn.query_params(
            "INSERT INTO codes (code, n, ratio, ok, raw) VALUES ($1, $2, $3, $4, $5)",
            &[&code, &7_i32, &0.5_f64, &true, &b"\x00\x01".to_vec()],
        )
        .unwrap_or_else(|e| panic!("insert {code:?}: {e}"));
    }
    let stmt = conn
        .prepare("INSERT INTO codes (code) VALUES ($1)")
        .unwrap();
    conn.query_prepared(&stmt, &[&"042"]).unwrap();
    // The same statement with an integer now: parsed again for INT, then for TEXT once more.
    conn.query_prepared(&stmt, &[&9_i64]).unwrap_err();
    conn.query_prepared(&stmt, &[&"0099"]).unwrap();
    let mut codes: Vec<String> = conn
        .query("SELECT code FROM codes")
        .unwrap()
        .rows
        .iter()
        .map(|row| row.get::<String>(0).unwrap())
        .collect();
    codes.sort();
    assert_eq!(codes, ["00123", "007", "0099", "042", "1e3", "abc", "true"]);
    let found = conn
        .query_params("SELECT count(*) FROM codes WHERE code = $1", &[&"00123"])
        .unwrap();
    assert_eq!(found.rows[0].get::<i64>(0).unwrap(), 1);
    let raw = conn
        .query_params("SELECT raw FROM codes WHERE code = $1", &[&"abc"])
        .unwrap();
    assert_eq!(raw.rows[0].get::<Vec<u8>>(0).unwrap(), b"\x00\x01".to_vec());
}

/// Cancel a long statement through `cancel_handle`, over plaintext and over TLS: the cancel
/// request travels the way the connection does, so the server reads it either way.
#[test]
fn cancel_stops_a_running_statement_over_plaintext_and_tls() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let data = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/data");
    let cert = data.join("localhost-cert.pem");
    let key = data.join("localhost-key.pem");
    // The TLS leg needs the `tls` feature.
    for tls in [false, true] {
        if tls && !cfg!(feature = "tls") {
            continue;
        }
        let server = if tls {
            Server::start_with(
                &bin,
                &[
                    "--tls-cert",
                    cert.to_str().unwrap(),
                    "--tls-key",
                    key.to_str().unwrap(),
                ],
            )
        } else {
            Server::start(&bin)
        };
        let mut config = server.config();
        if tls {
            config.tls = Some(nusadb::TlsConfig::danger_insecure());
        }
        let mut conn = Connection::connect_config(&config).expect("connect");
        let handle = conn.cancel_handle();
        let canceller = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            handle.cancel()
        });
        let started = Instant::now();
        let outcome = conn.query(
            "SELECT count(*) FROM generate_series(1, 9000000) AS a(i), generate_series(1, 400) AS b(j)",
        );
        canceller.join().unwrap().expect("cancel request sent");
        let err = outcome
            .expect_err("the statement was cancelled")
            .to_string();
        assert!(err.contains("57014"), "tls={tls}: {err}");
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "tls={tls}: took {:?}",
            started.elapsed()
        );
        // The connection is still usable after the cancel.
        assert_eq!(
            conn.query("SELECT 1").unwrap().rows[0]
                .get::<i64>(0)
                .unwrap(),
            1
        );
    }
}

/// Each type round-trips through a typed parameter and back through `FromSql`: the narrower
/// integers and `f32`, arrays, and with their features dates and times, UUIDs, JSON and decimals.
#[test]
fn value_types_round_trip() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found; run `cargo build -p nusadb-server` first");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).expect("connect");

    conn.execute("CREATE TABLE nums (s SMALLINT, i INT, r REAL)")
        .unwrap();
    conn.query_params(
        "INSERT INTO nums VALUES ($1, $2, $3)",
        &[&-7_i16, &2_000_000_i32, &1.5_f32],
    )
    .unwrap();
    let row = &conn.query("SELECT s, i, r FROM nums").unwrap().rows[0];
    assert_eq!(row.get::<i16>(0).unwrap(), -7);
    assert_eq!(row.get::<i32>(1).unwrap(), 2_000_000);
    assert!((row.get::<f32>(2).unwrap() - 1.5).abs() < f32::EPSILON);
    // A value that does not fit the asked-for type is an error, not a wrapped number.
    assert!(row.get::<i16>(1).is_err());

    conn.execute("CREATE TABLE arr (n INT[], t TEXT[], b BOOL[])")
        .unwrap();
    conn.query_params(
        "INSERT INTO arr VALUES ($1, $2, $3)",
        &[
            &vec![1_i64, 2, 3],
            &vec!["a b", "c,d", "x\"y"],
            &vec![true, false],
        ],
    )
    .unwrap();
    conn.execute("INSERT INTO arr VALUES (ARRAY[4, NULL], ARRAY['z'], ARRAY[true])")
        .unwrap();
    let rows = conn
        .query("SELECT n, t, b FROM arr ORDER BY n")
        .unwrap()
        .rows;
    assert_eq!(rows[0].get::<Vec<i64>>(0).unwrap(), vec![1, 2, 3]);
    assert_eq!(
        rows[0].get::<Vec<String>>(1).unwrap(),
        vec!["a b".to_owned(), "c,d".to_owned(), "x\"y".to_owned()]
    );
    assert_eq!(rows[0].get::<Vec<bool>>(2).unwrap(), vec![true, false]);
    assert_eq!(
        rows[1].get::<Vec<Option<i32>>>(0).unwrap(),
        vec![Some(4), None]
    );
    assert!(
        rows[1].get::<Vec<i32>>(0).is_err(),
        "a NULL element needs Option"
    );

    #[cfg(all(
        feature = "chrono",
        feature = "uuid",
        feature = "json",
        feature = "decimal"
    ))]
    {
        use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
        use std::str::FromStr;

        conn.execute(
            "CREATE TABLE typed (d DATE, t TIME, ts TIMESTAMP, tz TIMESTAMPTZ, u UUID, j JSON, \
             amount NUMERIC(20, 6))",
        )
        .unwrap();
        let date = NaiveDate::from_ymd_opt(2026, 10, 7).unwrap();
        let time = NaiveTime::from_hms_micro_opt(13, 45, 30, 123_456).unwrap();
        let stamp = NaiveDateTime::new(date, time);
        let zoned: DateTime<FixedOffset> =
            DateTime::parse_from_rfc3339("2026-10-07T13:45:30.25+07:00").unwrap();
        let id = uuid::Uuid::parse_str("123e4567-e89b-12d3-a456-426614174000").unwrap();
        let doc = serde_json::json!({"a": [1, 2.5, "x"], "ok": true});
        let amount = rust_decimal::Decimal::from_str("12345.678901").unwrap();
        conn.query_params(
            "INSERT INTO typed VALUES ($1, $2, $3, $4, $5, $6, $7)",
            &[&date, &time, &stamp, &zoned, &id, &doc, &amount],
        )
        .unwrap();
        let row = &conn
            .query("SELECT d, t, ts, tz, u, j, amount FROM typed")
            .unwrap()
            .rows[0];
        assert_eq!(row.get::<NaiveDate>(0).unwrap(), date);
        assert_eq!(row.get::<NaiveTime>(1).unwrap(), time);
        assert_eq!(row.get::<NaiveDateTime>(2).unwrap(), stamp);
        assert_eq!(row.get::<DateTime<FixedOffset>>(3).unwrap(), zoned);
        assert_eq!(
            row.get::<DateTime<Utc>>(3).unwrap(),
            zoned.with_timezone(&Utc)
        );
        assert_eq!(row.get::<uuid::Uuid>(4).unwrap(), id);
        assert_eq!(row.get::<serde_json::Value>(5).unwrap(), doc);
        assert_eq!(row.get::<rust_decimal::Decimal>(6).unwrap(), amount);

        // Any serde type through `Json<T>`, and a typed comparison in a WHERE clause.
        #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
        struct Doc {
            a: Vec<serde_json::Value>,
            ok: bool,
        }
        let found = conn
            .query_params("SELECT j FROM typed WHERE d = $1 AND u = $2", &[&date, &id])
            .unwrap();
        let nusadb::Json(read) = found.rows[0].get::<nusadb::Json<Doc>>(0).unwrap();
        assert!(read.ok);
        assert_eq!(read.a.len(), 3);

        // An offset with seconds keeps the exact instant.
        let odd = FixedOffset::west_opt(3 * 3600 + 30 * 60 + 15)
            .unwrap()
            .with_ymd_and_hms(2026, 10, 7, 1, 2, 3)
            .unwrap();
        conn.execute("CREATE TABLE instants (tz TIMESTAMPTZ)")
            .unwrap();
        conn.query_params("INSERT INTO instants VALUES ($1)", &[&odd])
            .unwrap();
        let back = conn.query("SELECT tz FROM instants").unwrap().rows[0]
            .get::<DateTime<Utc>>(0)
            .unwrap();
        assert_eq!(back, odd.with_timezone(&Utc));

        // A year past 9999 reads back.
        let far = NaiveDate::from_ymd_opt(10_000, 1, 2).unwrap();
        conn.query_params("INSERT INTO typed (d) VALUES ($1)", &[&far])
            .unwrap();
        let far_back = conn
            .query("SELECT d FROM typed WHERE d > DATE '9999-12-31'")
            .unwrap()
            .rows[0]
            .get::<NaiveDate>(0)
            .unwrap();
        assert_eq!(far_back, far);

        // A value that cannot be serialized is an error, never a NULL.
        let unserializable = nusadb::Json(std::collections::HashMap::from([((1, 2), 3)]));
        let before = conn.query("SELECT count(*) FROM typed").unwrap().rows[0]
            .get::<i64>(0)
            .unwrap();
        let err = conn
            .query_params("INSERT INTO typed (j) VALUES ($1)", &[&unserializable])
            .unwrap_err();
        assert!(err.to_string().contains("JSON"), "{err}");
        let after = conn.query("SELECT count(*) FROM typed").unwrap().rows[0]
            .get::<i64>(0)
            .unwrap();
        assert_eq!(before, after);
    }

    // A finite value too large for f32 is an error, not infinity.
    let huge = conn.query("SELECT CAST(1e300 AS FLOAT8)").unwrap();
    assert!(huge.rows[0].get::<f32>(0).is_err());
}

fn text(conn: &mut Connection, sql: &str) -> String {
    conn.query(sql).unwrap().rows[0].get(0).unwrap()
}

fn count(conn: &mut Connection, sql: &str) -> i64 {
    conn.query(sql).unwrap().rows[0].get(0).unwrap()
}

#[test]
fn transaction_guard_and_status() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).unwrap();
    conn.execute("CREATE TABLE t (id INT NOT NULL, PRIMARY KEY (id))")
        .unwrap();
    assert_eq!(conn.transaction_status(), TransactionStatus::Idle);

    // Committed.
    let mut txn = conn.start_transaction().unwrap();
    assert_eq!(txn.transaction_status(), TransactionStatus::InTransaction);
    txn.execute("INSERT INTO t VALUES (1)").unwrap();
    txn.commit().unwrap();
    assert_eq!(conn.transaction_status(), TransactionStatus::Idle);

    // Dropped without commit: rolled back.
    {
        let mut txn = conn.start_transaction().unwrap();
        txn.execute("INSERT INTO t VALUES (2)").unwrap();
    }
    assert!(!conn.in_transaction());
    assert_eq!(count(&mut conn, "SELECT count(*) FROM t"), 1);

    // Explicit rollback.
    let mut txn = conn.start_transaction().unwrap();
    txn.execute("INSERT INTO t VALUES (3)").unwrap();
    txn.rollback().unwrap();
    assert_eq!(count(&mut conn, "SELECT count(*) FROM t"), 1);

    // The isolation level reaches the server.
    let mut txn = conn
        .build_transaction()
        .isolation(IsolationLevel::Serializable)
        .begin()
        .unwrap();
    assert_eq!(text(&mut txn, "SHOW transaction_isolation"), "serializable");
    txn.commit().unwrap();
    let mut txn = conn
        .build_transaction()
        .isolation(IsolationLevel::RepeatableRead)
        .begin()
        .unwrap();
    assert_eq!(
        text(&mut txn, "SHOW transaction_isolation"),
        "repeatable read"
    );
    drop(txn);

    // A transaction cannot be started inside another.
    conn.begin().unwrap();
    let err = conn.start_transaction().err().unwrap();
    assert_eq!(err.code(), Some(sqlstate::ACTIVE_SQL_TRANSACTION));
    conn.rollback().unwrap();

    // A failed transaction: the status says so, and COMMIT reports the rollback as an error.
    let mut txn = conn.start_transaction().unwrap();
    txn.execute("INSERT INTO t VALUES (4)").unwrap();
    let dup = txn.execute("INSERT INTO t VALUES (1)").unwrap_err();
    assert!(dup.is_constraint_violation(), "{dup:?}");
    assert_eq!(dup.code(), Some(sqlstate::UNIQUE_VIOLATION));
    assert!(!dup.is_retryable());
    assert_eq!(txn.transaction_status(), TransactionStatus::Failed);
    let err = txn.commit().unwrap_err();
    assert!(matches!(err, Error::TransactionRolledBack(_)), "{err:?}");
    assert_eq!(conn.transaction_status(), TransactionStatus::Idle);
    assert_eq!(count(&mut conn, "SELECT count(*) FROM t"), 1);

    // The closure form commits on Ok and rolls back on Err.
    let r: nusadb::Result<()> = conn.transaction(|c| {
        c.execute("INSERT INTO t VALUES (5)")?;
        c.execute("INSERT INTO t VALUES (5)")?;
        Ok(())
    });
    assert!(r.is_err());
    assert_eq!(count(&mut conn, "SELECT count(*) FROM t"), 1);
    let err = conn.query("SELECT * FROM nosuch").unwrap_err();
    assert_eq!(err.code(), Some(sqlstate::UNDEFINED_TABLE));
    assert!(!err.is_connection_error());
}

#[test]
fn pool_options_and_return_cleanup() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let pool = Pool::with_options(
        server.config(),
        PoolOptions::new(1).acquire_timeout(Some(Duration::from_millis(300))),
    );
    {
        let mut conn = pool.get().unwrap();
        conn.execute("CREATE TABLE t (id INT NOT NULL, PRIMARY KEY (id))")
            .unwrap();
        // The pool is full: a second checkout waits, then times out.
        let started = Instant::now();
        let err = pool.get().err().unwrap();
        assert!(matches!(err, Error::Pool(_)), "{err:?}");
        assert!(started.elapsed() >= Duration::from_millis(300));

        // Returned with a changed setting, a subscription and an open transaction.
        conn.execute("SET search_path TO app").unwrap();
        conn.execute("LISTEN ch").unwrap();
        conn.begin().unwrap();
        conn.execute("INSERT INTO public.t VALUES (1)").unwrap();
    }
    assert_eq!((pool.size(), pool.idle()), (1, 1));
    {
        let mut conn = pool.get().unwrap();
        assert!(!conn.in_transaction());
        assert_eq!(count(&mut conn, "SELECT count(*) FROM public.t"), 0);
        assert_eq!(text(&mut conn, "SHOW search_path"), "\"$user\", public");
        let mut other = Connection::connect_config(&server.config()).unwrap();
        other.execute("NOTIFY ch").unwrap();
        assert_eq!(count(&mut conn, "SELECT 1"), 1);
        let note = conn
            .poll_notification(Some(Duration::from_millis(300)))
            .unwrap();
        assert!(note.is_none(), "the last user's subscription was kept");
        conn.discard();
    }
    assert_eq!((pool.size(), pool.idle()), (0, 0));

    // A connection past its lifetime is not handed out again.
    let pool = Pool::with_options(
        server.config(),
        PoolOptions::new(2).max_lifetime(Some(Duration::from_millis(100))),
    );
    let conn = pool.get().unwrap();
    let first = conn.cancel_handle();
    std::thread::sleep(Duration::from_millis(150));
    drop(conn);
    assert_eq!(pool.size(), 0, "expired on return");
    let second = pool.get().unwrap().cancel_handle();
    assert_ne!(format!("{first:?}"), format!("{second:?}"));

    // Without reset_on_return the session is kept as the last user left it.
    let pool = Pool::with_options(server.config(), PoolOptions::new(1).reset_on_return(false));
    pool.get()
        .unwrap()
        .execute("SET search_path TO app")
        .unwrap();
    assert_eq!(text(&mut pool.get().unwrap(), "SHOW search_path"), "app");
}

#[test]
fn statement_cache_and_close() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).unwrap();
    let a = conn.prepare_cached("SELECT $1 + 1").unwrap();
    let b = conn.prepare_cached("SELECT $1 + 1").unwrap();
    assert_eq!(
        format!("{a:?}"),
        format!("{b:?}"),
        "the cached statement is reused"
    );
    let row = &conn.query_prepared(&a, &[&41_i64]).unwrap().rows[0];
    assert_eq!(row.get::<i64>(0).unwrap(), 42);

    // Closed: freed on the server, and a later use prepares it again.
    conn.close_prepared(&a).unwrap();
    let c = conn.prepare_cached("SELECT $1 + 1").unwrap();
    assert_ne!(format!("{a:?}"), format!("{c:?}"));
    let row = &conn.query_prepared(&a, &[&1_i64]).unwrap().rows[0];
    assert_eq!(row.get::<i64>(0).unwrap(), 2);

    // Past the cache size the oldest statement is closed; it still runs when used again.
    let first = conn.prepare_cached("SELECT 0").unwrap();
    for i in 1..=nusadb::STATEMENT_CACHE_SIZE {
        conn.prepare_cached(&format!("SELECT {i}")).unwrap();
    }
    let again = conn.prepare_cached("SELECT 0").unwrap();
    assert_ne!(format!("{first:?}"), format!("{again:?}"), "evicted");
    let row = &conn.query_prepared(&first, &[]).unwrap().rows[0];
    assert_eq!(row.get::<i64>(0).unwrap(), 0);

    // A failed parse is not remembered as parsed.
    let bad = conn.prepare("SELECT $1 + 1").unwrap();
    assert!(conn.query_prepared(&bad, &[&"not a number"]).is_err());
    let row = &conn.query_prepared(&bad, &[&2_i64]).unwrap().rows[0];
    assert_eq!(row.get::<i64>(0).unwrap(), 3);
}

#[test]
fn row_stream() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).unwrap();
    let sql = "SELECT i FROM generate_series(1, $1) AS g(i)";

    let stream = conn.query_stream_with(sql, &[&5000_i64], 100).unwrap();
    assert_eq!(stream.columns(), ["i"]);
    assert_eq!(stream.column_types(), [TypeTag::Int]);
    let all: Vec<i64> = stream.map(|r| r.unwrap().get(0).unwrap()).collect();
    assert!(all.iter().copied().eq(1..=5000));

    let mut stream = conn.query_stream(sql, &[&3000_i64]).unwrap();
    let mut n = 0;
    for row in stream.by_ref() {
        row.unwrap();
        n += 1;
    }
    assert_eq!((n, stream.tag()), (3000, Some("SELECT 3000")));
    drop(stream);

    // Dropped part way: the connection is ready for the next statement.
    let mut stream = conn.query_stream_with(sql, &[&5000_i64], 100).unwrap();
    let first: i64 = stream.next().unwrap().unwrap().get(0).unwrap();
    assert_eq!(first, 1);
    drop(stream);
    assert_eq!(count(&mut conn, "SELECT 7"), 7);
    assert_eq!(conn.transaction_status(), TransactionStatus::Idle);

    // Inside a transaction, a dropped stream leaves the transaction open.
    conn.begin().unwrap();
    let mut stream = conn.query_stream_with(sql, &[&500_i64], 10).unwrap();
    stream.next().unwrap().unwrap();
    drop(stream);
    assert!(conn.in_transaction());
    conn.rollback().unwrap();

    // A statement without rows, and one that fails.
    conn.execute("CREATE TABLE t (a INT)").unwrap();
    let mut stream = conn
        .query_stream("INSERT INTO t VALUES ($1), ($2)", &[&1_i64, &2_i64])
        .unwrap();
    assert!(stream.next().is_none());
    assert_eq!(stream.tag(), Some("INSERT 2"));
    drop(stream);
    let err = conn
        .query_stream("SELECT * FROM nosuch", &[])
        .err()
        .unwrap();
    assert_eq!(err.code(), Some(sqlstate::UNDEFINED_TABLE));
    assert_eq!(count(&mut conn, "SELECT count(*) FROM t"), 2);
}

#[test]
fn idle_timeout_closes_every_expired_connection() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let pool = Pool::with_options(
        server.config(),
        PoolOptions::new(2).idle_timeout(Some(Duration::from_millis(150))),
    );
    let old = pool.get().unwrap();
    let fresh = pool.get().unwrap();
    drop(old);
    std::thread::sleep(Duration::from_millis(200));
    drop(fresh);
    assert_eq!((pool.size(), pool.idle()), (2, 2));
    let _conn = pool.get().unwrap();
    assert_eq!(
        (pool.size(), pool.idle()),
        (1, 0),
        "the expired connection under the fresh one is closed"
    );
}

#[test]
fn notification_poll_timeout_keeps_the_connection() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let mut conn = Connection::connect_config(&server.config()).unwrap();
    conn.listen("ch").unwrap();
    assert!(conn
        .poll_notification(Some(Duration::from_millis(50)))
        .unwrap()
        .is_none());
    assert!(!conn.is_broken());
    assert_eq!(count(&mut conn, "SELECT 5"), 5);
}

/// A reader or writer that fails on first use.
struct Failing;

impl std::io::Read for Failing {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("source failed"))
    }
}

impl std::io::Write for Failing {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("sink failed"))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn copy_cut_short_breaks_the_connection_and_a_failed_source_does_not() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    let pool = Pool::with_options(server.config(), PoolOptions::new(1));
    let mut conn = pool.get().unwrap();
    conn.execute("CREATE TABLE c (id INT NOT NULL, PRIMARY KEY (id))")
        .unwrap();
    conn.execute("INSERT INTO c SELECT i FROM generate_series(1, 5000) AS g(i)")
        .unwrap();

    // The source fails: the driver ends the COPY with the server, and the connection stays usable.
    assert!(conn.copy_in("COPY c FROM STDIN", &mut Failing).is_err());
    assert!(!conn.is_broken());
    assert_eq!(count(&mut conn, "SELECT count(*) FROM c"), 5000);

    // The sink fails part way through an export: the rest is left unread, so the connection is
    // broken and the pool does not hand it out again.
    assert!(conn.copy_out("COPY c TO STDOUT", &mut Failing).is_err());
    assert!(conn.is_broken());
    let err = conn.query("SELECT 1").unwrap_err();
    assert!(
        err.is_connection_error() && err.to_string().contains("is broken"),
        "a broken connection refuses statements rather than read the leftover reply: {err:?}"
    );
    drop(conn);
    assert_eq!(pool.size(), 0);
    let mut conn = pool.get().unwrap();
    assert_eq!(count(&mut conn, "SELECT 4"), 4);
}

#[test]
fn orm_against_the_server() {
    let Some(bin) = server_binary() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let server = Server::start(&bin);
    // Creating a schema needs CREATEDB or a superuser; the trust server's superuser has both.
    let config = Config {
        user: "nusadb-root".to_owned(),
        ..server.config()
    };
    let mut conn = Connection::connect_config(&config).unwrap();
    conn.execute("CREATE SCHEMA app").unwrap();
    conn.execute(
        "CREATE TABLE app.users (id INT NOT NULL DEFAULT 100, name TEXT, city TEXT, PRIMARY KEY (id))",
    )
    .unwrap();

    // Qualified table, defaults, and both conflict forms.
    Insert::into("app.users").run(&mut conn).unwrap();
    for (id, name, city) in [
        (1_i64, "ann", "Medan"),
        (2, "bob", "Bandung"),
        (3, "cy", "Bandung"),
    ] {
        Insert::into("app.users")
            .set("id", id)
            .set("name", name)
            .set("city", city)
            .run(&mut conn)
            .unwrap();
    }
    let skipped = Insert::into("app.users")
        .set("id", 1_i64)
        .set("name", "dup")
        .on_conflict_do_nothing(&["id"])
        .run(&mut conn)
        .unwrap();
    assert_eq!(skipped.affected(), 0);
    let upserted = Insert::into("app.users")
        .set("id", 1_i64)
        .set("name", "anna")
        .on_conflict_update(&["id"], &["name"])
        .returning()
        .run(&mut conn)
        .unwrap();
    assert_eq!(
        upserted.rows[0].get_by_name::<String>("name").unwrap(),
        "anna"
    );

    // Qualified columns, and aggregates over grouped and distinct queries.
    let users = Select::from("app.users");
    assert_eq!(users.count(&mut conn).unwrap(), 4);
    let cities = Select::from("app.users")
        .columns(&["users.city"])
        .distinct();
    assert_eq!(
        cities.count(&mut conn).unwrap(),
        3,
        "Medan, Bandung and NULL"
    );
    let groups = Select::from("app.users")
        .select_raw(&["city", "count(*) AS n"])
        .is_not_null("users.city")
        .group_by(&["city"]);
    assert_eq!(groups.count(&mut conn).unwrap(), 2);
    let both = Select::from("app.users")
        .columns(&["id"])
        .lt("id", 3_i64)
        .union(
            Select::from("app.users")
                .columns(&["id"])
                .filter("id", 100_i64),
        );
    assert_eq!(both.sum("id", &mut conn).unwrap(), Some(Value::Int(103)));
    let ci = Select::from("app.users").ilike("users.name", "ANNA");
    assert_eq!(ci.count(&mut conn).unwrap(), 1);

    // Update and Delete with the full predicate set; an Update without a set is refused.
    let moved = Update::table("app.users")
        .set("city", "Jakarta")
        .where_in("id", &[2_i64, 3])
        .gte("id", 3_i64)
        .run(&mut conn)
        .unwrap();
    assert_eq!(moved.affected(), 1);
    assert!(Update::table("app.users")
        .filter("id", 1_i64)
        .run(&mut conn)
        .is_err());
    let gone = Delete::from("app.users")
        .is_null("city")
        .run(&mut conn)
        .unwrap();
    assert_eq!(gone.affected(), 1);
    assert_eq!(Select::from("app.users").count(&mut conn).unwrap(), 3);
}
