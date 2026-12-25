//! A real `nusadb-server` for the integration tests: found through `NUSADB_SERVER_BIN` (or the
//! engine workspace's target directory), started on a free port with a temporary data directory,
//! and stopped when dropped. Without a binary the tests skip.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use nusadb::Config;

static UNIQ: AtomicU32 = AtomicU32::new(5000);

pub fn server_binary() -> Option<PathBuf> {
    let exe = if cfg!(windows) {
        "nusadb-server.exe"
    } else {
        "nusadb-server"
    };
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

pub struct Server {
    child: Child,
    pub port: u16,
    data_dir: PathBuf,
}

impl Server {
    /// A fresh server, or `None` (the test then skips) when there is no binary.
    pub fn start() -> Option<Self> {
        Self::start_with(&[])
    }

    /// A fresh server started with `extra` flags as well, or `None` when there is no binary.
    pub fn start_with(extra: &[&str]) -> Option<Self> {
        let Some(bin) = server_binary() else {
            eprintln!("SKIP: nusadb-server binary not found (set NUSADB_SERVER_BIN)");
            return None;
        };
        // The port is free when picked but not reserved; a server that loses it exits, and the
        // next attempt takes another.
        for _ in 0..5 {
            let port = free_port();
            let uniq = UNIQ.fetch_add(1, Ordering::SeqCst);
            let data_dir =
                std::env::temp_dir().join(format!("nusadb_parity_{}_{}", std::process::id(), uniq));
            std::fs::create_dir_all(&data_dir).unwrap();
            let child = Command::new(&bin)
                .args([
                    "--listen",
                    &format!("127.0.0.1:{port}"),
                    "--data-dir",
                    data_dir.to_str().unwrap(),
                ])
                .args(extra)
                .env_remove("NUSADB_USER")
                .env_remove("NUSADB_PASSWORD")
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
                return Some(server);
            }
        }
        panic!("nusadb-server did not start");
    }

    fn wait_ready(&mut self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if self.child.try_wait().unwrap().is_some() {
                return false;
            }
            if TcpStream::connect(("127.0.0.1", self.port)).is_ok() {
                std::thread::sleep(Duration::from_millis(150));
                return self.child.try_wait().unwrap().is_none();
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("server on port {} did not become ready", self.port);
    }

    /// The trust server's superuser.
    pub fn config(&self) -> Config {
        Config {
            host: "127.0.0.1".to_owned(),
            port: self.port,
            user: "nusadb-root".to_owned(),
            password: None,
            database: "nusadb".to_owned(),
            connect_timeout: Some(Duration::from_secs(5)),
            ..Config::default()
        }
    }

    /// An ordinary role (the trust server lets any name in).
    pub fn plain_config(&self) -> Config {
        Config {
            user: "turbo".to_owned(),
            ..self.config()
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

/// The table every type test loads: one column of each type the driver gained.
pub const TYPES_TABLE: &str = "CREATE TABLE kinds (
    id INT PRIMARY KEY,
    mac MACADDR, mac8 MACADDR8, host INET, net INET, block CIDR,
    flags BIT(4), bits VARBIT,
    r4 INT4RANGE, r8 INT8RANGE, rn NUMRANGE, rd DATERANGE, rt TSRANGE, rz TSTZRANGE,
    doc TSVECTOR, q TSQUERY, x XML
)";

/// One row of every type, literal values, for comparing text and binary results.
pub const EVERY_TYPE_SELECT: &str = "SELECT true, 42::bigint, -1.5::float8, 12.340::numeric, \
    'hi \"there\"'::text, '\\x00ff10'::bytea, '2024-02-29'::date, '13:45:30.25'::time, \
    '13:45:30+07'::timetz, '2024-01-01 10:00:00.5'::timestamp, \
    '2024-01-01 10:00:00+07'::timestamptz, '1 year 2 mons 3 days 04:05:06.5'::interval, \
    '-1 days -00:00:01'::interval, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid, \
    '{\"a\": [1, 2]}'::json, ARRAY[1,2,NULL], ARRAY['a b','c'], '[1,2,3]'::vector, \
    '08:00:2b:01:02:03'::macaddr, '08:00:2b:01:02:03:04:05'::macaddr8, \
    '192.168.1.5/24'::inet, '10.0.0.1'::inet, '::1'::inet, '10.0.0.0/8'::cidr, \
    '2001:db8::/32'::cidr, B'1011'::bit(4), B'101010101'::varbit, '[1,10)'::int4range, \
    '(1.5,2.25]'::numrange, '[2024-01-01,2024-02-01)'::daterange, \
    '[2024-01-01 10:00,)'::tsrange, '(,2024-01-01 10:00+00]'::tstzrange, 'empty'::int8range, \
    point(1,2), 'a fat cat'::tsvector, 'fat & cat'::tsquery, '<a>x</a>'::xml, \
    NULL::int, '0001-01-01'::date, '10000-01-01 00:00:00'::timestamp, '00:00:00'::interval, \
    'Infinity'::float8, '-0'::float8";
