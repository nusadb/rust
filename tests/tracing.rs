//! The `tracing` events (feature `tracing`). In a test binary of its own: `tracing` caches,
//! per call site, whether anyone listens, and tests running alongside without a subscriber
//! would settle that first.
#![cfg(feature = "tracing")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use nusadb::{Config, Connection};

struct Server {
    child: Child,
    port: u16,
    data_dir: PathBuf,
}

impl Server {
    fn start() -> Option<Self> {
        let bin = PathBuf::from(std::env::var_os("NUSADB_SERVER_BIN")?);
        let port = {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let data_dir = std::env::temp_dir().join(format!("turbo_trace_{}", std::process::id()));
        std::fs::create_dir_all(&data_dir).unwrap();
        let child = Command::new(bin)
            .args(["--listen", &format!("127.0.0.1:{port}"), "--data-dir"])
            .arg(&data_dir)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            assert!(Instant::now() < deadline, "server did not start");
            std::thread::sleep(Duration::from_millis(100));
        }
        std::thread::sleep(Duration::from_millis(150));
        Some(Self {
            child,
            port,
            data_dir,
        })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.data_dir);
    }
}

/// A `tracing` subscriber that records every event as `field=value` text.
mod capture {
    use std::sync::{Arc, Mutex};

    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    #[derive(Clone, Default)]
    pub struct Capture(pub Arc<Mutex<Vec<String>>>);

    struct Fields(String);

    impl Visit for Fields {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.push_str(&format!("{}={:?} ", field.name(), value));
        }
    }

    impl Subscriber for Capture {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut fields = Fields(format!("target={} ", event.metadata().target()));
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }
}

#[test]
fn statements_and_connects_are_traced_without_parameter_values() {
    let Some(server) = Server::start() else {
        eprintln!("SKIP: nusadb-server binary not found");
        return;
    };
    let config = Config {
        host: "127.0.0.1".to_owned(),
        port: server.port,
        user: "turbo".to_owned(),
        password: None,
        ..Config::default()
    };
    let capture = capture::Capture::default();
    tracing::subscriber::with_default(capture.clone(), || {
        let mut conn = Connection::connect_config(&config).unwrap();
        conn.query_params("SELECT $1", &[&"secret-value"]).unwrap();
        assert!(conn.query("SELECT * FROM nosuch").is_err());
    });
    let events = capture.0.lock().unwrap().clone();
    assert!(
        events.iter().all(|e| e.starts_with("target=nusadb ")),
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| e.contains("message=connected") && e.contains("database=\"nusadb\"")),
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| e.contains("op=\"query_params\"") && e.contains("sql=\"SELECT $1\"")),
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| e.contains("message=statement failed") && e.contains("code=\"42P01\"")),
        "{events:?}"
    );
    assert!(
        !events.iter().any(|e| e.contains("secret-value")),
        "{events:?}"
    );
}
