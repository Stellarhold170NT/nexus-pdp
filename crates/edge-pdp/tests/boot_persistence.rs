//! The boot persistence acceptance: the real binary boots with its
//! embedded database on a fresh, persisted data directory and reaches
//! startup readiness with the health surface green (R1, R2, R3); a settled
//! fact survives a restart on the same data directory — the second boot
//! reopens the generation the `ACTIVE` marker names and keeps its state
//! (CONTRACT §5.2, §8).
//!
//! The development data-plane flag stands in for the supervised children
//! and the hub-dependent pipeline so the boot needs no control plane; the
//! embedded database is real in that mode, which is exactly the surface
//! this file exercises.

#![cfg_attr(test, allow(clippy::unwrap_used))]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use edge_store::{EdgeStore, FactKind, FactSettlement, Identity};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The settled transaction ULID of the persistence probe.
const TX: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

/// The startup readiness deadline passed to the binary, and the same
/// budget the test waits through before declaring the boot failed.
const BOOT_BUDGET: Duration = Duration::from_secs(30);

/// One boot of the real binary against one data directory.
struct Boot {
    child: Child,
    public_port: u16,
    health_port: u16,
}

/// Draws `N` distinct free loopback ports by holding every listener open
/// until all ports are assigned, preventing two draws from colliding.
fn free_ports<const N: usize>() -> [u16; N] {
    let listeners: Vec<std::net::TcpListener> = (0..N)
        .map(|_| std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap())
        .collect();
    let mut ports = [0u16; N];
    for (slot, listener) in ports.iter_mut().zip(&listeners) {
        *slot = listener.local_addr().unwrap().port();
    }
    drop(listeners);
    ports
}
/// A unique temporary root for one test run; the process id and the clock
/// keep concurrent runs apart.
fn temp_root(name: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    std::env::temp_dir().join(format!("edge-pdp-{name}-{}-{nanos}-{n}", std::process::id()))
}

/// Boots the binary in the development data-plane mode with the embedded
/// database on `db_path` and loopback-adjacent ephemeral ports. The two
/// loopback ports behind OPA (7002, 7003) draw ephemeral ports too, so
/// concurrent boots of the binary in one test run never collide.
fn boot(db_path: &PathBuf, name: &str) -> Boot {
    let [public_port, health_port, query_port, bundle_port] = free_ports();
    let child = Command::new(env!("CARGO_BIN_EXE_edge-pdp"))
        .args(["run", "--dev-fake-data-plane"])
        .env("PDP_API_KEY", "boot-persistence-key")
        .env("EDGE_DB_PATH", db_path)
        .env("EDGE_PUBLIC_PORT", public_port.to_string())
        .env("EDGE_HEALTH_PORT", health_port.to_string())
        .env("EDGE_QUERY_PORT", query_port.to_string())
        .env("EDGE_BUNDLE_PORT", bundle_port.to_string())
        .env("EDGE_BOOT_READINESS_DEADLINE_SECS", "30")
        .env("PDP_ACTIVE_ENV", "env-1")
        .env("PDP_ACTIVE_PROJECT", "acc-1")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap_or_else(|e| panic!("{name}: failed to spawn the binary: {e}"));
    Boot {
        child,
        public_port,
        health_port,
    }
}

/// One plain HTTP/1.1 GET over a fresh connection; the server closes the
/// connection (`Connection: close`), so the read runs to the end.
async fn http_get(port: u16, path: &str) -> Option<(u16, serde_json::Value)> {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .ok()?;
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.ok()?;
    let text = String::from_utf8_lossy(&raw);
    let status: u16 = text.split_whitespace().nth(1)?.parse().ok()?;
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("");
    let json = serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
    Some((status, json))
}

/// Whether the `/health` component list reports the named component up.
fn component_up(body: &serde_json::Value, name: &str) -> bool {
    body["components"]
        .as_array()
        .is_some_and(|components| {
            components
                .iter()
                .any(|c| c["name"] == name && c["status"] == "up")
        })
}

/// Waits until the boot reaches startup readiness: the public port answers
/// `/health` with 200, which happens only after the cold-start gate —
/// children and embedded database — reports up (R2). A process that exits
/// early fails the wait with its exit code instead of the timeout.
async fn wait_until_serving(boot: &mut Boot, name: &str) {
    let deadline = Instant::now() + BOOT_BUDGET;
    loop {
        if let Ok(Some(status)) = boot.child.try_wait() {
            panic!(
                "{name}: the binary exited before startup readiness: {status}"
            );
        }
        if let (Some((200, health)), Some((200, ready))) = (
            http_get(boot.health_port, "/health").await,
            http_get(boot.public_port, "/ready").await,
        ) {
            if health["ready"] == true && health["state"] == "ready" && ready["status"] == "ok" {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "{name}: the public port never opened within the boot budget"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Sends SIGTERM and waits for the graceful exit code of the ADR-008
/// shutdown order.
async fn terminate(child: &mut Child, name: &str) {
    #[cfg(unix)]
    {
        // SAFETY: sending SIGTERM to our own child process id.
        let pid = i32::try_from(child.id()).expect("child pid fits in an i32");
        unsafe {
            libc::kill(pid, libc::SIGTERM);
        }
    }
    #[cfg(not(unix))]
    child.kill().expect("terminate the binary");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().expect("wait on the binary") {
            assert!(
                status.success(),
                "{name}: the binary exited with {status} on the shutdown path"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{name}: the binary did not exit within the shutdown budget"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Settles one actor fact and asserts the store reads it back; the store
/// drops (engine closed) before the caller boots the binary again.
async fn settle_probe_fact(db_path: &Path, identity: &Identity) {
    let store = EdgeStore::open(db_path.to_path_buf(), identity.clone())
        .await
        .expect("the test store opens on the persisted directory");
    store
        .set_fact(&FactSettlement {
            kind: FactKind::Actor,
            id: vec!["42".to_string()],
            last_changed_ns: 1_000,
            last_tx_ulid: TX.to_string(),
            attributes: Some(serde_json::json!({"email": "a@example.com"})),
        })
        .await
        .expect("the probe fact settles");
    let row = store
        .fact(FactKind::Actor, &["42".to_string()])
        .await
        .expect("the probe fact reads back");
    assert!(row.is_some(), "the probe fact is in the store before the restart");
}

/// The fresh boot lays out the persisted store: the `ACTIVE` marker, the
/// first generation directory, and its position file.
fn assert_fresh_layout(db_path: &Path) {
    assert!(db_path.join("ACTIVE").is_file(), "the ACTIVE marker exists");
    assert!(
        db_path.join("gens").join("gen-boot").is_dir(),
        "the first generation directory exists"
    );
    assert!(
        db_path.join("gens").join("gen-boot").join("position").is_file(),
        "the generation position file exists"
    );
}

/// Fresh boot, settle, restart, verify: the persisted data directory comes
/// up ready twice, and the settled fact survives the restart.
#[tokio::test]
async fn fresh_boot_settles_and_restart_keeps_state() {
    let root = temp_root("persistence");
    let db_path = root.join("db");
    let identity = Identity::new("env-1", "acc-1");

    // Fresh boot: startup readiness with the health surface green, and the
    // embedded database reporting up into the verdict (CONTRACT §6).
    let mut first = boot(&db_path, "first boot");
    wait_until_serving(&mut first, "first boot").await;
    let (status, body) = http_get(first.health_port, "/health")
        .await
        .expect("the health port answers");
    assert_eq!(status, 200, "the health port answers 200 from process start");
    assert!(
        component_up(&body, "embedded_db"),
        "the embedded database reports up: {body}"
    );
    let (status, _) = http_get(first.public_port, "/health")
        .await
        .expect("the public port answers");
    assert_eq!(status, 200, "the public port opened after the cold-start gate");
    let (status, _) = http_get(first.public_port, "/healthy").await.unwrap();
    assert_eq!(status, 200);
    terminate(&mut first.child, "first boot").await;
    assert_fresh_layout(&db_path);

    // Settle: one fact into the persisted store while no binary holds it.
    settle_probe_fact(&db_path, &identity).await;

    // Restart on the same data directory: the second boot reopens the
    // generation the ACTIVE marker names and reaches startup readiness
    // again — a refused or wiped reopen would fail here.
    let mut second = boot(&db_path, "restart");
    wait_until_serving(&mut second, "restart").await;
    let (status, body) = http_get(second.health_port, "/health")
        .await
        .expect("the health port answers after the restart");
    assert_eq!(status, 200);
    assert!(
        component_up(&body, "embedded_db"),
        "the embedded database reports up after the restart: {body}"
    );
    terminate(&mut second.child, "restart").await;

    // Verify: the settled state survived the restart, and the store still
    // serves the generation the first boot created.
    let store = EdgeStore::open(db_path.clone(), identity)
        .await
        .expect("the persisted store reopens after the restart");
    let row = store
        .fact(FactKind::Actor, &["42".to_string()])
        .await
        .expect("the settled fact reads back after the restart")
        .expect("the settled fact survived the restart");
    assert_eq!(row.last_changed_ns, 1_000);
    assert_eq!(
        row.last_tx_ulid, TX,
        "the settled fact carries its original settlement"
    );
    let marker = edge_store::read_active(&db_path)
        .expect("the active marker reads")
        .expect("the active marker survives");
    assert_eq!(
        marker.generation, "gen-boot",
        "the restart kept the generation of the first boot"
    );

    let _ = std::fs::remove_dir_all(&root);
}
