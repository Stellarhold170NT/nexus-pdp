//! The public router in front of the real OPA binary, which looks its facts
//! up in the real query loopback over an embedded store.
//!
//! `NEXUS_TEST_OPA_BIN` names the binary. Without it the tests say so on
//! stderr and prove nothing; with it every step runs, and a binary that
//! does not start is a failure.

use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use edge_authz::{public_router, AuthzConfig, AuthzState};
use edge_health::HealthState;
use edge_query::query_router;
use edge_query::store::StoreSource;
use edge_store::relations::{RelationEndpoint, RelationKind, RelationSettlement};
use edge_store::{EdgeStore, FactKind, FactSettlement};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

const TOKEN: &str = "synthetic-loopback-token";
const KEY: &str = "synthetic-api-key";

pub fn opa_binary() -> Option<PathBuf> {
    let path = std::env::var_os("NEXUS_TEST_OPA_BIN").map(PathBuf::from);
    if path.is_none() {
        // Written past the capture of the test harness on purpose.
        let _ = writeln!(
            std::io::stderr(),
            "NOT RUN: NEXUS_TEST_OPA_BIN is not set, the test against the real OPA proves nothing"
        );
    }
    path
}

/// The facts writer: every settlement is newer than the one before.
pub struct Facts {
    store: Arc<EdgeStore>,
    clock: AtomicI64,
}

impl Facts {
    pub async fn open() -> Self {
        let store = Arc::new(EdgeStore::open_in_memory().await.unwrap());
        Self {
            store,
            clock: AtomicI64::new(1),
        }
    }

    async fn fact(&self, kind: FactKind, id: &[&str]) {
        self.store
            .set_fact(&FactSettlement {
                kind,
                id: id.iter().map(|part| (*part).to_string()).collect(),
                last_changed_ns: self.clock.fetch_add(1, Ordering::Relaxed),
                last_tx_ulid: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
                attributes: None,
            })
            .await
            .unwrap();
    }

    pub async fn user(&self, key: &str) {
        self.fact(FactKind::Actor, &[key]).await;
    }

    pub async fn tenant(&self, key: &str) {
        self.fact(FactKind::Instance, &["__tenant", key]).await;
    }

    /// One instance in one tenant.
    pub async fn instance(&self, kind: &str, key: &str, tenant: &str) {
        self.fact(FactKind::Instance, &[kind, key]).await;
        self.relate(&["__tenant", tenant], "holds", &[kind, key])
            .await;
    }

    fn edge(
        &self,
        kind: RelationKind,
        from: (&str, &[&str]),
        key: &str,
        to: &[&str],
    ) -> RelationSettlement {
        RelationSettlement {
            kind,
            edge_id: from
                .1
                .iter()
                .chain(to)
                .chain(&[key])
                .map(|part| (*part).to_string())
                .collect(),
            key: key.into(),
            source: RelationEndpoint::new(from.0, from.1),
            target: RelationEndpoint::new("instance", to),
            last_changed_ns: self.clock.fetch_add(1, Ordering::Relaxed),
            last_tx_ulid: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
        }
    }

    pub async fn assign(&self, user: &str, role: &str, to: &[&str]) {
        let edge = self.edge(RelationKind::Assigned, ("actor", &[user]), role, to);
        self.store.set_relation(&edge).await.unwrap();
    }

    pub async fn revoke(&self, user: &str, role: &str, to: &[&str]) {
        let edge = self.edge(RelationKind::Assigned, ("actor", &[user]), role, to);
        self.store.delete_relation(&edge).await.unwrap();
    }

    async fn relate(&self, from: &[&str], relation: &str, to: &[&str]) {
        let edge = self.edge(RelationKind::Related, ("instance", from), relation, to);
        self.store.set_relation(&edge).await.unwrap();
    }
}

/// A new directory of this test run, removed at the end.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        static COUNT: AtomicU32 = AtomicU32::new(0);
        let n = COUNT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("nexus-authz-test-{}-{n}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The public port of a PDP whose OPA runs the given policy.
pub struct Pdp {
    pub state: Arc<AuthzState>,
    router: Router,
    opa: Child,
    dir: Dir,
}

impl Drop for Pdp {
    fn drop(&mut self) {
        let _ = self.opa.kill();
        let _ = self.opa.wait();
    }
}

async fn healthy(port: u16) -> bool {
    let Ok(mut stream) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await else {
        return false;
    };
    let request = b"GET /health HTTP/1.0\r\nHost: localhost\r\n\r\n";
    let mut answer = String::new();
    stream.write_all(request).await.is_ok()
        && stream.read_to_string(&mut answer).await.is_ok()
        && answer.contains(" 200 ")
}

impl Pdp {
    /// Starts OPA with the named policy and data files, or directories.
    pub async fn start(binary: &Path, facts: &Facts, files: &[(&str, &str)]) -> Self {
        let source = Arc::new(StoreSource::new(Arc::clone(&facts.store)));
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let query: SocketAddr = listener.local_addr().unwrap();
        let loopback = query_router(Some(TOKEN.to_string().into()), source);
        tokio::spawn(async move { axum::serve(listener, loopback).await });

        let dir = Dir::new();
        let config = json!({"plugins": {"permitio": {"query_engine": {
            "enabled": true, "base_url": format!("http://{query}"),
            "health_endpoint": "/health", "auth_token": TOKEN}}}});
        std::fs::write(dir.0.join("opa.json"), config.to_string()).unwrap();
        let policy = dir.0.join("policy");
        std::fs::create_dir(&policy).unwrap();
        for (name, text) in files {
            std::fs::write(policy.join(name), text).unwrap();
        }
        let port = std::net::TcpListener::bind(("127.0.0.1", 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut opa = Command::new(binary)
            .env("PDP_RUNTIME", "edge")
            .args(["run", "--server", "--skip-version-check", "--config-file"])
            .arg(dir.0.join("opa.json"))
            .arg("--addr")
            .arg(format!("127.0.0.1:{port}"))
            .arg(&policy)
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(dir.0.join("opa.log")).unwrap())
            .spawn()
            .unwrap();
        let log = || std::fs::read_to_string(dir.0.join("opa.log")).unwrap_or_default();
        let end = Instant::now() + Duration::from_secs(30);
        while !healthy(port).await {
            assert!(
                opa.try_wait().unwrap().is_none() && Instant::now() < end,
                "OPA is not ready: {}",
                log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let state = AuthzState::new(
            AuthzConfig {
                user_permissions_opa_base_url: None,
                opa_base_url: format!("http://127.0.0.1:{port}"),
                opa_bearer: None,
                api_key: Some(KEY.to_string().into()),
                debug: false,
                decision_timeout: Duration::from_secs(20),
                list_timeout: Duration::from_secs(20),
                cache: None,
            },
            Arc::new(HealthState::new(None)),
        );
        state.set_env_id(Some("env".to_string()));
        Self {
            router: public_router(Arc::clone(&state)),
            state,
            opa,
            dir,
        }
    }

    /// The answer of one endpoint, which has to be a 200 with JSON.
    pub async fn ask(&self, path: &str, body: &Value) -> Value {
        let request = Request::post(path)
            .header("Authorization", format!("Bearer {KEY}"))
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = self.router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            status,
            StatusCode::OK,
            "{path} {body}: {} {}",
            String::from_utf8_lossy(&bytes),
            std::fs::read_to_string(self.dir.0.join("opa.log")).unwrap_or_default()
        );
        serde_json::from_slice(&bytes).unwrap()
    }
}
