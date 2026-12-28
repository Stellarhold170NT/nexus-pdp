//! The loopback servers behind OPA (CONTRACT §1; ARCH-BLUEPRINT §3): the
//! query loopback, which resolves the relationship and attribute data
//! OPA's `permit.*` data functions ask for straight from the embedded
//! database, and the bundle loopback, which serves OPA the Rego bundle.
//! Both bind loopback only — the image exposes 7000 and 7001 alone
//! (CONTRACT §1) — and both report into the one health state, where
//! `query_loopback` and `bundle_server` gate readiness beside the rest
//! (CONTRACT §6).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use edge_config::Config;
use edge_health::{Component, ComponentStatus, HealthState};
use edge_query::store::StoreSource;
use edge_query::{bundle_router, query_router_with_timeout, BundleHolder, BundleSource};
use edge_store::EdgeStore;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::policy::BundleHolders;

/// The grace period a loopback server gets to finish its in-flight
/// answers on the close path, matching the health server's close budget.
const CLOSE_BUDGET: Duration = Duration::from_secs(5);

/// The two loopback servers of the request path behind OPA, with the
/// close signal and tasks the shutdown order drives.
pub struct LoopbackHandles {
    /// The bound addresses, for the boot log and for the wiring tests
    /// that assert the loopback-only binding.
    pub query_addr: SocketAddr,
    pub bundle_addr: SocketAddr,
    /// The holder the policy plane publishes the assembled bundle into:
    /// `publish` makes it current and answers the waiting long polls of
    /// OPA. Until the first publish the bundle loopback answers 404 "no
    /// bundle assembled", and OPA keeps the policy it already holds.
    pub bundles: Arc<BundleHolder>,
    /// The holder of the policy-data bundle, served the same way at
    /// `/policy-data/bundle`.
    pub policy_data: Arc<BundleHolder>,
    close_tx: watch::Sender<bool>,
    query_task: JoinHandle<()>,
    bundle_task: JoinHandle<()>,
}

impl LoopbackHandles {
    /// The two holders, for the policy plane that fills them.
    pub fn holders(&self) -> BundleHolders {
        BundleHolders {
            policy: Arc::clone(&self.bundles),
            data: Arc::clone(&self.policy_data),
        }
    }

    /// Closes both loopback ports and waits for the servers to finish
    /// within the close budget; a server that will not finish is dropped.
    /// Runs after the children are terminated and before the storage
    /// layer closes (ADR-008): the servers read the embedded database
    /// through their sources and must not outlive it.
    pub async fn close(&mut self) {
        let _ = self.close_tx.send(true);
        // A held long poll is an unfinished answer to the server.
        self.bundles.close();
        self.policy_data.close();
        for task in [&mut self.query_task, &mut self.bundle_task] {
            if tokio::time::timeout(CLOSE_BUDGET, &mut *task).await.is_err() {
                task.abort();
            }
        }
    }
}

/// Boots the loopback servers behind OPA: the query loopback on
/// `EDGE_QUERY_PORT` serving the store-backed source under the
/// `EDGE_QUERY_LOOPBACK_TOKEN` gate, and the bundle loopback on
/// `EDGE_BUNDLE_PORT` serving the bundle source. Both addresses bind
/// 127.0.0.1 only (CONTRACT §1), and both components report up once
/// their server is serving (CONTRACT §6).
///
/// # Errors
/// Returns the bind error of either listener. The caller treats a failed
/// boot as fatal — without the loopbacks OPA can reach neither its data
/// plane nor its bundle plane — and shuts down in the fixed order.
pub async fn boot(
    config: &Config,
    state: &Arc<HealthState>,
    store: Arc<EdgeStore>,
) -> Result<LoopbackHandles, std::io::Error> {
    // Both listeners bind before either server spawns, so a failed bind
    // leaves no task behind on the close path.
    let query_addr = SocketAddr::from(([127, 0, 0, 1], config.storage.query_port));
    let query_listener = TcpListener::bind(query_addr).await?;
    let bundle_addr = SocketAddr::from(([127, 0, 0, 1], config.storage.bundle_port));
    let bundle_listener = TcpListener::bind(bundle_addr).await?;

    let (close_tx, mut query_close_rx) = watch::channel(false);
    let mut bundle_close_rx = close_tx.subscribe();

    // A request that names no deadline runs under the one of a data query
    // (CONTRACT §5.3).
    let query_router = query_router_with_timeout(
        config.inventory.query_loopback_token.clone(),
        Arc::new(StoreSource::new(store)),
        config.behavior.query_timeout,
    );
    let bundles = Arc::new(BundleHolder::default());
    let policy_data = Arc::new(BundleHolder::default());
    let bundle_router = bundle_router(Arc::clone(&bundles) as Arc<dyn BundleSource>).nest(
        "/policy-data",
        bundle_router(Arc::clone(&policy_data) as Arc<dyn BundleSource>),
    );
    let query_health = Arc::clone(state);
    let query_task = tokio::spawn(async move {
        if let Err(err) = axum::serve(query_listener, query_router)
            .with_graceful_shutdown(async move {
                let _ = query_close_rx.changed().await;
            })
            .await
        {
            tracing::error!("the query loopback exited with error: {err}");
            query_health.set_component(Component::QueryLoopback, ComponentStatus::Down);
        }
    });

    let bundle_health = Arc::clone(state);
    let bundle_task = tokio::spawn(async move {
        if let Err(err) = axum::serve(bundle_listener, bundle_router)
            .with_graceful_shutdown(async move {
                let _ = bundle_close_rx.changed().await;
            })
            .await
        {
            tracing::error!("the bundle loopback exited with error: {err}");
            bundle_health.set_component(Component::BundleServer, ComponentStatus::Down);
        }
    });

    state.set_component(Component::QueryLoopback, ComponentStatus::Up);
    state.set_component(Component::BundleServer, ComponentStatus::Up);
    Ok(LoopbackHandles {
        query_addr,
        bundle_addr,
        bundles,
        policy_data,
        close_tx,
        query_task,
        bundle_task,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::fmt::Write as _;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn config(vars: &[(&str, &str)]) -> Config {
        let mut env = edge_config::EnvMap::default();
        env.0.insert("PDP_API_KEY".to_string(), "k".to_string());
        for (name, value) in vars {
            env.0.insert((*name).to_string(), (*value).to_string());
        }
        Config::load(&mut env, || Some(8 * 1024 * 1024 * 1024)).unwrap()
    }

    /// A free loopback port, grabbed by binding and releasing a listener.
    fn free_port() -> u16 {
        std::net::TcpListener::bind(("127.0.0.1", 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    /// The port lifecycle of the loopback tests: one holder at a time.
    /// The ports are drawn by binding and releasing a listener, so a
    /// sibling redraw-loop can rebind a port this test just released in
    /// the instant between the close and the refusal probe — the kernel
    /// hands the just-freed ephemeral port out first. Holding the
    /// lifecycle across boot, close, and probe keeps the sibling draws
    /// out of that window.
    static PORT_LIFECYCLE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    /// One plain HTTP/1.1 request over a fresh connection; the server
    /// closes the connection (`Connection: close`), so the read runs to
    /// the end.
    async fn call(
        port: u16,
        method: &str,
        path: &str,
        authorization: Option<&str>,
        body: &str,
    ) -> (u16, String) {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let mut request = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n");
        if let Some(auth) = authorization {
            let _ = write!(request, "Authorization: {auth}\r\n");
        }
        let _ = write!(
            request,
            "Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw).to_string();
        let status: u16 = text.split_whitespace().nth(1).unwrap().parse().unwrap();
        let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
        (status, body)
    }

    /// Boots the loopback servers against an in-memory store on freshly
    /// drawn ports; a bind collision with another process re-draws both
    /// ports instead of failing the test on shared-machine noise.
    async fn booted(vars: &[(&str, &str)]) -> (Arc<HealthState>, LoopbackHandles) {
        booted_over(vars, Arc::new(EdgeStore::open_in_memory().await.unwrap())).await
    }

    async fn booted_over(
        vars: &[(&str, &str)],
        store: Arc<EdgeStore>,
    ) -> (Arc<HealthState>, LoopbackHandles) {
        let state = Arc::new(HealthState::new(None));
        for _ in 0..50 {
            let query_port = free_port().to_string();
            let bundle_port = free_port().to_string();
            let mut all: Vec<(&str, &str)> = vars.to_vec();
            all.push(("EDGE_QUERY_PORT", query_port.as_str()));
            all.push(("EDGE_BUNDLE_PORT", bundle_port.as_str()));
            match boot(&config(&all), &state, Arc::clone(&store)).await {
                Ok(handles) => return (state, handles),
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
        panic!("the loopback servers never found free ports");
    }

    #[tokio::test]
    async fn the_pending_bundle_source_serves_nothing_yet() {
        let source = BundleHolder::default();
        assert_eq!(source.current_bundle().await, None);
    }

    #[tokio::test]
    async fn the_loopback_servers_bind_loopback_only() {
        let _ports = PORT_LIFECYCLE.lock().await;
        let (state, mut handles) = booted(&[]).await;
        assert_eq!(handles.query_addr.ip().to_string(), "127.0.0.1");
        assert_eq!(handles.bundle_addr.ip().to_string(), "127.0.0.1");
        // Both components report up into the one health state the moment
        // their servers serve (CONTRACT §6).
        let report = state.health_report();
        for name in ["query_loopback", "bundle_server"] {
            assert!(report.components.iter().any(|c| c.name == name && c.status == ComponentStatus::Up), "{name} reports up: {report:?}");
        }
        handles.close().await;
    }

    #[tokio::test]
    async fn the_query_loopback_serves_the_store_under_its_token_gate() {
        let _ports = PORT_LIFECYCLE.lock().await;
        let (_state, mut handles) = booted(&[("EDGE_QUERY_LOOPBACK_TOKEN", "loopback-token")]).await;
        // Without the bearer the loopback fails closed (CONTRACT §1).
        let (status, _) = call(
            handles.query_addr.port(),
            "POST",
            "/v1/tenants/attributes",
            None,
            r#"{"tenants": []}"#,
        )
        .await;
        assert_eq!(status, 401);
        // With it, the store-backed source answers the trivial query.
        let (status, body) = call(
            handles.query_addr.port(),
            "POST",
            "/v1/tenants/attributes",
            Some("Bearer loopback-token"),
            r#"{"tenants": []}"#,
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "[]");
        handles.close().await;
    }

    /// A request without a deadline runs under the configured one: a
    /// graph that takes much longer to read is given up in time, and is
    /// read to the end once the configuration allows it.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_configured_timeout_bounds_a_request_that_names_none() {
        use edge_store::relations::{RelationEndpoint, RelationKind, RelationSettlement};
        use edge_store::{FactKind, FactSettlement};
        let _ports = PORT_LIFECYCLE.lock().await;
        let store = Arc::new(EdgeStore::open_in_memory().await.unwrap());
        let parts = |id: &[&str]| id.iter().map(|part| (*part).to_string()).collect::<Vec<_>>();
        let tx = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let keys: Vec<String> = (0..12).map(|n| n.to_string()).collect();
        let mut facts = vec![(FactKind::Actor, parts(&["a"]))];
        let mut edges = Vec::new();
        for (n, key) in keys.iter().enumerate() {
            let target = RelationEndpoint::new("instance", &["doc", key]);
            facts.push((FactKind::Instance, target.id.clone()));
            let (kind, source) = match n.checked_sub(1) {
                None => (RelationKind::Assigned, RelationEndpoint::new("actor", &["a"])),
                Some(above) => (
                    RelationKind::Related,
                    RelationEndpoint::new("instance", &["doc", &keys[above]]),
                ),
            };
            edges.push((kind, source, target));
        }
        for (kind, id) in facts {
            let last_tx_ulid = tx.to_string();
            let fact = FactSettlement { kind, id, last_changed_ns: 1, last_tx_ulid, attributes: None };
            store.set_fact(&fact).await.unwrap();
        }
        for (kind, source, target) in edges {
            let edge = RelationSettlement {
                kind,
                edge_id: [source.id.clone(), target.id.clone()].concat(),
                key: "parent".to_string(),
                source,
                target,
                last_changed_ns: 1,
                last_tx_ulid: tx.to_string(),
            };
            store.set_relation(&edge).await.unwrap();
        }
        for (millis, want) in [("1", 504), ("30000", 200)] {
            let vars = [
                ("EDGE_QUERY_LOOPBACK_TOKEN", "loopback-token"),
                ("QUERY_DEFAULT_TIMEOUT_MS", millis),
            ];
            let (_state, mut handles) = booted_over(&vars, Arc::clone(&store)).await;
            let (status, body) = call(
                handles.query_addr.port(),
                "GET",
                "/v1/actors/__user:a/triples?env_id=e",
                Some("Bearer loopback-token"),
                "",
            )
            .await;
            assert_eq!(status, want, "{millis} ms: {body}");
            handles.close().await;
        }
    }

    #[tokio::test]
    async fn the_bundle_loopback_answers_until_a_bundle_is_published() {
        let _ports = PORT_LIFECYCLE.lock().await;
        let (_state, mut handles) = booted(&[]).await;
        let (status, body) = call(handles.bundle_addr.port(), "GET", "/bundle", None, "").await;
        assert_eq!(status, 404);
        assert_eq!(body, "no bundle assembled");
        handles.bundles.publish("bundle-bytes");
        let (status, body) = call(handles.bundle_addr.port(), "GET", "/bundle", None, "").await;
        assert_eq!((status, body.as_str()), (200, "bundle-bytes"));
        handles.close().await;
    }

    #[tokio::test]
    async fn the_health_route_needs_no_bearer() {
        let _ports = PORT_LIFECYCLE.lock().await;
        let (_state, mut handles) = booted(&[("EDGE_QUERY_LOOPBACK_TOKEN", "loopback-token")]).await;
        let (status, _) = call(handles.query_addr.port(), "GET", "/health", None, "").await;
        assert_eq!(status, 200);
        handles.close().await;
    }

    #[tokio::test]
    async fn an_open_long_poll_does_not_hold_up_the_close() {
        let _ports = PORT_LIFECYCLE.lock().await;
        let (_state, mut handles) = booted(&[]).await;
        let etag = handles.bundles.publish("bundle-bytes");
        let mut poll = tokio::net::TcpStream::connect(handles.bundle_addr).await.unwrap();
        let request = format!(
            "GET /bundle HTTP/1.1\r\nHost: x\r\nIf-None-Match: {etag}\r\nPrefer: wait=60\r\n\r\n"
        );
        poll.write_all(request.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let started = std::time::Instant::now();
        handles.close().await;
        assert!(started.elapsed() < CLOSE_BUDGET / 2);
        let mut answer = String::new();
        poll.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 304"), "{answer}");
    }

    #[tokio::test]
    async fn the_close_signal_shuts_both_servers_down() {
        let _ports = PORT_LIFECYCLE.lock().await;
        let (_state, mut handles) = booted(&[]).await;
        let query_port = handles.query_addr.port();
        let bundle_port = handles.bundle_addr.port();
        handles.close().await;
        // The servers have finished, so the ports accept no more
        // connections on the close path (ADR-008).
        assert!(tokio::net::TcpStream::connect(("127.0.0.1", query_port))
            .await
            .is_err());
        assert!(tokio::net::TcpStream::connect(("127.0.0.1", bundle_port))
            .await
            .is_err());
    }
}
