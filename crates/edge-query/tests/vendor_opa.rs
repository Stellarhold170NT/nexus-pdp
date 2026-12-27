//! The real OPA binary against the real loopback routers over an embedded
//! store with synthetic facts and a small synthetic policy.
//!
//! `NEXUS_TEST_OPA_BIN` names the binary. Without it the tests say so on
//! stderr and prove nothing; with it every step runs, and a binary that
//! does not start is a failure.

#![allow(clippy::unwrap_used)]

use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use edge_config::Secret;
use edge_query::store::StoreSource;
use edge_query::{bundle_router, query_router, BundleHolder, BundleSource};
use edge_store::relations::{RelationEndpoint, RelationKind, RelationSettlement};
use edge_store::{EdgeStore, FactKind, FactSettlement};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TOKEN: &str = "synthetic-loopback-token";

const POLICY: &str = r#"package authz
import rego.v1

default allow := false

types := {
    "doc": {"derived_roles": {"viewer": {"conditions": "any_of", "rules": [
        {"related_resource": "folder", "related_role": "editor", "relation": "parent"}]}}},
    "folder": {"derived_roles": {"editor": {"conditions": "any_of", "rules": [
        {"related_resource": "__tenant", "related_role": "owner", "relation": "holds"}]}}},
    "__tenant": {"derived_roles": {}},
}
opts := {"timeout": 20000}
actor := concat("", ["__user:", input.user])

roles(object) := permitio.query_engine.user_roles("env", actor, object, types, opts).roles

# A role in the tenant, or one on the instance itself.
allow if "admin" in roles(concat("", ["__tenant:", input.tenant]))
allow if "viewer" in roles(input.resource)

all := permitio.query_engine.all_user_roles("env", actor, input.tenants, input.types, input.instances, types, opts)
linked := permitio.query_engine.linked_users("env", input.type, input.key, types, {"viewer", "admin"}, opts)
abac := permitio.query_engine.condition_sets("env", {"key": input.user}, {"type": "doc", "key": "1"}, {"key": "t1"}, "r1", "chk", [["us1", "rs1"]], {}, {})
"#;

/// The ABAC record `condition_sets` looks its statement up in.
const ABAC: &str = r#"{"manifest": {"generation": "r1", "record_schema_version": 1},
 "statements": {"chk": {"surface": "check", "text": "X", "params": [{"name": "subject_key"}],
                        "candidates": [["us1", "rs1"]]}}}"#;

fn opa_binary() -> Option<PathBuf> {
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
struct Facts {
    store: Arc<EdgeStore>,
    clock: AtomicI64,
}

impl Facts {
    async fn open() -> Self {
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

    async fn assign(&self, actor: &str, role: &str, to: &[&str]) {
        let edge = self.edge(RelationKind::Assigned, ("actor", &[actor]), role, to);
        self.store.set_relation(&edge).await.unwrap();
    }

    async fn revoke(&self, actor: &str, role: &str, to: &[&str]) {
        let edge = self.edge(RelationKind::Assigned, ("actor", &[actor]), role, to);
        self.store.delete_relation(&edge).await.unwrap();
    }

    async fn relate(&self, from: &[&str], relation: &str, to: &[&str]) {
        let edge = self.edge(RelationKind::Related, ("instance", from), relation, to);
        self.store.set_relation(&edge).await.unwrap();
    }
}

async fn serve(router: Router) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await });
    addr
}

async fn serve_store(store: &Arc<EdgeStore>, token: Option<&str>) -> SocketAddr {
    serve(query_router(
        token.map(|token| Secret::from(token.to_string())),
        Arc::new(StoreSource::new(Arc::clone(store))),
    ))
    .await
}

/// A new directory of this test run, removed at the end.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        static COUNT: AtomicU32 = AtomicU32::new(0);
        let n = COUNT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("nexus-opa-test-{}-{n}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One HTTP request; `None` when the port does not answer.
async fn http(port: u16, method: &str, path: &str, body: &str) -> Option<(u16, Value)> {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .ok()?;
    let request = format!(
        "{method} {path} HTTP/1.0\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.ok()?;
    let status = answer.split_whitespace().nth(1)?.parse().ok()?;
    let body = answer.split_once("\r\n\r\n")?.1;
    Some((status, serde_json::from_str(body).unwrap_or(Value::Null)))
}

struct Opa {
    child: Child,
    port: u16,
    dir: Dir,
}

impl Drop for Opa {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Opa {
    fn spawn(
        binary: &Path,
        mut config: Value,
        query: SocketAddr,
        policies: &[(&str, &str)],
    ) -> Self {
        config["plugins"] = json!({"permitio": {"query_engine": {
            "enabled": true, "base_url": format!("http://{query}"),
            "health_endpoint": "/health", "auth_token": TOKEN}}});
        let dir = Dir::new();
        std::fs::write(dir.0.join("opa.json"), config.to_string()).unwrap();
        let port = std::net::TcpListener::bind(("127.0.0.1", 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let log = std::fs::File::create(dir.0.join("opa.log")).unwrap();
        let mut command = Command::new(binary);
        command
            .args(["run", "--server", "--skip-version-check", "--config-file"])
            .arg(dir.0.join("opa.json"))
            .arg("--addr")
            .arg(format!("127.0.0.1:{port}"));
        for (name, text) in policies {
            std::fs::write(dir.0.join(name), text).unwrap();
            command.arg(dir.0.join(name));
        }
        let child = command.stdout(Stdio::null()).stderr(log).spawn().unwrap();
        Self { child, port, dir }
    }

    async fn ready(&mut self, path: &str) {
        let end = Instant::now() + Duration::from_secs(30);
        while !matches!(http(self.port, "GET", path, "").await, Some((200, _))) {
            let gone = self.child.try_wait().unwrap();
            assert!(
                gone.is_none() && Instant::now() < end,
                "OPA is not ready ({gone:?}): {}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.0.join("opa.log")).unwrap_or_default()
    }

    /// The value of one rule; `None` when it is undefined, `Err` with the
    /// message when a built-in failed.
    async fn eval(&self, rule: &str, input: Value) -> Result<Option<Value>, String> {
        let path = format!("/v1/data/authz/{rule}?strict-builtin-errors=true");
        let (status, body) = http(
            self.port,
            "POST",
            &path,
            &json!({"input": input}).to_string(),
        )
        .await
        .expect("OPA answers");
        if status == 200 {
            Ok(body.get("result").cloned())
        } else {
            Err(body["errors"][0]["message"].to_string())
        }
    }

    /// The decision as a policy caller sees it, built-in errors not strict.
    async fn allow(&self, user: &str, tenant: &str, resource: &str) -> bool {
        let input = json!({"input": {"user": user, "tenant": tenant, "resource": resource}});
        let (status, body) = http(
            self.port,
            "POST",
            "/v1/data/authz/allow",
            &input.to_string(),
        )
        .await
        .expect("OPA answers");
        assert_eq!(status, 200);
        body["result"].as_bool().expect("the policy decides")
    }

    async fn all(
        &self,
        user: &str,
        tenants: &[&str],
        types: &[&str],
        instances: &[&str],
    ) -> Result<Option<Value>, String> {
        let input =
            json!({"user": user, "tenants": tenants, "types": types, "instances": instances});
        self.eval("all", input).await
    }
}

/// `ann` administers the tenant t1; `bob` edits the folder f1 above doc:1
/// (t1) and views doc:2 (t2); `eve` has no role.
async fn seed(facts: &Facts) {
    for actor in ["ann", "bob", "eve"] {
        facts.fact(FactKind::Actor, &[actor]).await;
    }
    for id in [
        ["__tenant", "t1"],
        ["__tenant", "t2"],
        ["folder", "f1"],
        ["doc", "1"],
        ["doc", "2"],
    ] {
        facts.fact(FactKind::Instance, &id).await;
    }
    facts
        .relate(&["__tenant", "t1"], "holds", &["folder", "f1"])
        .await;
    facts
        .relate(&["__tenant", "t1"], "holds", &["doc", "1"])
        .await;
    facts
        .relate(&["__tenant", "t2"], "holds", &["doc", "2"])
        .await;
    facts
        .relate(&["folder", "f1"], "parent", &["doc", "1"])
        .await;
    facts.assign("ann", "admin", &["__tenant", "t1"]).await;
    facts.assign("bob", "editor", &["folder", "f1"]).await;
    facts.assign("bob", "viewer", &["doc", "2"]).await;
}

async fn started(binary: &Path, facts: &Facts) -> Opa {
    let query = serve_store(&facts.store, Some(TOKEN)).await;
    let abac = format!("{{\"permit\": {{\"abac\": {ABAC}}}}}");
    let mut opa = Opa::spawn(
        binary,
        json!({}),
        query,
        &[("authz.rego", POLICY), ("abac.json", &abac)],
    );
    opa.ready("/health").await;
    opa
}

#[tokio::test(flavor = "multi_thread")]
async fn the_store_decides_through_the_real_opa() {
    let Some(binary) = opa_binary() else { return };
    let facts = Facts::open().await;
    seed(&facts).await;
    let opa = started(&binary, &facts).await;

    // A tenant role holds in its tenant only.
    assert!(opa.allow("ann", "t1", "doc:none").await);
    assert!(!opa.allow("ann", "t2", "doc:none").await);
    // A role on the instance, stored and derived from the folder above it.
    assert!(opa.allow("bob", "t2", "doc:2").await);
    assert!(opa.allow("bob", "t1", "doc:1").await);
    assert!(!opa.allow("eve", "t1", "doc:1").await);
    // An unknown user has no role, and that is an answer, not an error.
    assert!(!opa.allow("nobody", "t1", "doc:1").await);
    assert_eq!(opa.all("nobody", &[], &[], &[]).await, Ok(Some(json!({}))));

    // Every filter, alone and together.
    let everything =
        json!({"doc:1@t1": ["viewer"], "doc:2@t2": ["viewer"], "folder:f1@t1": ["editor"]});
    assert_eq!(opa.all("bob", &[], &[], &[]).await, Ok(Some(everything)));
    assert_eq!(
        opa.all("bob", &["t2"], &[], &[]).await,
        Ok(Some(json!({"doc:2@t2": ["viewer"]})))
    );
    assert_eq!(opa.all("bob", &["t9"], &[], &[]).await, Ok(Some(json!({}))));
    assert_eq!(
        opa.all("bob", &["t1"], &["doc"], &["doc:1"]).await,
        Ok(Some(json!({"doc:1@t1": ["viewer"]})))
    );
    assert_eq!(
        opa.all("ann", &["t1"], &[], &[]).await,
        Ok(Some(json!({"__tenant:t1": ["admin"]})))
    );

    let linked = |kind: &str, key: &str| opa.eval("linked", json!({"type": kind, "key": key}));
    let users = |answer: Result<Option<Value>, String>| {
        answer
            .unwrap()
            .unwrap()
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(users(linked("doc", "1").await), ["__user:bob"]);
    assert_eq!(users(linked("__tenant", "t1").await), ["__user:ann"]);
    assert_eq!(users(linked("doc", "none").await), [""; 0]);
    // Only the roles the policy asked for, `viewer` and `admin`.
    facts.assign("eve", "guest", &["__tenant", "t1"]).await;
    assert_eq!(users(linked("__tenant", "t1").await), ["__user:ann"]);

    // The statement evaluation is not served: no decision comes out of it.
    let abac = opa
        .eval("abac", json!({"user": "bob"}))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(abac["code"], "ABAC_ENGINE_ERROR", "{abac}");
    assert_ne!(abac["outcome"], "decided");
    assert!(abac["pair"].is_null());

    // A revoked role denies with the next decision.
    facts.revoke("bob", "editor", &["folder", "f1"]).await;
    assert!(!opa.allow("bob", "t1", "doc:1").await);
    facts.revoke("ann", "admin", &["__tenant", "t1"]).await;
    assert!(!opa.allow("ann", "t1", "doc:1").await);
    assert!(opa.allow("bob", "t2", "doc:2").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_id_reads_its_own_record_through_the_real_opa() {
    let Some(binary) = opa_binary() else { return };
    let facts = Facts::open().await;
    facts.fact(FactKind::Instance, &["__tenant", "t1"]).await;
    // Every stored user has one role named after itself.
    let reached = [
        "a/b",
        "a/b/",
        "../x",
        "x/triples",
        "a b",
        "auth0|1",
        "Bùi",
        "a+b",
        "a&b=c",
        "a;b",
        "a:b",
        "a!b",
        "a!b c",
        "a%2Fb",
        "a%23b",
        "a%3Fb",
        "a%41",
    ];
    // Stored as well, but the request line does not lead to them.
    let refused = [
        "a?b",
        "a#b",
        "x/triples?y",
        "x/triples?tenants=t1",
        "x/triples?tenants=t1#y",
        "x/triples?env_id=e#y",
        "x/triples?&#y",
        "a%zz",
        "p%20q",
        "a b%23c",
    ];
    let victims = ["a", "x", "aA", "a#b c", "big boss", "a b c"];
    for id in reached.iter().chain(&refused).chain(&victims) {
        facts.fact(FactKind::Actor, &[id]).await;
        facts.assign(id, id, &["__tenant", "t1"]).await;
    }
    let opa = started(&binary, &facts).await;
    for id in reached {
        assert_eq!(
            opa.all(id, &[], &[], &[]).await,
            Ok(Some(json!({"__tenant:t1": [id]}))),
            "{id}"
        );
    }
    for id in refused {
        assert!(opa.all(id, &[], &[], &[]).await.is_err(), "{id}");
        assert!(!opa.allow(id, "t1", "doc:1").await);
    }
    // `p q` arrives exactly like the stored `p%20q`: neither is answered.
    assert!(opa.all("p q", &[], &[], &[]).await.is_err());
    // The limit: these arrive byte for byte like the request for another
    // id, and get its answer. A key that contains a `#` or a `%` has to be
    // refused before it reaches the policy; a plug-in that escapes its ids
    // fails this test and lifts the limit.
    for (asked, answered) in [
        ("x/triples#y", "x"),
        ("x/triples?#y", "x"),
        ("%62ig boss", "big boss"),
        ("a%20b c", "a b c"),
    ] {
        let roles = opa.all(asked, &[], &[], &[]).await;
        assert_eq!(
            roles,
            Ok(Some(json!({"__tenant:t1": [answered]}))),
            "{asked}"
        );
    }
    // With a record under the whole second reading of the same line, the
    // request is refused.
    facts.fact(FactKind::Actor, &["big%20boss"]).await;
    assert!(opa.all("%62ig boss", &[], &[], &[]).await.is_err());
    assert!(opa.all("big boss", &[], &[], &[]).await.is_err());
}

/// The users with a role on one instance, and the roles.
async fn linked(opa: &Opa, kind: &str, key: &str) -> Value {
    let users = opa.eval("linked", json!({"type": kind, "key": key})).await;
    let users = users.unwrap().unwrap();
    users
        .as_object()
        .unwrap()
        .iter()
        .map(|(user, found)| {
            let roles = found["roles"].as_object().unwrap().keys().cloned();
            (user.clone(), roles.collect::<Value>())
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_role_in_the_tenant_leads_to_its_instances_through_the_real_opa() {
    let Some(binary) = opa_binary() else { return };
    let facts = Facts::open().await;
    seed(&facts).await;
    // `own` owns t1; the folder f1 above doc:1 takes its editors from the
    // owners, and so do f2 (t2) and what is below it.
    facts.fact(FactKind::Actor, &["own"]).await;
    facts.assign("own", "owner", &["__tenant", "t1"]).await;
    facts.fact(FactKind::Instance, &["folder", "f2"]).await;
    facts
        .relate(&["__tenant", "t2"], "holds", &["folder", "f2"])
        .await;
    facts
        .relate(&["folder", "f2"], "parent", &["doc", "2"])
        .await;
    // Edges out of t1: to a document of t2, to one without a tenant that
    // leads on to t2, and to t2 itself.
    facts.fact(FactKind::Instance, &["doc", "3"]).await;
    facts
        .relate(&["folder", "f1"], "parent", &["doc", "2"])
        .await;
    facts
        .relate(&["folder", "f1"], "parent", &["doc", "3"])
        .await;
    facts
        .relate(&["doc", "3"], "parent", &["folder", "f2"])
        .await;
    facts
        .relate(&["__tenant", "t1"], "holds", &["__tenant", "t2"])
        .await;
    let opa = started(&binary, &facts).await;

    // user_roles.
    assert!(opa.allow("own", "t1", "doc:1").await);
    for elsewhere in ["doc:2", "doc:3", "folder:f2"] {
        assert!(!opa.allow("own", "t2", elsewhere).await, "{elsewhere}");
    }
    // all_user_roles.
    assert_eq!(
        opa.all("own", &[], &[], &[]).await,
        Ok(Some(json!({
            "__tenant:t1": ["owner"], "doc:1@t1": ["viewer"], "folder:f1@t1": ["editor"]
        })))
    );
    assert_eq!(
        opa.all("own", &["t1"], &["doc"], &["doc:1"]).await,
        Ok(Some(json!({"doc:1@t1": ["viewer"]})))
    );
    assert_eq!(opa.all("own", &["t2"], &[], &[]).await, Ok(Some(json!({}))));
    // linked_users.
    let users = linked(&opa, "doc", "1").await;
    assert!(users["__user:own"]
        .as_array()
        .unwrap()
        .contains(&json!("viewer")));
    assert!(!linked(&opa, "doc", "2").await.to_string().contains("own"));
    assert_eq!(linked(&opa, "doc", "3").await, json!({}));

    facts.revoke("own", "owner", &["__tenant", "t1"]).await;
    assert!(!opa.allow("own", "t1", "doc:1").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn opa_starts_on_the_health_route_and_not_without_a_token() {
    let Some(binary) = opa_binary() else { return };
    let facts = Facts::open().await;
    seed(&facts).await;
    let query = serve_store(&facts.store, None).await;
    let mut opa = Opa::spawn(&binary, json!({}), query, &[("authz.rego", POLICY)]);
    let end = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = opa.child.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < end,
            "OPA runs against a loopback that serves nothing"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(!status.success());

    // A wrong bearer passes the health probe and gets no role.
    let query = serve_store(&facts.store, Some("another-token")).await;
    let mut opa = Opa::spawn(&binary, json!({}), query, &[("authz.rego", POLICY)]);
    opa.ready("/health").await;
    assert!(!opa.allow("ann", "t1", "doc:1").await);
    assert!(opa.all("ann", &[], &[], &[]).await.is_err());
}

/// Builds a bundle with the binary itself.
fn bundle(binary: &Path, revision: &str, policy: &str) -> Vec<u8> {
    let dir = Dir::new();
    let source = dir.0.join("source");
    std::fs::create_dir(&source).unwrap();
    std::fs::write(
        source.join(".manifest"),
        r#"{"roots": ["authz"], "rego_version": 1}"#,
    )
    .unwrap();
    std::fs::write(source.join("authz.rego"), policy).unwrap();
    let out = dir.0.join("bundle.tar.gz");
    let build = Command::new(binary)
        .args(["build", "--revision", revision, "-o"])
        .arg(&out)
        .arg("-b")
        .arg(&source)
        .output()
        .unwrap();
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );
    std::fs::read(out).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_published_bundle_wakes_the_real_opa() {
    let Some(binary) = opa_binary() else { return };
    let facts = Facts::open().await;
    seed(&facts).await;
    let holder = Arc::new(BundleHolder::default());
    let bundles = serve(bundle_router(Arc::clone(&holder) as Arc<dyn BundleSource>)).await;
    let query = serve_store(&facts.store, Some(TOKEN)).await;
    let config = json!({
        "services": {"loopback": {"url": format!("http://{bundles}")}},
        "bundles": {"pdp": {"service": "loopback", "resource": "bundle", "polling":
            {"min_delay_seconds": 1, "max_delay_seconds": 1, "long_polling_timeout_seconds": 60}}},
    });
    let mut opa = Opa::spawn(&binary, config, query, &[]);
    opa.ready("/health").await;
    assert_eq!(
        http(opa.port, "GET", "/health?bundles", "")
            .await
            .unwrap()
            .0,
        500
    );
    assert_eq!(
        opa.eval("allow", json!({"user": "ann", "tenant": "t1"}))
            .await,
        Ok(None)
    );

    holder.publish(bundle(&binary, "r1", POLICY));
    opa.ready("/health?bundles").await;
    assert!(opa.allow("ann", "t1", "doc:1").await);

    // The next poll is a held one: the new policy arrives long before the
    // sixty seconds of the poll are over.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let started = Instant::now();
    holder.publish(bundle(
        &binary,
        "r2",
        "package authz\ndefault allow := false\n",
    ));
    while opa.allow("ann", "t1", "doc:1").await {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the poll was not woken: {}",
            opa.log()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
