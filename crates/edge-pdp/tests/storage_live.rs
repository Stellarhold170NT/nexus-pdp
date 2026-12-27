//! The storage-live acceptance tests: each named test asserts its
//! behavior against the real components — a real embedded store, the real
//! loopback wiring — with synthetic local fixtures, the way the storage
//! acceptance gate names them.

#![cfg_attr(test, allow(clippy::unwrap_used))]

use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use edge_config::Secret;
use edge_query::query_router;
use edge_query::store::StoreSource;
use edge_sync::coldstart::SnapshotEnvelope;
use edge_sync::ingest::ChangeApplier;
use edge_sync::rebuild::{GenerationBuilder, GenerationSwapper};
use edge_sync::types::{
    ApplyOutcome, ChangeOperation, ChangeTransaction, OperationAction, TransactionId,
};
use edge_store::relations::{RelationEndpoint, RelationKind, RelationSettlement};
use edge_store::{
    EdgeStore, FactKind, FactSettlement, Identity, RecordCache, RelationTriple, SnapshotRecord,
};
use tower::ServiceExt;

/// The bearer of the loopback token.
const TOKEN: &str = "Bearer loopback-token";

/// Two transaction ULIDs where the second sorts after the first, so a
/// test can settle an older and a newer write.
const ULID_A: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const ULID_B: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

/// One settled fact write.
async fn settle_fact(
    store: &EdgeStore,
    kind: FactKind,
    id: &[&str],
    ns: i64,
    tx: &str,
    attributes: Option<serde_json::Value>,
) {
    store
        .set_fact(&FactSettlement {
            kind,
            id: id.iter().map(|part| (*part).to_string()).collect(),
            last_changed_ns: ns,
            last_tx_ulid: tx.to_string(),
            attributes,
        })
        .await
        .unwrap();
}

/// One settled tombstone of one fact.
async fn delete_fact(store: &EdgeStore, kind: FactKind, id: &[&str], ns: i64) {
    store
        .delete_fact(&FactSettlement {
            kind,
            id: id.iter().map(|part| (*part).to_string()).collect(),
            last_changed_ns: ns,
            last_tx_ulid: ULID_B.to_string(),
            attributes: None,
        })
        .await
        .unwrap();
}

/// One settled relation edge with the endpoints its kind declares.
async fn settle_edge(
    store: &EdgeStore,
    kind: RelationKind,
    edge_id: &[&str],
    key: &str,
    source: (&str, &[&str]),
    target: (&str, &[&str]),
    ns: i64,
) {
    let endpoint = |kind: &str, parts: &[&str]| RelationEndpoint {
        kind: kind.to_string(),
        id: parts.iter().map(|part| (*part).to_string()).collect(),
    };
    store
        .set_relation(&RelationSettlement {
            kind,
            edge_id: edge_id.iter().map(|part| (*part).to_string()).collect(),
            key: key.to_string(),
            source: endpoint(source.0, source.1),
            target: endpoint(target.0, target.1),
            last_changed_ns: ns,
            last_tx_ulid: ULID_A.to_string(),
        })
        .await
        .unwrap();
}

/// Gives one actor the `reader` role in the tenant `t1`.
async fn settle_tenant_role(store: &EdgeStore, actor: &str, ns: i64) {
    settle_edge(
        store,
        RelationKind::Assigned,
        &[actor, "__tenant", "t1", "reader"],
        "reader",
        ("actor", &[actor]),
        ("instance", &["__tenant", "t1"]),
        ns,
    )
    .await;
}

/// The whole actor answer behind [`settle_tenant_role`].
fn one_tenant_role(actor: &str) -> serde_json::Value {
    serde_json::json!({
        "assignments": [{
            "subject": {"id": actor, "type": "__user", "tenant": "t1"},
            "predicate": {"id": "reader", "type": "role"},
            "object": {"id": "t1", "type": "__tenant", "tenant": "t1"},
        }],
        "relationships": [],
    })
}

/// The loopback router of the store-backed source, gated by one token.
fn loopback(store: Arc<EdgeStore>) -> Router {
    query_router(
        Some(Secret::from("loopback-token".to_string())),
        Arc::new(StoreSource::new(store)),
    )
}

/// One loopback call with or without a bearer; the body and status come
/// back for the assertions.
async fn call(
    router: Router,
    method: &str,
    path: &str,
    authorization: Option<&str>,
    body: &str,
) -> (StatusCode, serde_json::Value) {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(auth) = authorization {
        builder = builder.header("Authorization", auth);
    }
    let response = router
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, json)
}

/// The relation edges of the graph, settled at their composite ids.
async fn edges(store: &EdgeStore) {
    settle_edge(
        store,
        RelationKind::Assigned,
        &["acme", "a1"],
        "admin",
        ("actor", &["42"]),
        ("instance", &["document", "123"]),
        4_000,
    )
    .await;
    settle_edge(
        store,
        RelationKind::Assigned,
        &["acme", "t"],
        "tenant",
        ("actor", &["42"]),
        ("instance", &["__tenant", "t1"]),
        4_100,
    )
    .await;
    settle_edge(
        store,
        RelationKind::Assigned,
        &["acme", "a2"],
        "viewer",
        ("actor", &["43"]),
        ("instance", &["document", "456"]),
        4_200,
    )
    .await;
    settle_edge(
        store,
        RelationKind::Related,
        &["acme", "r1"],
        "parent",
        ("instance", &["document", "123"]),
        ("instance", &["document", "456"]),
        5_000,
    )
    .await;
    settle_edge(
        store,
        RelationKind::Related,
        &["acme", "r2"],
        "parent",
        ("instance", &["document", "456"]),
        ("instance", &["document", "789"]),
        5_100,
    )
    .await;
}

/// The facts graph the assertions read back through the loopback: one
/// live actor with one assignment and one tenant assignment, one
/// tombstoned actor with one assignment, three document instances chained
/// by related edges, and one tenant instance with a bag.
async fn graph() -> Arc<EdgeStore> {
    let store = EdgeStore::open_in_memory().await.unwrap();
    settle_fact(
        &store,
        FactKind::Actor,
        &["42"],
        1_000,
        ULID_A,
        Some(serde_json::json!({"email": "a@example.com"})),
    )
    .await;
    settle_fact(&store, FactKind::Actor, &["43"], 1_100, ULID_A, None).await;
    delete_fact(&store, FactKind::Actor, &["43"], 1_200).await;
    settle_fact(
        &store,
        FactKind::Instance,
        &["document", "123"],
        2_000,
        ULID_A,
        Some(serde_json::json!({"project": "p1"})),
    )
    .await;
    settle_fact(
        &store,
        FactKind::Instance,
        &["document", "456"],
        2_100,
        ULID_A,
        Some(serde_json::json!({"project": "p2"})),
    )
    .await;
    settle_fact(
        &store,
        FactKind::Instance,
        &["document", "789"],
        2_200,
        ULID_A,
        None,
    )
    .await;
    settle_fact(
        &store,
        FactKind::Instance,
        &["__tenant", "t1"],
        3_000,
        ULID_A,
        Some(serde_json::json!({"region": "eu"})),
    )
    .await;
    edges(&store).await;
    Arc::new(store)
}

/// The token gate holds on the store-backed router: nothing answers
/// without the bearer, whatever the store holds.
async fn the_token_gate_holds(router: Router) {
    let (status, _) = call(router.clone(), "GET", "/v1/actors/__user:42/triples", None, "").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = call(
        router.clone(),
        "GET",
        "/v1/actors/__user:42/triples",
        Some("Bearer wrong"),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// One `parent` edge between two documents as the triples carry it.
fn parent(subject: &str, object: &str) -> serde_json::Value {
    serde_json::json!({
        "subject": {"id": subject, "type": "document"},
        "predicate": {"id": "parent", "type": "relation"},
        "object": {"id": object, "type": "document"},
    })
}

/// The actor triples carry the live assignments of the store, and the
/// related closure walks the edges the store holds; a tombstoned actor
/// and a never-settled one read as absent.
async fn the_actor_triples_carry_the_store(router: Router) {
    let (status, body) = call(
        router.clone(),
        "GET",
        "/v1/actors/__user:42/triples",
        Some(TOKEN),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["assignments"],
        serde_json::json!([
            {"subject": {"id": "42", "type": "__user"},
             "predicate": {"id": "admin", "type": "role"},
             "object": {"id": "123", "type": "document"}},
            {"subject": {"id": "42", "type": "__user", "tenant": "t1"},
             "predicate": {"id": "tenant", "type": "role"},
             "object": {"id": "t1", "type": "__tenant", "tenant": "t1"}},
        ])
    );
    assert_eq!(
        body["relationships"],
        serde_json::json!([parent("123", "456"), parent("456", "789")])
    );
    let empty = serde_json::json!({"assignments": [], "relationships": []});
    let (status, body) = call(
        router.clone(),
        "GET",
        "/v1/actors/__user:43/triples",
        Some(TOKEN),
        "",
    )
    .await;
    assert_eq!((status, &body), (StatusCode::OK, &empty));
    let (status, body) = call(router, "GET", "/v1/actors/__user:99/triples", Some(TOKEN), "").await;
    assert_eq!((status, &body), (StatusCode::OK, &empty));
}

/// The instance triples carry the live assignments back to their actors
/// and the related edges the store holds, both directions, with the
/// liveness of the assignment riding the actor row.
async fn the_instance_triples_carry_the_store(router: Router) {
    let (status, body) = call(
        router.clone(),
        "GET",
        "/v1/instances/document:123/triples",
        Some(TOKEN),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let assignment = serde_json::json!([{
        "subject": {"id": "42", "type": "__user"},
        "predicate": {"id": "admin", "type": "role"},
        "object": {"id": "123", "type": "document"},
    }]);
    assert_eq!(body["assignments"], assignment);
    assert_eq!(body["relationships"], serde_json::json!([]));

    // The assignment of the tombstoned actor never serves: the actor
    // liveness rides the store row, not the edge row.
    let (status, body) = call(
        router.clone(),
        "GET",
        "/v1/instances/document:456/triples",
        Some(TOKEN),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["assignments"], assignment);
    assert_eq!(body["relationships"], serde_json::json!([parent("123", "456")]));

    // A malformed instance id answers 400 before any store read.
    let (status, _) = call(
        router,
        "GET",
        "/v1/instances/document:/triples",
        Some(TOKEN),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// The tenant attributes read the stored bags of the live tenant
/// instances through the three-state lifecycle: an absent input
/// preserves the stored bag, an empty object clears it, a supplied
/// object replaces it. An absent tenant is skipped, never invented.
async fn the_tenant_attributes_track_the_lifecycle(store: &EdgeStore, router: Router) {
    let (status, body) = call(
        router.clone(),
        "POST",
        "/v1/tenants/attributes",
        Some(TOKEN),
        r#"{"tenants": ["t1", "missing"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([["t1", {"region": "eu"}]]));

    settle_fact(
        store,
        FactKind::Instance,
        &["__tenant", "t1"],
        6_000,
        ULID_A,
        None,
    )
    .await;
    let (status, body) = call(
        router.clone(),
        "POST",
        "/v1/tenants/attributes",
        Some(TOKEN),
        r#"{"tenants": ["t1"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([["t1", {"region": "eu"}]]));

    settle_fact(
        store,
        FactKind::Instance,
        &["__tenant", "t1"],
        6_100,
        ULID_A,
        Some(serde_json::json!({})),
    )
    .await;
    let (status, body) = call(
        router.clone(),
        "POST",
        "/v1/tenants/attributes",
        Some(TOKEN),
        r#"{"tenants": ["t1"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([["t1", {}]]));

    settle_fact(
        store,
        FactKind::Instance,
        &["__tenant", "t1"],
        6_200,
        ULID_A,
        Some(serde_json::json!({"region": "us"})),
    )
    .await;
    let (status, body) = call(
        router,
        "POST",
        "/v1/tenants/attributes",
        Some(TOKEN),
        r#"{"tenants": ["t1"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([["t1", {"region": "us"}]]));
}

/// The ABAC evaluation selects the live instance rows the store holds,
/// by resource type and attribute equality together, the bagless row
/// reading as an empty bag, and never scans without a bound.
async fn the_abac_rows_come_from_the_store(router: Router) {
    let (status, body) = call(
        router.clone(),
        "POST",
        "/v1/abac/evaluate",
        Some(TOKEN),
        r#"{"requests": [{"request_id": "r1", "type": "document",
                           "attributes": {"project": "p1"}}]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["answers"],
        serde_json::json!([{
            "request_id": "r1",
            "rows": [{"id": "document:123", "attributes": {"project": "p1"}}],
        }])
    );

    let (status, body) = call(
        router.clone(),
        "POST",
        "/v1/abac/evaluate/bulk",
        Some(TOKEN),
        r#"{"requests": [
              {"request_id": "r1", "attributes": {"region": "us"}},
              {"request_id": "r2", "type": "document"}]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let answers = body["answers"].as_array().unwrap();
    assert_eq!(answers.len(), 2);
    assert_eq!(answers[0]["request_id"], "r1");
    assert_eq!(
        answers[0]["rows"],
        serde_json::json!([{"id": "__tenant:t1", "attributes": {"region": "us"}}])
    );
    assert_eq!(answers[1]["request_id"], "r2");
    assert_eq!(
        answers[1]["rows"],
        serde_json::json!([
            {"id": "document:123", "attributes": {"project": "p1"}},
            {"id": "document:456", "attributes": {"project": "p2"}},
            {"id": "document:789", "attributes": {}},
        ])
    );

    let (status, _) = call(
        router,
        "POST",
        "/v1/abac/evaluate",
        Some(TOKEN),
        r#"{"requests": [{"request_id": "r1"}]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// The query loopback evaluates the actor, relation and attribute facts
/// straight from the store: the triples carry the live edges the store
/// holds, tombstoned facts and tombstoned assignments stay out, the
/// tenant attributes read the stored bags, and the ABAC evaluation
/// selects the live instance rows the store holds.
#[tokio::test]
async fn query_loopback_reads_store() {
    let store = graph().await;
    let router = loopback(Arc::clone(&store));
    the_token_gate_holds(router.clone()).await;
    the_actor_triples_carry_the_store(router.clone()).await;
    the_instance_triples_carry_the_store(router.clone()).await;
    the_tenant_attributes_track_the_lifecycle(&store, router.clone()).await;
    the_abac_rows_come_from_the_store(router).await;
}

/// The actor and instance facts settle at their composite record ids and
/// read back whole at the schema level — the live rows carry their bags
/// and convergence columns, the tombstoned row keeps its flag — and the
/// same rows serve through the store-backed router as the actor and
/// instance triples with their live assignments and related closure.
#[tokio::test]
async fn actor_instance_schema() {
    let store = graph().await;

    let actor = store
        .fact(FactKind::Actor, &["42".to_string()])
        .await
        .unwrap()
        .expect("the live actor row roundtrips");
    assert!(!actor.is_deleted);
    assert_eq!(
        actor.attributes,
        Some(serde_json::json!({"email": "a@example.com"}))
    );
    assert_eq!(actor.last_changed_ns, 1_000);
    assert_eq!(actor.last_tx_ulid, ULID_A);
    let tombstoned = store
        .fact(FactKind::Actor, &["43".to_string()])
        .await
        .unwrap()
        .expect("the tombstoned actor row stays readable");
    assert!(tombstoned.is_deleted);
    let instance = store
        .fact(
            FactKind::Instance,
            &["document".to_string(), "123".to_string()],
        )
        .await
        .unwrap()
        .expect("the instance row roundtrips");
    assert!(!instance.is_deleted);
    assert_eq!(
        instance.attributes,
        Some(serde_json::json!({"project": "p1"}))
    );
    assert_eq!(instance.last_changed_ns, 2_000);

    let router = loopback(Arc::clone(&store));
    the_actor_triples_carry_the_store(router.clone()).await;
    the_instance_triples_carry_the_store(router).await;
}

/// The assigned edges settle at their composite ids and read back whole:
/// the stored row carries the relation key, the endpoints and the
/// convergence columns of the settlement, the triples reads serve the
/// live edges from both endpoints with the id parts of the settled
/// endpoints, and an unseen edge id reads as absent.
#[tokio::test]
async fn assignment_roundtrip() {
    let store = EdgeStore::open_in_memory().await.unwrap();
    edges(&store).await;

    let edge = store
        .relation(
            RelationKind::Assigned,
            &["acme".to_string(), "a1".to_string()],
        )
        .await
        .unwrap()
        .expect("the assigned edge roundtrips");
    assert_eq!(edge.key, "admin");
    assert!(!edge.is_deleted);
    assert_eq!(edge.last_changed_ns, 4_000);
    assert_eq!(edge.last_tx_ulid, ULID_A);
    assert!(edge.source.starts_with("actor"), "source: {}", edge.source);
    assert!(
        edge.target.starts_with("instance") && edge.target.contains("123"),
        "target: {}",
        edge.target
    );

    // The actor side serves every live assignment of the actor, the
    // tenant one and the document one, with the id parts of the
    // endpoints as the settlement carried them.
    let from_actor = store
        .assigned_from(&RelationEndpoint::new("actor", &["42"]))
        .await
        .unwrap();
    assert_eq!(from_actor.len(), 2, "both live assignments serve: {from_actor:?}");
    for (key, target) in [
        ("admin", vec!["document".to_string(), "123".to_string()]),
        ("tenant", vec!["__tenant".to_string(), "t1".to_string()]),
    ] {
        assert!(
            from_actor
                .iter()
                .any(|t| t.key == key
                    && t.source == vec!["42".to_string()]
                    && t.target == target),
            "the {key} assignment serves from the actor: {from_actor:?}"
        );
    }

    // The instance side serves the assignments back, including the edge
    // whose actor row is tombstoned: the triple read is edge-live only.
    let to_document = store
        .assigned_to(&RelationEndpoint::new("instance", &["document", "123"]))
        .await
        .unwrap();
    assert_eq!(
        to_document,
        vec![RelationTriple {
            key: "admin".to_string(),
            source: vec!["42".to_string()],
            target: vec!["document".to_string(), "123".to_string()],
        }]
    );
    let to_viewer_document = store
        .assigned_to(&RelationEndpoint::new("instance", &["document", "456"]))
        .await
        .unwrap();
    assert_eq!(
        to_viewer_document,
        vec![RelationTriple {
            key: "viewer".to_string(),
            source: vec!["43".to_string()],
            target: vec!["document".to_string(), "456".to_string()],
        }]
    );

    // An edge id that was never settled reads as absent.
    let unseen = store
        .relation(
            RelationKind::Assigned,
            &["acme".to_string(), "nope".to_string()],
        )
        .await
        .unwrap();
    assert!(unseen.is_none(), "the unseen edge id reads as absent");
}

/// The related edges settle at their composite ids and read back whole:
/// the stored row carries the relation key and the convergence columns,
/// the touching read serves every live edge on either side of an
/// endpoint, and an endpoint that touches nothing reads empty.
#[tokio::test]
async fn related_roundtrip() {
    let store = EdgeStore::open_in_memory().await.unwrap();
    edges(&store).await;

    let edge = store
        .relation(
            RelationKind::Related,
            &["acme".to_string(), "r1".to_string()],
        )
        .await
        .unwrap()
        .expect("the related edge roundtrips");
    assert_eq!(edge.key, "parent");
    assert!(!edge.is_deleted);
    assert_eq!(edge.last_changed_ns, 5_000);
    assert_eq!(edge.last_tx_ulid, ULID_A);
    assert!(
        edge.source.starts_with("instance") && edge.source.contains("123"),
        "source: {}",
        edge.source
    );
    assert!(
        edge.target.starts_with("instance") && edge.target.contains("456"),
        "target: {}",
        edge.target
    );

    // The middle instance touches both edges, one incoming and one
    // outgoing, and the ends of the chain touch one each.
    let touching = store
        .related_touching(&RelationEndpoint::new("instance", &["document", "456"]))
        .await
        .unwrap();
    assert_eq!(touching.len(), 2, "both related edges touch: {touching:?}");
    for (source, target) in [
        (
            vec!["document".to_string(), "123".to_string()],
            vec!["document".to_string(), "456".to_string()],
        ),
        (
            vec!["document".to_string(), "456".to_string()],
            vec!["document".to_string(), "789".to_string()],
        ),
    ] {
        assert!(
            touching
                .iter()
                .any(|t| t.key == "parent" && t.source == source && t.target == target),
            "the {source:?} -> {target:?} edge touches: {touching:?}"
        );
    }
    let head = store
        .related_touching(&RelationEndpoint::new("instance", &["document", "123"]))
        .await
        .unwrap();
    assert_eq!(head.len(), 1, "the chain head touches one edge: {head:?}");
    let tail = store
        .related_touching(&RelationEndpoint::new("instance", &["document", "789"]))
        .await
        .unwrap();
    assert_eq!(tail.len(), 1, "the chain tail touches one edge: {tail:?}");

    // An endpoint no related edge touches reads empty.
    let untouched = store
        .related_touching(&RelationEndpoint::new("instance", &["document", "000"]))
        .await
        .unwrap();
    assert!(untouched.is_empty(), "the untouched endpoint reads empty");
}

/// The tenant attribute bag follows the three-state lifecycle through the
/// store-backed router: an absent input preserves the stored bag, an
/// empty object clears it, a supplied object replaces it, an absent
/// tenant is skipped, and the stored row reads back with the bag the
/// lifecycle left there.
#[tokio::test]
async fn attributes_preserve_clear_replace() {
    let store = Arc::new(EdgeStore::open_in_memory().await.unwrap());
    settle_fact(
        &store,
        FactKind::Instance,
        &["__tenant", "t1"],
        1_000,
        ULID_A,
        Some(serde_json::json!({"region": "eu"})),
    )
    .await;
    let router = loopback(Arc::clone(&store));

    // The absent input preserves the stored bag; the absent tenant is
    // skipped, never invented.
    settle_fact(
        &store,
        FactKind::Instance,
        &["__tenant", "t1"],
        2_000,
        ULID_A,
        None,
    )
    .await;
    let (status, body) = call(
        router.clone(),
        "POST",
        "/v1/tenants/attributes",
        Some(TOKEN),
        r#"{"tenants": ["t1", "missing"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([["t1", {"region": "eu"}]]));

    // The empty object clears the stored bag.
    settle_fact(
        &store,
        FactKind::Instance,
        &["__tenant", "t1"],
        3_000,
        ULID_A,
        Some(serde_json::json!({})),
    )
    .await;
    let (status, body) = call(
        router.clone(),
        "POST",
        "/v1/tenants/attributes",
        Some(TOKEN),
        r#"{"tenants": ["t1"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([["t1", {}]]));

    // The supplied object replaces the stored bag.
    settle_fact(
        &store,
        FactKind::Instance,
        &["__tenant", "t1"],
        4_000,
        ULID_A,
        Some(serde_json::json!({"region": "us"})),
    )
    .await;
    let (status, body) = call(
        router,
        "POST",
        "/v1/tenants/attributes",
        Some(TOKEN),
        r#"{"tenants": ["t1"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([["t1", {"region": "us"}]]));

    // The stored row reads back with the bag the lifecycle left there.
    let row = store
        .fact(
            FactKind::Instance,
            &["__tenant".to_string(), "t1".to_string()],
        )
        .await
        .unwrap()
        .expect("the tenant row roundtrips");
    assert!(!row.is_deleted);
    assert_eq!(
        row.attributes,
        Some(serde_json::json!({"region": "us"})),
        "the stored bag tracks the lifecycle"
    );
}

/// One settled tombstone of one relation edge; the delete keeps the
/// relation key and blocks older settlements on the same id.
async fn delete_edge(
    store: &EdgeStore,
    kind: RelationKind,
    edge_id: &[&str],
    key: &str,
    source: (&str, &[&str]),
    target: (&str, &[&str]),
    ns: i64,
) {
    let endpoint = |kind: &str, parts: &[&str]| RelationEndpoint {
        kind: kind.to_string(),
        id: parts.iter().map(|part| (*part).to_string()).collect(),
    };
    store
        .delete_relation(&RelationSettlement {
            kind,
            edge_id: edge_id.iter().map(|part| (*part).to_string()).collect(),
            key: key.to_string(),
            source: endpoint(source.0, source.1),
            target: endpoint(target.0, target.1),
            last_changed_ns: ns,
            last_tx_ulid: ULID_B.to_string(),
        })
        .await
        .unwrap();
}

/// One sync-table transaction with a single set operation.
fn set_tx(
    position: u64,
    id: &str,
    record: &str,
    version: u64,
    value: serde_json::Value,
) -> ChangeTransaction {
    ChangeTransaction {
        transaction_id: TransactionId(id.to_string()),
        position,
        timestamp_millis: 1_700_000_000_000 + position.cast_signed(),
        operations: vec![ChangeOperation {
            record: record.to_string(),
            action: OperationAction::Set,
            value: Some(value),
            version,
        }],
    }
}

/// The snapshot payload the restart test serves: an actor record and an
/// instance tombstone, at position 500.
fn snapshot_payload() -> Vec<SnapshotRecord> {
    vec![
        SnapshotRecord {
            record: "actor:1".into(),
            version: 1_000,
            value: Some(serde_json::json!({"v": 1000})),
            deleted: false,
        },
        SnapshotRecord {
            record: "instance:9".into(),
            version: 900,
            value: None,
            deleted: true,
        },
    ]
}

/// One snapshot envelope carrying `records` at `position`, with the
/// bundle bytes and the schema document beside the database payload.
fn snapshot_envelope(position: u64, records: &[SnapshotRecord]) -> SnapshotEnvelope {
    SnapshotEnvelope {
        position,
        bundle: b"rego bundle".to_vec(),
        schema: serde_json::json!({"actor": {"name": "string"}}),
        database: serde_json::to_vec(records).unwrap(),
    }
}

/// The two assignment edges the recreate test moves: one admin and one
/// viewer edge from the same actor to the same instance, at distinct ids.
async fn settle_the_two_edges(store: &EdgeStore) {
    settle_edge(
        store,
        RelationKind::Assigned,
        &["acme", "a1"],
        "admin",
        ("actor", &["42"]),
        ("instance", &["document", "123"]),
        1_000,
    )
    .await;
    settle_edge(
        store,
        RelationKind::Assigned,
        &["acme", "a2"],
        "viewer",
        ("actor", &["42"]),
        ("instance", &["document", "123"]),
        1_100,
    )
    .await;
}

/// The delete tombstones the row in place: the flag moves, the row keeps
/// the relation key, and the edge stops serving while the other-key row
/// keeps standing.
async fn the_delete_tombstones_in_place(store: &EdgeStore) {
    delete_edge(
        store,
        RelationKind::Assigned,
        &["acme", "a1"],
        "admin",
        ("actor", &["42"]),
        ("instance", &["document", "123"]),
        2_000,
    )
    .await;
    let edge = store
        .relation(
            RelationKind::Assigned,
            &["acme".to_string(), "a1".to_string()],
        )
        .await
        .unwrap()
        .expect("the tombstoned edge stays readable");
    assert!(edge.is_deleted);
    assert_eq!(edge.key, "admin");
    assert_eq!(edge.last_changed_ns, 2_000);
    assert_eq!(edge.last_tx_ulid, ULID_B);
    let live = store
        .assigned_from(&RelationEndpoint::new("actor", &["42"]))
        .await
        .unwrap();
    assert_eq!(live.len(), 1, "the tombstoned edge stops serving: {live:?}");
    assert_eq!(live[0].key, "viewer");
}

/// The recreation settles on the same composite id: the tombstone clears
/// and no second row appears, while the other-key row keeps standing —
/// the id is the identity, not the endpoints.
async fn the_recreation_clears_the_tombstone(store: &EdgeStore) {
    settle_edge(
        store,
        RelationKind::Assigned,
        &["acme", "a1"],
        "admin",
        ("actor", &["42"]),
        ("instance", &["document", "123"]),
        3_000,
    )
    .await;
    let edge = store
        .relation(
            RelationKind::Assigned,
            &["acme".to_string(), "a1".to_string()],
        )
        .await
        .unwrap()
        .expect("the recreated edge");
    assert!(!edge.is_deleted, "the recreation clears the tombstone");
    assert_eq!(edge.key, "admin");
    assert_eq!(edge.last_changed_ns, 3_000);
    assert_eq!(edge.last_tx_ulid, ULID_A);
    let live = store
        .assigned_from(&RelationEndpoint::new("actor", &["42"]))
        .await
        .unwrap();
    assert_eq!(live.len(), 2, "the recreation left one row per edge id: {live:?}");
}

/// The delete of an unseen edge id creates the tombstone, so a late
/// recreation cannot resurrect what the delete settled.
async fn the_unseen_delete_blocks_the_stale_recreation(store: &EdgeStore) {
    delete_edge(
        store,
        RelationKind::Assigned,
        &["acme", "ghost"],
        "admin",
        ("actor", &["42"]),
        ("instance", &["document", "123"]),
        4_000,
    )
    .await;
    let ghost = store
        .relation(
            RelationKind::Assigned,
            &["acme".to_string(), "ghost".to_string()],
        )
        .await
        .unwrap()
        .expect("the delete of an unseen edge creates the tombstone");
    assert!(ghost.is_deleted);
    assert_eq!(ghost.last_changed_ns, 4_000);
    settle_edge(
        store,
        RelationKind::Assigned,
        &["acme", "ghost"],
        "admin",
        ("actor", &["42"]),
        ("instance", &["document", "123"]),
        3_500,
    )
    .await;
    let ghost = store
        .relation(
            RelationKind::Assigned,
            &["acme".to_string(), "ghost".to_string()],
        )
        .await
        .unwrap()
        .expect("the stale recreation reads the tombstone");
    assert!(ghost.is_deleted, "the stale recreation stays deleted");
    assert_eq!(ghost.last_changed_ns, 4_000);
}

/// The edge id is the identity of a relation row: the delete tombstones
/// the row in place and stops it serving, the recreation settles on the
/// same composite id and clears the tombstone without a second row, a
/// different key on the same endpoints stays a distinct row, and the
/// delete of an unseen id creates the tombstone that a stale recreation
/// cannot revive.
#[tokio::test]
async fn relation_recreate_after_delete() {
    let store = EdgeStore::open_in_memory().await.unwrap();
    settle_the_two_edges(&store).await;
    the_delete_tombstones_in_place(&store).await;
    the_recreation_clears_the_tombstone(&store).await;
    the_unseen_delete_blocks_the_stale_recreation(&store).await;
}

/// Settles the reopen graph on `store`: an actor and an instance with
/// their bags, the assignment edge between them, and one sync-table
/// transaction.
async fn settle_the_reopen_graph(store: &EdgeStore) {
    settle_fact(
        store,
        FactKind::Actor,
        &["42"],
        1_000,
        ULID_A,
        Some(serde_json::json!({"team": "core"})),
    )
    .await;
    settle_fact(
        store,
        FactKind::Instance,
        &["document", "123"],
        1_100,
        ULID_B,
        Some(serde_json::json!({"status": "draft"})),
    )
    .await;
    settle_edge(
        store,
        RelationKind::Assigned,
        &["env", "edge-1"],
        "owner",
        ("actor", &["42"]),
        ("instance", &["document", "123"]),
        2_000,
    )
    .await;
    store
        .apply(&set_tx(1, "t1", "actor:1", 100, serde_json::json!({"v": 100})))
        .await
        .unwrap();
}

/// The reopened store keeps every settled row: the fact bags and
/// convergence columns, the assignment edge whole, the sync record and
/// the applied position.
async fn the_reopen_keeps_the_settled_rows(reopened: &EdgeStore) {
    let actor = reopened
        .fact(FactKind::Actor, &["42".to_string()])
        .await
        .unwrap()
        .expect("the actor fact survives the reopen");
    assert!(!actor.is_deleted);
    assert_eq!(actor.attributes, Some(serde_json::json!({"team": "core"})));
    assert_eq!(actor.last_changed_ns, 1_000);
    assert_eq!(actor.last_tx_ulid, ULID_A);
    let instance = reopened
        .fact(
            FactKind::Instance,
            &["document".to_string(), "123".to_string()],
        )
        .await
        .unwrap()
        .expect("the instance fact survives the reopen");
    assert_eq!(instance.attributes, Some(serde_json::json!({"status": "draft"})));
    assert_eq!(instance.last_changed_ns, 1_100);
    let edge = reopened
        .relation(
            RelationKind::Assigned,
            &["env".to_string(), "edge-1".to_string()],
        )
        .await
        .unwrap()
        .expect("the assignment edge survives the reopen");
    assert_eq!(edge.key, "owner");
    assert!(!edge.is_deleted);
    assert_eq!(edge.last_changed_ns, 2_000);
    assert_eq!(edge.last_tx_ulid, ULID_A);
    assert!(edge.source.starts_with("actor"), "source: {}", edge.source);
    assert!(
        edge.target.starts_with("instance") && edge.target.contains("123"),
        "target: {}",
        edge.target
    );
    assert_eq!(
        reopened.get("actor:1").await.unwrap(),
        Some(serde_json::json!({"v": 100})),
        "the sync record loses its value across the reopen"
    );
    assert_eq!(
        ChangeApplier::applied_position(reopened).await.unwrap(),
        Some(1),
        "the applied position loses its ledger across the reopen"
    );
}

/// The convergence guards survived the boot: a stale settlement never
/// moves a row after the reopen, and a newer one still lands.
async fn the_guards_hold_after_the_reopen(reopened: &EdgeStore) {
    reopened
        .set_fact(&FactSettlement {
            kind: FactKind::Actor,
            id: vec!["42".to_string()],
            last_changed_ns: 999,
            last_tx_ulid: ULID_B.to_string(),
            attributes: Some(serde_json::json!({"team": "stale"})),
        })
        .await
        .unwrap();
    let actor = reopened
        .fact(FactKind::Actor, &["42".to_string()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        actor.attributes,
        Some(serde_json::json!({"team": "core"})),
        "a stale settlement moved a reopened row"
    );
    reopened
        .set_fact(&FactSettlement {
            kind: FactKind::Actor,
            id: vec!["42".to_string()],
            last_changed_ns: 3_000,
            last_tx_ulid: ULID_B.to_string(),
            attributes: Some(serde_json::json!({"team": "newer"})),
        })
        .await
        .unwrap();
    let actor = reopened
        .fact(FactKind::Actor, &["42".to_string()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actor.last_changed_ns, 3_000);
}

/// The schema boot re-runs its additive definitions on every open: a
/// reopen on the same data directory keeps every settled row — the fact
/// bags and convergence columns, the assignment edge, the sync record
/// and the applied position — the convergence guards still hold after
/// the reopen, a stale settlement never moves a row and a newer one
/// lands, and the query loopback serves the reopened store.
#[tokio::test]
async fn migration_reopen() {
    let root = temp_root("migration-reopen");
    let identity = Identity::new("env-1", "acc-1");
    {
        let store = EdgeStore::open(root.clone(), identity.clone()).await.unwrap();
        settle_the_reopen_graph(&store).await;
    }

    // The reopen: the additive boot must keep every table, field and row.
    let reopened = EdgeStore::open(root.clone(), identity).await.unwrap();
    the_reopen_keeps_the_settled_rows(&reopened).await;
    the_guards_hold_after_the_reopen(&reopened).await;

    // The reopened store serves the same surface: the triples read
    // carries the settled assignment.
    let store = Arc::new(reopened);
    let router = loopback(Arc::clone(&store));
    let (status, body) = call(router, "GET", "/v1/actors/__user:42/triples", Some(TOKEN), "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["assignments"],
        serde_json::json!([{
            "subject": {"id": "42", "type": "__user"},
            "predicate": {"id": "owner", "type": "role"},
            "object": {"id": "123", "type": "document"},
        }])
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The rows of the recorded actor query, sorted by id.
macro_rules! filtered_rows {
    ($client:expr) => {{
        let mut response = $client
            .query("SELECT id, attributes FROM actor WHERE last_tx_ulid = $tx;")
            .bind(("tx", ULID_A))
            .await
            .unwrap();
        let mut rows: Vec<serde_json::Value> = response.take(0).unwrap();
        rows.sort_by(|a, b| a["id"].as_str().unwrap().cmp(b["id"].as_str().unwrap()));
        rows
    }};
}

/// The recorded plan of the recorded actor query.
macro_rules! filtered_plan {
    ($client:expr) => {{
        let mut response = $client
            .query("SELECT id FROM actor WHERE last_tx_ulid = $tx EXPLAIN FULL;")
            .bind(("tx", ULID_A))
            .await
            .unwrap();
        let plans: Vec<serde_json::Value> = response.take(0).unwrap();
        plans
            .into_iter()
            .next()
            .unwrap_or(serde_json::Value::Null)
            .to_string()
    }};
}

/// The active index set of one table, as the schema info reports it.
macro_rules! active_indexes {
    ($client:expr, $table:expr) => {{
        let mut response = $client
            .query(concat!("INFO FOR TABLE ", $table, ";"))
            .await
            .unwrap();
        let infos: Vec<serde_json::Value> = response.take(0).unwrap();
        infos.into_iter().next().unwrap_or(serde_json::Value::Null)["indexes"]
            .clone()
    }};
}

/// Settles the three actors the index lifecycle reads: two rows under
/// one transaction ULID and one under another, each with a bag.
fn settle_the_index_actors(cache: &RecordCache) {
    for (id, ns, tx, bag) in [
        (
            "42",
            1_000,
            ULID_A,
            Some(serde_json::json!({"email": "a@example.com"})),
        ),
        (
            "43",
            1_100,
            ULID_A,
            Some(serde_json::json!({"email": "b@example.com"})),
        ),
        (
            "44",
            1_200,
            ULID_B,
            Some(serde_json::json!({"email": "c@example.com"})),
        ),
    ] {
        cache
            .set_fact(&FactSettlement {
                kind: FactKind::Actor,
                id: vec![id.to_string()],
                last_changed_ns: ns,
                last_tx_ulid: tx.to_string(),
                attributes: bag,
            })
            .unwrap();
    }
}

/// The FLEXIBLE attribute bag keeps its three-state lifecycle while the
/// index state moves: an absent input preserves the stored bag, an empty
/// object clears it, a supplied object replaces it.
fn the_bag_lifecycle_keeps_its_three_states(cache: &RecordCache) {
    for (ns, bag, expected) in [
        (
            2_000,
            None,
            Some(serde_json::json!({"email": "c@example.com"})),
        ),
        (2_100, Some(serde_json::json!({})), Some(serde_json::json!({}))),
        (
            2_200,
            Some(serde_json::json!({"region": "eu"})),
            Some(serde_json::json!({"region": "eu"})),
        ),
    ] {
        cache
            .set_fact(&FactSettlement {
                kind: FactKind::Actor,
                id: vec!["44".to_string()],
                last_changed_ns: ns,
                last_tx_ulid: ULID_B.to_string(),
                attributes: bag,
            })
            .unwrap();
        let row = cache
            .fact(FactKind::Actor, &["44".to_string()])
            .unwrap()
            .expect("the bag lifecycle row reads back");
        assert_eq!(row.attributes, expected, "the bag lifecycle at {ns}");
    }
}

/// The index declarations hold their own state beside the data: the boot
/// leaves the facts tables without an index, a built index stands in the
/// recorded active set with a recorded plan that names it, and removing
/// it returns the set and the plan to the baseline — the recorded query
/// returns the same rows in every state. The FLEXIBLE attribute bag
/// keeps its three-state lifecycle while the index state moves.
///
/// The body runs on the engine stack: the recorded-query macros poll the
/// raw client inline, and the engine's query VM nests past the stacks
/// the test runner hands out.
#[test]
fn index_lifecycle() {
    edge_store::on_engine_stack(run_index_lifecycle()).unwrap();
}

/// The body of `index_lifecycle`, run on the engine stack.
async fn run_index_lifecycle() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    settle_the_index_actors(&cache);
    let client = cache.facts_client().unwrap();

    // The boot leaves the facts tables without an index of their own:
    // the recorded active index set starts empty, the recorded plan
    // reads the table, and the recorded query carries its rows.
    let baseline_rows = filtered_rows!(client);
    assert_eq!(baseline_rows.len(), 2, "the recorded query reads its rows");
    let baseline_plan = filtered_plan!(client);
    assert!(
        baseline_plan.contains("TableScan") && !baseline_plan.contains("actor_tx"),
        "the baseline plan: {baseline_plan}"
    );
    assert_eq!(
        active_indexes!(client, "actor"),
        serde_json::json!({}),
        "the recorded active index set after the boot"
    );
    the_bag_lifecycle_keeps_its_three_states(&cache);

    // The built index stands alone in the recorded active set and the
    // recorded plan names it; the recorded query returns the same rows.
    client
        .query("DEFINE INDEX actor_tx ON actor FIELDS last_tx_ulid;")
        .await
        .unwrap();
    let indexes = active_indexes!(client, "actor");
    assert!(
        indexes["actor_tx"].is_string()
            && indexes.as_object().is_some_and(|set| set.len() == 1),
        "the recorded active index set after the build: {indexes}"
    );
    let built_plan = filtered_plan!(client);
    assert!(
        built_plan.contains("IndexScan") && built_plan.contains("actor_tx"),
        "the built plan: {built_plan}"
    );
    assert_eq!(
        filtered_rows!(client),
        baseline_rows,
        "the built index moved the query results"
    );

    // The removal returns the recorded active set and the recorded plan
    // to the baseline, and the recorded query still returns the same rows.
    client
        .query("REMOVE INDEX IF EXISTS actor_tx ON actor;")
        .await
        .unwrap();
    assert_eq!(
        active_indexes!(client, "actor"),
        serde_json::json!({}),
        "the recorded active index set after the removal"
    );
    let removed_plan = filtered_plan!(client);
    assert!(
        removed_plan.contains("TableScan") && !removed_plan.contains("actor_tx"),
        "the removed plan: {removed_plan}"
    );
    assert_eq!(
        filtered_rows!(client),
        baseline_rows,
        "the removal moved the query results"
    );
}

/// The snapshot path across a process restart: the generation built from
/// the snapshot envelope swaps in atomically, the live transactions on
/// top settle for real, the restart resumes the swapped generation with
/// the covered position and the settled ledger of the pre-restart
/// process, the redelivered window replays without re-applying or moving
/// a value, the live path still takes new work, and the query loopback
/// reads a fact settled on the restarted store.
#[tokio::test]
async fn snapshot_replay_restart() {
    let root = temp_root("snapshot-replay-restart");
    let identity = Identity::new("env-1", "acc-1");
    let store = EdgeStore::open(root.clone(), identity.clone()).await.unwrap();
    let generation = store
        .build(&snapshot_envelope(500, &snapshot_payload()))
        .await
        .unwrap();
    store.swap(&generation).await.unwrap();
    assert_eq!(store.covered_through().await, Some(500));

    // The live work on top of the snapshot settles for real.
    store
        .apply(&set_tx(501, "t501", "actor:1", 2_000, serde_json::json!({"v": 2000})))
        .await
        .unwrap();
    store
        .apply(&set_tx(502, "t502", "actor:2", 1_500, serde_json::json!({"v": 1500})))
        .await
        .unwrap();
    drop(store);

    // The restart resumes the generation the marker named, with the
    // covered position and the settled ledger of the pre-restart work.
    let reopened = EdgeStore::open(root.clone(), identity).await.unwrap();
    assert_eq!(
        reopened.generation().await,
        Some(generation.clone()),
        "the restart did not resume the swapped generation"
    );
    assert_eq!(
        reopened.covered_through().await,
        Some(500),
        "the restart lost the position the snapshot covered"
    );
    assert_eq!(
        ChangeApplier::applied_position(&reopened).await.unwrap(),
        Some(502),
        "the restart lost the applied position of the live work"
    );
    assert_eq!(
        reopened.get("actor:1").await.unwrap(),
        Some(serde_json::json!({"v": 2000})),
        "the live work superseding the snapshot did not survive"
    );
    assert_eq!(reopened.get("actor:2").await.unwrap(), Some(serde_json::json!({"v": 1500})));
    assert_eq!(
        reopened.get("instance:9").await.unwrap(),
        None,
        "the snapshot tombstone stopped holding across the restart"
    );

    // The redelivered window replays: the covered and superseded
    // transactions settle stale, the pre-restart transaction replays
    // from the ledger, and nothing moves.
    for (position, id, version, expected) in [
        (499, "t499", 900, ApplyOutcome::Stale),
        (500, "t500", 1_000, ApplyOutcome::Stale),
        (501, "t501", 2_000, ApplyOutcome::Replayed),
    ] {
        let outcome = reopened
            .apply(&set_tx(
                position,
                id,
                "actor:1",
                version,
                serde_json::json!({"v": version}),
            ))
            .await
            .unwrap();
        assert_eq!(outcome, expected, "the {id} redelivery was re-applied");
    }
    assert_eq!(
        ChangeApplier::applied_position(&reopened).await.unwrap(),
        Some(502),
        "the replay moved the applied position backwards"
    );
    assert_eq!(
        reopened.get("actor:1").await.unwrap(),
        Some(serde_json::json!({"v": 2000})),
        "the replay moved a settled value"
    );

    // The live path still takes new work after the restart.
    assert_eq!(
        reopened
            .apply(&set_tx(503, "t503", "actor:3", 3_000, serde_json::json!({"v": 3000})))
            .await
            .unwrap(),
        ApplyOutcome::Applied
    );
    assert_eq!(reopened.get("actor:3").await.unwrap(), Some(serde_json::json!({"v": 3000})));

    // The restarted store serves the query loopback with the fact state
    // it holds.
    let store = Arc::new(reopened);
    settle_fact(
        &store,
        FactKind::Actor,
        &["77"],
        4_000,
        ULID_A,
        Some(serde_json::json!({"team": "restart"})),
    )
    .await;
    settle_fact(&store, FactKind::Instance, &["__tenant", "t1"], 4_100, ULID_A, None).await;
    settle_tenant_role(&store, "77", 4_200).await;
    let router = loopback(Arc::clone(&store));
    let (status, body) = call(router, "GET", "/v1/actors/__user:77/triples", Some(TOKEN), "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, one_tenant_role("77"));
    let _ = std::fs::remove_dir_all(&root);
}

/// The startup readiness deadline passed to the binary, and the same
/// budget the readiness wait runs through before declaring the boot
/// failed.
const BOOT_BUDGET: Duration = Duration::from_secs(30);

/// A free loopback port, grabbed by binding and releasing a listener.
fn free_port() -> u16 {
    std::net::TcpListener::bind(("127.0.0.1", 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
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

/// One plain HTTP/1.1 request over a fresh connection; the server closes
/// the connection (`Connection: close`), so the read runs to the end.
/// The parsed JSON body comes back, or `None` when the port is closed.
async fn http(
    port: u16,
    method: &str,
    path: &str,
    authorization: Option<&str>,
    body: &str,
) -> Option<(u16, serde_json::Value)> {
    use std::fmt::Write as _;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.ok()?;
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n");
    if let Some(auth) = authorization {
        let _ = write!(request, "Authorization: {auth}\r\n");
    }
    let _ = write!(
        request,
        "Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.ok()?;
    let text = String::from_utf8_lossy(&raw);
    let status: u16 = text.split_whitespace().nth(1)?.parse().ok()?;
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("");
    Some((status, serde_json::from_str(body).unwrap_or(serde_json::Value::Null)))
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

/// Seeds the store on `db_path` with one actor, one tenant and the role
/// of the actor in it before the
/// binary boots, so the loopback the binary serves reads the binary's own
/// store.
async fn seed_store(db_path: &Path, identity: Identity) {
    let seeded = EdgeStore::open(db_path.to_path_buf(), identity).await.unwrap();
    settle_fact(
        &seeded,
        FactKind::Actor,
        &["42"],
        1_000,
        ULID_A,
        Some(serde_json::json!({"email": "a@example.com"})),
    )
    .await;
    settle_fact(
        &seeded,
        FactKind::Instance,
        &["__tenant", "t1"],
        2_000,
        ULID_A,
        Some(serde_json::json!({"region": "eu"})),
    )
    .await;
    settle_tenant_role(&seeded, "42", 3_000).await;
    drop(seeded);
}

/// Spawns the real binary in the development data-plane mode on four
/// freshly drawn loopback ports, pointed at the store on `db_path`.
/// Spawns the real binary with its output redirected into log files
/// beside the data directory: inheriting stdio would interleave the
/// binary's logs with the test harness progress lines on the shared
/// stdout and corrupt the acceptance gate's test-inventory scan.
fn spawn_binary(db_path: &Path, public_port: u16, health_port: u16, query_port: u16, bundle_port: u16) -> Child {
    let logs = db_path
        .parent()
        .expect("the db path has a parent")
        .join("logs");
    std::fs::create_dir_all(&logs).expect("the log directory is created");
    let out = std::fs::File::create(logs.join("pdp-stdout.log")).expect("the stdout log is created");
    let err = std::fs::File::create(logs.join("pdp-stderr.log")).expect("the stderr log is created");
    Command::new(env!("CARGO_BIN_EXE_edge-pdp"))
        .args(["run", "--dev-fake-data-plane"])
        .env("PDP_API_KEY", "boot-readiness-key")
        .env("EDGE_DB_PATH", db_path)
        .env("EDGE_PUBLIC_PORT", public_port.to_string())
        .env("EDGE_HEALTH_PORT", health_port.to_string())
        .env("EDGE_QUERY_PORT", query_port.to_string())
        .env("EDGE_BUNDLE_PORT", bundle_port.to_string())
        .env("EDGE_QUERY_LOOPBACK_TOKEN", "loopback-token")
        .env("EDGE_BOOT_READINESS_DEADLINE_SECS", "30")
        .env("PDP_ACTIVE_ENV", "env-1")
        .env("PDP_ACTIVE_PROJECT", "acc-1")
        .stdout(out)
        .stderr(err)
        .spawn()
        .expect("the binary spawns")
}

/// Waits until `/ready` answers 200 with the ok body within the boot
/// budget (R2, R4); a binary that exits first fails the wait at once.
async fn wait_ready(child: &mut Child, public_port: u16) -> serde_json::Value {
    let deadline = Instant::now() + BOOT_BUDGET;
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            panic!("the binary exited before startup readiness: {status}");
        }
        if let Some((200, body)) = http(public_port, "GET", "/ready", None, "").await {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "the binary never reached the full readiness verdict"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The orchestrator port carries the full ten-component verdict: every
/// component the binary wires reports up.
async fn assert_full_verdict(health_port: u16) {
    let (status, body) = http(health_port, "GET", "/health", None, "")
        .await
        .expect("the health port answers");
    assert_eq!(status, 200);
    for name in [
        "nats_leaf",
        "hub_link",
        "wal_mirror",
        "kv_source",
        "policy_files_source",
        "policy_data_source",
        "embedded_db",
        "opa",
        "query_loopback",
        "bundle_server",
    ] {
        assert!(component_up(&body, name), "{name} is up in the verdict: {body}");
    }
}

/// The query loopback answers queries from the binary's own store, and
/// the bundle loopback serves the bundle plane's empty state.
async fn smoke_loopbacks(query_port: u16, bundle_port: u16) {
    let (status, body) = http(
        query_port,
        "GET",
        "/v1/actors/__user:42/triples",
        Some("Bearer loopback-token"),
        "",
    )
    .await
    .expect("the query loopback answers");
    assert_eq!(status, 200, "the actor triples read the store: {body}");
    assert_eq!(body, one_tenant_role("42"));
    let (status, body) = http(
        query_port,
        "POST",
        "/v1/tenants/attributes",
        Some("Bearer loopback-token"),
        r#"{"tenants": ["t1"]}"#,
    )
    .await
    .expect("the query loopback answers");
    assert_eq!(status, 200, "the tenant attributes read the store: {body}");
    assert_eq!(body, serde_json::json!([["t1", {"region": "eu"}]]));

    let (status, _) = http(bundle_port, "GET", "/bundle", None, "")
        .await
        .expect("the bundle loopback answers");
    assert_eq!(status, 404);
}

/// SIGTERM: the fixed close order ends with exit code 0 (ADR-008), and
/// the store the binary closed reopens on the same data directory.
async fn close_and_reopen(mut child: Child, db_path: PathBuf, identity: Identity) {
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
    let close_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().expect("wait on the binary") {
            assert!(
                status.success(),
                "the binary exited with {status} on the close path"
            );
            break;
        }
        assert!(
            Instant::now() < close_deadline,
            "the binary did not exit within the close budget"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let reopened = EdgeStore::open(db_path, identity).await;
    assert!(
        reopened.is_ok(),
        "the closed store reopens: {:?}",
        reopened.as_ref().err().map(ToString::to_string)
    );
    drop(reopened);
}

/// The real binary boots in the development data-plane mode — the
/// hub-dependent components are the development stand-ins, while the
/// embedded database, the query loopback, and the bundle server run for
/// real — and reaches the full ten-component readiness verdict: `/ready`
/// answers 200 `{"status": "ok"}` only once every gating component
/// reports up (CONTRACT §6), the orchestrator port lists all ten up, the
/// query loopback answers queries from the binary's own store, and the
/// bundle loopback serves the bundle plane's empty state. SIGTERM closes
/// in the fixed order and the process exits 0 (ADR-008); the store it
/// closed reopens on the same data directory.
#[tokio::test]
async fn binary_readiness_with_store() {
    let root = temp_root("readiness");
    let db_path = root.join("db");

    let identity = Identity::new("env-1", "acc-1");
    seed_store(&db_path, identity.clone()).await;

    let (public_port, health_port, query_port, bundle_port) =
        (free_port(), free_port(), free_port(), free_port());
    let mut child = spawn_binary(&db_path, public_port, health_port, query_port, bundle_port);

    let ready = wait_ready(&mut child, public_port).await;
    assert_eq!(ready["status"], "ok", "/ready answers ok: {ready}");

    assert_full_verdict(health_port).await;
    smoke_loopbacks(query_port, bundle_port).await;

    close_and_reopen(child, db_path, identity).await;
    let _ = std::fs::remove_dir_all(&root);
}
