//! The storage-live acceptance tests: each named test asserts its
//! behavior against the real components — a real embedded store, the real
//! loopback wiring — with synthetic local fixtures, the way the storage
//! acceptance gate names them. The remaining named tests land with the
//! storage live test suite that completes this file.

#![cfg_attr(test, allow(clippy::unwrap_used))]

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use edge_config::Secret;
use edge_query::query_router;
use edge_query::store::StoreSource;
use edge_store::relations::{RelationEndpoint, RelationKind, RelationSettlement};
use edge_store::{EdgeStore, FactKind, FactSettlement};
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
    let (status, _) = call(router.clone(), "GET", "/v1/actors/42/triples", None, "").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = call(
        router.clone(),
        "GET",
        "/v1/actors/42/triples",
        Some("Bearer wrong"),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// The actor triples carry the live assignments of the store, and the
/// related closure walks the edges the store holds; a tombstoned actor
/// and a never-settled one read as absent.
async fn the_actor_triples_carry_the_store(router: Router) {
    let (status, body) = call(
        router.clone(),
        "GET",
        "/v1/actors/42/triples",
        Some(TOKEN),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["user_key"], "42");
    assert_eq!(
        body["assigned"],
        serde_json::json!(["__tenant:t1", "document:123"])
    );
    assert_eq!(
        body["instances"],
        serde_json::json!([["document:123", "document:456", "document:789"]])
    );
    let (status, _) = call(
        router.clone(),
        "GET",
        "/v1/actors/43/triples",
        Some(TOKEN),
        "",
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = call(router, "GET", "/v1/actors/99/triples", Some(TOKEN), "").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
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
    assert_eq!(body["assignments"], serde_json::json!(["42"]));
    assert_eq!(
        body["relationships"],
        serde_json::json!([{
            "key": "parent",
            "source": "document:123",
            "target": "document:456",
        }])
    );
    assert_eq!(
        body["paths"],
        serde_json::json!([["document:123", "document:456", "document:789"]])
    );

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
    assert_eq!(body["assignments"], serde_json::json!([]));
    assert_eq!(
        body["relationships"],
        serde_json::json!([
            {
                "key": "parent",
                "source": "document:123",
                "target": "document:456",
            },
            {
                "key": "parent",
                "source": "document:456",
                "target": "document:789",
            },
        ])
    );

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
