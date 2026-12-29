//! The ingestion-mapping tests: a settled change operation lands on the
//! serving row its record key claims (the facts and the relation edges
//! the decision path reads), the convergence columns carry the
//! operation's version and transaction id, stale and replayed writes
//! move nothing, and keys outside the claimed shapes stay verbatim
//! record rows with no serving row.

use super::*;
use crate::facts::FactKind;
use crate::records::RecordCache;
use crate::relations::RelationKind;
use edge_sync::types::{ChangeOperation, ChangeTransaction, OperationAction, TransactionId};

/// One transaction of one operation.
fn tx_of(op: ChangeOperation) -> ChangeTransaction {
    ChangeTransaction {
        transaction_id: TransactionId("01ARZ3NDEKTSV4RRFFQ69G5FAV".into()),
        position: 1,
        timestamp_millis: 1_700_000_000_000,
        operations: vec![op],
    }
}

fn set_op(record: &str, value: serde_json::Value, version: u64) -> ChangeOperation {
    ChangeOperation {
        record: record.into(),
        action: OperationAction::Set,
        value: Some(value),
        version,
    }
}

fn delete_op(record: &str, version: u64) -> ChangeOperation {
    ChangeOperation {
        record: record.into(),
        action: OperationAction::Delete,
        value: None,
        version,
    }
}

#[tokio::test]
async fn an_actor_record_settles_an_actor_fact_with_its_bag() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:42", serde_json::json!({"email": "u@x.io"}), 1_000)),
    )
    .unwrap();
    let row = cache.fact(FactKind::Actor, &["42".to_string()]).unwrap().unwrap();
    assert!(!row.is_deleted);
    assert_eq!(row.attributes.unwrap(), serde_json::json!({"email": "u@x.io"}));
    assert_eq!(row.last_changed_ns, 1_000);
    assert_eq!(row.last_tx_ulid, "01ARZ3NDEKTSV4RRFFQ69G5FAV");
}

#[tokio::test]
async fn an_instance_record_settles_an_instance_fact() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op(
            "instance:[document,123]",
            serde_json::json!({"project": "p1"}),
            2_000,
        )),
    )
    .unwrap();
    let row = cache
        .fact(FactKind::Instance, &["document".to_string(), "123".to_string()])
        .unwrap()
        .unwrap();
    assert!(!row.is_deleted);
    assert_eq!(row.attributes.unwrap(), serde_json::json!({"project": "p1"}));
}

#[tokio::test]
async fn a_fact_delete_tombstones_and_the_next_write_rewrites() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:42", serde_json::json!({"email": "u@x.io"}), 1_000)),
    )
    .unwrap();
    ingest_map::settle(&cache, &tx_of(delete_op("actor:42", 2_000))).unwrap();
    let row = cache.fact(FactKind::Actor, &["42".to_string()]).unwrap().unwrap();
    assert!(row.is_deleted);
    assert!(row.attributes.is_none(), "the delete clears the stored bag");
    // A strictly newer write revives the fact.
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:42", serde_json::json!({"email": "n@x.io"}), 3_000)),
    )
    .unwrap();
    let row = cache.fact(FactKind::Actor, &["42".to_string()]).unwrap().unwrap();
    assert!(!row.is_deleted);
    assert_eq!(row.attributes.unwrap(), serde_json::json!({"email": "n@x.io"}));
}

#[tokio::test]
async fn an_absent_fact_value_preserves_the_stored_bag() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:42", serde_json::json!({"email": "u@x.io"}), 1_000)),
    )
    .unwrap();
    let mut op = set_op("actor:42", serde_json::json!(null), 2_000);
    op.value = None;
    ingest_map::settle(&cache, &tx_of(op)).unwrap();
    let row = cache.fact(FactKind::Actor, &["42".to_string()]).unwrap().unwrap();
    assert_eq!(row.attributes.unwrap(), serde_json::json!({"email": "u@x.io"}));
}

#[tokio::test]
async fn a_non_object_fact_value_is_the_schema_rejection() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    let error = ingest_map::settle(&cache, &tx_of(set_op("actor:42", serde_json::json!(7), 1_000)))
        .unwrap_err();
    assert!(error.to_string().contains("not an object"), "{error}");
    // Nothing settled: a rejected operation writes no row.
    assert!(cache.fact(FactKind::Actor, &["42".to_string()]).unwrap().is_none());
}

#[tokio::test]
async fn an_assigned_record_settles_the_edge_with_role_and_endpoints() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op(
            "assigned:[alice,document,123,admin]",
            serde_json::json!({}),
            1_000,
        )),
    )
    .unwrap();
    let edge = cache
        .relation(
            RelationKind::Assigned,
            &[
                "alice".to_string(),
                "document".to_string(),
                "123".to_string(),
                "admin".to_string(),
            ],
        )
        .unwrap()
        .unwrap();
    assert!(!edge.is_deleted);
    assert_eq!(edge.key, "admin");
    // The stored endpoints carry the identity text of the record ids.
    assert_eq!(edge.source, "actor:['alice']");
    assert_eq!(edge.target, "instance:['document', '123']");
    assert_eq!(edge.last_changed_ns, 1_000);
    // The decision path reads the edge from the actor and the instance
    // sides of the graph.
    let from_actor = cache
        .assigned_from(&RelationEndpoint {
            kind: "actor".into(),
            id: vec!["alice".to_string()],
        })
        .unwrap();
    assert_eq!(from_actor.len(), 1);
    assert_eq!(from_actor[0].target, vec!["document".to_string(), "123".to_string()]);
    let to_instance = cache
        .assigned_to(&RelationEndpoint {
            kind: "instance".into(),
            id: vec!["document".to_string(), "123".to_string()],
        })
        .unwrap();
    assert_eq!(to_instance.len(), 1);
    assert_eq!(to_instance[0].source, vec!["alice".to_string()]);
}

#[tokio::test]
async fn a_related_record_settles_the_instance_edge() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op(
            "related:[document,1,document,2,parent]",
            serde_json::json!({}),
            1_000,
        )),
    )
    .unwrap();
    let edge = cache
        .relation(
            RelationKind::Related,
            &[
                "document".to_string(),
                "1".to_string(),
                "document".to_string(),
                "2".to_string(),
                "parent".to_string(),
            ],
        )
        .unwrap()
        .unwrap();
    assert!(!edge.is_deleted);
    assert_eq!(edge.key, "parent");
    assert_eq!(edge.source, "instance:['document', '1']");
    assert_eq!(edge.target, "instance:['document', '2']");
}

#[tokio::test]
async fn an_edge_delete_tombstones_in_place() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    let record = "assigned:[alice,document,123,admin]";
    ingest_map::settle(&cache, &tx_of(set_op(record, serde_json::json!({}), 1_000))).unwrap();
    ingest_map::settle(&cache, &tx_of(delete_op(record, 2_000))).unwrap();
    let edge = cache
        .relation(
            RelationKind::Assigned,
            &[
                "alice".to_string(),
                "document".to_string(),
                "123".to_string(),
                "admin".to_string(),
            ],
        )
        .unwrap()
        .unwrap();
    assert!(edge.is_deleted);
    // The decision path reads no live edge from a tombstone.
    assert_eq!(
        cache
            .assigned_from(&RelationEndpoint {
                kind: "actor".into(),
                id: vec!["alice".to_string()],
            })
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn a_stale_serving_write_never_moves_the_row() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:42", serde_json::json!({"email": "new@x.io"}), 2_000)),
    )
    .unwrap();
    // An older transaction (a replay window or a late arrival) settles
    // without effect on the serving row.
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:42", serde_json::json!({"email": "old@x.io"}), 1_000)),
    )
    .unwrap();
    let row = cache.fact(FactKind::Actor, &["42".to_string()]).unwrap().unwrap();
    assert_eq!(row.attributes.unwrap(), serde_json::json!({"email": "new@x.io"}));
    assert_eq!(row.last_tx_ulid, "01ARZ3NDEKTSV4RRFFQ69G5FAV");
}

#[tokio::test]
async fn keys_outside_the_claimed_shapes_carry_no_serving_row() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    for record in [
        "schema:policies",
        "kv:config",
        "actor:",
        "assigned:[alice,admin]",
        "related:[document,1,parent]",
        "no-colon-at-all",
    ] {
        let outcome = ingest_map::settle(
            &cache,
            &tx_of(set_op(record, serde_json::json!({"any": "value"}), 1_000)),
        );
        assert!(outcome.is_ok(), "{record}: {outcome:?}");
    }
    // The verbatim record rows are `apply`'s concern, not `settle`'s;
    // the serving tables hold nothing for any of these keys.
    assert_eq!(cache.live_facts(FactKind::Actor).unwrap().len(), 0);
    assert_eq!(cache.live_facts(FactKind::Instance).unwrap().len(), 0);
}

#[tokio::test]
async fn one_transaction_settles_all_of_its_operations() {
    let cache = RecordCache::open_in_memory().await.unwrap();
    let tx = ChangeTransaction {
        transaction_id: TransactionId("01ARZ3NDEKTSV4RRFFQ69G5FAV".into()),
        position: 7,
        timestamp_millis: 1_700_000_000_000,
        operations: vec![
            set_op("actor:42", serde_json::json!({"email": "u@x.io"}), 1_000),
            set_op("instance:[document,123]", serde_json::json!({"env": "prod"}), 1_001),
            set_op(
                "assigned:[42,document,123,viewer]",
                serde_json::json!({}),
                1_002,
            ),
            set_op(
                "related:[document,123,document,9,parent]",
                serde_json::json!({}),
                1_003,
            ),
        ],
    };
    ingest_map::settle(&cache, &tx).unwrap();
    assert_eq!(cache.live_facts(FactKind::Actor).unwrap().len(), 1);
    // One instance fact: the related edge references document:9 as an
    // endpoint, and an edge reference never creates the endpoint fact.
    assert_eq!(cache.live_facts(FactKind::Instance).unwrap().len(), 1);
    assert_eq!(cache.assigned_from(&RelationEndpoint {
        kind: "actor".into(),
        id: vec!["42".to_string()],
    }).unwrap().len(), 1);
    assert_eq!(
        cache.related_touching(&RelationEndpoint {
            kind: "instance".into(),
            id: vec!["document".to_string(), "123".to_string()],
        })
        .unwrap()
        .len(),
        1
    );
}

#[tokio::test]
async fn the_whole_store_applies_a_change_transaction_to_both_layers() {
    // The ChangeApplier on the store: the record rows and the serving
    // rows settle in one apply, and a replay settles with no effect.
    let store = EdgeStore::open_in_memory().await.unwrap();
    let tx = tx_of(set_op("actor:42", serde_json::json!({"email": "u@x.io"}), 1_000));
    assert_eq!(store.apply(&tx).await.unwrap(), ApplyOutcome::Applied);
    assert!(store.get("actor:42").await.unwrap().is_some(), "the record row");
    assert!(
        store
            .fact(FactKind::Actor, &["42".to_string()])
            .await
            .unwrap()
            .is_some(),
        "the serving row"
    );
    // The replay carries the same transaction id and settles Replayed.
    assert_eq!(store.apply(&tx).await.unwrap(), ApplyOutcome::Replayed);
}

#[tokio::test]
async fn scalar_and_one_part_composite_spellings_settle_one_identity() {
    // The scalar and the one-part composite spelling of the same key
    // resolve to the same id parts, so they settle one row; a different
    // id part is a different identity with no normalization.
    let cache = RecordCache::open_in_memory().await.unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:42", serde_json::json!({"email": "a@x.io"}), 1_000)),
    )
    .unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:[42]", serde_json::json!({"email": "b@x.io"}), 2_000)),
    )
    .unwrap();
    let rows = cache.live_facts(FactKind::Actor).unwrap();
    assert_eq!(rows.len(), 1, "one identity, one row: {rows:?}");
    assert_eq!(rows[0].attributes.as_ref().unwrap()["email"], "b@x.io");
    // The zero-padded spelling folds to its one decimal form, the way
    // the record layer normalizes the key, so it settles the same row
    // and moves it; a different id part is a different identity.
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:042", serde_json::json!({"email": "c@x.io"}), 3_000)),
    )
    .unwrap();
    let rows = cache.live_facts(FactKind::Actor).unwrap();
    assert_eq!(rows.len(), 1, "one identity, one row: {rows:?}");
    assert_eq!(rows[0].attributes.as_ref().unwrap()["email"], "c@x.io");
}

#[tokio::test]
async fn the_claim_resolves_the_identity_the_record_layer_resolves() {
    // The serving row lands on the identity the record row sits at:
    // the quoted composite spelling and the zero-padded scalar are the
    // same identities their record rows fold to, so the decision path
    // reads them where the record layer wrote them.
    let cache = RecordCache::open_in_memory().await.unwrap();
    ingest_map::settle(
        &cache,
        &tx_of(set_op(
            "instance:[\"document\",123]",
            serde_json::json!({"env": "prod"}),
            1_000,
        )),
    )
    .unwrap();
    let row = cache
        .fact(
            FactKind::Instance,
            &["document".to_string(), "123".to_string()],
        )
        .unwrap();
    assert!(row.is_some(), "the quoted spelling missed the bare identity");
    ingest_map::settle(
        &cache,
        &tx_of(set_op("actor:042", serde_json::json!({"email": "u@x.io"}), 2_000)),
    )
    .unwrap();
    let row = cache
        .fact(FactKind::Actor, &["42".to_string()])
        .unwrap();
    assert!(row.is_some(), "the zero-padded scalar missed the folded identity");
}
