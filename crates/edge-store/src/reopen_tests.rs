//! The reopen tests: the state-survival path of the persistent store.
//! The schema boot re-runs additively on every open (the facts and
//! relation tables of the embedded migrations), so a reopen must keep
//! every settled row, its convergence guards, and the stream positions
//! the volume holds; and a reopen onto a lost generation must refuse
//! rather than fabricate an empty database on the settled path.

use super::*;
use edge_sync::types::{ChangeOperation, OperationAction, TransactionId};

/// Transaction ULIDs in sort order, so tests can settle an older and a
/// newer write.
const ULID_A: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const ULID_B: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
const ULID_C: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAX";
const ULID_D: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAY";

/// The composite id of the assignment edge the tests settle.
fn edge_id() -> Vec<String> {
    vec!["env".into(), "edge-1".into()]
}

fn op(record: &str, action: OperationAction, version: u64) -> ChangeOperation {
    ChangeOperation {
        record: record.to_string(),
        action,
        value: (action == OperationAction::Set)
            .then(|| serde_json::json!({"v": version})),
        version,
    }
}

fn tx(position: u64, id: &str, ops: Vec<ChangeOperation>) -> ChangeTransaction {
    ChangeTransaction {
        transaction_id: TransactionId(id.to_string()),
        position,
        timestamp_millis: 1_700_000_000_000 + position.cast_signed(),
        operations: ops,
    }
}

fn envelope(position: u64, records: &[SnapshotRecord]) -> SnapshotEnvelope {
    SnapshotEnvelope {
        position,
        bundle: b"rego bundle".to_vec(),
        schema: serde_json::json!({"actor": {"name": "string"}}),
        database: serde_json::to_vec(&records.to_vec()).unwrap(),
    }
}

fn fact(
    kind: FactKind,
    id: &[&str],
    ns: i64,
    tx: &str,
    bag: Option<serde_json::Value>,
) -> FactSettlement {
    FactSettlement {
        kind,
        id: id.iter().map(|part| (*part).to_string()).collect(),
        last_changed_ns: ns,
        last_tx_ulid: tx.to_string(),
        attributes: bag,
    }
}

/// Settles the facts graph on `store`: an actor, an instance, the
/// assignment edge between them, and one sync-table record.
async fn settle_the_facts_graph(store: &EdgeStore) {
    store
        .set_fact(&fact(
            FactKind::Actor,
            &["42"],
            1_000,
            ULID_A,
            Some(serde_json::json!({"team": "core"})),
        ))
        .await
        .unwrap();
    store
        .set_fact(&fact(
            FactKind::Instance,
            &["document", "123"],
            1_100,
            ULID_B,
            Some(serde_json::json!({"status": "draft"})),
        ))
        .await
        .unwrap();
    store
        .set_relation(&RelationSettlement {
            kind: RelationKind::Assigned,
            edge_id: edge_id(),
            key: "owner".into(),
            source: RelationEndpoint::new("actor", &["42"]),
            target: RelationEndpoint::new("instance", &["document", "123"]),
            last_changed_ns: 2_000,
            last_tx_ulid: ULID_C.into(),
        })
        .await
        .unwrap();
    store
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 100)]))
        .await
        .unwrap();
}

/// The actor row the facts graph settled.
fn settled_actor_row() -> FactRow {
    FactRow {
        is_deleted: false,
        attributes: Some(serde_json::json!({"team": "core"})),
        last_changed_ns: 1_000,
        last_tx_ulid: ULID_A.to_string(),
    }
}

/// The instance row the facts graph settled.
fn settled_instance_row() -> FactRow {
    FactRow {
        is_deleted: false,
        attributes: Some(serde_json::json!({"status": "draft"})),
        last_changed_ns: 1_100,
        last_tx_ulid: ULID_B.to_string(),
    }
}

#[tokio::test]
async fn migration_reopen() {
    let root = crate::test_support::temp_root("migration-reopen");
    let identity = Identity::new("env-1", "acc-1");
    {
        let store = EdgeStore::open(root.clone(), identity.clone()).await.unwrap();
        settle_the_facts_graph(&store).await;
    }
    // The reopen: the schema boot runs its additive definitions over the
    // existing database, which must keep its tables, its fields and its
    // rows (CONTRACT §8).
    let reopened = EdgeStore::open(root.clone(), identity).await.unwrap();
    assert_eq!(
        reopened
            .fact(FactKind::Actor, &["42".to_string()])
            .await
            .unwrap(),
        Some(settled_actor_row()),
        "the actor fact loses its settled state across the reopen"
    );
    assert_eq!(
        reopened
            .fact(
                FactKind::Instance,
                &["document".to_string(), "123".to_string()]
            )
            .await
            .unwrap(),
        Some(settled_instance_row()),
        "the instance fact loses its settled state across the reopen"
    );
    let edge = reopened
        .relation(RelationKind::Assigned, &edge_id())
        .await
        .unwrap()
        .expect("the assignment edge loses its row across the reopen");
    assert_eq!(edge.key, "owner");
    assert!(!edge.is_deleted);
    assert_eq!(edge.last_changed_ns, 2_000);
    assert_eq!(edge.last_tx_ulid, ULID_C);
    assert!(edge.source.starts_with("actor"), "source: {}", edge.source);
    assert!(
        edge.target.starts_with("instance") && edge.target.contains("123"),
        "target: {}",
        edge.target
    );
    assert_eq!(
        reopened.get("actor:1").await.unwrap(),
        Some(serde_json::json!({"v": 100})),
        "the sync-table record loses its value across the reopen"
    );
    assert_eq!(
        ChangeApplier::applied_position(&reopened).await.unwrap(),
        Some(1)
    );
    // The convergence guards survived the boot: a stale settlement never
    // moves a row after the reopen, and a newer one still lands.
    reopened
        .set_fact(&fact(
            FactKind::Actor,
            &["42"],
            999,
            ULID_D,
            Some(serde_json::json!({"team": "stale"})),
        ))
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
        .set_fact(&fact(
            FactKind::Actor,
            &["42"],
            3_000,
            ULID_D,
            Some(serde_json::json!({"team": "newer"})),
        ))
        .await
        .unwrap();
    let actor = reopened
        .fact(FactKind::Actor, &["42".to_string()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actor.last_changed_ns, 3_000);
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

/// Builds a snapshot generation at `root`, swaps it in, and lands live
/// work on top; returns the generation the swap served.
async fn build_serve_then_work(root: &std::path::Path, identity: &Identity) -> String {
    let store = EdgeStore::open(root.to_path_buf(), identity.clone()).await.unwrap();
    let generation = EdgeStore::build(&store, &envelope(500, &snapshot_payload()))
        .await
        .unwrap();
    EdgeStore::swap(&store, &generation).await.unwrap();
    store
        .apply(&tx(
            501,
            "t501",
            vec![op("actor:1", OperationAction::Set, 2_000)],
        ))
        .await
        .unwrap();
    store
        .apply(&tx(
            502,
            "t502",
            vec![op("actor:2", OperationAction::Set, 1_500)],
        ))
        .await
        .unwrap();
    generation
}

#[tokio::test]
async fn snapshot_replay_restart() {
    let root = crate::test_support::temp_root("snapshot-replay-restart");
    let identity = Identity::new("env-1", "acc-1");
    let generation = build_serve_then_work(&root, &identity).await;
    // The restart: the store resumes on the generation the marker named,
    // with the covered position and the settled ledger of the pre-restart
    // process.
    let reopened = EdgeStore::open(root.clone(), identity).await.unwrap();
    assert_eq!(
        reopened.generation().await.unwrap(),
        generation,
        "the restart did not resume the swapped generation"
    );
    assert_eq!(
        EdgeStore::covered_through(&reopened).await,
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
    assert_eq!(
        reopened.get("actor:2").await.unwrap(),
        Some(serde_json::json!({"v": 1500}))
    );
    assert_eq!(
        reopened.get("instance:9").await.unwrap(),
        None,
        "the snapshot tombstone stopped holding across the restart"
    );
    replay_after_restart(&reopened).await;
}

/// Redelivers the window against the restarted store: the covered and
/// superseded transactions settle without effect, the transactions
/// settled before the restart replay from the ledger, and nothing moves;
/// then the live path still takes new work.
async fn replay_after_restart(reopened: &EdgeStore) {
    let redelivered = [
        (499, "t499", 900, ApplyOutcome::Stale),
        (500, "t500", 1_000, ApplyOutcome::Stale),
        (501, "t501", 2_000, ApplyOutcome::Replayed),
    ];
    for (position, id, version, expected) in redelivered {
        let outcome = reopened
            .apply(&tx(
                position,
                id,
                vec![op("actor:1", OperationAction::Set, version)],
            ))
            .await
            .unwrap();
        assert_eq!(outcome, expected, "the {id} redelivery was re-applied");
    }
    assert_eq!(
        ChangeApplier::applied_position(reopened).await.unwrap(),
        Some(502),
        "the replay moved the applied position backwards"
    );
    assert_eq!(
        reopened.get("actor:1").await.unwrap(),
        Some(serde_json::json!({"v": 2000})),
        "the replay moved a settled value"
    );
    assert_eq!(
        reopened
            .apply(&tx(
                503,
                "t503",
                vec![op("actor:3", OperationAction::Set, 3_000)]
            ))
            .await
            .unwrap(),
        ApplyOutcome::Applied
    );
    assert_eq!(
        reopened.get("actor:3").await.unwrap(),
        Some(serde_json::json!({"v": 3000}))
    );
}

#[tokio::test]
async fn a_reopen_refuses_a_lost_active_generation() {
    let root = crate::test_support::temp_root("reopen-lost-generation");
    let identity = Identity::new("env-1", "acc-1");
    {
        let store = EdgeStore::open(root.clone(), identity).await.unwrap();
        store
            .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 100)]))
            .await
            .unwrap();
    }
    // The generation directory the marker names is gone; the reopen must
    // refuse instead of fabricating an empty database on its path.
    std::fs::remove_dir_all(root.join(GENERATIONS_DIR).join("gen-boot")).unwrap();
    let Err(refused) = EdgeStore::open(root.clone(), Identity::new("env-1", "acc-1")).await
    else {
        panic!("a reopen onto a lost generation served an empty store");
    };
    assert!(
        refused.to_string().contains("gen-boot"),
        "the refusal should name the lost generation: {refused}"
    );
    // The marker survives the refusal, so a later boot can cold-start
    // from a snapshot instead of serving the volume as it stands.
    let marker = read_active(&root).unwrap().expect("the marker was removed");
    assert_eq!(marker.generation, "gen-boot");
}
