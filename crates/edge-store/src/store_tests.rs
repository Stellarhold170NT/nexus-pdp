//! The store-facade tests: the traits the sync path drives, the
//! generation build/swap cycle, and the retention view.

use super::*;
use edge_sync::coldstart::SnapshotEnvelope;
use edge_sync::types::{ChangeOperation, OperationAction, TransactionId};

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

#[tokio::test]
async fn the_in_memory_store_applies_and_serves() {
    let store = EdgeStore::open_in_memory().await.unwrap();
    let outcome = store
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 100)]))
        .await
        .unwrap();
    assert_eq!(outcome, ApplyOutcome::Applied);
    assert_eq!(
        store.get("actor:1").await.unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    assert_eq!(
        ChangeApplier::applied_position(&store).await.unwrap(),
        Some(1)
    );
    assert_eq!(EdgeStore::covered_through(&store).await, None);
}

#[tokio::test]
async fn the_applied_position_never_sits_behind_the_served_generation() {
    // The snapshot settles everything at or below its position; a store
    // opened on a fresh generation must report the covered position, not
    // the absence of settled transaction rows (CONTRACT §8).
    let root = crate::test_support::temp_root("position-floor");
    let identity = Identity::new("env-1", "acc-1");
    let store = EdgeStore::open(root.clone(), identity).await.unwrap();
    let generation = EdgeStore::build(
        &store,
        &envelope(
            500,
            &[SnapshotRecord {
                record: "actor:1".into(),
                version: 100,
                value: Some(serde_json::json!({"v": 100})),
                deleted: false,
            }],
        ),
    )
    .await
    .unwrap();
    EdgeStore::swap(&store, &generation).await.unwrap();
    assert_eq!(
        ChangeApplier::applied_position(&store).await.unwrap(),
        Some(500)
    );
    assert_eq!(EdgeStore::covered_through(&store).await, Some(500));
    assert_eq!(
        store.get("actor:1").await.unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    // Ingest resumes after the snapshot position: the next transaction
    // settles on the imported records.
    let outcome = store
        .apply(&tx(501, "t501", vec![op("actor:1", OperationAction::Set, 200)]))
        .await
        .unwrap();
    assert_eq!(outcome, ApplyOutcome::Applied);
    assert_eq!(
        ChangeApplier::applied_position(&store).await.unwrap(),
        Some(501)
    );
}

#[tokio::test]
async fn build_and_swap_serve_the_new_generation_and_drop_the_old() {
    let root = crate::test_support::temp_root("swap-cycle");
    let identity = Identity::new("env-1", "acc-1");
    let store = EdgeStore::open(root.clone(), identity.clone()).await.unwrap();
    let before = store.generation().await.unwrap();
    let generation = EdgeStore::build(
        &store,
        &envelope(
            42,
            &[SnapshotRecord {
                record: "actor:9".into(),
                version: 900,
                value: Some(serde_json::json!({"v": 900})),
                deleted: false,
            }],
        ),
    )
    .await
    .unwrap();
    assert_ne!(generation, before);
    EdgeStore::swap(&store, &generation).await.unwrap();
    assert_eq!(store.generation().await.unwrap(), generation);
    assert_eq!(
        store.get("actor:9").await.unwrap(),
        Some(serde_json::json!({"v": 900}))
    );
    let active = read_active(&root).unwrap().unwrap();
    assert_eq!(active.generation, generation);
    assert_eq!(active.position, 42);
    assert_eq!(active.environment, "env-1");
    // The swap cleaned the superseded generation away.
    let leftover = store.cleanup().await.unwrap();
    assert_eq!(leftover, 0);
    assert!(!generation_path(&root, &before).exists() || before == generation);
}

#[tokio::test]
async fn a_swap_refuses_a_generation_that_was_never_built() {
    let root = crate::test_support::temp_root("swap-refusal");
    let store = EdgeStore::open(root.clone(), Identity::new("env-1", "acc-1"))
        .await
        .unwrap();
    let before = store.generation().await.unwrap();
    assert!(EdgeStore::swap(&store, "gen-never").await.is_err());
    assert_eq!(store.generation().await.unwrap(), before);
    let active = read_active(&root).unwrap().unwrap();
    assert_eq!(active.generation, before);
}

#[tokio::test]
async fn the_persistent_store_reopens_on_its_active_generation() {
    let root = crate::test_support::temp_root("reopen-active");
    let identity = Identity::new("env-1", "acc-1");
    {
        let store = EdgeStore::open(root.clone(), identity).await.unwrap();
        store
            .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 100)]))
            .await
            .unwrap();
    }
    let reopened = EdgeStore::open(root.clone(), Identity::new("env-1", "acc-1"))
        .await
        .unwrap();
    assert_eq!(
        reopened.get("actor:1").await.unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    assert_eq!(
        ChangeApplier::applied_position(&reopened).await.unwrap(),
        Some(1)
    );
}

#[tokio::test]
async fn a_failed_build_leaves_the_served_generation_untouched() {
    let root = crate::test_support::temp_root("failed-build");
    let store = EdgeStore::open(root.clone(), Identity::new("env-1", "acc-1"))
        .await
        .unwrap();
    let before = store.generation().await.unwrap();
    // A malformed snapshot payload refuses the build (CONTRACT §8: no
    // serving from a partial data set).
    let bad = SnapshotEnvelope {
        position: 7,
        bundle: b"bundle".to_vec(),
        schema: serde_json::json!({}),
        database: b"{}" .to_vec(),
    };
    assert!(EdgeStore::build(&store, &bad).await.is_err());
    assert_eq!(store.generation().await.unwrap(), before);
    // The orchestrator reads the headroom from the store's volume.
    #[cfg(unix)]
    assert!(EdgeStore::free_bytes(&store).is_ok());
}

#[tokio::test]
async fn the_retention_view_never_reclaims_beyond_the_covered_position() {
    let root = crate::test_support::temp_root("retention-view");
    let store = EdgeStore::open(root.clone(), Identity::new("env-1", "acc-1"))
        .await
        .unwrap();
    // Nothing applied, nothing covered: the retention pass has no
    // horizon.
    assert_eq!(
        RetentionView::applied_position(&store).await.unwrap(),
        Some(0)
    );
    assert_eq!(
        RetentionView::covered_through(&store).await.unwrap(),
        Some(0)
    );
    // After live writes the applied position moves past the covered one.
    store
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 10)]))
        .await
        .unwrap();
    store
        .apply(&tx(2, "t2", vec![op("actor:1", OperationAction::Set, 20)]))
        .await
        .unwrap();
    assert_eq!(
        RetentionView::applied_position(&store).await.unwrap(),
        Some(2)
    );
    assert_eq!(
        RetentionView::covered_through(&store).await.unwrap(),
        Some(0)
    );
}
