//! The record-cache tests: convergent merge, tombstones, replays, atomic
//! transactions, persistence, and the heartbeat namespace.

use super::*;
use edge_sync::types::{ChangeOperation, TransactionId};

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

async fn cache() -> RecordCache {
    RecordCache::open_in_memory().await.unwrap()
}

#[tokio::test]
async fn applies_a_new_record_and_reads_it_back() {
    let store = cache().await;
    let outcome = store
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 100)]))
        .await
        .unwrap();
    assert_eq!(outcome, ApplyOutcome::Applied);
    assert_eq!(
        store.get("actor:1").unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    assert_eq!(store.applied().unwrap(), Some(1));
}

#[tokio::test]
async fn convergent_merge_drops_older_writes() {
    let store = cache().await;
    store
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 2_000)]))
        .await
        .unwrap();
    let outcome = store
        .apply(&tx(2, "t2", vec![op("actor:1", OperationAction::Set, 1_000)]))
        .await
        .unwrap();
    assert_eq!(outcome, ApplyOutcome::Stale);
    // The strictly newer value survives an out-of-order arrival, and the
    // stream position settles past the stale write (CONTRACT §8).
    assert_eq!(
        store.get("actor:1").unwrap(),
        Some(serde_json::json!({"v": 2_000}))
    );
    assert_eq!(store.applied().unwrap(), Some(2));
}

#[tokio::test]
async fn replays_settle_without_effect() {
    let store = cache().await;
    let first = store
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 100)]))
        .await
        .unwrap();
    assert_eq!(first, ApplyOutcome::Applied);
    let replay = store
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 100)]))
        .await
        .unwrap();
    assert_eq!(replay, ApplyOutcome::Replayed);
    assert_eq!(store.applied().unwrap(), Some(1));
    assert_eq!(
        store.get("actor:1").unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
}

#[tokio::test]
async fn a_delete_becomes_a_tombstone_that_blocks_older_writes() {
    let store = cache().await;
    store
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 10)]))
        .await
        .unwrap();
    store
        .apply(&tx(2, "t2", vec![op("actor:1", OperationAction::Delete, 20)]))
        .await
        .unwrap();
    assert_eq!(store.get("actor:1").unwrap(), None);
    let stale_resurrection = store
        .apply(&tx(3, "t3", vec![op("actor:1", OperationAction::Set, 15)]))
        .await
        .unwrap();
    assert_eq!(stale_resurrection, ApplyOutcome::Stale);
    assert_eq!(store.get("actor:1").unwrap(), None);
}

#[tokio::test]
async fn a_newer_set_revives_a_tombstoned_record() {
    let store = cache().await;
    store
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 10)]))
        .await
        .unwrap();
    store
        .apply(&tx(2, "t2", vec![op("actor:1", OperationAction::Delete, 20)]))
        .await
        .unwrap();
    store
        .apply(&tx(3, "t3", vec![op("actor:1", OperationAction::Set, 30)]))
        .await
        .unwrap();
    assert_eq!(
        store.get("actor:1").unwrap(),
        Some(serde_json::json!({"v": 30}))
    );
}

#[tokio::test]
async fn the_store_transaction_is_atomic() {
    // The apply path wraps every operation of one transaction in
    // BEGIN/COMMIT; a failure in the middle must leave no partial state.
    let store = cache().await;
    let mut response = store
        .engine
        .query(
            "BEGIN TRANSACTION; \
             CREATE type::record($t, $k) SET version = 9, deleted = false, key = $k; \
             CREATE type::record($t, $k) SET version = 10; \
             COMMIT;",
        )
        .bind(("t", RECORD_TABLE))
        .bind(("k", "actor:atomic"))
        .await
        .unwrap();
    assert!(!response.take_errors().is_empty());
    assert_eq!(store.get("actor:atomic").unwrap(), None);
}

#[tokio::test]
async fn get_of_a_missing_record_is_none() {
    let store = cache().await;
    assert_eq!(store.get("actor:missing").unwrap(), None);
}

#[tokio::test]
async fn import_applies_records_with_the_merge() {
    let store = cache().await;
    let records = vec![
        SnapshotRecord {
            record: "actor:1".into(),
            version: 5,
            value: Some(serde_json::json!({"v": 5})),
            deleted: false,
        },
        SnapshotRecord {
            record: "actor:1".into(),
            version: 9,
            value: Some(serde_json::json!({"v": 9})),
            deleted: false,
        },
        SnapshotRecord {
            record: "actor:2".into(),
            version: 7,
            value: None,
            deleted: true,
        },
    ];
    store.import(&records).unwrap();
    // Within one payload the convergent merge keeps the newest version.
    assert_eq!(
        store.get("actor:1").unwrap(),
        Some(serde_json::json!({"v": 9}))
    );
    // A tombstone in the payload stays a tombstone.
    assert_eq!(store.get("actor:2").unwrap(), None);
    // A live write older than an imported tombstone never revives it.
    let outcome = store
        .apply(&tx(1, "t1", vec![op("actor:2", OperationAction::Set, 6)]))
        .await
        .unwrap();
    assert_eq!(outcome, ApplyOutcome::Stale);
}

#[tokio::test]
async fn the_persistent_cache_survives_a_reopen() {
    let root = crate::test_support::temp_root("persistent-cache");
    let dir = root.join("gen");
    {
        let store = RecordCache::open_at(&dir).await.unwrap();
        store
            .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 100)]))
            .await
            .unwrap();
    }
    let reopened = RecordCache::open_at(&dir).await.unwrap();
    assert_eq!(reopened.applied().unwrap(), Some(1));
    assert_eq!(
        reopened.get("actor:1").unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    // A replay after the reopen still carries no effect.
    let replay = reopened
        .apply(&tx(1, "t1", vec![op("actor:1", OperationAction::Set, 100)]))
        .await
        .unwrap();
    assert_eq!(replay, ApplyOutcome::Replayed);
}

#[tokio::test]
async fn the_heartbeat_lives_in_its_own_namespace() {
    let store = cache().await;
    store.write_heartbeat().unwrap();
    // The record data namespace holds no heartbeat rows.
    assert!(store.list().unwrap().is_empty());
    // The heartbeat namespace holds the row.
    let heartbeat = store.heartbeat_client().unwrap();
    let mut response = heartbeat.query("SELECT VALUE at FROM heartbeat;").await.unwrap();
    let rows: Vec<serde_json::Value> = response.take(0).unwrap();
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn listings_skip_tombstones_and_carry_the_values() {
    let store = cache().await;
    store
        .apply(&tx(1, "t1", vec![
            op("actor:1", OperationAction::Set, 10),
            op("actor:2", OperationAction::Set, 20),
        ]))
        .await
        .unwrap();
    store
        .apply(&tx(2, "t2", vec![op("actor:2", OperationAction::Delete, 30)]))
        .await
        .unwrap();
    let listed = store.list().unwrap();
    assert_eq!(
        listed.get("actor:1"),
        Some(&serde_json::json!({"v": 10}))
    );
    assert!(!listed.contains_key("actor:2"));
}

const ULID_OLDER: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const ULID_NEWER: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

/// One operation whose settled value carries a mark, so a tiebreak test
/// can tell which transaction won the record.
fn marked_op(action: OperationAction, version: u64, mark: &str) -> ChangeOperation {
    ChangeOperation {
        record: "actor:1".into(),
        version,
        action,
        value: (action == OperationAction::Set).then(|| serde_json::json!({"winner": mark})),
    }
}

/// Applies two transactions in one arrival order; every arrival order
/// must converge on the same settled record (CONTRACT §8).
async fn converge(first: &ChangeTransaction, second: &ChangeTransaction) -> RecordCache {
    let store = cache().await;
    store.apply(first).await.unwrap();
    store.apply(second).await.unwrap();
    store
}

#[tokio::test]
async fn an_equal_version_tie_settles_on_the_larger_transaction_ulid() {
    let smaller = tx(1, ULID_OLDER, vec![marked_op(OperationAction::Set, 1_000, "smaller")]);
    let larger = tx(2, ULID_NEWER, vec![marked_op(OperationAction::Set, 1_000, "larger")]);
    for order in [[&smaller, &larger], [&larger, &smaller]] {
        let store = converge(order[0], order[1]).await;
        assert_eq!(
            store.get("actor:1").unwrap(),
            Some(serde_json::json!({"winner": "larger"}))
        );
    }
    // The losing direction settles as stale without touching the record.
    let store = cache().await;
    store.apply(&larger).await.unwrap();
    let outcome = store.apply(&smaller).await.unwrap();
    assert_eq!(outcome, ApplyOutcome::Stale);
    assert_eq!(
        store.get("actor:1").unwrap(),
        Some(serde_json::json!({"winner": "larger"}))
    );
}

#[tokio::test]
async fn an_equal_version_delete_with_a_larger_ulid_wins_and_blocks() {
    let set = tx(1, ULID_OLDER, vec![marked_op(OperationAction::Set, 1_000, "set")]);
    let delete = tx(2, ULID_NEWER, vec![marked_op(OperationAction::Delete, 1_000, "delete")]);
    for order in [[&set, &delete], [&delete, &set]] {
        let store = converge(order[0], order[1]).await;
        assert_eq!(store.get("actor:1").unwrap(), None);
    }
}

#[tokio::test]
async fn an_equal_version_set_with_a_larger_ulid_revives_a_tombstone() {
    let delete = tx(1, ULID_OLDER, vec![marked_op(OperationAction::Delete, 1_000, "delete")]);
    let set = tx(2, ULID_NEWER, vec![marked_op(OperationAction::Set, 1_000, "revived")]);
    for order in [[&delete, &set], [&set, &delete]] {
        let store = converge(order[0], order[1]).await;
        assert_eq!(
            store.get("actor:1").unwrap(),
            Some(serde_json::json!({"winner": "revived"}))
        );
    }
}

#[tokio::test]
async fn a_higher_nanosecond_version_outranks_a_larger_ulid() {
    let higher_ns = tx(2, ULID_OLDER, vec![marked_op(OperationAction::Set, 1_001, "higher-ns")]);
    let larger_ulid = tx(1, ULID_NEWER, vec![marked_op(OperationAction::Set, 1_000, "larger-ulid")]);
    for order in [[&higher_ns, &larger_ulid], [&larger_ulid, &higher_ns]] {
        let store = converge(order[0], order[1]).await;
        assert_eq!(
            store.get("actor:1").unwrap(),
            Some(serde_json::json!({"winner": "higher-ns"}))
        );
    }
}

/// Holds the only worker of an engine's runtime for a while, the way an
/// engine stuck in a system call does.
const STUCK: Duration = Duration::from_secs(45);

/// A configuration that fails on an engine whose runtime is stuck: the
/// refusal still comes back within the close bound.
#[tokio::test]
async fn a_refused_configuration_does_not_wait_for_a_stuck_engine() {
    let started = std::time::Instant::now();
    let refused = open_on_deep_stack(
        async {
            let engine = Surreal::new::<Mem>(()).await.unwrap();
            engine.shutdown().await.unwrap();
            tokio::spawn(async { std::thread::sleep(STUCK) });
            Ok(engine)
        },
        "test",
    )
    .await;
    assert!(refused.is_err(), "a closed engine was configured");
    let took = started.elapsed();
    assert!(took + Duration::from_secs(10) < STUCK, "it took {took:?}");
}

/// A close thread that cannot start is an error. It must not end the
/// engine's runtime right here, which panics inside an async context.
#[tokio::test]
async fn a_close_thread_that_does_not_start_is_an_error() {
    let mut cache = cache().await;
    let impossible = std::thread::Builder::new().stack_size(1 << 60);
    let refused = cache.shut_down(CLOSE_BUDGET, impossible).unwrap_err();
    assert!(refused.to_string().contains("did not start"), "{refused}");
    drop(cache);
}

/// A lock this process holds itself is not blamed on another one alone.
#[tokio::test]
async fn a_locked_directory_names_both_possible_holders() {
    let dir = crate::test_support::temp_root("locked-here");
    let cache = RecordCache::open_at(&dir).await.unwrap();
    let refused = open_on_deep_stack(open_kv_with_lock_retry(dir, Duration::ZERO), "test").await;
    let Err(refused) = refused else {
        panic!("one directory opened twice");
    };
    let refused = refused.to_string();
    assert!(refused.contains("this process has not finished closing"), "{refused}");
    cache.close().await.unwrap();
}
