//! The record-identity tests: parsing, reconstruction, the round trip,
//! and the normalization equivalences of the two observed forms.

use super::*;

#[test]
fn the_actor_numeric_style_parses_and_reconstructs() {
    let key = RecordKey::parse("actor:42");
    assert_eq!(
        key,
        RecordKey::Shaped {
            table: "actor".to_string(),
            id: RecordId::Scalar("42".to_string()),
        }
    );
    assert_eq!(key.reconstruct(), "actor:42");
}

#[test]
fn the_composite_instance_identity_carries_type_and_id() {
    let key = RecordKey::parse("instance:[document,123]");
    assert_eq!(
        key,
        RecordKey::Shaped {
            table: "instance".to_string(),
            id: RecordId::Composite(vec!["document".to_string(), "123".to_string()]),
        }
    );
    assert_eq!(key.reconstruct(), "instance:[document,123]");
}

#[test]
fn every_spelling_of_one_identity_normalizes_to_one_key() {
    let canonical = RecordKey::parse("instance:[document,123]").reconstruct();
    for spelling in [
        "instance:[ document , 123 ]",
        "instance:['document','123']",
        "instance:[\"document\",\"123\"]",
        "instance:[ document, '123' ]",
    ] {
        assert_eq!(RecordKey::parse(spelling).reconstruct(), canonical);
    }
    // The numeric id style folds to the one decimal form.
    assert_eq!(RecordKey::parse("actor:042").reconstruct(), "actor:42");
    assert_eq!(RecordKey::parse("actor: 42 ").reconstruct(), "actor:42");
}

#[test]
fn reconstruction_round_trips_every_canonical_key() {
    for key in [
        "actor:42",
        "instance:[document,123]",
        "instance:[a,b,c]",
        "instance:['a,b','[c]']",
        "instance:['']",
        "instance:[]",
        "actor:18446744073709551616",
        "actor:a_b-c.d",
        "instance:['a b']",
    ] {
        let parsed = RecordKey::parse(key);
        assert_eq!(parsed.reconstruct(), key, "the canonical key {key} must rebuild itself");
        let reparsed = RecordKey::parse(&parsed.reconstruct());
        assert_eq!(parsed, reparsed, "the round trip of {key} must be stable");
    }
}

#[test]
fn normalization_is_idempotent_for_every_key() {
    for raw in [
        "instance:[a b]",
        "instance:[ document , '123' ]",
        "actor:042",
        "actor:'stray",
        "instance:[a,'b]",
        "actor:a_b-c.d",
        "no-table",
    ] {
        let once = RecordKey::parse(raw).reconstruct();
        let twice = RecordKey::parse(&once).reconstruct();
        assert_eq!(once, twice, "normalizing {raw} twice must not move the key");
        let reparsed = RecordKey::parse(&once);
        assert_eq!(
            RecordKey::parse(raw),
            reparsed,
            "the canonical key of {raw} must carry the same identity"
        );
    }
}

#[test]
fn keys_outside_the_two_observed_forms_pass_through_verbatim() {
    for raw in [
        "",
        "no-table",
        "actor:",
        "actor: ",
        ":42",
        "in stance:[a,b]",
        "instance:[un'terminated]",
        "instance:[a,'b]",
        "actor:'stray",
        "instance:['mixed\"quotes']",
    ] {
        let key = RecordKey::parse(raw);
        assert_eq!(key, RecordKey::Verbatim(raw.to_string()), "{raw} must pass through");
        assert_eq!(key.reconstruct(), raw);
    }
}

#[test]
fn distinct_identities_never_share_one_canonical_key() {
    let keys: Vec<String> = [
        "actor:42",
        "actor:420",
        "instance:[document,42]",
        "instance:[folder,42]",
        "instance:[document,042]",
    ]
    .iter()
    .map(|raw| RecordKey::parse(raw).reconstruct())
    .collect();
    let mut sorted = keys.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), keys.len(), "every identity must keep its own key");
}

#[test]
fn the_composite_parts_never_fold_digits() {
    // The reference stores composite ids as arrays of strings, so a part
    // keeps its digits verbatim even when the scalar style would fold.
    let key = RecordKey::parse("instance:[document,042]");
    assert_eq!(
        key,
        RecordKey::Shaped {
            table: "instance".to_string(),
            id: RecordId::Composite(vec!["document".to_string(), "042".to_string()]),
        }
    );
}

// The store-level identity tests: the same composite identity binds the
// apply path, the settled checks, and the reads together.

use crate::records::RecordCache;
use edge_sync::ingest::ChangeApplier as _;
use edge_sync::types::{
    ApplyOutcome, ChangeOperation, ChangeTransaction, OperationAction, TransactionId,
};

fn op(record: &str, action: OperationAction, version: u64) -> ChangeOperation {
    ChangeOperation {
        record: record.to_string(),
        action,
        value: (action == OperationAction::Set)
            .then(|| serde_json::json!({"v": version})),
        version,
    }
}

/// One operation whose settled value carries a mark, so a tiebreak test
/// can tell which transaction won the record.
fn marked_op(record: &str, action: OperationAction, version: u64, mark: &str) -> ChangeOperation {
    ChangeOperation {
        record: record.to_string(),
        action,
        version,
        value: (action == OperationAction::Set).then(|| serde_json::json!({"winner": mark})),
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
async fn apply_and_get_preserve_the_composite_instance_identity() {
    let store = cache().await;
    let outcome = store
        .apply(&tx(
            1,
            "t1",
            vec![op("instance:[document,123]", OperationAction::Set, 100)],
        ))
        .await
        .unwrap();
    assert_eq!(outcome, ApplyOutcome::Applied);
    assert_eq!(
        store.get("instance:[document,123]").await.unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    // A different spelling of the same identity reads the same row.
    assert_eq!(
        store.get("instance:[ document , '123' ]").await.unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    // A distinct identity reads nothing: the type and the id both count.
    assert_eq!(store.get("instance:[document,124]").await.unwrap(), None);
    assert_eq!(store.get("instance:[folder,123]").await.unwrap(), None);
    assert_eq!(store.get("actor:123").await.unwrap(), None);
}

#[tokio::test]
async fn apply_and_get_preserve_the_numeric_actor_identity() {
    let store = cache().await;
    let outcome = store
        .apply(&tx(1, "t1", vec![op("actor:42", OperationAction::Set, 100)]))
        .await
        .unwrap();
    assert_eq!(outcome, ApplyOutcome::Applied);
    assert_eq!(
        store.get("actor:42").await.unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    // The numeric style folds: one decimal form per number.
    assert_eq!(
        store.get("actor:042").await.unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    // A distinct identity reads nothing.
    assert_eq!(store.get("actor:43").await.unwrap(), None);
    assert_eq!(store.get("instance:[42]").await.unwrap(), None);
}

#[tokio::test]
async fn the_settled_checks_resolve_the_composite_identity() {
    // The version classification must read the row the write landed on:
    // an older write to the same composite identity settles stale.
    let store = cache().await;
    store
        .apply(&tx(
            1,
            "t1",
            vec![op("instance:[document,123]", OperationAction::Set, 2_000)],
        ))
        .await
        .unwrap();
    let stale = store
        .apply(&tx(
            2,
            "t2",
            vec![op("instance:[document,123]", OperationAction::Set, 1_000)],
        ))
        .await
        .unwrap();
    assert_eq!(stale, ApplyOutcome::Stale);
    assert_eq!(
        store.get("instance:[document,123]").await.unwrap(),
        Some(serde_json::json!({"v": 2_000}))
    );
    // A replayed transaction settles without effect (CONTRACT §8).
    let replay = store
        .apply(&tx(
            1,
            "t1",
            vec![op("instance:[document,123]", OperationAction::Set, 2_000)],
        ))
        .await
        .unwrap();
    assert_eq!(replay, ApplyOutcome::Replayed);
    assert_eq!(
        store.get("instance:[document,123]").await.unwrap(),
        Some(serde_json::json!({"v": 2_000}))
    );
}

#[tokio::test]
async fn an_equal_version_ulid_tiebreak_lands_on_the_composite_identity() {
    const ULID_OLDER: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const ULID_NEWER: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
    let smaller = tx(
        1,
        ULID_OLDER,
        vec![marked_op(
            "instance:[document,123]",
            OperationAction::Set,
            1_000,
            "smaller",
        )],
    );
    let larger = tx(
        2,
        ULID_NEWER,
        vec![marked_op(
            "instance:[document,123]",
            OperationAction::Set,
            1_000,
            "larger",
        )],
    );
    for order in [[&smaller, &larger], [&larger, &smaller]] {
        let store = cache().await;
        store.apply(order[0]).await.unwrap();
        store.apply(order[1]).await.unwrap();
        assert_eq!(
            store.get("instance:[document,123]").await.unwrap(),
            Some(serde_json::json!({"winner": "larger"}))
        );
    }
}

#[tokio::test]
async fn a_tombstone_keeps_blocking_writes_to_the_composite_identity() {
    let store = cache().await;
    store
        .apply(&tx(
            1,
            "t1",
            vec![op("instance:[document,123]", OperationAction::Set, 10)],
        ))
        .await
        .unwrap();
    store
        .apply(&tx(
            2,
            "t2",
            vec![op("instance:[document,123]", OperationAction::Delete, 20)],
        ))
        .await
        .unwrap();
    assert_eq!(store.get("instance:[document,123]").await.unwrap(), None);
    // An older set never revives the tombstone.
    let stale_resurrection = store
        .apply(&tx(
            3,
            "t3",
            vec![op("instance:[document,123]", OperationAction::Set, 15)],
        ))
        .await
        .unwrap();
    assert_eq!(stale_resurrection, ApplyOutcome::Stale);
    assert_eq!(store.get("instance:[document,123]").await.unwrap(), None);
}

#[tokio::test]
async fn the_listing_reconstructs_the_canonical_keys() {
    let store = cache().await;
    store
        .apply(&tx(
            1,
            "t1",
            vec![
                op("instance:[ document , '123' ]", OperationAction::Set, 10),
                op("actor:042", OperationAction::Set, 20),
            ],
        ))
        .await
        .unwrap();
    let listed = store.list().await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(
        listed.get("instance:[document,123]"),
        Some(&serde_json::json!({"v": 10}))
    );
    assert_eq!(
        listed.get("actor:42"),
        Some(&serde_json::json!({"v": 20}))
    );
}

#[tokio::test]
async fn the_snapshot_import_lands_on_the_normalized_identity() {
    let store = cache().await;
    let records = vec![
        crate::records::SnapshotRecord {
            record: "instance:[ document , '123' ]".into(),
            version: 5,
            value: Some(serde_json::json!({"v": 5})),
            deleted: false,
        },
        crate::records::SnapshotRecord {
            record: "actor:042".into(),
            version: 7,
            value: Some(serde_json::json!({"v": 7})),
            deleted: false,
        },
    ];
    store.import(&records).await.unwrap();
    assert_eq!(
        store.get("instance:[document,123]").await.unwrap(),
        Some(serde_json::json!({"v": 5}))
    );
    assert_eq!(
        store.get("actor:42").await.unwrap(),
        Some(serde_json::json!({"v": 7}))
    );
}
