//! The facts-write tests: the attribute bag follows the three wire
//! states (an absent input preserves the stored bag, an empty object
//! clears it, a supplied object replaces it), the delete clears the bag
//! and keeps the tombstone, and stale settlements never move a row or
//! its bag.

use super::*;
use crate::records::RecordCache;

/// Two transaction ULIDs where the second sorts after the first, so a
/// test can settle an older and a newer write.
const ULID_A: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const ULID_B: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
const ULID_C: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAX";

/// One settlement of an instance fact, the table the attribute bag
/// semantics belong to.
fn instance(
    id: &[String],
    ns: i64,
    tx: &str,
    attributes: Option<serde_json::Value>,
) -> FactSettlement {
    FactSettlement {
        kind: FactKind::Instance,
        id: id.to_vec(),
        last_changed_ns: ns,
        last_tx_ulid: tx.to_string(),
        attributes,
    }
}

/// One settlement of an actor fact.
fn actor(
    id: &[String],
    ns: i64,
    tx: &str,
    attributes: Option<serde_json::Value>,
) -> FactSettlement {
    FactSettlement {
        kind: FactKind::Actor,
        id: id.to_vec(),
        last_changed_ns: ns,
        last_tx_ulid: tx.to_string(),
        attributes,
    }
}

#[tokio::test]
async fn attributes_preserve_clear_replace() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let id = vec!["document".to_string(), "123".to_string()];

    // A supplied bag stores on the first write.
    store
        .set_fact(&instance(&id, 1_000, ULID_A, Some(serde_json::json!({"env": "prod"}))))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Instance, &id)
        .await
        .unwrap()
        .expect("the instance fact");
    assert_eq!(row.attributes, Some(serde_json::json!({"env": "prod"})));
    assert!(!row.is_deleted);
    assert_eq!(row.last_changed_ns, 1_000);
    assert_eq!(row.last_tx_ulid, ULID_A);

    // An absent input preserves the stored bag while the settlement
    // still moves the convergence columns.
    store
        .set_fact(&instance(&id, 2_000, ULID_B, None))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Instance, &id)
        .await
        .unwrap()
        .expect("the instance fact after the absent input");
    assert_eq!(
        row.attributes,
        Some(serde_json::json!({"env": "prod"})),
        "the absent input preserves the bag"
    );
    assert_eq!(row.last_changed_ns, 2_000);
    assert_eq!(row.last_tx_ulid, ULID_B);

    // An empty object clears the stored bag.
    store
        .set_fact(&instance(&id, 3_000, ULID_C, Some(serde_json::json!({}))))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Instance, &id)
        .await
        .unwrap()
        .expect("the instance fact after the empty object");
    assert_eq!(
        row.attributes,
        Some(serde_json::json!({})),
        "the empty object clears the bag"
    );

    // A supplied object replaces the bag wholesale: keys of the stored
    // bag the new one does not carry do not survive.
    store
        .set_fact(&instance(
            &id,
            4_000,
            ULID_A,
            Some(serde_json::json!({"env": "staging", "tier": 3})),
        ))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Instance, &id)
        .await
        .unwrap()
        .expect("the instance fact after the replacement");
    assert_eq!(
        row.attributes,
        Some(serde_json::json!({"env": "staging", "tier": 3}))
    );

    // A first write without a bag stores none at all: the optional
    // field stays absent on the fresh row.
    let bare = vec!["document".to_string(), "456".to_string()];
    store
        .set_fact(&instance(&bare, 1_000, ULID_A, None))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Instance, &bare)
        .await
        .unwrap()
        .expect("the bare instance fact");
    assert_eq!(row.attributes, None, "a write without a bag stores none");
}

#[tokio::test]
async fn the_delete_clears_the_bag_and_keeps_the_tombstone() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let id = vec!["77".to_string()];
    store
        .set_fact(&actor(
            &id,
            1_000,
            ULID_A,
            Some(serde_json::json!({"email": "a@example.com"})),
        ))
        .await
        .unwrap();

    // The delete carries no bag: the tombstone moves in place and the
    // stored bag clears with it.
    store
        .delete_fact(&actor(&id, 2_000, ULID_B, None))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Actor, &id)
        .await
        .unwrap()
        .expect("the tombstoned fact stays readable");
    assert!(row.is_deleted);
    assert_eq!(row.attributes, None, "the delete clears the bag");
    assert_eq!(row.last_changed_ns, 2_000);

    // The recreation never inherits the deleted bag.
    store
        .set_fact(&actor(&id, 3_000, ULID_C, None))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Actor, &id)
        .await
        .unwrap()
        .expect("the recreated fact");
    assert!(!row.is_deleted, "the recreation clears the tombstone");
    assert_eq!(
        row.attributes, None,
        "the recreation does not inherit the deleted bag"
    );

    // The delete of a fact that was never seen creates the tombstone
    // without a bag, so a late recreation cannot resurrect what the
    // delete settled.
    let ghost = vec!["88".to_string()];
    store
        .delete_fact(&actor(&ghost, 1_000, ULID_A, None))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Actor, &ghost)
        .await
        .unwrap()
        .expect("the delete of an unseen fact creates the tombstone");
    assert!(row.is_deleted);
    assert_eq!(row.attributes, None);
}

#[tokio::test]
async fn the_fact_settlements_follow_the_convergent_order() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let id = vec!["document".to_string(), "9".to_string()];
    // The nanosecond version decides first: a one-nanosecond step wins
    // over the earlier settlement regardless of the transaction ids, and
    // the winning absent input still preserves the stored bag.
    store
        .set_fact(&instance(&id, 1_000, ULID_B, Some(serde_json::json!({"n": 1}))))
        .await
        .unwrap();
    store
        .set_fact(&instance(&id, 1_001, ULID_A, None))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Instance, &id)
        .await
        .unwrap()
        .expect("the stepped fact");
    assert_eq!(row.attributes, Some(serde_json::json!({"n": 1})));
    assert_eq!(row.last_tx_ulid, ULID_A);

    // Equal versions break the tie on the transaction ULID, in both
    // arrival orders.
    store
        .set_fact(&instance(&id, 2_000, ULID_A, Some(serde_json::json!({"t": "a"}))))
        .await
        .unwrap();
    store
        .set_fact(&instance(&id, 2_000, ULID_B, Some(serde_json::json!({"t": "b"}))))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Instance, &id)
        .await
        .unwrap()
        .expect("the tied fact");
    assert_eq!(
        row.attributes,
        Some(serde_json::json!({"t": "b"})),
        "the later ULID wins the equal version"
    );
    store
        .set_fact(&instance(&id, 2_000, ULID_A, Some(serde_json::json!({"t": "a-again"}))))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Instance, &id)
        .await
        .unwrap()
        .expect("the tied fact after the stale arrival");
    assert_eq!(
        row.attributes,
        Some(serde_json::json!({"t": "b"})),
        "the stale equal-version write loses"
    );

    // A stale delete never tombstones a newer settlement and never
    // clears its bag.
    store
        .delete_fact(&instance(&id, 1_999, ULID_C, None))
        .await
        .unwrap();
    let row = store
        .fact(FactKind::Instance, &id)
        .await
        .unwrap()
        .expect("the fact after the stale delete");
    assert!(!row.is_deleted, "the stale delete never lands");
    assert_eq!(row.attributes, Some(serde_json::json!({"t": "b"})));
}
