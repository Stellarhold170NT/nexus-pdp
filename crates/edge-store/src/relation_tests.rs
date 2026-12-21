//! The relation-storage tests: the assigned and related edges roundtrip
//! at their composite ids, deletes tombstone in place, a newer write
//! recreates a deleted edge on the same id, and stale settlements never
//! move a row.

use super::*;
use crate::records::RecordCache;
use crate::test_support::temp_root;

/// Two transaction ULIDs where the second sorts after the first, so a
/// test can settle an older and a newer write.
const ULID_A: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const ULID_B: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
const ULID_C: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAX";

/// The actor endpoint of an assignment edge.
fn actor() -> RelationEndpoint {
    RelationEndpoint::new("actor", &["42"])
}

/// The instance endpoint of an assignment edge.
fn instance() -> RelationEndpoint {
    RelationEndpoint::new("instance", &["document", "123"])
}

/// A second instance endpoint for instance-to-instance edges.
fn other_instance() -> RelationEndpoint {
    RelationEndpoint::new("instance", &["document", "456"])
}

/// One settlement of an assigned edge from the actor to the instance.
fn assignment(edge_id: Vec<String>, key: &str, ns: i64, tx: &str) -> RelationSettlement {
    RelationSettlement {
        kind: RelationKind::Assigned,
        edge_id,
        key: key.to_string(),
        source: actor(),
        target: instance(),
        last_changed_ns: ns,
        last_tx_ulid: tx.to_string(),
    }
}

/// One settlement of a related edge between the two instances.
fn relation_between(edge_id: Vec<String>, key: &str, ns: i64, tx: &str) -> RelationSettlement {
    RelationSettlement {
        kind: RelationKind::Related,
        edge_id,
        key: key.to_string(),
        source: instance(),
        target: other_instance(),
        last_changed_ns: ns,
        last_tx_ulid: tx.to_string(),
    }
}

/// The edge ids of one relation table, to check the row count and the
/// identity of what landed.
async fn edge_ids(store: &RecordCache, kind: RelationKind) -> Vec<String> {
    let client = store.facts_client().await.unwrap();
    let mut response = client
        .query("SELECT VALUE id FROM type::table($table);")
        .bind(("table", kind.table()))
        .await
        .unwrap();
    let ids: Vec<Value> = response.take(0).unwrap();
    ids.into_iter()
        .map(|id| id.into_json_value().to_string())
        .collect()
}

#[tokio::test]
async fn assignment_roundtrip() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let edge_id = vec!["acme".into(), "edge-1".into()];
    store
        .set_relation(&assignment(edge_id.clone(), "admin", 1_000, ULID_A))
        .await
        .unwrap();
    let edge = store
        .relation(RelationKind::Assigned, &edge_id)
        .await
        .unwrap()
        .expect("the assigned edge roundtrips");
    assert_eq!(edge.key, "admin");
    assert!(!edge.is_deleted);
    assert_eq!(edge.last_changed_ns, 1_000);
    assert_eq!(edge.last_tx_ulid, ULID_A);
    assert!(edge.source.starts_with("actor"), "source: {}", edge.source);
    assert!(
        edge.target.starts_with("instance"),
        "target: {}",
        edge.target
    );
    // The composite edge id is the identity: exactly one row sits at it.
    assert_eq!(edge_ids(&store, RelationKind::Assigned).await.len(), 1);

    // A second assignment with the same endpoints but a different key
    // stays a distinct row: the key rides the edge, the id separates.
    let second_id = vec!["acme".into(), "edge-2".into()];
    store
        .set_relation(&assignment(second_id.clone(), "viewer", 1_100, ULID_A))
        .await
        .unwrap();
    let second = store
        .relation(RelationKind::Assigned, &second_id)
        .await
        .unwrap()
        .expect("the second assigned edge");
    assert_eq!(second.key, "viewer");
    assert_eq!(edge_ids(&store, RelationKind::Assigned).await.len(), 2);
}

#[tokio::test]
async fn related_roundtrip() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let edge_id = vec!["tenant-a".into(), "rel-1".into()];
    store
        .set_relation(&relation_between(edge_id.clone(), "parent", 2_000, ULID_B))
        .await
        .unwrap();
    let edge = store
        .relation(RelationKind::Related, &edge_id)
        .await
        .unwrap()
        .expect("the related edge roundtrips");
    assert_eq!(edge.key, "parent");
    assert!(!edge.is_deleted);
    assert_eq!(edge.last_changed_ns, 2_000);
    assert_eq!(edge.last_tx_ulid, ULID_B);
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
    assert_eq!(edge_ids(&store, RelationKind::Related).await.len(), 1);

    // The direction is part of the table declaration: an assigned edge
    // only goes from an actor to an instance, and a related edge only
    // between instances. The mismatched write fails and lands nothing.
    let mut mismatch = assignment(vec!["acme".into(), "wrong".into()], "admin", 2_100, ULID_B);
    std::mem::swap(&mut mismatch.source, &mut mismatch.target);
    assert!(
        store.set_relation(&mismatch).await.is_err(),
        "assigned rejects an instance source"
    );
    let mut mismatch = relation_between(vec!["tenant-a".into(), "wrong".into()], "parent", 2_200, ULID_B);
    mismatch.source = actor();
    assert!(
        store.set_relation(&mismatch).await.is_err(),
        "related rejects an actor source"
    );
    assert_eq!(edge_ids(&store, RelationKind::Assigned).await.len(), 0);
    assert_eq!(edge_ids(&store, RelationKind::Related).await.len(), 1);
}

#[tokio::test]
async fn relation_recreate_after_delete() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let edge_id = vec!["acme".into(), "edge-1".into()];
    store
        .set_relation(&assignment(edge_id.clone(), "admin", 1_000, ULID_A))
        .await
        .unwrap();

    // The delete tombstones the row in place: the flag moves, the row
    // stays, the relation key stays.
    store
        .delete_relation(&assignment(edge_id.clone(), "admin", 2_000, ULID_B))
        .await
        .unwrap();
    let edge = store
        .relation(RelationKind::Assigned, &edge_id)
        .await
        .unwrap()
        .expect("the tombstoned edge stays readable");
    assert!(edge.is_deleted);
    assert_eq!(edge.last_changed_ns, 2_000);
    assert_eq!(edge.last_tx_ulid, ULID_B);
    assert_eq!(edge.key, "admin");
    assert_eq!(edge_ids(&store, RelationKind::Assigned).await.len(), 1);

    // The recreation settles on the same composite id: the tombstone
    // clears, no second row appears.
    store
        .set_relation(&assignment(edge_id.clone(), "admin", 3_000, ULID_C))
        .await
        .unwrap();
    let edge = store
        .relation(RelationKind::Assigned, &edge_id)
        .await
        .unwrap()
        .expect("the recreated edge");
    assert!(!edge.is_deleted, "the recreation clears the tombstone");
    assert_eq!(edge.last_changed_ns, 3_000);
    assert_eq!(edge.last_tx_ulid, ULID_C);
    assert_eq!(edge_ids(&store, RelationKind::Assigned).await.len(), 1);

    // The delete of an edge that was never seen creates the tombstone,
    // so a late recreation cannot resurrect what the delete settled.
    let ghost_id = vec!["acme".into(), "ghost".into()];
    store
        .delete_relation(&assignment(ghost_id.clone(), "admin", 4_000, ULID_C))
        .await
        .unwrap();
    let ghost = store
        .relation(RelationKind::Assigned, &ghost_id)
        .await
        .unwrap()
        .expect("the delete of an unseen edge creates the tombstone");
    assert!(ghost.is_deleted);
    assert_eq!(ghost.last_changed_ns, 4_000);
    store
        .set_relation(&assignment(ghost_id.clone(), "admin", 3_500, ULID_B))
        .await
        .unwrap();
    let ghost = store
        .relation(RelationKind::Assigned, &ghost_id)
        .await
        .unwrap()
        .expect("the stale recreation reads the tombstone");
    assert!(ghost.is_deleted, "the stale recreation stays deleted");
    assert_eq!(ghost.last_changed_ns, 4_000);
}

#[tokio::test]
async fn relation_settlements_follow_the_convergent_order() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let edge_id = vec!["acme".into(), "edge-1".into()];
    // The nanosecond version decides first: a one-nanosecond step wins
    // over the earlier settlement regardless of the transaction ids.
    store
        .set_relation(&assignment(edge_id.clone(), "older", 1_000, ULID_B))
        .await
        .unwrap();
    store
        .set_relation(&assignment(edge_id.clone(), "newer", 1_001, ULID_A))
        .await
        .unwrap();
    let edge = store
        .relation(RelationKind::Assigned, &edge_id)
        .await
        .unwrap()
        .expect("the stepped edge");
    assert_eq!(edge.key, "newer");
    assert_eq!(edge.last_tx_ulid, ULID_A);

    // Equal versions break the tie on the transaction ULID, in both
    // arrival orders.
    store
        .set_relation(&assignment(edge_id.clone(), "tie-a", 2_000, ULID_A))
        .await
        .unwrap();
    store
        .set_relation(&assignment(edge_id.clone(), "tie-b", 2_000, ULID_B))
        .await
        .unwrap();
    let edge = store
        .relation(RelationKind::Assigned, &edge_id)
        .await
        .unwrap()
        .expect("the tied edge");
    assert_eq!(edge.key, "tie-b", "the later ULID wins the equal version");

    store
        .set_relation(&assignment(edge_id.clone(), "tie-a-again", 2_000, ULID_A))
        .await
        .unwrap();
    let edge = store
        .relation(RelationKind::Assigned, &edge_id)
        .await
        .unwrap()
        .expect("the tied edge after the stale arrival");
    assert_eq!(edge.key, "tie-b", "the stale equal-version write loses");

    // A stale delete never tombstones a newer settlement.
    store
        .delete_relation(&assignment(edge_id.clone(), "stale-delete", 1_999, ULID_C))
        .await
        .unwrap();
    let edge = store
        .relation(RelationKind::Assigned, &edge_id)
        .await
        .unwrap()
        .expect("the edge after the stale delete");
    assert!(!edge.is_deleted, "the stale delete never lands");
    assert_eq!(edge.key, "tie-b");
}

#[tokio::test]
async fn the_relation_tables_reopen_with_their_edges() {
    let root = temp_root("relation-storage");
    let dir = root.join("gen");
    let edge_id = vec!["acme".into(), "edge-1".into()];
    let gone_id = vec!["acme".into(), "gone".into()];
    {
        let store = RecordCache::open_at(&dir).await.unwrap();
        store
            .set_relation(&assignment(edge_id.clone(), "admin", 1_000, ULID_A))
            .await
            .unwrap();
        store
            .delete_relation(&assignment(gone_id.clone(), "admin", 1_100, ULID_B))
            .await
            .unwrap();
    }
    // The reopen re-runs the same additive DDL against a database that
    // already holds the tables: no error, no drop, the edges survive
    // with their tombstone state.
    let reopened = RecordCache::open_at(&dir).await.unwrap();
    let edge = reopened
        .relation(RelationKind::Assigned, &edge_id)
        .await
        .unwrap()
        .expect("the edge survives the reopen");
    assert!(!edge.is_deleted);
    assert_eq!(edge.key, "admin");
    let gone = reopened
        .relation(RelationKind::Assigned, &gone_id)
        .await
        .unwrap()
        .expect("the tombstone survives the reopen");
    assert!(gone.is_deleted);
    assert_eq!(gone.last_changed_ns, 1_100);

    // The store serves the edges through the same surface after the
    // reopen, and the sync path keeps working beside them.
    reopened
        .set_relation(&relation_between(
            vec!["tenant-a".into(), "rel-1".into()],
            "parent",
            1_200,
            ULID_C,
        ))
        .await
        .unwrap();
    let related = reopened
        .relation(RelationKind::Related, &["tenant-a".into(), "rel-1".into()])
        .await
        .unwrap()
        .expect("the related edge after the reopen");
    assert!(!related.is_deleted);
    assert_eq!(related.key, "parent");
}
