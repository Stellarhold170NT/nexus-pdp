use super::*;
use crate::relations::RelationSettlement;
use crate::{EdgeStore, FactSettlement, Identity};

const TX: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

fn id(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|part| (*part).to_string()).collect()
}

fn fact(kind: FactKind, parts: &[&str], version: i64) -> FactSettlement {
    FactSettlement {
        kind,
        id: id(parts),
        last_changed_ns: version,
        last_tx_ulid: TX.into(),
        attributes: None,
    }
}

fn edge(
    kind: RelationKind,
    key: &str,
    source: &[&str],
    target: &[&str],
    version: i64,
) -> RelationSettlement {
    let from = match kind {
        RelationKind::Assigned => "actor",
        RelationKind::Related => "instance",
    };
    RelationSettlement {
        kind,
        edge_id: [id(source), id(target), id(&[key])].concat(),
        key: key.into(),
        source: RelationEndpoint::new(from, source),
        target: RelationEndpoint::new("instance", target),
        last_changed_ns: version,
        last_tx_ulid: TX.into(),
    }
}

/// The edges as `source key target` lines.
fn lines(edges: Vec<RelationTriple>) -> Vec<String> {
    let mut lines: Vec<String> = edges
        .into_iter()
        .map(|e| format!("{} {} {}", e.source.join(":"), e.key, e.target.join(":")))
        .collect();
    lines.sort();
    lines
}

/// `t1` holds `f`, `f` is the parent of `1` and `2`, and `a` edits `f`.
/// The rows of the tenant and of `2` are missing.
async fn seeded(store: &EdgeStore) {
    store
        .set_fact(&fact(FactKind::Actor, &["a"], 1))
        .await
        .unwrap();
    store
        .set_fact(&fact(FactKind::Instance, &["folder", "f"], 1))
        .await
        .unwrap();
    store
        .set_fact(&fact(FactKind::Instance, &["doc", "1"], 1))
        .await
        .unwrap();
    store
        .delete_fact(&fact(FactKind::Instance, &["doc", "3"], 1))
        .await
        .unwrap();
    for (key, source, target) in [
        ("holds", ["__tenant", "t1"], ["folder", "f"]),
        ("parent", ["folder", "f"], ["doc", "1"]),
        ("parent", ["folder", "f"], ["doc", "2"]),
        ("other", ["folder", "g"], ["doc", "1"]),
    ] {
        let edge = edge(RelationKind::Related, key, &source, &target, 1);
        store.set_relation(&edge).await.unwrap();
    }
    let role = edge(
        RelationKind::Assigned,
        "editor",
        &["a"],
        &["folder", "f"],
        1,
    );
    store.set_relation(&role).await.unwrap();
}

#[tokio::test]
async fn a_read_takes_many_records_and_either_end() {
    let store = EdgeStore::open_in_memory().await.unwrap();
    seeded(&store).await;
    let snapshot = store.graph_snapshot().await.unwrap();
    let read = |kind, end, ids: &[&[&str]], far| {
        let ids: Vec<_> = ids.iter().map(|parts| id(parts)).collect();
        lines(snapshot.edges(kind, end, &ids, far).unwrap())
    };
    let related = RelationKind::Related;
    assert_eq!(
        read(
            related,
            EdgeEnd::Source,
            &[&["folder", "f"], &["folder", "g"]],
            None
        ),
        [
            "folder:f parent doc:1",
            "folder:f parent doc:2",
            "folder:g other doc:1"
        ]
    );
    // Neither the tenant nor `2` has a row; their edges are there.
    assert_eq!(
        read(related, EdgeEnd::Source, &[&["__tenant", "t1"]], None),
        ["__tenant:t1 holds folder:f"]
    );
    assert_eq!(
        read(
            related,
            EdgeEnd::Target,
            &[&["doc", "2"], &["doc", "none"]],
            None
        ),
        ["folder:f parent doc:2"]
    );
    let both: &[&[&str]] = &[&["folder", "f"], &["doc", "1"]];
    assert_eq!(
        read(related, EdgeEnd::Target, both, Some("__tenant")),
        ["__tenant:t1 holds folder:f"]
    );
    assert_eq!(
        read(related, EdgeEnd::Source, both, Some("__tenant")),
        [""; 0]
    );
    for (end, near) in [
        (EdgeEnd::Source, &["a"][..]),
        (EdgeEnd::Target, &["folder", "f"][..]),
    ] {
        assert_eq!(
            read(RelationKind::Assigned, end, &[near], None),
            ["a editor folder:f"]
        );
    }
    assert_eq!(read(related, EdgeEnd::Source, &[], None), [""; 0]);

    let ids = [
        &["doc", "1"],
        &["doc", "2"],
        &["doc", "3"],
        &["folder", "f"],
    ];
    let mut live = snapshot
        .liveness(FactKind::Instance, &ids.map(|parts| id(parts)))
        .unwrap();
    live.sort();
    assert_eq!(
        live,
        [
            (id(&["doc", "1"]), true),
            (id(&["doc", "3"]), false),
            (id(&["folder", "f"]), true)
        ]
    );
}

#[tokio::test]
async fn a_deleted_edge_is_not_read_until_it_is_set_again() {
    let store = EdgeStore::open_in_memory().await.unwrap();
    seeded(&store).await;
    let parent = |version| {
        let (folder, doc) = (["folder", "f"], ["doc", "1"]);
        edge(RelationKind::Related, "parent", &folder, &doc, version)
    };
    let read = || async {
        let snapshot = store.graph_snapshot().await.unwrap();
        let ids = [id(&["doc", "1"])];
        lines(
            snapshot
                .edges(RelationKind::Related, EdgeEnd::Target, &ids, None)
                .unwrap(),
        )
    };
    store.delete_relation(&parent(2)).await.unwrap();
    assert_eq!(read().await, ["folder:g other doc:1"]);
    store.set_relation(&parent(3)).await.unwrap();
    assert_eq!(
        read().await,
        ["folder:f parent doc:1", "folder:g other doc:1"]
    );
    // An edge whose first settlement is its delete.
    let late = edge(
        RelationKind::Related,
        "late",
        &["folder", "f"],
        &["doc", "1"],
        5,
    );
    store.delete_relation(&late).await.unwrap();
    assert_eq!(read().await.len(), 2);
}

#[tokio::test]
async fn a_snapshot_keeps_its_state_and_leaves_the_store_free() {
    let store = EdgeStore::open_in_memory().await.unwrap();
    seeded(&store).await;
    let before = store.graph_snapshot().await.unwrap();
    // Writes and reads of the store go on while the snapshot is open.
    let gone = edge(
        RelationKind::Related,
        "parent",
        &["folder", "f"],
        &["doc", "1"],
        2,
    );
    store.delete_relation(&gone).await.unwrap();
    store
        .delete_fact(&fact(FactKind::Instance, &["doc", "1"], 2))
        .await
        .unwrap();
    let after = store.graph_snapshot().await.unwrap();
    let ids = [id(&["doc", "1"])];
    for (snapshot, edges, live) in [(&before, 2, true), (&after, 1, false)] {
        let read = snapshot.edges(RelationKind::Related, EdgeEnd::Target, &ids, None);
        assert_eq!(read.unwrap().len(), edges);
        let read = snapshot.liveness(FactKind::Instance, &ids).unwrap();
        assert_eq!(read, [(ids[0].clone(), live)]);
    }
}

/// The edges of a store that was written before these reads existed carry
/// their graph pointers too, and an open snapshot does not hold up the
/// close or survive it.
#[tokio::test(flavor = "multi_thread")]
async fn a_reopened_store_reads_the_same_and_closes_under_a_snapshot() {
    let root = std::env::temp_dir().join(format!("edge-store-snapshot-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let open = || EdgeStore::open(root.clone(), Identity::new("env", "project"));
    let ids = [id(&["folder", "f"])];
    let store = open().await.unwrap();
    seeded(&store).await;
    drop(store);
    let store = open().await.unwrap();
    let snapshot = store.graph_snapshot().await.unwrap();
    let read = || snapshot.edges(RelationKind::Related, EdgeEnd::Source, &ids, None);
    assert_eq!(read().unwrap().len(), 2);
    let started = std::time::Instant::now();
    drop(store);
    assert!(started.elapsed() < crate::records::CLOSE_BUDGET / 2);
    assert!(read().is_err());
    drop(snapshot);
    drop(open().await.unwrap());
    std::fs::remove_dir_all(&root).unwrap();
}
