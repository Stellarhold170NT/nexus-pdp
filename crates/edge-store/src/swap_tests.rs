//! The generation swap against everything that may run beside it: an
//! ingest pass, a second store on the volume, another swap, and an engine
//! that does not close in time.

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use edge_sync::source::{ChangeSource, MemorySource};
use edge_sync::types::{ChangeOperation, OperationAction, TransactionId};
use edge_sync::Ingestor;

fn identity() -> Identity {
    Identity::new("env-1", "acc-1")
}

fn tx(position: u64) -> ChangeTransaction {
    ChangeTransaction {
        transaction_id: TransactionId(format!("t{position}")),
        position,
        timestamp_millis: 1_700_000_000_000,
        operations: vec![ChangeOperation {
            record: format!("actor:{position}"),
            action: OperationAction::Set,
            value: Some(serde_json::json!({"v": position})),
            version: position,
        }],
    }
}

fn empty_snapshot(position: u64) -> SnapshotEnvelope {
    SnapshotEnvelope {
        position,
        bundle: Vec::new(),
        schema: serde_json::json!({}),
        database: b"[]".to_vec(),
    }
}

async fn open(name: &str) -> (PathBuf, EdgeStore) {
    let root = crate::test_support::temp_root(name);
    let store = EdgeStore::open(root.clone(), identity()).await.unwrap();
    (root, store)
}

/// A stream that swaps a generation in between the start of a pass and
/// its first window, once.
struct SwappingSource {
    stream: MemorySource,
    store: Arc<EdgeStore>,
    generation: String,
    swapped: AtomicBool,
}

#[async_trait]
impl ChangeSource for SwappingSource {
    async fn fetch(&self, from: u64, limit: u32) -> Result<Vec<ChangeTransaction>, SyncError> {
        if !self.swapped.swap(true, Ordering::SeqCst) {
            self.store.swap(&self.generation).await?;
        }
        self.stream.fetch(from, limit).await
    }

    async fn oldest_retained(&self) -> Result<u64, SyncError> {
        self.stream.oldest_retained().await
    }

    async fn newest(&self) -> Result<Option<u64>, SyncError> {
        self.stream.newest().await
    }

    fn mark_live(&self) {
        self.stream.mark_live();
    }

    fn last_live(&self) -> Option<Instant> {
        self.stream.last_live()
    }
}

/// A generation that covers less than the serving one has applied is
/// refused: the hub was already told those changes settled and will not
/// send them again.
#[tokio::test(flavor = "multi_thread")]
async fn a_swap_refuses_a_generation_below_the_applied_position() {
    let (_, store) = open("swap-below-applied").await;
    for position in 1..=3 {
        store.apply(&tx(position)).await.unwrap();
    }
    let generation = store.build(&empty_snapshot(1)).await.unwrap();
    let err = store.swap(&generation).await.unwrap_err();
    assert!(err.to_string().contains("newer snapshot"), "{err}");
    assert_eq!(ChangeApplier::applied_position(&store).await.unwrap(), Some(3));
}

/// The old generation settled positions 1 to 3, so the pass asks for 4 and
/// up; a new generation covering position 3 swaps in meanwhile. The pass of
/// the old generation must not settle 4 and 5 into the new generation: the
/// next pass starts over on the new generation and settles them there.
#[tokio::test(flavor = "multi_thread")]
async fn a_swap_inside_a_pass_loses_no_change() {
    let (_, store) = open("swap-in-pass").await;
    let store = Arc::new(store);
    let stream = MemorySource::new();
    for position in 1..=5 {
        stream.publish(tx(position));
        if position <= 3 {
            store.apply(&tx(position)).await.unwrap();
        }
    }
    let generation = store.build(&empty_snapshot(3)).await.unwrap();
    let source = Arc::new(SwappingSource {
        stream,
        store: Arc::clone(&store),
        generation,
        swapped: AtomicBool::new(false),
    });
    let pipeline = Ingestor::new(Arc::clone(&store), source, 4, Duration::from_millis(10));

    let interrupted = pipeline.catch_up_once().await;
    assert_eq!(
        ChangeApplier::applied_position(&*store).await.unwrap(),
        Some(3),
        "a pass of the old generation moved the position of the new one"
    );
    assert!(interrupted.is_err(), "the pass reported {interrupted:?}");
    pipeline.catch_up_once().await.unwrap();
    for position in 4..=5 {
        assert!(
            store.get(&format!("actor:{position}")).await.unwrap().is_some(),
            "the change at {position} is lost"
        );
    }
    assert_eq!(
        ChangeApplier::applied_position(&*store).await.unwrap(),
        Some(5)
    );
}

/// A second store waits for the volume while the first one swaps: the lock
/// of the superseded generation comes free, the volume does not.
#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_open_is_refused_while_a_swapping_store_lives() {
    let (root, store) = open("swap-beside-open").await;
    let generation = store.build(&empty_snapshot(1)).await.unwrap();
    let waiting = tokio::spawn(EdgeStore::open(root, identity()));
    tokio::time::sleep(Duration::from_millis(300)).await;
    store.swap(&generation).await.unwrap();
    assert!(
        waiting.await.unwrap().is_err(),
        "two live stores share one volume"
    );
    store.apply(&tx(2)).await.unwrap();
}

/// The predecessor swaps and then ends while its successor waits: the
/// successor serves the generation that was active last, not the one that
/// was active when it began to wait.
#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_open_serves_the_generation_active_at_the_handover() {
    let (root, store) = open("swap-handover").await;
    let generation = store.build(&empty_snapshot(7)).await.unwrap();
    drop(store);
    let held = std::fs::File::open(root.join("LOCK")).unwrap();
    held.lock().unwrap();
    let waiting = tokio::spawn(EdgeStore::open(root.clone(), identity()));
    tokio::time::sleep(Duration::from_millis(300)).await;
    write_active(&root, &generations::marker_of(&identity(), &generation, 7)).unwrap();
    held.unlock().unwrap();
    let store = waiting.await.unwrap().unwrap();
    assert_eq!(store.generation().await, Some(generation));
    assert_eq!(EdgeStore::covered_through(&store).await, Some(7));
}

/// Two swaps at once: the cleanup of the first must not remove the
/// directory the second is opening.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_swaps_leave_the_served_generation_on_the_volume() {
    let (root, store) = open("swap-twice").await;
    let first = store.build(&empty_snapshot(1)).await.unwrap();
    let second = store.build(&empty_snapshot(2)).await.unwrap();
    let (one, two) = tokio::join!(store.swap(&first), store.swap(&second));
    assert!(one.is_ok() || two.is_ok(), "{one:?} {two:?}");
    let serving = store.generation().await.unwrap();
    assert_eq!(read_active(&root).unwrap().unwrap().generation, serving);
    assert!(
        generation_path(&root, &serving).is_dir(),
        "the directory of the served generation is gone"
    );
    drop(store);
    EdgeStore::open(root, identity()).await.unwrap();
}

/// A build whose engine did not close in time has an unknown state on
/// disk: it fails, and its generation cannot be swapped in.
#[tokio::test]
async fn a_build_that_does_not_close_in_time_is_not_ready() {
    let (root, mut store) = open("build-close-overdue").await;
    store.close_budget = Duration::ZERO;
    let refused = store.build(&empty_snapshot(1)).await.unwrap_err().to_string();
    assert!(refused.contains("did not finish within"), "{refused}");
    assert!(!refused.contains("another"), "{refused}");
    for entry in std::fs::read_dir(root.join(GENERATIONS_DIR)).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if name != "gen-boot" {
            assert!(store.swap(&name).await.is_err(), "{name} was swapped in");
        }
    }
    assert_eq!(store.generation().await.as_deref(), Some("gen-boot"));
}

/// The superseded engine does not close in time: the new generation serves
/// all the same, so the swap succeeded, and the directory still in use
/// stays.
#[tokio::test]
async fn a_swap_keeps_the_directory_of_an_engine_that_is_still_closing() {
    let (root, mut store) = open("swap-close-overdue").await;
    let generation = store.build(&empty_snapshot(3)).await.unwrap();
    store.close_budget = Duration::ZERO;
    store.swap(&generation).await.unwrap();
    assert_eq!(store.generation().await, Some(generation));
    assert!(generation_path(&root, "gen-boot").is_dir());
    store.apply(&tx(4)).await.unwrap();
}

/// A transaction the snapshot already supersedes must settle with no
/// serving effect after the swap: the record layer holds the newer
/// snapshot state, and a stale settlement never moves a serving row
/// (CONTRACT §8). The hub re-delivers such a transaction for real (a
/// late offer of an entry below the resume point, or the retry of a
/// failed entry) once the rebuilt generation serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_transaction_after_a_swap_moves_no_serving_row() {
    use crate::facts::FactKind;
    let (root, store) = open("swap-stale-serving").await;
    let stale = ChangeTransaction {
        transaction_id: TransactionId("01ARZ3NDEKTSV4RRFFQ69G5FAV".into()),
        position: 2,
        timestamp_millis: 1_700_000_000_000,
        operations: vec![ChangeOperation {
            record: "actor:7".into(),
            action: OperationAction::Set,
            value: Some(serde_json::json!({"tier": "old"})),
            version: 100,
        }],
    };
    store.apply(&stale).await.unwrap();
    // The snapshot supersedes the transaction: the record layer holds
    // actor:7 at version 200, the serving tables of the fresh generation
    // start empty (the import writes the record rows only).
    let envelope = SnapshotEnvelope {
        position: 5,
        bundle: Vec::new(),
        schema: serde_json::json!({}),
        database: serde_json::to_vec(&vec![serde_json::json!({
            "record": "actor:7",
            "version": 200,
            "value": {"tier": "new"},
            "deleted": false
        })])
        .unwrap(),
    };
    let generation = store.build(&envelope).await.unwrap();
    store.swap(&generation).await.unwrap();
    // The stale transaction arrives again on the rebuilt generation.
    store.apply(&stale).await.unwrap();
    // The record layer keeps the snapshot state.
    assert_eq!(
        store.get("actor:7").await.unwrap(),
        Some(serde_json::json!({"tier": "new"}))
    );
    // No serving row may carry the stale settlement: the row stays
    // absent until a settlement the record layer accepts maps it.
    let row = store
        .fact(FactKind::Actor, &["7".to_string()])
        .await
        .unwrap();
    assert!(
        row.is_none(),
        "a stale settlement moved a serving row: {row:?}"
    );
    drop(store);
    drop(root);
}
