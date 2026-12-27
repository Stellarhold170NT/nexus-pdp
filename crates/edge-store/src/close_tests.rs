//! The close of the persistent store: what a restart finds. A store that
//! was dropped has released its volume, a process that was killed leaves
//! nothing behind that blocks the next one, and two live processes never
//! share a volume.

use super::*;
use std::path::Path;
use std::time::{Duration, Instant};

use edge_sync::types::{ChangeOperation, OperationAction, TransactionId};

/// Names the data directory in the environment of the second process.
const HOLDER_DIR: &str = "EDGE_STORE_TEST_HOLDER_DIR";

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

/// The engine's lock file in the boot generation. Its lock belongs to the
/// open file, so a second handle conflicts within one process too.
fn lock_file(root: &Path) -> std::fs::File {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(generation_path(root, "gen-boot").join("LOCK"))
        .unwrap()
}

/// Several stores close at the same time, each with settled work to sync:
/// every one has released its directory when its drop returns.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_store_has_released_its_volume() {
    let mut closing = Vec::new();
    for index in 0..4 {
        let root = crate::test_support::temp_root(&format!("close-releases-{index}"));
        let store = EdgeStore::open(root.clone(), identity()).await.unwrap();
        store.apply(&tx(1)).await.unwrap();
        closing.push(tokio::task::spawn_blocking(move || {
            let lock = lock_file(&root);
            assert!(lock.try_lock().is_err(), "a serving store holds its lock");
            drop(store);
            lock.try_lock().is_ok()
        }));
    }
    for released in closing {
        assert!(released.await.unwrap(), "the lock outlived the store");
    }
}

/// The way a process ends: a detached task still holds the store when the
/// main path has let go of it, and the runtime ends. The end of the
/// runtime drops the task, and with it closes the store.
#[test]
fn a_runtime_that_ends_closes_the_store_a_detached_task_holds() {
    let root = crate::test_support::temp_root("close-at-runtime-end");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = Arc::new(EdgeStore::open(root.clone(), identity()).await.unwrap());
        store.apply(&tx(1)).await.unwrap();
        let held = Arc::clone(&store);
        tokio::spawn(async move {
            std::future::pending::<()>().await;
            drop(held);
        });
        tokio::task::yield_now().await;
        drop(store);
    });
    let lock = lock_file(&root);
    assert!(
        lock.try_lock().is_err(),
        "the detached task keeps the store open"
    );
    drop(runtime);
    assert!(lock.try_lock().is_ok(), "the lock outlived the runtime");
}

/// A client that outlives the store does not keep the volume: it ends with
/// the engine.
#[tokio::test]
async fn an_outstanding_client_does_not_keep_the_volume() {
    let root = crate::test_support::temp_root("close-with-client");
    let store = EdgeStore::open(root.clone(), identity()).await.unwrap();
    let writer = store.heartbeat_writer().await.unwrap();
    drop(store);
    assert!(lock_file(&root).try_lock().is_ok());
    assert!(
        writer.write().await > WRITE_BUDGET,
        "a write on a closed store must not count as a good one"
    );
}

/// The close a serving store runs while it swaps generations hands the
/// waiting to another thread: on this one-thread runtime the first poll
/// already gives the thread back to the requests being served.
#[tokio::test]
async fn a_close_does_not_hold_the_serving_thread() {
    let root = crate::test_support::temp_root("close-off-thread");
    std::fs::create_dir_all(&root).unwrap();
    let cache = RecordCache::open_at(&root).await.unwrap();
    let mut close = std::pin::pin!(cache.close());
    tokio::select! {
        biased;
        _ = &mut close => panic!("the close ran on the serving thread"),
        () = std::future::ready(()) => {}
    }
    close.await.unwrap();
    let lock = std::fs::File::open(root.join("LOCK")).unwrap();
    assert!(lock.try_lock().is_ok());
}

/// The swap closes the superseded engine; the heartbeat goes on, on the
/// engine that serves now.
#[tokio::test]
async fn the_heartbeat_follows_a_swap() {
    let root = crate::test_support::temp_root("heartbeat-swap");
    let store = EdgeStore::open(root.clone(), identity()).await.unwrap();
    let writer = store.heartbeat_writer().await.unwrap();
    let superseded = lock_file(&root);
    let envelope = SnapshotEnvelope {
        position: 5,
        bundle: Vec::new(),
        schema: serde_json::json!({}),
        database: b"[]".to_vec(),
    };
    let generation = EdgeStore::build(&store, &envelope).await.unwrap();
    EdgeStore::swap(&store, &generation).await.unwrap();
    assert!(
        superseded.try_lock().is_ok(),
        "the superseded engine is still open"
    );
    // The writer polls the engine on the caller's stack; run it deep.
    let took = on_engine_stack(async move { writer.write().await }).unwrap();
    assert!(took <= WRITE_BUDGET, "the heartbeat write failed: {took:?}");
    let client = store.active.lock().await.cache.heartbeat_client().unwrap();
    let rows: Vec<serde_json::Value> = on_engine_stack(async move {
        client
            .query("SELECT count() FROM heartbeat GROUP ALL")
            .await
            .unwrap()
            .take(0)
            .unwrap()
    })
    .unwrap();
    assert_eq!(rows, [serde_json::json!({"count": 1})]);
}

/// The previous process is still closing when its successor starts: the
/// successor waits for the lock instead of failing the boot.
#[tokio::test]
async fn an_open_waits_out_a_closing_process() {
    let root = crate::test_support::temp_root("close-handover");
    let store = EdgeStore::open(root.clone(), identity()).await.unwrap();
    store.apply(&tx(1)).await.unwrap();
    drop(store);
    let held = lock_file(&root);
    held.lock().unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1_500));
        held.unlock().unwrap();
    });
    let store = EdgeStore::open(root, identity()).await.unwrap();
    assert!(store.get("actor:1").await.unwrap().is_some());
    release.join().unwrap();
}

/// The second process of the tests below: opens the store, settles one
/// transaction, reports it and holds the volume until it is killed. In an
/// ordinary run the variable is absent and there is nothing to do.
#[tokio::test]
async fn holder_process() {
    let Some(root) = std::env::var_os(HOLDER_DIR).map(PathBuf::from) else {
        return;
    };
    let store = EdgeStore::open(root.clone(), identity()).await.unwrap();
    store.apply(&tx(1)).await.unwrap();
    std::fs::write(root.join("holding"), b"").unwrap();
    // Ends on its own if the parent died without killing it.
    std::thread::sleep(Duration::from_secs(120));
    drop(store);
}

/// Two live processes on one volume: the second is refused, within a
/// bounded time and with the reason. Then the first dies without closing
/// anything (SIGKILL): its lock dies with it, the `LOCK` file it leaves
/// blocks nobody, and what it settled is there.
#[tokio::test]
async fn a_live_process_is_refused_and_a_killed_one_blocks_nobody() {
    let root = crate::test_support::temp_root("two-processes");
    let mut holder = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "close_tests::holder_process"])
        .env(HOLDER_DIR, &root)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while !root.join("holding").exists() {
        if let Some(status) = holder.try_wait().unwrap() {
            panic!("the second process ended early: {status}");
        }
        assert!(
            Instant::now() < deadline,
            "the second process never held the volume"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let started = Instant::now();
    let refused = EdgeStore::open(root.clone(), identity()).await;
    let took = started.elapsed();
    holder.kill().unwrap();
    holder.wait().unwrap();
    let Err(refused) = refused else {
        panic!("two live processes share one volume");
    };
    let refused = refused.to_string();
    assert!(
        refused.contains("another live process holds it") && refused.contains("gen-boot"),
        "the refusal names neither the reason nor the directory: {refused}"
    );
    assert!(took < Duration::from_secs(20), "the refusal took {took:?}");

    assert!(generation_path(&root, "gen-boot").join("LOCK").is_file());
    let store = EdgeStore::open(root, identity()).await.unwrap();
    assert_eq!(
        store.get("actor:1").await.unwrap(),
        Some(serde_json::json!({"v": 1}))
    );
}
