use edge_store::EdgeStore;
use edge_sync::ingest::ChangeApplier;
use edge_sync::types::{ChangeOperation, ChangeTransaction, OperationAction, TransactionId};
use serde_json::json;

const OLDER: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const NEWER: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
const KEY: &str = "actor:42";

fn change(id: &str, position: u64, version: u64, delete: bool) -> ChangeTransaction {
    ChangeTransaction {
        transaction_id: TransactionId(id.into()),
        position,
        timestamp_millis: (version / 1_000_000).try_into().expect("fixture timestamp"),
        operations: vec![ChangeOperation {
            record: KEY.into(),
            version,
            action: if delete {
                OperationAction::Delete
            } else {
                OperationAction::Set
            },
            value: (!delete).then(|| json!({"name":id})),
        }],
    }
}

async fn assert_orders(a: ChangeTransaction, b: ChangeTransaction, winner: &ChangeTransaction) {
    let expected = winner.operations[0].value.clone();
    for order in [[&a, &b], [&b, &a]] {
        let store = EdgeStore::open_in_memory()
            .await
            .expect("open embedded store");
        for tx in order {
            store.apply(tx).await.expect("apply transaction");
        }
        assert_eq!(store.get(KEY).await.expect("read result"), expected);
        for tx in order {
            store.apply(tx).await.expect("replay transaction");
        }
        assert_eq!(store.get(KEY).await.expect("read after replay"), expected);
    }
}

const TS: u64 = 1_766_200_000_000_000_000;

#[tokio::test]
async fn equal_ns_ulid_wins() {
    let winner = change(NEWER, 2, TS, false);
    assert_orders(change(OLDER, 1, TS, false), winner.clone(), &winner).await;
}

#[tokio::test]
async fn equal_ns_delete_wins() {
    let winner = change(NEWER, 2, TS, true);
    assert_orders(change(OLDER, 1, TS, false), winner.clone(), &winner).await;
}

#[tokio::test]
async fn equal_ns_newer_set_revives() {
    let winner = change(NEWER, 2, TS, false);
    assert_orders(change(OLDER, 1, TS, true), winner.clone(), &winner).await;
}

#[tokio::test]
async fn nanosecond_precedes_ulid() {
    let winner = change(OLDER, 2, TS + 1, false);
    assert_orders(change(NEWER, 1, TS, false), winner.clone(), &winner).await;
}
