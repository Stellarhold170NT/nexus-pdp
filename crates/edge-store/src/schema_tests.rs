//! The facts-table tests: the SCHEMAFULL actor and instance tables boot
//! additively beside the sync tables, take the flexible attribute bag and
//! the convergence columns (`is_deleted`, the nanosecond change version,
//! the settling transaction ULID), and never disturb what already exists.

use super::*;
use edge_sync::types::{ChangeOperation, TransactionId};
use surrealdb::types::Value;

/// Two transaction ULIDs where the second sorts after the first, so a
/// test can write an older and a newer settlement.
const ULID_A: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const ULID_B: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

/// The database schema after a boot: every table with its definition.
async fn table_definitions(store: &RecordCache) -> serde_json::Map<String, serde_json::Value> {
    let client = store.facts_client().await.unwrap();
    let mut response = client.query("INFO FOR DB;").await.unwrap();
    let info: Value = response.take(0).unwrap();
    let json = info.into_json_value();
    json.get("tables")
        .and_then(|tables| tables.as_object())
        .cloned()
        .expect("the database reports its tables")
}

/// The field definitions of one table after a boot.
async fn field_definitions(
    store: &RecordCache,
    table: &str,
) -> serde_json::Map<String, serde_json::Value> {
    let client = store.facts_client().await.unwrap();
    let mut response = client
        .query(format!("INFO FOR TABLE {table};"))
        .await
        .unwrap();
    let info: Value = response.take(0).unwrap();
    let json = info.into_json_value();
    json.get("fields")
        .and_then(|fields| fields.as_object())
        .cloned()
        .expect("the table reports its fields")
}

/// One facts row read back as JSON, or `None` when absent.
async fn facts_row(
    store: &RecordCache,
    table: &str,
    key: &str,
) -> Option<serde_json::Value> {
    let client = store.facts_client().await.unwrap();
    let mut response = client
        .query("SELECT * FROM type::record($table, $key);")
        .bind(("table", table))
        .bind(("key", key))
        .await
        .unwrap();
    let row: Option<Value> = response.take(0).unwrap();
    row.map(Value::into_json_value)
}

#[tokio::test]
async fn the_facts_tables_boot_as_schemafull_beside_the_sync_tables() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let tables = table_definitions(&store).await;
    // The two facts tables exist and are strict about their fields.
    let actor = tables
        .get(ACTOR_TABLE)
        .expect("the actor table booted")
        .as_str()
        .unwrap();
    assert!(actor.contains("SCHEMAFULL"), "actor: {actor}");
    let instance = tables
        .get(INSTANCE_TABLE)
        .expect("the instance table booted")
        .as_str()
        .unwrap();
    assert!(instance.contains("SCHEMAFULL"), "instance: {instance}");
    // The sync tables keep their own shape: still present, still
    // SCHEMALESS, untouched by the facts boot.
    for table in [TX_TABLE, RECORD_TABLE, META_TABLE] {
        let definition = tables
            .get(table)
            .unwrap_or_else(|| panic!("the {table} table is missing"))
            .as_str()
            .unwrap();
        assert!(definition.contains("SCHEMALESS"), "{table}: {definition}");
    }
}

#[tokio::test]
async fn the_facts_fields_carry_the_golden_types() {
    let store = RecordCache::open_in_memory().await.unwrap();
    for table in [ACTOR_TABLE, INSTANCE_TABLE] {
        let fields = field_definitions(&store, table).await;
        let deleted = fields
            .get("is_deleted")
            .expect("is_deleted is defined")
            .as_str()
            .unwrap();
        assert!(deleted.contains("TYPE bool"), "{table}: {deleted}");
        assert!(deleted.contains("DEFAULT false"), "{table}: {deleted}");
        let changed = fields
            .get("last_changed_ns")
            .expect("last_changed_ns is defined")
            .as_str()
            .unwrap();
        assert!(changed.contains("TYPE int"), "{table}: {changed}");
        let tx = fields
            .get("last_tx_ulid")
            .expect("last_tx_ulid is defined")
            .as_str()
            .unwrap();
        assert!(tx.contains("TYPE string"), "{table}: {tx}");
        let attributes = fields
            .get("attributes")
            .expect("attributes is defined")
            .as_str()
            .unwrap();
        assert!(attributes.contains("object"), "{table}: {attributes}");
        assert!(attributes.contains("FLEXIBLE"), "{table}: {attributes}");
    }
}

#[tokio::test]
async fn a_flexible_attributes_field_accepts_any_object_shape() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let client = store.facts_client().await.unwrap();
    // Two rows of the same table carry differently shaped bags; nested
    // values of any JSON shape ride along inside the object.
    client
        .query(
            "CREATE type::record($table, $key) SET \
             attributes = $shape_one, last_changed_ns = 1_000, last_tx_ulid = $ulid;",
        )
        .bind(("table", ACTOR_TABLE))
        .bind(("key", "shape-one"))
        .bind((
            "shape_one",
            serde_json::json!({"email": "a@example.com", "flags": [true, 3, "x"]}),
        ))
        .bind(("ulid", ULID_A))
        .await
        .unwrap();
    client
        .query(
            "CREATE type::record($table, $key) SET \
             attributes = $shape_two, last_changed_ns = 2_000, last_tx_ulid = $ulid;",
        )
        .bind(("table", ACTOR_TABLE))
        .bind(("key", "shape-two"))
        .bind((
            "shape_two",
            serde_json::json!({"nested": {"deep": {"list": []}}, "n": -7}),
        ))
        .bind(("ulid", ULID_B))
        .await
        .unwrap();
    // The instance table takes its own bag, and an omitted bag stays
    // absent (the field is optional); the convergence columns settle on
    // every facts write either way.
    client
        .query(
            "CREATE type::record($table, $key) SET \
             attributes = $shape, last_changed_ns = 3_000, last_tx_ulid = $ulid;",
        )
        .bind(("table", INSTANCE_TABLE))
        .bind(("key", "shape-one"))
        .bind(("shape", serde_json::json!({"tenant": "acme"})))
        .bind(("ulid", ULID_A))
        .await
        .unwrap();
    client
        .query(
            "CREATE type::record($table, $key) SET \
             last_changed_ns = 4_000, last_tx_ulid = $ulid;",
        )
        .bind(("table", INSTANCE_TABLE))
        .bind(("key", "no-bag"))
        .bind(("ulid", ULID_B))
        .await
        .unwrap();

    let first = facts_row(&store, ACTOR_TABLE, "shape-one")
        .await
        .expect("the first actor row");
    assert_eq!(
        first.get("attributes"),
        Some(&serde_json::json!({"email": "a@example.com", "flags": [true, 3, "x"]}))
    );
    let second = facts_row(&store, ACTOR_TABLE, "shape-two")
        .await
        .expect("the second actor row");
    assert_eq!(
        second.get("attributes"),
        Some(&serde_json::json!({"nested": {"deep": {"list": []}}, "n": -7}))
    );
    let instance = facts_row(&store, INSTANCE_TABLE, "shape-one")
        .await
        .expect("the instance row");
    assert_eq!(
        instance.get("attributes"),
        Some(&serde_json::json!({"tenant": "acme"}))
    );
    let bare = facts_row(&store, INSTANCE_TABLE, "no-bag")
        .await
        .expect("the bare instance row");
    assert!(
        matches!(
            bare.get("attributes"),
            None | Some(serde_json::Value::Null)
        ),
        "an omitted bag stays absent: {bare}"
    );

    // A later write replaces the bag; an empty object clears it.
    client
        .query(
            "UPDATE type::record($table, $key) SET attributes = $shape;",
        )
        .bind(("table", INSTANCE_TABLE))
        .bind(("key", "shape-one"))
        .bind(("shape", serde_json::json!({})))
        .await
        .unwrap();
    let replaced = facts_row(&store, INSTANCE_TABLE, "shape-one")
        .await
        .expect("the replaced instance row");
    assert_eq!(
        replaced.get("attributes"),
        Some(&serde_json::json!({})),
        "an empty object clears the bag"
    );
}

#[tokio::test]
async fn schemafull_facts_reject_undeclared_fields_but_take_declared_ones() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let client = store.facts_client().await.unwrap();
    for table in [ACTOR_TABLE, INSTANCE_TABLE] {
        let mut response = client
            .query("CREATE type::record($table, $key) SET not_in_the_schema = 1;")
            .bind(("table", table))
            .bind(("key", "strict"))
            .await
            .unwrap();
        assert!(
            !response.take_errors().is_empty(),
            "{table} rejects an undeclared field"
        );
        assert!(
            facts_row(&store, table, "strict").await.is_none(),
            "the rejected write left no row"
        );
        // The declared surface still writes: a row with only the declared
        // columns lands without an error.
        let mut response = client
            .query(
                "CREATE type::record($table, $key) SET \
                 last_changed_ns = 5_000, last_tx_ulid = $ulid;",
            )
            .bind(("table", table))
            .bind(("key", "strict"))
            .bind(("ulid", ULID_A))
            .await
            .unwrap();
        assert!(
            response.take_errors().is_empty(),
            "{table} accepts its declared fields"
        );
    }
}

#[tokio::test]
async fn the_facts_rows_settle_the_deletion_flag_and_the_convergence_columns() {
    let store = RecordCache::open_in_memory().await.unwrap();
    let client = store.facts_client().await.unwrap();
    for table in [ACTOR_TABLE, INSTANCE_TABLE] {
        // is_deleted defaults to false; the nanosecond version and the
        // transaction ULID store as written.
        client
            .query(
                "CREATE type::record($table, $key) SET \
                 last_changed_ns = 1_700_000_000_000_000_001, last_tx_ulid = $ulid;",
            )
            .bind(("table", table))
            .bind(("key", "settled"))
            .bind(("ulid", ULID_A))
            .await
            .unwrap();
        let row = facts_row(&store, table, "settled")
            .await
            .expect("the settled row");
        assert_eq!(row.get("is_deleted"), Some(&serde_json::json!(false)));
        assert_eq!(
            row.get("last_changed_ns"),
            Some(&serde_json::json!(1_700_000_000_000_000_001u64))
        );
        assert_eq!(row.get("last_tx_ulid"), Some(&serde_json::json!(ULID_A)));

        // The nanosecond column is an int: a string does not land.
        let mut response = client
            .query(
                "CREATE type::record($table, $key) SET \
                 last_changed_ns = 'not-a-nanosecond', last_tx_ulid = $ulid;",
            )
            .bind(("table", table))
            .bind(("key", "wrong-type"))
            .bind(("ulid", ULID_A))
            .await
            .unwrap();
        assert!(
            !response.take_errors().is_empty(),
            "{table} rejects a string in the nanosecond column"
        );

        // A deletion flag write lands and reads back as true.
        client
            .query(
                "CREATE type::record($table, $key) SET \
                 is_deleted = true, last_changed_ns = 1_700_000_000_000_000_002, \
                 last_tx_ulid = $ulid;",
            )
            .bind(("table", table))
            .bind(("key", "deleted"))
            .bind(("ulid", ULID_B))
            .await
            .unwrap();
        let row = facts_row(&store, table, "deleted")
            .await
            .expect("the deleted row");
        assert_eq!(row.get("is_deleted"), Some(&serde_json::json!(true)));
    }
}

#[tokio::test]
async fn the_facts_ddl_reopens_idempotently_without_dropping() {
    let root = crate::test_support::temp_root("facts-schema");
    let dir = root.join("gen");
    {
        let store = RecordCache::open_at(&dir).await.unwrap();
        let client = store.facts_client().await.unwrap();
        client
            .query(
                "CREATE type::record($table, $key) SET \
                 attributes = $shape, last_changed_ns = 9_000, last_tx_ulid = $ulid;",
            )
            .bind(("table", ACTOR_TABLE))
            .bind(("key", "persisted"))
            .bind(("shape", serde_json::json!({"kept": true})))
            .bind(("ulid", ULID_A))
            .await
            .unwrap();
        // The sync path keeps working beside the facts tables.
        store
            .apply(&ChangeTransaction {
                transaction_id: TransactionId("t1".into()),
                position: 1,
                timestamp_millis: 1_700_000_000_000,
                operations: vec![ChangeOperation {
                    record: "record:1".into(),
                    action: OperationAction::Set,
                    value: Some(serde_json::json!({"v": 100})),
                    version: 100,
                }],
            })
            .await
            .unwrap();
    }
    // The reopen re-runs the same additive DDL against a database that
    // already holds it: no error, no drop, the data survives.
    let reopened = RecordCache::open_at(&dir).await.unwrap();
    let row = facts_row(&reopened, ACTOR_TABLE, "persisted")
        .await
        .expect("the facts row survives the reopen");
    assert_eq!(row.get("attributes"), Some(&serde_json::json!({"kept": true})));
    assert_eq!(
        reopened.get("record:1").await.unwrap(),
        Some(serde_json::json!({"v": 100}))
    );
    let tables = table_definitions(&reopened).await;
    assert!(tables.contains_key(ACTOR_TABLE));
    assert!(tables.contains_key(INSTANCE_TABLE));
    for table in [TX_TABLE, RECORD_TABLE, META_TABLE] {
        assert!(
            tables.contains_key(table),
            "the {table} table survives the reopen"
        );
    }
}
