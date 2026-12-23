//! The `SurrealDB` record cache (ADR-006, CONTRACT §8): the embedded
//! database the query loopback serves OPA from. Every write arrives
//! through [`RecordCache::apply`], one change transaction at a time, with
//! the convergent merge of CONTRACT §8 enforced inside one atomic store
//! transaction: a write lands only when its (version, transaction id)
//! pair sorts after the stored one — the nanosecond version decides
//! first, the transaction ULID breaks equal-version ties — deletes
//! become tombstones that block older writes, and a replay of an
//! already-settled transaction has no effect.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use edge_sync::ingest::ChangeApplier;
use edge_sync::types::{ApplyOutcome, ChangeTransaction, OperationAction, SyncError};
use surrealdb::engine::local::{Db, Mem, SurrealKv};
use surrealdb::types::SurrealValue;
use surrealdb::{IndexedResults, Surreal};

use crate::record_key::RecordKey;

/// The stack one engine open polls on. The embedded engines hand their
/// open back as one boxed future whose poll nests far deeper than the
/// default thread stack the runtime and the test runner hand out, and a
/// poll on such a stack overflows the thread. The engines' own embedded
/// documentation runs on 10 MiB worker stacks; 16 MiB holds the open with
/// headroom on top of the frame the poll itself occupies.
const ENGINE_OPEN_STACK_BYTES: usize = 16 * 1024 * 1024;

/// The runtime the embedded engine's own tasks live on: the session
/// tracker, the notification pump, and the datastore maintenance tasks
/// the open starts. The engines hand those tasks to `tokio::spawn`, so
/// they land on whatever runtime the open runs under — and every later
/// request resolves its session through that tracker, which makes the
/// caller's runtime a hidden dependency of every store call. A runtime
/// whose only thread a deep-stack poll blocks would then never drive the
/// tracker again, and the next request would wait forever on a session
/// registration nobody applies. A dedicated runtime on its own worker
/// thread breaks that coupling: the engine's tasks stay driven no matter
/// what the caller's scheduler is doing, so a store call only ever waits
/// on engine work a live thread is driving. The runtime is shared behind
/// a mutex as a counted handle and never dropped: dropping a runtime
/// blocks its shutdown, which a caller inside another runtime's async
/// context is not allowed to do, so a loser of a build race must never
/// be handed a runtime of its own.
static ENGINE_TASK_RUNTIME: std::sync::Mutex<Option<std::sync::Arc<tokio::runtime::Runtime>>> =
    std::sync::Mutex::new(None);

/// The engine task runtime, started on first use and kept for the
/// process lifetime: one worker thread with the engine's deep stack, so
/// the tasks the open and the datastore start never wait on the caller's
/// scheduler, and never overflow the default worker stack either.
/// Concurrent first callers share one build under the mutex, so no
/// caller is ever left holding a runtime to drop.
///
/// # Errors
/// Returns [`SyncError::Apply`] when the runtime cannot start.
fn engine_task_runtime() -> Result<std::sync::Arc<tokio::runtime::Runtime>, SyncError> {
    let mut guard = ENGINE_TASK_RUNTIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(runtime) = guard.as_ref() {
        return Ok(std::sync::Arc::clone(runtime));
    }
    let built = std::sync::Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("surrealdb-engine-tasks")
            .thread_stack_size(ENGINE_OPEN_STACK_BYTES)
            .enable_all()
            .build()
            .map_err(|err| {
                SyncError::Apply(format!("the engine task runtime did not start: {err}"))
            })?,
    );
    *guard = Some(std::sync::Arc::clone(&built));
    Ok(built)
}

/// The namespace the record cache owns inside the embedded engine. The
/// heartbeat writer works in its own namespace beside this one (CONTRACT
/// §6).
pub const DATA_NAMESPACE: &str = "data";
pub const DATA_DATABASE: &str = "main";
/// The namespace and database of the heartbeat row.
pub const HEARTBEAT_NAMESPACE: &str = "heartbeat";
pub const HEARTBEAT_DATABASE: &str = "pulse";

/// The table holding one row per settled change transaction.
pub const TX_TABLE: &str = "tx";
/// The table holding the records the query loopback serves.
pub const RECORD_TABLE: &str = "record";
/// The single row tracking the applied position of the stream.
pub const META_TABLE: &str = "meta";
pub const META_STREAM_KEY: &str = "stream";
/// The table the heartbeat rows land in.
pub const HEARTBEAT_TABLE: &str = "heartbeat";
/// The facts table holding one row per authorization actor.
pub const ACTOR_TABLE: &str = "actor";
/// The facts table holding one row per resource instance.
pub const INSTANCE_TABLE: &str = "instance";

/// How many snapshot records one import transaction applies; bounded so a
/// snapshot import never builds one unbounded store transaction.
pub const IMPORT_BATCH: usize = 512;

/// The actor and instance facts tables the cache boots additively beside
/// the sync tables: the SCHEMAFULL shape with the flexible attribute bag
/// and the convergence columns (`is_deleted`, the nanosecond change
/// version, the settling transaction ULID) the embedded migrations of the
/// reference binary define. Every statement is `IF NOT EXISTS` and
/// defines only new tables, so an existing database — the sync tables and
/// any facts data already on disk — keeps its tables, its fields and its
/// rows: the boot adds schema, it never drops or rewrites.
const FACTS_GRAPH_DDL: &str = "DEFINE TABLE IF NOT EXISTS actor SCHEMAFULL; \
    DEFINE FIELD IF NOT EXISTS is_deleted ON TABLE actor TYPE bool DEFAULT false; \
    DEFINE FIELD IF NOT EXISTS last_changed_ns ON TABLE actor TYPE int; \
    DEFINE FIELD IF NOT EXISTS last_tx_ulid ON TABLE actor TYPE string; \
    DEFINE FIELD IF NOT EXISTS attributes ON TABLE actor TYPE option<object> FLEXIBLE; \
    DEFINE TABLE IF NOT EXISTS instance SCHEMAFULL; \
    DEFINE FIELD IF NOT EXISTS is_deleted ON TABLE instance TYPE bool DEFAULT false; \
    DEFINE FIELD IF NOT EXISTS last_changed_ns ON TABLE instance TYPE int; \
    DEFINE FIELD IF NOT EXISTS last_tx_ulid ON TABLE instance TYPE string; \
    DEFINE FIELD IF NOT EXISTS attributes ON TABLE instance TYPE option<object> FLEXIBLE;";

/// The embedded database the sync path writes and the query loopback
/// reads.
pub struct RecordCache {
    /// The embedded engine the cache serves through; the relation
    /// storage of the facts graph reads and writes through it too.
    pub(crate) engine: Surreal<Db>,
    /// Serializes the apply path: the settled check, the version
    /// classification, and the atomic write must observe one state.
    apply_lock: tokio::sync::Mutex<()>,
}

impl RecordCache {
    /// Opens an in-memory cache: the unit-test and development shape.
    ///
    /// # Errors
    /// Returns the error of the engine open or the namespace
    /// configuration.
    pub async fn open_in_memory() -> Result<Self, SyncError> {
        open_on_deep_stack(
            async {
                let engine = Surreal::new::<Mem>(())
                    .await
                    .map_err(engine_error("the in-memory database did not open"))?;
                Self::configure(engine).await
            },
            "the in-memory database did not open",
        )
        .await
    }

    /// Opens a persistent cache over a generation directory.
    ///
    /// # Errors
    /// Returns the error of the engine open after the bounded lock-retry
    /// window, or of the namespace configuration.
    pub async fn open_at(path: &Path) -> Result<Self, SyncError> {
        let path = path.to_path_buf();
        open_on_deep_stack(
            async move {
                let engine = open_kv_with_lock_retry(path).await?;
                Self::configure(engine).await
            },
            "the persistent database did not open",
        )
        .await
    }

    async fn configure(engine: Surreal<Db>) -> Result<Self, SyncError> {
        engine
            .use_ns(DATA_NAMESPACE)
            .use_db(DATA_DATABASE)
            .await
            .map_err(engine_error("the database namespace did not activate"))?;
        engine
            .query(
                "DEFINE TABLE IF NOT EXISTS tx SCHEMALESS; \
                 DEFINE TABLE IF NOT EXISTS record SCHEMALESS; \
                 DEFINE TABLE IF NOT EXISTS meta SCHEMALESS;",
            )
            .await
            .map_err(engine_error("the database tables did not initialize"))?;
        // The facts tables boot after the sync tables and only add to the
        // schema: a database from an older build opens unchanged, and the
        // sync path keeps writing the SCHEMALESS `record` table.
        engine
            .query(FACTS_GRAPH_DDL)
            .await
            .map_err(engine_error("the facts tables did not initialize"))?;
        // The relation tables boot the same additive way beside them.
        super::relations::boot(&engine).await?;
        Ok(RecordCache {
            engine,
            apply_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// A handle bound to the heartbeat namespace (CONTRACT §6: the
    /// heartbeat row lives in its own namespace).
    ///
    /// # Errors
    /// Returns the error of the heartbeat namespace activation or the
    /// heartbeat table initialization.
    pub fn heartbeat_client(&self) -> Result<Surreal<Db>, SyncError> {
        let heartbeat = self.engine.clone();
        poll_on_deep_stack("the heartbeat namespace did not activate", || {
            Box::pin(async {
                heartbeat
                    .use_ns(HEARTBEAT_NAMESPACE)
                    .use_db(HEARTBEAT_DATABASE)
                    .await
                    .map_err(engine_error("the heartbeat namespace did not activate"))
            })
        })
        .map(|_| ())?;
        poll_on_deep_stack("the heartbeat table did not initialize", || {
            Box::pin(async {
                heartbeat
                    .query("DEFINE TABLE IF NOT EXISTS heartbeat SCHEMALESS;")
                    .await
                    .map_err(engine_error("the heartbeat table did not initialize"))
            })
        })
        .map(|_| ())?;
        Ok(heartbeat)
    }

    /// A handle bound to the record-data namespace, where the sync tables
    /// and the facts tables live; the schema reads and the facts queries
    /// of the diagnostics go through it.
    ///
    /// # Errors
    /// Returns the error of the namespace activation.
    pub fn facts_client(&self) -> Result<Surreal<Db>, SyncError> {
        let facts = self.engine.clone();
        poll_on_deep_stack("the database namespace did not activate", || {
            Box::pin(async {
                facts
                    .use_ns(DATA_NAMESPACE)
                    .use_db(DATA_DATABASE)
                    .await
                    .map_err(engine_error("the database namespace did not activate"))
            })
        })
        .map(|_| ())?;
        Ok(facts)
    }

    /// The value of one record, or `None` when absent or tombstoned.
    /// The key resolves through the composite record identity, so every
    /// spelling of one identity reads the same row.
    ///
    /// # Errors
    /// Returns the error of the record read.
    pub fn get(&self, record: &str) -> Result<Option<serde_json::Value>, SyncError> {
        let key = RecordKey::parse(record).reconstruct();
        let mut response = poll_on_deep_stack("the record read failed", || {
            Box::pin(async {
                self.engine
                    .query("SELECT `value`, deleted FROM type::record($table, $key);")
                    .bind((BIND_TABLE, RECORD_TABLE))
                    .bind((BIND_KEY, key))
                    .await
                    .map_err(engine_error("the record read failed"))
            })
        })?;
        let row: Option<RecordRow> = response
            .take(0)
            .map_err(engine_error("the record read failed"))?;
        Ok(row.filter(|row| !row.deleted).and_then(|row| row.value))
    }

    /// The records the cache serves, tombstones skipped; the shape a
    /// snapshot or a diagnostic dump needs.
    ///
    /// # Errors
    /// Returns the error of the record listing.
    pub fn list(&self) -> Result<BTreeMap<String, serde_json::Value>, SyncError> {
        let mut response = poll_on_deep_stack("the record listing failed", || {
            Box::pin(async {
                self.engine
                    .query("SELECT key, `value` FROM record WHERE deleted = false;")
                    .await
                    .map_err(engine_error("the record listing failed"))
            })
        })?;
        let rows: Vec<ListedRecord> = response
            .take(0)
            .map_err(engine_error("the record listing failed"))?;
        Ok(rows.into_iter().map(|row| (row.key, row.value)).collect())
    }

    /// The applied position of the stream, or `None` before the first
    /// settled transaction.
    ///
    /// # Errors
    /// Returns the error of the applied-position read.
    pub fn applied(&self) -> Result<Option<u64>, SyncError> {
        let mut response = poll_on_deep_stack("the applied position read failed", || {
            Box::pin(async {
                self.engine
                    .query("SELECT VALUE applied FROM type::record($table, $key);")
                    .bind((BIND_TABLE, META_TABLE))
                    .bind((BIND_KEY, META_STREAM_KEY))
                    .await
                    .map_err(engine_error("the applied position read failed"))
            })
        })?;
        let applied: Vec<u64> = response
            .take(0)
            .map_err(engine_error("the applied position read failed"))?;
        Ok(applied.first().copied())
    }

    /// Whether the transaction was already settled (CONTRACT §8: a replay
    /// carries the same transaction id).
    fn settled(&self, transaction: &ChangeTransaction) -> Result<bool, SyncError> {
        let mut response = poll_on_deep_stack("the transaction lookup failed", || {
            Box::pin(async {
                self.engine
                    .query("SELECT VALUE position FROM type::record($table, $key);")
                    .bind((BIND_TABLE, TX_TABLE))
                    .bind((BIND_KEY, transaction.transaction_id.0.as_str()))
                    .await
                    .map_err(engine_error("the transaction lookup failed"))
            })
        })?;
        let found: Vec<u64> = response
            .take(0)
            .map_err(engine_error("the transaction lookup failed"))?;
        Ok(!found.is_empty())
    }

    /// The stored convergence state of one record: the winning version
    /// and the id of the transaction that produced it; a missing record
    /// reads as version 0 with no writer. The key resolves through the
    /// composite record identity, so the classification reads the row the
    /// write landed on.
    fn stored_state(&self, record: &str) -> Result<(u64, Option<String>), SyncError> {
        let key = RecordKey::parse(record).reconstruct();
        let mut response = poll_on_deep_stack("the version lookup failed", || {
            Box::pin(async {
                self.engine
                    .query("SELECT version, `tx` FROM type::record($table, $key);")
                    .bind((BIND_TABLE, RECORD_TABLE))
                    .bind((BIND_KEY, key))
                    .await
                    .map_err(engine_error("the version lookup failed"))
            })
        })?;
        let rows: Vec<StoredState> = response
            .take(0)
            .map_err(engine_error("the version lookup failed"))?;
        Ok(rows
            .first()
            .map_or((0, None), |row| (row.version, row.tx.clone())))
    }

    /// Settles the transaction without touching records: only the
    /// transaction row and the applied position move. Every stale write
    /// settles, so the stream position advances past it (CONTRACT §8).
    fn settle_without_effect(
        &self,
        transaction: &ChangeTransaction,
    ) -> Result<ApplyOutcome, SyncError> {
        let mut response = poll_on_deep_stack("the settlement failed", || {
            Box::pin(async {
                self.engine
                    .query(
                        "BEGIN TRANSACTION; \
                         CREATE type::record($tx_table, $tx_id) SET position = $position; \
                         UPSERT type::record($meta_table, $meta_key) SET applied = $position \
                         WHERE applied IS NONE OR applied < $position; \
                         COMMIT;",
                    )
                    .bind((BIND_TX_TABLE, TX_TABLE))
                    .bind((BIND_TX_ID, transaction.transaction_id.0.as_str()))
                    .bind((BIND_POSITION, transaction.position))
                    .bind((BIND_META_TABLE, META_TABLE))
                    .bind((BIND_META_KEY, META_STREAM_KEY))
                    .await
                    .map_err(engine_error("the settlement failed"))
            })
        })?;
        raise_first(&mut response, "the settlement failed")?;
        Ok(ApplyOutcome::Stale)
    }

    /// Applies the transaction atomically with the convergent merge: each
    /// operation carries its own (version, transaction id) guard — the
    /// nanosecond version first, the transaction ULID as the tiebreak —
    /// so two stores that applied the same set of transactions hold the
    /// same records (CONTRACT §8).
    fn apply_atomically(
        &self,
        transaction: &ChangeTransaction,
    ) -> Result<ApplyOutcome, SyncError> {
        let mut script = String::from("BEGIN TRANSACTION; ");
        script.push_str(
            "CREATE type::record($tx_table, $tx_id) SET position = $position; ",
        );
        script.push_str(
            "UPSERT type::record($meta_table, $meta_key) SET applied = $position \
             WHERE applied IS NONE OR applied < $position; ",
        );
        let mut bindings: Vec<(String, serde_json::Value)> = vec![
            (BIND_TX_TABLE.into(), TX_TABLE.into()),
            (BIND_TX_ID.into(), transaction.transaction_id.0.clone().into()),
            (BIND_POSITION.into(), transaction.position.into()),
            (BIND_META_TABLE.into(), META_TABLE.into()),
            (BIND_META_KEY.into(), META_STREAM_KEY.into()),
            (BIND_RECORD_TABLE.into(), RECORD_TABLE.into()),
        ];
        // The tiebreak is bound once per transaction; the statements need
        // the bind name, the value is the transaction ULID bound above.
        let tx_id = BIND_TX_ID;
        for (index, op) in transaction.operations.iter().enumerate() {
            let key = format!("k{index}");
            let version = format!("v{index}");
            let value = format!("x{index}");
            // The row lands on the canonical identity of the key, the
            // same identity the settled checks resolve (CONTRACT §8).
            bindings.push((key.clone(), RecordKey::parse(&op.record).reconstruct().into()));
            bindings.push((version.clone(), op.version.into()));
            bindings.push((
                value.clone(),
                op.value.clone().unwrap_or(serde_json::Value::Null),
            ));
            let statement = match op.action {
                OperationAction::Set => format!(
                    "UPSERT type::record($record_table, ${key}) \
                     SET version = ${version}, `value` = ${value}, deleted = false, \
                     `tx` = ${tx_id}, key = ${key} \
                     WHERE version IS NONE OR version < ${version} OR \
                     (version = ${version} AND (`tx` IS NONE OR `tx` < ${tx_id})); "
                ),
                OperationAction::Delete => format!(
                    "UPSERT type::record($record_table, ${key}) \
                     SET version = ${version}, `value` = NONE, deleted = true, \
                     `tx` = ${tx_id}, key = ${key} \
                     WHERE version IS NONE OR version < ${version} OR \
                     (version = ${version} AND (`tx` IS NONE OR `tx` < ${tx_id})); "
                ),
            };
            script.push_str(&statement);
        }
        script.push_str("COMMIT;");
        let mut response = poll_on_deep_stack("the transaction failed", || {
            Box::pin(bind_all(self.engine.query(&script), bindings))
        })?;
        raise_first(&mut response, "the transaction failed")?;
        Ok(ApplyOutcome::Applied)
    }

    /// Imports snapshot records with the same convergent merge; the
    /// snapshot's checksum is verified before this runs (CONTRACT §8).
    ///
    /// # Errors
    /// Returns the error of a batch transaction that did not settle.
    pub fn import(&self, records: &[SnapshotRecord]) -> Result<(), SyncError> {
        for batch in records.chunks(IMPORT_BATCH) {
            let mut script = String::from("BEGIN TRANSACTION; ");
            let mut bindings: Vec<(String, serde_json::Value)> =
                vec![(BIND_RECORD_TABLE.into(), RECORD_TABLE.into())];
            for (index, record) in batch.iter().enumerate() {
                let key = format!("k{index}");
                let version = format!("v{index}");
                let value = format!("x{index}");
                // The snapshot lands on the canonical identity, the same
                // one the live path writes and the reads resolve.
                bindings.push(
                    (key.clone(), RecordKey::parse(&record.record).reconstruct().into()),
                );
                bindings.push((version.clone(), record.version.into()));
                bindings.push((
                    value.clone(),
                    record.value.clone().unwrap_or(serde_json::Value::Null),
                ));
                let statement = if record.deleted {
                    format!(
                        "UPSERT type::record($record_table, ${key}) \
                         SET version = ${version}, `value` = NONE, deleted = true, key = ${key} \
                         WHERE version IS NONE OR version < ${version}; "
                    )
                } else {
                    format!(
                        "UPSERT type::record($record_table, ${key}) \
                         SET version = ${version}, `value` = ${value}, deleted = false, key = ${key} \
                         WHERE version IS NONE OR version < ${version}; "
                    )
                };
                script.push_str(&statement);
            }
            script.push_str("COMMIT;");
            let mut response = poll_on_deep_stack("the snapshot import failed", || {
                Box::pin(bind_all(self.engine.query(&script), bindings))
            })?;
            raise_first(&mut response, "the snapshot import failed")?;
        }
        Ok(())
    }

    /// Writes one heartbeat row in the heartbeat namespace and returns how
    /// long the write took (CONTRACT §6).
    ///
    /// # Errors
    /// Returns the error of the heartbeat namespace activation or the
    /// heartbeat write.
    pub fn write_heartbeat(&self) -> Result<Duration, SyncError> {
        let heartbeat = self.heartbeat_client()?;
        let started = std::time::Instant::now();
        poll_on_deep_stack("the heartbeat write failed", || {
            Box::pin(async {
                heartbeat
                    .query("CREATE type::record($table, $key) SET at = time::now();")
                    .bind((BIND_TABLE, HEARTBEAT_TABLE))
                    .bind((
                        BIND_KEY,
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_or_else(|_| String::new(), |d| d.as_millis().to_string()),
                    ))
                    .await
                    .map_err(engine_error("the heartbeat write failed"))
            })
        })
        .map(|_| ())?;
        Ok(started.elapsed())
    }
}

/// Opens the `SurrealKv` engine with the bounded lock-retry window: a
/// concurrent opener of the same directory (a rebuild swap, a probe)
/// holds the lock briefly, and the retry outlives that window.
///
/// # Errors
/// Returns the mapped open error of a failed attempt, or the lock-timeout
/// error after the window closes.
async fn open_kv_with_lock_retry(path: PathBuf) -> Result<Surreal<Db>, SyncError> {
    let mut last_err = None;
    for attempt in 0..20 {
        match Surreal::new::<SurrealKv>(path.clone()).await {
            Ok(engine) => return Ok(engine),
            Err(err) => {
                let msg = err.to_string();
                let is_lock_race = msg.contains("locked")
                    || msg.contains("LOCK")
                    || msg.contains("os error 33")
                    || msg.contains("Resource temporarily unavailable");
                if is_lock_race && attempt < 19 {
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    continue;
                }
                return Err(engine_error(&format!(
                    "the database at {} did not open",
                    path.display()
                ))(err));
            }
        }
    }
    Err(SyncError::Apply(format!(
        "the database at {} did not open: {}",
        path.display(),
        last_err.map_or_else(|| "lock timeout".into(), |e| e.to_string())
    )))
}

/// Polls one engine-open future to completion on a dedicated thread with
/// a stack deep enough for the nested open of the embedded engine. The
/// open runs under the engine task runtime, so every task the open
/// spawns — the session tracker, the notification pump, and the
/// maintenance tasks of the engine — lands on that runtime and stays
/// driven by its worker for the process lifetime, whatever the caller's
/// own scheduler is doing; the async caller only awaits the result.
///
/// # Errors
/// Returns [`SyncError::Apply`] when the open thread cannot start, the
/// engine task runtime cannot start, or the open finishes without a
/// result, and the open's own error otherwise.
async fn open_on_deep_stack<T>(
    open: impl std::future::Future<Output = Result<T, SyncError>> + Send + 'static,
    what: &str,
) -> Result<T, SyncError>
where
    T: Send + 'static,
{
    let runtime = engine_task_runtime()?;
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("surrealdb-engine-open".to_string())
        .stack_size(ENGINE_OPEN_STACK_BYTES)
        .spawn(move || {
            let _ = result_tx.send(runtime.block_on(open));
        })
        .map_err(|err| {
            SyncError::Apply(format!("{what}: the engine open did not start: {err}"))
        })?;
    match result_rx.await {
        Ok(Ok(engine)) => Ok(engine),
        Ok(Err(err)) => Err(err),
        Err(_) => Err(SyncError::Apply(format!(
            "{what}: the engine open did not finish"
        ))),
    }
}

/// Runs one future to completion on a dedicated thread with the engine's
/// stack depth, under the engine task runtime, and blocks the caller
/// until it settles. The embedded engines execute the queries a raw
/// client issues inline on the polling thread — the local engine has no
/// route channel to hand the work to — and the query VM of the engine
/// nests far deeper than the default stacks the runtime and the test
/// runner hand out. The store's own methods poll on `poll_on_deep_stack`;
/// a raw client (see [`RecordCache::facts_client`]) is polled by its
/// holder instead, so a holder that drives one outside this crate's
/// deep-polled methods — an integration test, a tool — runs its futures
/// here.
///
/// The future runs under the engine task runtime's context, so tasks it
/// spawns land beside the engine's own tasks; a panic inside the future
/// propagates to the caller.
///
/// # Errors
/// Returns [`SyncError::Apply`] when the deep thread cannot start.
pub fn on_engine_stack<T>(
    future: impl std::future::Future<Output = T> + Send + 'static,
) -> Result<T, SyncError>
where
    T: Send + 'static,
{
    let runtime = engine_task_runtime()?;
    let handle = std::thread::Builder::new()
        .name("surrealdb-engine-stack".to_string())
        .stack_size(ENGINE_OPEN_STACK_BYTES)
        .spawn(move || runtime.block_on(future))
        .map_err(|err| {
            SyncError::Apply(format!("the engine stack thread did not start: {err}"))
        })?;
    match handle.join() {
        Ok(value) => Ok(value),
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

/// One store operation deeper than one request: the closure builds the
/// operation's future on the deep thread and the join hands the result
/// back. The engine's own tasks — the session tracker above all, which
/// every request resolves its session through — live on the engine task
/// runtime, so an operation never waits on the caller's scheduler: the
/// waker that ends its wait is always a live thread's to fire.
///
/// # Errors
/// Returns [`SyncError::Apply`] when the deep thread cannot start, its
/// runtime cannot start, or the join fails, and the operation's own
/// error otherwise.
pub(crate) fn poll_on_deep_stack<'env, T>(
    what: &str,
    build: impl FnOnce()
              -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<T, SyncError>> + Send + 'env>,
    > + Send
        + 'env,
) -> Result<T, SyncError>
where
    T: Send,
{
    std::thread::scope(|scope| {
        let joined = std::thread::Builder::new()
            .name("surrealdb-engine-poll".to_string())
            .stack_size(ENGINE_OPEN_STACK_BYTES)
            .spawn_scoped(scope, move || -> Result<T, SyncError> {
                let what = what.to_string();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|err| {
                        SyncError::Apply(format!(
                            "{what}: the engine runtime did not start: {err}"
                        ))
                    })?;
                runtime.block_on(build())
            })
            .map_err(|_| {
                SyncError::Apply(format!("{what}: the engine operation did not start"))
            })?;
        joined
            .join()
            .map_err(|_| SyncError::Apply(format!("{what}: the engine operation did not finish")))?
    })
}

/// Binds every variable of one transaction script; the bind order of the
/// builder merges into one variable set.
async fn bind_all(
    query: surrealdb::method::Query<'_, Db>,
    bindings: Vec<(String, serde_json::Value)>,
) -> Result<IndexedResults, SyncError> {
    let mut query = query;
    for (name, value) in bindings {
        query = query.bind((name, value));
    }
    query
        .await
        .map_err(engine_error("the store query failed"))
}

/// Turns the first error of a store response into a [`SyncError::Apply`];
/// an empty error map means every statement of the script succeeded.
fn raise_first(response: &mut IndexedResults, what: &str) -> Result<(), SyncError> {
    let errors = response.take_errors();
    match errors.values().next() {
        Some(e) => Err(SyncError::Apply(format!("{what}: {e}"))),
        None => Ok(()),
    }
}

/// One row of the `record` table as the reads see it.
#[derive(Debug, SurrealValue)]
struct RecordRow {
    value: Option<serde_json::Value>,
    deleted: bool,
}

/// One row of a `SELECT key, value` listing.
#[derive(Debug, SurrealValue)]
struct ListedRecord {
    key: String,
    value: serde_json::Value,
}

/// The convergence state of one stored record: the winning version and
/// the transaction id that produced it.
#[derive(Debug, SurrealValue)]
struct StoredState {
    version: u64,
    tx: Option<String>,
}

/// One record of a snapshot payload: the same shape a change operation
/// carries, so import shares the merge rules of the live path.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotRecord {
    pub record: String,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<serde_json::Value>,
    #[serde(default)]
    pub deleted: bool,
}

const BIND_TABLE: &str = "table";
const BIND_KEY: &str = "key";
const BIND_TX_TABLE: &str = "tx_table";
const BIND_TX_ID: &str = "tx_id";
const BIND_POSITION: &str = "position";
const BIND_META_TABLE: &str = "meta_table";
const BIND_META_KEY: &str = "meta_key";
const BIND_RECORD_TABLE: &str = "record_table";

fn engine_error(what: &str) -> impl Fn(surrealdb::Error) -> SyncError + '_ {
    move |e| SyncError::Apply(format!("{what}: {e}"))
}

#[async_trait]
impl ChangeApplier for RecordCache {
    async fn apply(&self, transaction: &ChangeTransaction) -> Result<ApplyOutcome, SyncError> {
        // The apply path is serialized: the settled check, the version
        // classification, and the atomic write must observe one state.
        let _guard = self.apply_lock.lock().await;
        if self.settled(transaction)? {
            return Ok(ApplyOutcome::Replayed);
        }
        let mut would_apply = false;
        for op in &transaction.operations {
            let (stored_version, stored_writer) = self.stored_state(&op.record)?;
            // The convergent merge (CONTRACT §8): the nanosecond version
            // decides first, the transaction ULID breaks equal-version
            // ties, so every store converges on the same (version, id)
            // order regardless of arrival order.
            let wins = op.version > stored_version
                || (op.version == stored_version
                    && stored_writer.as_deref().is_none_or(|writer| {
                        transaction.transaction_id.0.as_str() > writer
                    }));
            if wins {
                would_apply = true;
                break;
            }
        }
        if would_apply {
            self.apply_atomically(transaction)
        } else {
            self.settle_without_effect(transaction)
        }
    }

    async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
        self.applied()
    }
}

#[cfg(test)]
#[path = "records_tests.rs"]
mod records_tests;

#[cfg(test)]
#[path = "schema_tests.rs"]
mod schema_tests;

