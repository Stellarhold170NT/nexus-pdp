//! The embedded database behind the sync path (ADR-006, CONTRACT §5.2,
//! §8): a `SurrealDB` record cache with the convergent merge of the change
//! stream, the `ACTIVE`/`FRESH` markers of `EDGE_DB_PATH`, the generation
//! layout a rebuild swaps in atomically, and the write-stall heartbeat of
//! CONTRACT §6.
//!
//! Only this crate builds and swaps database directories; the sync path
//! (`edge-sync`) drives it through the traits of the change stream, the
//! retention view, and the rebuild orchestrator; readiness reporting goes
//! through the one state owner of `edge-health` (ADR-007).

#![cfg_attr(test, allow(clippy::unwrap_used))]

pub mod facts;
pub mod generations;
pub mod heartbeat;
pub mod ingest_map;
pub mod markers;
mod record_key;
pub mod records;
pub mod relations;
pub mod triples;
#[cfg(test)]
mod test_support;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use async_trait::async_trait;
use edge_sync::coldstart::SnapshotEnvelope;
use edge_sync::ingest::{ChangeApplier, PassStart, ResumePoint};
use edge_sync::rebuild::{GenerationBuilder, GenerationSwapper};
use edge_sync::retention::RetentionView;
use edge_sync::types::{ApplyOutcome, ChangeTransaction, SyncError};
use surrealdb::Surreal;

pub use records::SnapshotRecord;
pub use heartbeat::{
    HeartbeatTicker, HeartbeatWrite, SLOW_WRITES_TO_STALL, WRITE_BUDGET, WriteStallTracker,
    HEARTBEAT_INTERVAL,
};
pub use markers::{
    cleanup_generations, generation_path, read_active, read_fresh, tick_fresh, write_active,
    write_fresh, Identity, GENERATIONS_DIR,
};
pub use records::{
    RecordCache, DATA_DATABASE, DATA_NAMESPACE, HEARTBEAT_DATABASE, HEARTBEAT_NAMESPACE,
    HEARTBEAT_TABLE, IMPORT_BATCH, META_STREAM_KEY, META_TABLE, RECORD_TABLE, TX_TABLE,
    on_engine_stack,
};
pub use relations::{
    RelationEdge, RelationEndpoint, RelationKind, RelationSettlement, RELATED_TABLE, ASSIGNED_TABLE,
};
pub use facts::{FactKind, FactRow, FactSettlement};
pub use triples::{FactSnapshot, RelationTriple};

/// The store the sync path writes and the query loopback reads: the
/// active record cache plus the generation layout of `EDGE_DB_PATH`.
///
/// Dropping the store closes its database and returns once the lock on the
/// volume is released (see [`RecordCache`]).
pub struct EdgeStore {
    /// `None` in memory mode: no markers, no generations, no persistence.
    db_path: Option<PathBuf>,
    identity: Option<Identity>,
    active: tokio::sync::Mutex<Active>,
    /// The client the heartbeat writes through, set by the first
    /// [`heartbeat_writer`](Self::heartbeat_writer). A swap points it at
    /// the engine that serves from then on.
    heartbeat: HeartbeatClient,
    generation_counter: AtomicU64,
    /// Held by a build, a swap and a cleanup, one at a time: the cleanup
    /// of one swap would remove the directory another is working on.
    generations: tokio::sync::Mutex<()>,
    /// How long a build or a swap waits for an engine it closes.
    close_budget: Duration,
    /// The lock on the volume root, `None` in memory mode. The last field:
    /// it is released after the engine has closed.
    _volume: Option<std::fs::File>,
}

/// The heartbeat client of the serving engine, shared with the writers.
type HeartbeatClient = Arc<Mutex<Option<Arc<Surreal<surrealdb::engine::local::Db>>>>>;

/// The generation that serves right now.
struct Active {
    cache: RecordCache,
    generation: Option<String>,
    covered_through: Option<u64>,
    /// How many swaps this store has made: the generation an ingest pass
    /// names (see [`ChangeApplier::begin_pass`]).
    swaps: u64,
    /// The positions this generation tried to settle and has not. They may
    /// lie below the last settled one.
    unsettled: Mutex<BTreeSet<u64>>,
}

impl Active {
    fn serving(
        cache: RecordCache,
        generation: Option<String>,
        covered_through: Option<u64>,
        swaps: u64,
    ) -> Self {
        Active {
            cache,
            generation,
            covered_through,
            swaps,
            unsettled: Mutex::default(),
        }
    }

    fn unsettled(&self) -> std::sync::MutexGuard<'_, BTreeSet<u64>> {
        self.unsettled.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The position everything through which is settled, as far as this
    /// process tried: below [`position`](Self::position) while an earlier
    /// change still fails. A change that failed before a restart is not
    /// known here; the hub, which never saw its ack, delivers it again.
    fn settled_through(&self) -> Result<Option<u64>, SyncError> {
        let position = self.position()?;
        Ok(match self.unsettled().first() {
            Some(first) => position.map(|position| position.min(first.saturating_sub(1))),
            None => position,
        })
    }

    /// The highest settled position, floored by the position the generation
    /// covers: a snapshot-borne generation settles everything at or below
    /// its position, so ingest resumes after it even before the first
    /// live transaction settles (CONTRACT §8).
    fn position(&self) -> Result<Option<u64>, SyncError> {
        let settled = self.cache.applied()?;
        Ok(match (settled, self.covered_through) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        })
    }

    /// One settled transaction: the serving rows of the facts graph first
    /// (the ingestion mapping of CONTRACT §1), then the verbatim record
    /// rows. The caller holds the active lock over both, so a decision
    /// never reads half of a multi-part change (CONTRACT §8). A rejected
    /// operation settles nothing: the mapping runs before any write. A
    /// change the snapshot of the generation covers is settled already.
    async fn settle(&self, transaction: &ChangeTransaction) -> Result<ApplyOutcome, SyncError> {
        let covered = self
            .covered_through
            .is_some_and(|covered| transaction.position <= covered);
        self.unsettled().insert(transaction.position);
        let result = match ingest_map::settle(&self.cache, transaction) {
            Ok(()) => self.cache.apply(transaction).await,
            Err(error) => Err(error),
        };
        match result {
            Ok(outcome) => {
                self.unsettled().remove(&transaction.position);
                Ok(outcome)
            }
            Err(_) if covered => {
                self.unsettled().remove(&transaction.position);
                Ok(ApplyOutcome::Replayed)
            }
            Err(error) => Err(error),
        }
    }
}

impl EdgeStore {
    /// Opens an in-memory store: the unit-test and development shape. No
    /// markers, no generations.
    ///
    /// # Errors
    /// Returns the error of the in-memory engine open or the namespace
    /// configuration.
    pub async fn open_in_memory() -> Result<Self, SyncError> {
        let cache = RecordCache::open_in_memory().await?;
        Ok(EdgeStore {
            db_path: None,
            identity: None,
            active: tokio::sync::Mutex::new(Active::serving(cache, None, None, 0)),
            heartbeat: HeartbeatClient::default(),
            generation_counter: AtomicU64::new(0),
            generations: tokio::sync::Mutex::default(),
            close_budget: records::CLOSE_BUDGET,
            _volume: None,
        })
    }

    /// Opens the persistent store at `db_path` (`EDGE_DB_PATH`). The
    /// `ACTIVE` marker names the generation that serves; without one, the
    /// first generation is created empty and becomes active. A marker
    /// naming a lost or incomplete generation refuses the open: reopening
    /// onto its directory would fabricate an empty database on the very
    /// path the settled state lived at, and the store never serves a
    /// partial data set (CONTRACT §8).
    ///
    /// The store holds the lock on the root for its whole life, across
    /// swaps, and reads `ACTIVE` under it: a store that waited for its
    /// predecessor opens the generation the predecessor served last.
    ///
    /// # Errors
    /// Returns [`SyncError::Apply`] when another live process holds the
    /// root, [`SyncError::Io`] when the database root or the first
    /// generation directory does not prepare, when the `ACTIVE` marker
    /// names a generation directory that is gone, or when the served
    /// generation's position file does not read; and the error of the
    /// engine open or the namespace configuration.
    pub async fn open(db_path: PathBuf, identity: Identity) -> Result<Self, SyncError> {
        std::fs::create_dir_all(&db_path)
            .map_err(|e| SyncError::Io(format!("database root {}: {e}", db_path.display())))?;
        let volume = markers::lock_volume(&db_path, records::LOCK_WAIT).await?;
        let marker = read_active(&db_path)?;
        let (generation, covered_through) = if let Some(marker) = marker {
            let dir = generation_path(&db_path, &marker.generation);
            if !dir.is_dir() {
                return Err(SyncError::Io(format!(
                    "the active generation {} is missing its directory at {}: \
                     the settled state is not on the volume, so it will not be served",
                    marker.generation,
                    dir.display()
                )));
            }
            // A generation this code built always carries its position
            // file; falling back to the marker would mask an incomplete
            // one, so the read stays strict.
            let covered = generations::read_position(&dir)?;
            (Some(marker.generation), Some(covered))
        } else {
            let generation = "gen-boot";
            let dir = generation_path(&db_path, generation);
            std::fs::create_dir_all(&dir).map_err(|e| {
                SyncError::Io(format!("generation directory {}: {e}", dir.display()))
            })?;
            std::fs::write(dir.join(generations::POSITION_FILE), "0").map_err(|e| {
                SyncError::Io(format!(
                    "the position file in {}: {e}",
                    dir.display()
                ))
            })?;
            write_active(
                &db_path,
                &generations::marker_of(&identity, generation, 0),
            )?;
            (Some(generation.to_string()), Some(0))
        };
        let cache = RecordCache::open_at(&generation_path(
            &db_path,
            generation.as_deref().unwrap_or_default(),
        ))
        .await?;
        Ok(EdgeStore {
            db_path: Some(db_path),
            identity: Some(identity),
            active: tokio::sync::Mutex::new(Active::serving(
                cache,
                generation,
                covered_through,
                0,
            )),
            heartbeat: HeartbeatClient::default(),
            generation_counter: AtomicU64::new(0),
            generations: tokio::sync::Mutex::default(),
            close_budget: records::CLOSE_BUDGET,
            _volume: Some(volume),
        })
    }

    /// The value of one record, or `None` when absent or tombstoned.
    ///
    /// # Errors
    /// Returns the error of the record read.
    pub async fn get(&self, record: &str) -> Result<Option<serde_json::Value>, SyncError> {
        self.active.lock().await.cache.get(record)
    }

    /// The records the store serves, tombstones skipped.
    ///
    /// # Errors
    /// Returns the error of the record listing.
    pub async fn list(
        &self,
    ) -> Result<std::collections::BTreeMap<String, serde_json::Value>, SyncError> {
        self.active.lock().await.cache.list()
    }

    /// Writes one relation edge as alive: the assigned edge from an actor
    /// to an instance or the related edge between two instances, at the
    /// composite edge id, tombstone cleared when this settlement is newer.
    ///
    /// # Errors
    /// Returns the error of the relation write.
    pub async fn set_relation(
        &self,
        settlement: &RelationSettlement,
    ) -> Result<(), SyncError> {
        self.active.lock().await.cache.set_relation(settlement)
    }

    /// Marks one relation edge deleted: the tombstone moves in place on
    /// the composite edge id and keeps blocking older settlements.
    ///
    /// # Errors
    /// Returns the error of the relation delete.
    pub async fn delete_relation(
        &self,
        settlement: &RelationSettlement,
    ) -> Result<(), SyncError> {
        self.active
            .lock()
            .await
            .cache
            .delete_relation(settlement)
    }

    /// The stored state of one relation edge, tombstones included, or
    /// `None` when no row sits at the composite edge id.
    ///
    /// # Errors
    /// Returns the error of the relation read.
    pub async fn relation(
        &self,
        kind: RelationKind,
        edge_id: &[String],
    ) -> Result<Option<RelationEdge>, SyncError> {
        self.active.lock().await.cache.relation(kind, edge_id)
    }

    /// Writes one fact as alive: the actor or instance row at the
    /// composite record id, tombstone cleared when this settlement is
    /// newer. The attribute bag follows the three wire states: an absent
    /// input preserves the stored bag, an empty object clears it, a
    /// supplied object replaces it.
    ///
    /// # Errors
    /// Returns the error of the fact write.
    pub async fn set_fact(&self, settlement: &FactSettlement) -> Result<(), SyncError> {
        self.active.lock().await.cache.set_fact(settlement)
    }

    /// Marks one fact deleted: the tombstone moves in place on the
    /// composite record id and the stored attribute bag clears with it.
    ///
    /// # Errors
    /// Returns the error of the fact delete.
    pub async fn delete_fact(&self, settlement: &FactSettlement) -> Result<(), SyncError> {
        self.active
            .lock()
            .await
            .cache
            .delete_fact(settlement)
    }

    /// The stored state of one fact, tombstones included, or `None` when
    /// no row sits at the composite record id.
    ///
    /// # Errors
    /// Returns the error of the fact read.
    pub async fn fact(&self, kind: FactKind, id: &[String]) -> Result<Option<FactRow>, SyncError> {
        self.active.lock().await.cache.fact(kind, id)
    }

    /// The live assigned edges that point from one actor endpoint: the
    /// actor side of the triples reads (CONTRACT §1).
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub async fn assigned_from(
        &self,
        source: &RelationEndpoint,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        self.active.lock().await.cache.assigned_from(source)
    }

    /// The live assigned edges that point at one instance endpoint: the
    /// instance side of the triples reads (CONTRACT §1).
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub async fn assigned_to(
        &self,
        target: &RelationEndpoint,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        self.active.lock().await.cache.assigned_to(target)
    }

    /// The live related edges that touch one instance endpoint on either
    /// side (CONTRACT §1).
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub async fn related_touching(
        &self,
        endpoint: &RelationEndpoint,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        self.active
            .lock()
            .await
            .cache
            .related_touching(endpoint)
    }

    /// The live facts of one table with their attribute bags (CONTRACT
    /// §1: the attribute-fact evaluation reads these).
    ///
    /// # Errors
    /// Returns the error of the fact read.
    pub async fn live_facts(&self, kind: FactKind) -> Result<Vec<FactSnapshot>, SyncError> {
        self.active.lock().await.cache.live_facts(kind)
    }

    /// The generation that serves right now.
    pub async fn generation(&self) -> Option<String> {
        self.active.lock().await.generation.clone()
    }

    /// The stream position the served generation covers.
    pub async fn covered_through(&self) -> Option<u64> {
        self.active.lock().await.covered_through
    }

    /// A heartbeat writer on the served engine (CONTRACT §6), which
    /// follows a generation swap. The heartbeat lives in its own namespace
    /// beside the record data.
    ///
    /// # Errors
    /// Returns the error of the heartbeat namespace activation.
    pub async fn heartbeat_writer(
        &self,
    ) -> Result<impl HeartbeatWrite + use<>, SyncError> {
        let active = self.active.lock().await;
        let client = active.cache.heartbeat_client()?;
        set_client(&self.heartbeat, client);
        Ok(EngineHeartbeat {
            client: Arc::clone(&self.heartbeat),
        })
    }

    /// Removes every generation directory except the active one; a
    /// leftover directory from a crashed swap only wastes volume.
    ///
    /// # Errors
    /// Returns [`SyncError::Io`] when no active generation names the
    /// directory to keep or the cleanup walk fails.
    pub async fn cleanup(&self) -> Result<u64, SyncError> {
        let _generations = self.generations.lock().await;
        let active = self.active.lock().await;
        let Some(db_path) = &self.db_path else {
            return Ok(0);
        };
        let keep = active
            .generation
            .clone()
            .ok_or_else(|| SyncError::Io("no active generation to keep".into()))?;
        markers::cleanup_generations(db_path, &keep)
    }
}

fn set_client(slot: &HeartbeatClient, client: Surreal<surrealdb::engine::local::Db>) {
    *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(client));
}

/// One heartbeat write against the served engine.
struct EngineHeartbeat {
    client: HeartbeatClient,
}

impl HeartbeatWrite for EngineHeartbeat {
    async fn write(&self) -> std::time::Duration {
        let started = std::time::Instant::now();
        let client = self
            .client
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some(client) = client else {
            return heartbeat::WRITE_BUDGET + std::time::Duration::from_secs(1);
        };
        let wrote = client
            .query("CREATE type::record($table, $key) SET at = time::now();")
            .bind(("table", records::HEARTBEAT_TABLE))
            .bind((
                "key",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or_else(|_| String::new(), |d| d.as_millis().to_string()),
            ))
            .await;
        if let Err(e) = wrote {
            // A failed heartbeat write is a slow write in the CONTRACT §6
            // sense: the store could not write in time. The budget is the
            // stall boundary, so an error reports over it.
            tracing::warn!(error = %e, "the heartbeat write failed");
            return heartbeat::WRITE_BUDGET + std::time::Duration::from_secs(1);
        }
        started.elapsed()
    }
}

#[async_trait]
impl ChangeApplier for EdgeStore {
    async fn apply(&self, transaction: &ChangeTransaction) -> Result<ApplyOutcome, SyncError> {
        self.active.lock().await.settle(transaction).await
    }

    async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
        self.active.lock().await.settled_through()
    }

    async fn begin_pass(&self) -> Result<PassStart, SyncError> {
        let active = self.active.lock().await;
        Ok(PassStart {
            resume: ResumePoint::After(active.settled_through()?.unwrap_or(0)),
            generation: active.swaps,
        })
    }

    async fn apply_in(
        &self,
        generation: u64,
        transaction: &ChangeTransaction,
    ) -> Result<ApplyOutcome, SyncError> {
        let active = self.active.lock().await;
        if active.swaps != generation {
            return Err(SyncError::Apply(
                "a rebuilt generation was swapped in during the pass; the next pass resumes \
                 from its position"
                    .into(),
            ));
        }
        active.settle(transaction).await
    }

    /// Tries the transaction on an empty database in memory: what fails
    /// there fails for its content, not for the state of the volume.
    async fn refuses(&self, transaction: &ChangeTransaction) -> Option<String> {
        let trial = Active::serving(RecordCache::open_in_memory().await.ok()?, None, None, 0);
        trial.settle(transaction).await.err().map(|error| error.to_string())
    }
}

#[async_trait]
impl RetentionView for EdgeStore {
    async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
        ChangeApplier::applied_position(self).await
    }

    async fn covered_through(&self) -> Result<Option<u64>, SyncError> {
        Ok(EdgeStore::covered_through(self).await)
    }
}

#[async_trait]
impl GenerationBuilder for EdgeStore {
    /// Builds a generation from the snapshot: a fresh directory, a fresh
    /// engine, the records imported with the convergent merge. Nothing is
    /// swapped yet, so a failed build leaves serving untouched (CONTRACT
    /// §8: no serving from a partial data set).
    async fn build(&self, envelope: &SnapshotEnvelope) -> Result<String, SyncError> {
        let Some(db_path) = &self.db_path else {
            return Err(SyncError::Snapshot(
                "a snapshot cannot build a generation in memory mode".into(),
            ));
        };
        let records = generations::parse_database_payload(&envelope.database)?;
        let _generations = self.generations.lock().await;
        let generation = generations::next_generation_name(&self.generation_counter);
        let dir = generation_path(db_path, &generation);
        std::fs::create_dir_all(&dir).map_err(|e| {
            SyncError::Io(format!("generation directory {}: {e}", dir.display()))
        })?;
        let fresh = RecordCache::open_at(&dir).await?;
        let imported = fresh.import(&records);
        // Closed off this worker thread, a failed import included, and
        // before the sidecar files name the generation complete: the swap
        // opens the same directory right after. A close that did not
        // finish leaves the generation without them, so it never swaps in.
        fresh.close_within(self.close_budget).await?;
        imported?;
        generations::write_sidecar_files(&dir, envelope)?;
        Ok(generation)
    }

    /// The bytes free on the volume holding the database directory.
    fn free_bytes(&self) -> Result<u64, SyncError> {
        match &self.db_path {
            Some(db_path) => generations::free_bytes(db_path),
            None => Err(SyncError::Snapshot(
                "a rebuild has no volume in memory mode".into(),
            )),
        }
    }
}

#[async_trait]
impl GenerationSwapper for EdgeStore {
    /// Swaps a built generation in atomically: the `ACTIVE` marker flips
    /// to the new generation in one rename, the served engine reopens on
    /// the new files, and the stale directories are cleaned up (CONTRACT
    /// §8). The superseded engine closes after the new one serves, and
    /// before its directory goes. Once the new generation serves, the swap
    /// has succeeded: a superseded engine that does not close is logged,
    /// and its directory stays for a later cleanup.
    ///
    /// The new generation holds only what its snapshot covers. A generation
    /// that covers less than the serving one has applied is refused: the
    /// hub was told that those changes are applied and never sends them
    /// again, so the swap would lose them. The rebuild asks for a newer
    /// snapshot then, with the ingest stopped if the stream keeps passing
    /// it.
    async fn swap(&self, generation: &str) -> Result<(), SyncError> {
        let Some(db_path) = &self.db_path else {
            return Err(SyncError::Snapshot(
                "a snapshot cannot swap a generation in memory mode".into(),
            ));
        };
        let identity = self
            .identity
            .as_ref()
            .ok_or_else(|| SyncError::Snapshot("the store has no identity".into()))?;
        let _generations = self.generations.lock().await;
        generations::generation_ready(db_path, generation)?;
        let position = generations::read_position(&generation_path(db_path, generation))?;
        let cache = RecordCache::open_at(&generation_path(db_path, generation)).await?;
        let prepared = cache.heartbeat_client();
        // The marker flips and the engine is replaced under one lock and
        // with no await between: no change settles on the old generation
        // once the marker names the new one, and a caller that stops
        // waiting never leaves the two apart.
        let mut active = self.active.lock().await;
        let prepared = prepared.and_then(|heartbeat| {
            if let Some(applied) = active.position()?.filter(|applied| *applied > position) {
                return Err(SyncError::Snapshot(format!(
                    "the generation {generation} covers the changes through {position}, and the \
                     serving one has applied them through {applied}: the swap needs a newer snapshot"
                )));
            }
            write_active(
                db_path,
                &generations::marker_of(identity, generation, position),
            )?;
            Ok(heartbeat)
        });
        let heartbeat = match prepared {
            Ok(heartbeat) => heartbeat,
            Err(refused) => {
                // Serving goes on while the unused engine closes.
                drop(active);
                if let Err(error) = cache.close_within(self.close_budget).await {
                    tracing::error!(%error, "the unused database did not close");
                }
                return Err(refused);
            }
        };
        let swaps = active.swaps + 1;
        let serving = Active::serving(cache, Some(generation.to_string()), Some(position), swaps);
        let superseded = std::mem::replace(&mut *active, serving).cache;
        if self
            .heartbeat
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
        {
            set_client(&self.heartbeat, heartbeat);
        }
        drop(active);
        if let Err(error) = superseded.close_within(self.close_budget).await {
            tracing::error!(%error, "the superseded database did not close; its directory stays");
            return Ok(());
        }
        // A leftover directory from an older generation only wastes
        // volume; its removal never misleads serving.
        if let Err(error) = markers::cleanup_generations(db_path, generation) {
            tracing::warn!(%error, "the superseded generations stay on the volume");
        }
        Ok(())
    }
}

/// Runs the freshness ticker of CONTRACT §7.3: writes the `FRESH` marker
/// every 30 seconds while the PDP serves and is current. The caller owns
/// the current/ stale decision through `is_current`.
pub async fn run_fresh_ticker(
    db_path: PathBuf,
    identity: Identity,
    is_current: Arc<dyn Fn() -> bool + Send + Sync>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut shutdown = shutdown;
    loop {
        if *shutdown.borrow_and_update() {
            break;
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(0));
        match markers::tick_fresh(&db_path, &identity, is_current(), now) {
            Ok(wrote) if wrote => {
                tracing::trace!("the FRESH marker advanced");
            }
            Ok(_) => {}
            Err(e) => tracing::warn!(error = %e, "the FRESH marker write failed"),
        }
        let _ = tokio::time::timeout(
            heartbeat::HEARTBEAT_INTERVAL,
            shutdown.changed(),
        )
        .await;
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod store_tests;

#[cfg(test)]
#[path = "ingest_map_tests.rs"]
mod ingest_map_tests;

#[cfg(test)]
#[path = "reopen_tests.rs"]
mod reopen_tests;

#[cfg(test)]
#[path = "close_tests.rs"]
mod close_tests;

#[cfg(test)]
#[path = "swap_tests.rs"]
mod swap_tests;
