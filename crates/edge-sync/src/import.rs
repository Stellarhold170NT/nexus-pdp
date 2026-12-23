//! The snapshot import path (CONTRACT §8): a LOCAL_SNAP-style archive —
//! a manifest beside its chunk messages — assembles, verifies, parses,
//! builds a fresh generation beside the served one and swaps it in
//! atomically; ingest then resumes after the snapshot position, so the
//! replayed stream settles without effect and the served state converges.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::coldstart::{assemble, parse_envelope, verify_payload, SnapshotChunk};
use crate::rebuild::{
    GenerationBuilder, GenerationSwapper, RebuildOrchestrator, RebuildOutcome, RebuildReporter,
};
use crate::types::SyncError;

/// The manifest of a snapshot archive (CONTRACT §8): the description the
/// control plane publishes beside the chunk messages. The field names and
/// shapes follow the captured `LOCAL_SNAP` manifest. The
/// `schema_version: 2` fields the current hub exports (`unpacked_bytes`,
/// `entry_count`, `storage`, `migration_version`, COMPAT-MATRIX §3.1) are
/// carried and validated by the archive path
/// ([`crate::archive`]); a v1 manifest without them still parses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SnapshotManifest {
    /// The archive schema the hub exported; informational — the payload
    /// gates decide what this path can materialize, not the label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<u64>,
    /// The export kind, `data` on the cold-start snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The identity the hub assigned to the snapshot.
    pub snapshot_id: String,
    /// The stream position the snapshot covers; ingest resumes after it.
    pub wal_seq: u64,
    /// The number of chunk messages the archive arrives in.
    pub chunk_count: u32,
    /// The exact byte size of the assembled payload.
    pub total_bytes: u64,
    /// The SHA-256 of the assembled payload, lowercase hex.
    pub sha256: String,
    /// The byte size of the archive once decompressed (`schema_version` 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unpacked_bytes: Option<u64>,
    /// The member count the hub exported (`schema_version` 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_count: Option<u64>,
    /// The embedded migration level of the snapshot (`schema_version` 2;
    /// `6` on the current hub).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_version: Option<u64>,
    /// The engine and version that wrote the snapshot (`schema_version` 2;
    /// `surrealkv`/`4.0.1` on the current hub).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<crate::archive::SnapshotStorage>,
}

/// One cold-start import (CONTRACT §8): the manifest plus its chunk
/// messages go through completeness, integrity and coherence gates, and
/// only a fully verified archive reaches the build-and-swap pass. A
/// failed gate leaves the served generation untouched: no serving from a
/// partial data set.
pub struct SnapshotImporter<B: GenerationBuilder + ?Sized, S: GenerationSwapper + ?Sized> {
    builder: Arc<B>,
    swapper: Arc<S>,
    reporter: Arc<dyn RebuildReporter>,
    db_path_on_own_volume: bool,
}

impl<B: GenerationBuilder + ?Sized, S: GenerationSwapper + ?Sized> SnapshotImporter<B, S> {
    #[must_use]
    pub fn new(
        builder: Arc<B>,
        swapper: Arc<S>,
        reporter: Arc<dyn RebuildReporter>,
        db_path_on_own_volume: bool,
    ) -> Self {
        SnapshotImporter {
            builder,
            swapper,
            reporter,
            db_path_on_own_volume,
        }
    }

    /// Imports one archive: assembles the chunks, cross-checks the
    /// manifest's chunk count and byte total, verifies the SHA-256 over
    /// the assembled payload before it is parsed, and refuses a manifest
    /// that disagrees with the snapshot it describes. The verified payload
    /// then goes through the rebuild pass — headroom, build, swap — so
    /// the outcome and the health reporting match a mid-stream rebuild.
    ///
    /// # Errors
    /// Returns [`SyncError::Snapshot`] when the chunk count, the byte
    /// total, the digest, the envelope or the manifest position do not
    /// cohere, and the builder or swapper error of the failed pass; the
    /// served generation stays untouched.
    pub async fn import(
        &self,
        manifest: &SnapshotManifest,
        chunks: impl IntoIterator<Item = SnapshotChunk>,
    ) -> Result<RebuildOutcome, SyncError> {
        let chunks: Vec<SnapshotChunk> = chunks.into_iter().collect();
        if u64::from(manifest.chunk_count) != chunks.len() as u64 {
            return Err(SyncError::Snapshot(format!(
                "the manifest announces {} chunks but {} arrived",
                manifest.chunk_count,
                chunks.len()
            )));
        }
        for chunk in &chunks {
            if chunk.total != manifest.chunk_count {
                return Err(SyncError::Snapshot(format!(
                    "chunk {} announces {} chunks, the manifest announces {}",
                    chunk.index, chunk.total, manifest.chunk_count
                )));
            }
        }
        let payload = assemble(chunks)?;
        if payload.len() as u64 != manifest.total_bytes {
            return Err(SyncError::Snapshot(format!(
                "the assembled payload is {} bytes, the manifest announces {}",
                payload.len(),
                manifest.total_bytes
            )));
        }
        // The digest gates the parse: an archive that fails it is never
        // looked at as a snapshot (CONTRACT §8).
        verify_payload(&payload, &manifest.sha256)?;
        // A schema_version 2 archive arrives as a zstd-compressed tar; the
        // v1 form is the JSON envelope. The gate follows the payload, not
        // the manifest label (COMPAT-MATRIX §3.1).
        let pass = RebuildOrchestrator::new(
            self.builder.clone(),
            self.swapper.clone(),
            self.reporter.clone(),
            Some(manifest.sha256.clone()),
            self.db_path_on_own_volume,
        );
        if crate::archive::is_zstd_archive(&payload) {
            let envelope = crate::archive::ingest_archive(manifest, &payload)?;
            return pass.run_envelope(&envelope, payload.len() as u64).await;
        }
        let envelope = parse_envelope(&payload)?;
        if envelope.position != manifest.wal_seq {
            return Err(SyncError::Snapshot(format!(
                "the manifest covers position {}, the snapshot carries {}",
                manifest.wal_seq, envelope.position
            )));
        }
        // The pass consumes the parsed envelope; the digest check already
        // ran above, and one build-and-swap path keeps one reporting
        // shape with the served generation untouched on every failure.
        pass.run_envelope(&envelope, payload.len() as u64).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use serde_json::Value;

    use crate::coldstart::{payload_sha256, SnapshotEnvelope};
    use crate::ingest::{ChangeApplier, IngestSummary, Ingestor};
    use crate::rebuild::{required_free_bytes, NoopReporter};
    use crate::source::MemorySource;
    use crate::types::{
        ApplyOutcome, ChangeOperation, ChangeTransaction, OperationAction, TransactionId,
    };

    use super::*;

    /// One stored record row: the convergence state the merge decides on.
    #[derive(Clone, Debug, Default, PartialEq)]
    struct Row {
        version: u64,
        writer: Option<String>,
        value: Option<Value>,
        deleted: bool,
    }

    /// The state of one store: the served records, the settled
    /// transactions and the position bookkeeping, plus the generations
    /// built but not swapped yet.
    #[derive(Default)]
    struct State {
        records: BTreeMap<String, Row>,
        settled: HashSet<String>,
        applied: Option<u64>,
        covered: Option<u64>,
        generation: Option<String>,
        pending: BTreeMap<String, (BTreeMap<String, Row>, u64)>,
    }

    /// The in-memory store the import tests drive: one object carrying
    /// the three roles the real split gives `edge-store` — the
    /// [`ChangeApplier`] the ingest pipeline settles on, the
    /// [`GenerationBuilder`] and [`GenerationSwapper`] the import path
    /// drives, and the read-back surface — with the convergent merge of
    /// CONTRACT §8: a write lands only when its (version, transaction id)
    /// pair sorts after the stored one, replays settle without effect,
    /// and the applied position never sits behind the covered one.
    struct MemorySnapshotStore {
        state: std::sync::Mutex<State>,
        counter: AtomicU64,
        free: AtomicU64,
    }

    impl MemorySnapshotStore {
        fn store() -> Arc<Self> {
            Arc::new(Self {
                state: std::sync::Mutex::new(State::default()),
                counter: AtomicU64::new(0),
                free: AtomicU64::new(1_000_000),
            })
        }

        fn without_headroom() -> Arc<Self> {
            let store = Self::store();
            store.free.store(1, Ordering::SeqCst);
            store
        }

        /// The alive records the store serves, tombstones skipped.
        fn list(&self) -> BTreeMap<String, Value> {
            self.state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .records
                .iter()
                .filter(|(_, row)| !row.deleted)
                .map(|(record, row)| (record.clone(), row.value.clone().unwrap_or(Value::Null)))
                .collect()
        }

        fn generation_name(&self) -> Option<String> {
            self.state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .generation
                .clone()
        }

        fn covered(&self) -> Option<u64> {
            self.state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .covered
        }
    }

    #[async_trait]
    impl GenerationBuilder for MemorySnapshotStore {
        /// Builds a fresh generation from the snapshot payload alone: the
        /// rows land on their record key under the import guard — a row
        /// lands only when strictly newer than what the fresh generation
        /// already holds — and nothing is swapped yet.
        async fn build(&self, envelope: &SnapshotEnvelope) -> Result<String, SyncError> {
            let incoming: Vec<Value> = serde_json::from_slice(&envelope.database)
                .map_err(|e| {
                    SyncError::Snapshot(format!("the snapshot database payload is malformed: {e}"))
                })?;
            let mut imported: BTreeMap<String, Row> = BTreeMap::new();
            for entry in incoming {
                let record = entry
                    .get("record")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        SyncError::Snapshot("the snapshot record carries no record key".into())
                    })?
                    .to_string();
                let version = entry
                    .get("version")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| {
                        SyncError::Snapshot("the snapshot record carries no version".into())
                    })?;
                let deleted = entry
                    .get("deleted")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let value = (!deleted).then(|| entry.get("value").cloned().unwrap_or(Value::Null));
                let newer = imported
                    .get(&record)
                    .is_none_or(|row: &Row| version > row.version);
                if newer {
                    imported.insert(
                        record,
                        Row {
                            version,
                            writer: None,
                            value,
                            deleted,
                        },
                    );
                }
            }
            let generation = format!(
                "gen-{}",
                self.counter.fetch_add(1, Ordering::SeqCst)
            );
            self.state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .pending
                .insert(generation.clone(), (imported, envelope.position));
            Ok(generation)
        }

        fn free_bytes(&self) -> Result<u64, SyncError> {
            Ok(self.free.load(Ordering::SeqCst))
        }
    }

    #[async_trait]
    impl GenerationSwapper for MemorySnapshotStore {
        /// Swaps a built generation in: the fresh generation holds only
        /// what the snapshot carried, so the served state, the settled
        /// transactions and the applied position reset to the snapshot
        /// and the stream replays forward from the covered position
        /// (CONTRACT §8).
        async fn swap(&self, generation: &str) -> Result<(), SyncError> {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let (records, position) = state
                .pending
                .remove(generation)
                .ok_or_else(|| SyncError::Apply(format!("generation {generation} was never built")))?;
            state.records = records;
            state.settled.clear();
            state.applied = None;
            state.covered = Some(position);
            state.generation = Some(generation.to_string());
            Ok(())
        }
    }

    #[async_trait]
    impl ChangeApplier for MemorySnapshotStore {
        /// Applies one transaction with the convergent merge: the settled
        /// check short-circuits a replay, each operation lands only when
        /// its (version, transaction id) pair sorts after the stored one,
        /// and every settled transaction moves the applied position.
        async fn apply(&self, tx: &ChangeTransaction) -> Result<ApplyOutcome, SyncError> {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.settled.contains(&tx.transaction_id.0) {
                return Ok(ApplyOutcome::Replayed);
            }
            let mut landed = false;
            for op in &tx.operations {
                let (stored_version, stored_writer) = state
                    .records
                    .get(&op.record)
                    .map_or((0, None), |row| (row.version, row.writer.clone()));
                let wins = op.version > stored_version
                    || (op.version == stored_version
                        && stored_writer.as_deref().is_none_or(|writer| {
                            tx.transaction_id.0.as_str() > writer
                        }));
                if !wins {
                    continue;
                }
                landed = true;
                let row = state.records.entry(op.record.clone()).or_default();
                row.version = op.version;
                row.writer = Some(tx.transaction_id.0.clone());
                match op.action {
                    OperationAction::Set => {
                        row.value = op.value.clone();
                        row.deleted = false;
                    }
                    OperationAction::Delete => {
                        row.value = None;
                        row.deleted = true;
                    }
                }
            }
            if state.applied.is_none_or(|applied| applied < tx.position) {
                state.applied = Some(tx.position);
            }
            state.settled.insert(tx.transaction_id.0.clone());
            Ok(if landed {
                ApplyOutcome::Applied
            } else {
                ApplyOutcome::Stale
            })
        }

        /// The last settled position, floored by the covered position the
        /// swap installed: ingest resumes after the snapshot position
        /// even before the first live transaction settles (CONTRACT §8).
        async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Ok(match (state.applied, state.covered) {
                (Some(applied), Some(covered)) => Some(applied.max(covered)),
                (applied, covered) => applied.or(covered),
            })
        }
    }

    /// The serialized envelope of a LOCAL_SNAP-style archive: the same
    /// shape the cold-start path parses.
    fn envelope_payload(position: u64, records: &Value) -> Vec<u8> {
        let envelope = SnapshotEnvelope {
            position,
            bundle: b"rego bundle".to_vec(),
            schema: serde_json::json!({"actor": {"name": "string"}}),
            database: serde_json::to_vec(&records).unwrap(),
        };
        serde_json::to_vec(&envelope).unwrap()
    }

    /// The manifest in the captured `LOCAL_SNAP` shape (schema version 2,
    /// kind `data`), with the fields this path does not consume present
    /// exactly as the hub publishes them.
    fn captured_style_manifest(payload: &[u8], position: u64, chunk_count: u32) -> SnapshotManifest {
        serde_json::from_str(&format!(
            r#"{{
                "schema_version": 2,
                "env_hex": "80e43af3de984ffcb662f61dd531ca52",
                "kind": "data",
                "snapshot_id": "01MABZ1HK77KBYCFRHMVZ0GQY4",
                "wal_seq": {position},
                "chunk_count": {chunk_count},
                "total_bytes": {total_bytes},
                "sha256": "{sha256}",
                "unpacked_bytes": 63310,
                "entry_count": 17,
                "storage": {{"engine": "surrealkv", "surrealdb": "4.0.1"}},
                "migration_version": 6
            }}"#,
            total_bytes = payload.len(),
            sha256 = payload_sha256(payload),
        ))
        .unwrap()
    }

    /// Splits the payload into the chunk messages the archive arrives in.
    fn split_payload(payload: &[u8], chunk_size: usize) -> Vec<SnapshotChunk> {
        let total = u32::try_from(payload.len().div_ceil(chunk_size)).expect("chunk count fits");
        payload
            .chunks(chunk_size)
            .enumerate()
            .map(|(index, slice)| SnapshotChunk {
                index: u32::try_from(index).expect("chunk index fits"),
                total,
                payload: slice.to_vec(),
            })
            .collect()
    }

    /// The full archive: the captured-style manifest beside its chunks.
    fn archive(position: u64, records: &Value, chunk_size: usize) -> (SnapshotManifest, Vec<SnapshotChunk>) {
        let payload = envelope_payload(position, records);
        let chunks = split_payload(&payload, chunk_size);
        let chunk_count = u32::try_from(chunks.len()).expect("chunk count fits");
        (captured_style_manifest(&payload, position, chunk_count), chunks)
    }

    fn set_tx(position: u64, id: &str, record: &str, version: u64, value: Value) -> ChangeTransaction {
        ChangeTransaction {
            transaction_id: TransactionId(id.to_string()),
            position,
            timestamp_millis: i64::try_from(version).expect("version fits in i64"),
            operations: vec![ChangeOperation {
                record: record.to_string(),
                action: OperationAction::Set,
                value: Some(value),
                version,
            }],
        }
    }

    fn delete_tx(position: u64, id: &str, record: &str, version: u64) -> ChangeTransaction {
        ChangeTransaction {
            transaction_id: TransactionId(id.to_string()),
            position,
            timestamp_millis: i64::try_from(version).expect("version fits in i64"),
            operations: vec![ChangeOperation {
                record: record.to_string(),
                action: OperationAction::Delete,
                value: None,
                version,
            }],
        }
    }

    /// One ingest pass over the source.
    async fn catch_up(
        store: &Arc<MemorySnapshotStore>,
        source: &Arc<MemorySource>,
    ) -> IngestSummary {
        Ingestor::new(
            store.clone(),
            source.clone(),
            4,
            Duration::from_millis(10),
        )
        .catch_up_once()
        .await
        .unwrap()
    }

    /// The records of the golden snapshot the tests import.
    fn snapshot_records() -> Value {
        serde_json::json!([
            {"record": "actor:1", "version": 1000, "value": {"name": "imported"}},
            {"record": "actor:2", "version": 900, "value": {"name": "older"}},
            {"record": "instance:9", "version": 800, "deleted": true}
        ])
    }

    /// The stream the tests replay: one stale write, the snapshot-covered
    /// transaction, the live work, and the delete pair around the
    /// snapshot tombstone.
    fn publish_stream(source: &MemorySource, from: u64) {
        let stream = [
            set_tx(499, "t499", "actor:1", 900, serde_json::json!({"name": "stale"})),
            set_tx(500, "t500", "actor:1", 1000, serde_json::json!({"name": "overwritten"})),
            set_tx(501, "t501", "actor:1", 2000, serde_json::json!({"name": "live"})),
            set_tx(502, "t502", "actor:2", 950, serde_json::json!({"name": "newer"})),
            set_tx(503, "t503", "instance:7", 1100, serde_json::json!({"name": "fresh"})),
            delete_tx(504, "t504", "instance:9", 790),
            delete_tx(505, "t505", "instance:9", 900),
        ];
        for tx in stream.into_iter().filter(|tx| tx.position >= from) {
            source.publish(tx);
        }
    }

    /// The state the converged stream must serve: the snapshot rows with
    /// the live work and the delete pair settled on top.
    fn converged_records() -> BTreeMap<String, Value> {
        BTreeMap::from([
            ("actor:1".to_string(), serde_json::json!({"name": "live"})),
            ("actor:2".to_string(), serde_json::json!({"name": "newer"})),
            ("instance:7".to_string(), serde_json::json!({"name": "fresh"})),
        ])
    }

    /// The snapshot read-back right after the import: the imported rows,
    /// the tombstone silent.
    fn imported_records() -> BTreeMap<String, Value> {
        BTreeMap::from([
            ("actor:1".to_string(), serde_json::json!({"name": "imported"})),
            ("actor:2".to_string(), serde_json::json!({"name": "older"})),
        ])
    }

    #[tokio::test]
    async fn snapshot_replay_restart() {
        let (manifest, chunks) = archive(500, &snapshot_records(), 64);
        let importer_store = MemorySnapshotStore::store();
        let importer = SnapshotImporter::new(
            importer_store.clone(),
            importer_store.clone(),
            Arc::new(NoopReporter),
            false,
        );

        // Cold start: the archive assembles from six 64-byte chunks,
        // verifies against the captured-style manifest, and swaps in; the
        // store serves the imported rows and covers the snapshot position.
        let outcome = importer.import(&manifest, chunks).await.unwrap();
        let RebuildOutcome::Completed { generation, position } = outcome else {
            panic!("expected a completed import, got {outcome:?}");
        };
        assert_eq!(position, 500);
        assert_eq!(importer_store.generation_name().as_deref(), Some(&*generation));
        assert_eq!(importer_store.covered(), Some(500));
        assert_eq!(importer_store.list(), imported_records());
        assert_eq!(
            ChangeApplier::applied_position(&*importer_store).await.unwrap(),
            Some(500),
            "ingest resumes after the snapshot position"
        );

        // First ingest pass: the stream resumes after the snapshot, the
        // stale delete settles without effect, the live work lands.
        let source = Arc::new(MemorySource::new());
        publish_stream(&source, 501);
        let summary = catch_up(&importer_store, &source).await;
        assert_eq!(summary.applied, 4);
        assert_eq!(summary.stale, 1);
        assert_eq!(summary.replayed, 0);
        assert_eq!(summary.position, Some(505));
        assert_eq!(importer_store.list(), converged_records());

        // Restart: the hub re-sends the archive after the signup, the
        // import builds a fresh generation and swaps it in. The fresh
        // generation carries only the snapshot — the state a restarted
        // process serves — and the covered position pins ingest at 501
        // while the applied position never rewinds below it.
        let (manifest, chunks) = archive(500, &snapshot_records(), 64);
        let outcome = importer.import(&manifest, chunks).await.unwrap();
        let RebuildOutcome::Completed { generation: rebuilt, position } = outcome else {
            panic!("expected the re-import to complete, got {outcome:?}");
        };
        assert_eq!(position, 500);
        assert_ne!(rebuilt, generation, "the re-import builds a fresh generation");
        assert_eq!(importer_store.generation_name().as_deref(), Some(&*rebuilt));
        assert_eq!(importer_store.covered(), Some(500));
        assert_eq!(importer_store.list(), imported_records());

        // The replay across the restart: the hub redelivers the whole
        // window, the covered position keeps the snapshot-covered
        // transactions from being re-fetched, and the live work replays
        // forward to the same state the pre-restart store served.
        let replay_source = Arc::new(MemorySource::new());
        publish_stream(&replay_source, 499);
        let summary = catch_up(&importer_store, &replay_source).await;
        assert_eq!(summary.applied, 4);
        assert_eq!(summary.stale, 1);
        assert_eq!(summary.replayed, 0);
        assert_eq!(summary.position, Some(505));
        assert_eq!(importer_store.list(), converged_records());
        assert_eq!(
            ChangeApplier::applied_position(&*importer_store).await.unwrap(),
            Some(505)
        );
    }

    #[tokio::test]
    async fn replayed_snapshot_window_settles_without_effect() {
        let (manifest, chunks) = archive(500, &snapshot_records(), 4096);
        let store = MemorySnapshotStore::store();
        let importer = SnapshotImporter::new(
            store.clone(),
            store.clone(),
            Arc::new(NoopReporter),
            false,
        );
        importer.import(&manifest, chunks).await.unwrap();
        let served = store.list();

        // The consumer offset resets and the covered window re-delivers
        // straight to the applier. The stale write loses to the snapshot
        // version; the snapshot-covered transaction re-lands its own
        // bytes (the import carries no transaction id, the equal version
        // wins over the unwritten row) and its replay settles as
        // Replayed; a different transaction at the same version loses
        // the ULID tie-break.
        let outcome = store
            .apply(&set_tx(499, "t499", "actor:1", 900, serde_json::json!({"name": "stale"})))
            .await
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Stale);
        assert_eq!(store.list(), served);

        let outcome = store
            .apply(&set_tx(500, "t500b", "actor:1", 1000, serde_json::json!({"name": "imported"})))
            .await
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Applied);
        assert_eq!(store.list(), served, "the re-landed bytes change nothing");

        let outcome = store
            .apply(&set_tx(500, "t500b", "actor:1", 1000, serde_json::json!({"name": "imported"})))
            .await
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Replayed);
        assert_eq!(store.list(), served);

        let outcome = store
            .apply(&set_tx(500, "t500a", "actor:1", 1000, serde_json::json!({"name": "other"})))
            .await
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Stale, "the older ULID loses the tie");
        assert_eq!(store.list(), served);

        // The stale delete never tombstones a newer snapshot row.
        let outcome = store
            .apply(&delete_tx(499, "t499d", "actor:2", 899))
            .await
            .unwrap();
        assert_eq!(outcome, ApplyOutcome::Stale);
        assert_eq!(store.list(), served);

        // The settled position stays floored at the covered one, so the
        // replay never drags ingest back into the covered window.
        assert_eq!(
            ChangeApplier::applied_position(&*store).await.unwrap(),
            Some(500)
        );
    }

    #[tokio::test]
    async fn two_stores_converge_on_the_same_stream() {
        let (manifest, chunks) = archive(500, &snapshot_records(), 64);
        let snapshotted = MemorySnapshotStore::store();
        let importer = SnapshotImporter::new(
            snapshotted.clone(),
            snapshotted.clone(),
            Arc::new(NoopReporter),
            false,
        );
        importer.import(&manifest, chunks).await.unwrap();

        let replayed = MemorySnapshotStore::store();
        let snapshotted_source = Arc::new(MemorySource::new());
        let replayed_source = Arc::new(MemorySource::new());
        publish_stream(&snapshotted_source, 501);
        publish_stream(&replayed_source, 1);

        catch_up(&snapshotted, &snapshotted_source).await;
        catch_up(&replayed, &replayed_source).await;

        // The snapshotted store reached the state through the snapshot
        // plus the post-snapshot window; the replayed store reached it
        // through the same transactions alone. Two stores that applied
        // the same set of changes hold the same records (CONTRACT §8).
        assert_eq!(snapshotted.list(), replayed.list());
        assert_eq!(snapshotted.list(), converged_records());
    }

    #[tokio::test]
    async fn import_refuses_an_incoherent_archive() {
        let store = MemorySnapshotStore::store();
        let importer = SnapshotImporter::new(
            store.clone(),
            store.clone(),
            Arc::new(NoopReporter),
            false,
        );
        let (manifest, chunks) = archive(500, &snapshot_records(), 64);
        importer.import(&manifest, chunks).await.unwrap();
        let served = store.list();
        let generation = store.generation_name().unwrap();

        let payload = envelope_payload(500, &snapshot_records());
        let good_chunks = split_payload(&payload, 64);
        let good_manifest = captured_style_manifest(
            &payload,
            500,
            u32::try_from(good_chunks.len()).expect("chunk count fits"),
        );

        // A digest that does not match the assembled payload.
        let mut bad = good_manifest.clone();
        bad.sha256 = "00".repeat(32);
        let error = importer
            .import(&bad, good_chunks.clone())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"), "{error}");

        // A chunk count that disagrees with what arrived.
        let mut bad = good_manifest.clone();
        bad.chunk_count = 3;
        let error = importer
            .import(&bad, good_chunks.clone())
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("announces 3 chunks but 6 arrived"),
            "{error}"
        );

        // A chunk header that disagrees with the manifest: five chunks
        // arrive as announced, each announcing a two-chunk assembly.
        let mut bad = good_manifest.clone();
        bad.chunk_count = 5;
        let mismatched: Vec<SnapshotChunk> = (0..5)
            .map(|index| SnapshotChunk {
                index,
                total: 2,
                payload: b"x".to_vec(),
            })
            .collect();
        let error = importer.import(&bad, mismatched).await.unwrap_err();
        assert!(
            error.to_string().contains("announces 2 chunks, the manifest announces 5"),
            "{error}"
        );

        // A byte total that disagrees with the assembly.
        let mut bad = good_manifest.clone();
        bad.total_bytes += 1;
        let error = importer
            .import(&bad, good_chunks.clone())
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("the assembled payload is"),
            "{error}"
        );

        // A manifest position that disagrees with the snapshot.
        let mut bad = good_manifest;
        bad.wal_seq = 499;
        let error = importer.import(&bad, good_chunks).await.unwrap_err();
        assert!(
            error.to_string().contains("the manifest covers position 499"),
            "{error}"
        );

        // Every refusal left the served generation untouched.
        assert_eq!(store.generation_name().as_deref(), Some(&*generation));
        assert_eq!(store.list(), served);
    }

    #[tokio::test]
    async fn import_blocks_without_headroom() {
        let (manifest, chunks) = archive(500, &snapshot_records(), 64);
        let store = MemorySnapshotStore::without_headroom();
        let importer = SnapshotImporter::new(
            store.clone(),
            store.clone(),
            Arc::new(NoopReporter),
            false,
        );
        let outcome = importer.import(&manifest, chunks).await.unwrap();
        let RebuildOutcome::Blocked {
            required_bytes,
            free_bytes,
        } = outcome
        else {
            panic!("expected a blocked import, got {outcome:?}");
        };
        assert_eq!(required_bytes, required_free_bytes(manifest.total_bytes, false));
        assert_eq!(free_bytes, 1);
        assert_eq!(store.generation_name(), None);
        assert!(store.list().is_empty());
    }
}
