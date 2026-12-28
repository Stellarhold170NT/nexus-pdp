//! Cold-start and mid-stream rebuild wiring (CONTRACT §6, §8).
//!
//! Consumes both [`edge_sync::Gap`] verdicts from [`edge_sync::GapDetector`]
//! and [`edge_sync::hub_source::UnapplicableEntry`] signals from
//! [`edge_sync::HubChangeSource`], reports rebuild state into [`HealthState`]
//! and [`crate::policy::Staleness`], and drives [`SnapshotImporter`] (which
//! delegates disk-headroom verification, build, and atomic swap to
//! [`edge_sync::RebuildOrchestrator`]) against [`EdgeStore`].

use std::sync::Arc;

use edge_health::{ColdRebuild, HealthState};
use edge_store::EdgeStore;
use edge_sync::coldstart::SnapshotChunk;
use edge_sync::hub_source::UnapplicableEntry;
use edge_sync::{
    Gap, RebuildDetail, RebuildOutcome, RebuildReporter, SnapshotImporter, SnapshotManifest,
    SyncError,
};
use tokio::sync::{mpsc, watch};

use crate::policy::Staleness;

/// A verified snapshot archive delivered to the rebuild coordinator.
pub struct SnapshotDelivery {
    pub manifest: SnapshotManifest,
    pub chunks: Vec<SnapshotChunk>,
}

/// Bridges [`edge_sync::RebuildReporter`] onto the one [`HealthState`] owner
/// and [`Staleness`] tracker (ADR-007).
pub struct HealthRebuildReporter {
    state: Arc<HealthState>,
    staleness: Arc<Staleness>,
}

impl HealthRebuildReporter {
    #[must_use]
    pub fn new(state: Arc<HealthState>, staleness: Arc<Staleness>) -> Self {
        Self { state, staleness }
    }
}

impl RebuildReporter for HealthRebuildReporter {
    fn report(&self, detail: RebuildDetail) {
        let active = detail.rebuilding || detail.rebuild_blocked || detail.refused;
        self.state.set_cold_rebuild(ColdRebuild {
            rebuilding: detail.rebuilding,
            healing: detail.healing,
            refused: detail.refused,
            ceiling_at: detail.ceiling_at,
            last_error: detail.last_error,
            rebuild_blocked: detail.rebuild_blocked,
        });
        self.staleness.rebuilding(active);
    }
}

/// Coordinates mid-stream rebuilds and snapshot archive imports for `edge-pdp`.
pub struct RebuildCoordinator {
    importer: SnapshotImporter<EdgeStore, EdgeStore>,
    reporter: Arc<HealthRebuildReporter>,
}

impl RebuildCoordinator {
    #[must_use]
    pub fn new(
        store: Arc<EdgeStore>,
        state: Arc<HealthState>,
        staleness: Arc<Staleness>,
        db_path_on_own_volume: bool,
    ) -> Self {
        let reporter = Arc::new(HealthRebuildReporter::new(state, staleness));
        let reporter_dyn: Arc<dyn RebuildReporter> = reporter.clone();
        let importer = SnapshotImporter::new(
            Arc::clone(&store),
            store,
            reporter_dyn,
            db_path_on_own_volume,
        );
        Self { importer, reporter }
    }

    /// Imports a verified snapshot archive (manifest + chunks) into a fresh
    /// generation and swaps it in atomically via [`SnapshotImporter`] and
    /// [`edge_sync::RebuildOrchestrator`].
    ///
    /// # Errors
    /// Returns the snapshot validation, build, or swap error.
    pub async fn apply_snapshot_archive(
        &self,
        manifest: &SnapshotManifest,
        chunks: Vec<SnapshotChunk>,
    ) -> Result<RebuildOutcome, SyncError> {
        self.importer.import(manifest, chunks).await
    }

    /// Watches gap verdicts, unapplicable-entry signals, and incoming snapshot
    /// archives until `closing` fires. When a gap or unapplicable trigger
    /// appears without a snapshot yet, surfaces `rebuild_blocked` on
    /// `/health/detail` and marks serving stale until a rebuild clears it.
    pub async fn run(
        self: Arc<Self>,
        mut gaps: watch::Receiver<Option<Gap>>,
        mut unapplicable: watch::Receiver<Option<UnapplicableEntry>>,
        mut snapshots: mpsc::Receiver<SnapshotDelivery>,
        mut closing: watch::Receiver<bool>,
    ) {
        loop {
            if *closing.borrow_and_update() {
                return;
            }
            let gap = *gaps.borrow_and_update();
            let entry = unapplicable.borrow_and_update().clone();
            self.report_triggers(gap, entry.as_ref());

            tokio::select! {
                Some(delivery) = snapshots.recv() => {
                    match self.apply_snapshot_archive(&delivery.manifest, delivery.chunks).await {
                        Ok(outcome) => tracing::info!(?outcome, "snapshot rebuild pass completed"),
                        Err(err) => tracing::error!(error = %err, "snapshot rebuild pass failed"),
                    }
                }
                changed = gaps.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                changed = unapplicable.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                changed = closing.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        }
    }

    fn report_triggers(&self, gap: Option<Gap>, entry: Option<&UnapplicableEntry>) {
        if let Some(entry) = entry {
            tracing::error!(
                tx_id = %entry.transaction_id.0,
                position = entry.position,
                reason = %entry.reason,
                "unapplicable WAL entry requires a snapshot rebuild; serving stale"
            );
            self.reporter.report(RebuildDetail {
                rebuild_blocked: true,
                last_error: Some(format!(
                    "unapplicable entry {} at position {}: {}",
                    entry.transaction_id.0, entry.position, entry.reason
                )),
                ..RebuildDetail::default()
            });
        } else if let Some(gap) = gap {
            tracing::warn!(
                applied = ?gap.applied,
                oldest_retained = gap.oldest_retained,
                "WAL gap requires a snapshot rebuild; serving stale"
            );
            self.reporter.report(RebuildDetail {
                rebuild_blocked: true,
                last_error: Some(format!(
                    "WAL gap: applied={:?}, oldest_retained={}",
                    gap.applied, gap.oldest_retained
                )),
                ..RebuildDetail::default()
            });
        } else {
            self.reporter.report(RebuildDetail::default());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use edge_health::{ComponentStatus, HealthStateValue};
    use edge_store::Identity;
    use edge_sync::coldstart::{payload_sha256, SnapshotEnvelope};
    use edge_sync::TransactionId;

    fn temp_db(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("pdp-rebuild-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn unapplicable_signal_marks_rebuild_blocked_and_snapshot_import_heals_it() {
        let dir = temp_db("unapplicable");
        let store = Arc::new(
            EdgeStore::open(dir.clone(), Identity::new("env-1", "acc-1"))
                .await
                .unwrap(),
        );
        let state = Arc::new(HealthState::new(None));
        for component in edge_sync::GATING_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        state.mark_served();
        let staleness = Arc::new(Staleness::new(Arc::clone(&state)));

        let coordinator = Arc::new(RebuildCoordinator::new(
            Arc::clone(&store),
            Arc::clone(&state),
            staleness,
            false,
        ));
        let (_gap_tx, gap_rx) = watch::channel(None);
        let (unapp_tx, unapp_rx) = watch::channel(None);
        let (snap_tx, snap_rx) = mpsc::channel(2);
        let (close_tx, close_rx) = watch::channel(false);

        let task = tokio::spawn(Arc::clone(&coordinator).run(gap_rx, unapp_rx, snap_rx, close_rx));

        // 1. An unapplicable entry signal marks rebuild_blocked and transitions to ServingStale.
        unapp_tx
            .send(Some(UnapplicableEntry {
                transaction_id: TransactionId("tx-bad".into()),
                position: 42,
                reason: "corrupt record".into(),
            }))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        assert!(state.detail_report().cold_rebuild.rebuild_blocked);
        assert_eq!(state.readiness().state, HealthStateValue::ServingStale);

        // 2. Delivering a verified snapshot archive past position 42 swaps the generation
        //    and clears rebuild_blocked.
        let envelope = SnapshotEnvelope {
            position: 50,
            bundle: b"package test".to_vec(),
            schema: serde_json::json!({"resource_types": {}, "role_permissions": {}}),
            database: b"[]".to_vec(),
        };
        let payload = serde_json::to_vec(&envelope).unwrap();
        let sha = payload_sha256(&payload);
        let manifest = SnapshotManifest {
            schema_version: None,
            kind: Some("data".into()),
            snapshot_id: "snap-50".into(),
            wal_seq: 50,
            chunk_count: 1,
            total_bytes: u64::try_from(payload.len()).unwrap(),
            sha256: sha,
            unpacked_bytes: None,
            entry_count: None,
            migration_version: None,
            storage: None,
        };
        let chunk = SnapshotChunk {
            index: 0,
            total: 1,
            payload,
        };
        snap_tx
            .send(SnapshotDelivery {
                manifest,
                chunks: vec![chunk],
            })
            .await
            .unwrap();
        unapp_tx.send(None).unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if !state.detail_report().cold_rebuild.rebuild_blocked
                && state.readiness().state == HealthStateValue::Ready
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "rebuild did not heal in time: state={:?}, detail={:?}",
                state.readiness().state,
                state.detail_report().cold_rebuild
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        let _ = close_tx.send(true);
        let _ = task.await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
