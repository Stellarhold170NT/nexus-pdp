//! The rebuild orchestrator (CONTRACT §8, §7.4): when the stream cannot
//! close the gap, a new database is built from a snapshot in a separate
//! directory and swapped in atomically while serving continues stale;
//! without disk headroom the pass reports `rebuild_blocked` and serving
//! continues on the held data. A cold reconnect rebuild swaps data,
//! policy, and schema together (CONTRACT §7.4).

use std::sync::Arc;

use async_trait::async_trait;

use crate::coldstart::{parse_envelope, verify_payload, SnapshotEnvelope};
use crate::types::SyncError;

/// The volume factor of CONTRACT §8: 0.8.1+ needs about 3.2x the snapshot
/// on the volume, 2.2x when the database directory sits on a volume of its
/// own. Multiples are kept exact and the result rounds up.
const VOLUME_FACTOR: f64 = 3.2;
const VOLUME_FACTOR_OWN_VOLUME: f64 = 2.2;

/// The disk headroom a rebuild needs before it starts, from the size of
/// the assembled snapshot (CONTRACT §8).
// `snapshot_len as f64` is the only int-to-float conversion `std`
// offers for `u64` (the volume multiple is a float by contract, §8:
// 3.2x / 2.2x), and the ceiled product back to `u64` is exact for
// every snapshot a real volume can hold: the product is non-negative
// and a snapshot large enough to overflow `u64` cannot reach this
// call, so the casts never lose a fraction or the sign in practice.
#[must_use]
#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
pub fn required_free_bytes(snapshot_len: u64, db_path_on_own_volume: bool) -> u64 {
    let factor = if db_path_on_own_volume {
        VOLUME_FACTOR_OWN_VOLUME
    } else {
        VOLUME_FACTOR
    };
    ((snapshot_len as f64) * factor).ceil() as u64
}

/// Materializes a snapshot into a fresh generation directory. `edge-store`
/// implements this: it is the only crate that builds database directories
/// (ADR-006).
#[async_trait]
pub trait GenerationBuilder: Send + Sync {
    /// Builds the generation from the snapshot and returns its name. The
    /// directory is separate from the served one; nothing is swapped yet.
    async fn build(&self, envelope: &SnapshotEnvelope) -> Result<String, SyncError>;

    /// The bytes free on the volume holding the database directory.
    ///
    /// # Errors
    /// Returns the error of the volume inspection that failed.
    fn free_bytes(&self) -> Result<u64, SyncError>;
}

/// Swaps a built generation in atomically (CONTRACT §8): the `ACTIVE`
/// marker flips to the new generation in one rename, and serving
/// continues from the new files.
#[async_trait]
pub trait GenerationSwapper: Send + Sync {
    async fn swap(&self, generation: &str) -> Result<(), SyncError>;
}

/// The `cold_rebuild` detail keys of CONTRACT §6, reported through the one
/// state owner (ADR-007). The health adapter implements this; the
/// orchestrator only reports transitions.
// The four flags are the `cold_rebuild` detail keys CONTRACT §6 reports
// one-for-one; they stay independent booleans because the report shape is
// pinned by the contract, not by convenience.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Default)]
pub struct RebuildDetail {
    pub rebuilding: bool,
    pub healing: bool,
    pub refused: bool,
    pub ceiling_at: Option<String>,
    pub last_error: Option<String>,
    pub rebuild_blocked: bool,
}

/// Where rebuild detail goes (ADR-007: one state owner).
pub trait RebuildReporter: Send + Sync {
    fn report(&self, detail: RebuildDetail);
}

/// No-op reporter for tests without a health state.
#[cfg(test)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct NoopReporter;

#[cfg(test)]
impl RebuildReporter for NoopReporter {
    fn report(&self, _detail: RebuildDetail) {}
}

/// How one rebuild pass ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RebuildOutcome {
    /// The generation was built and swapped in; serving resumes from the
    /// snapshot position.
    Completed { generation: String, position: u64 },
    /// The volume lacks the headroom of CONTRACT §8; the pass reports
    /// `rebuild_blocked` and serving continues stale.
    Blocked {
        required_bytes: u64,
        free_bytes: u64,
    },
}

/// The rebuild pass: snapshot → headroom check → build → swap.
pub struct RebuildOrchestrator<B: GenerationBuilder + ?Sized, S: GenerationSwapper + ?Sized> {
    builder: Arc<B>,
    swapper: Arc<S>,
    reporter: Arc<dyn RebuildReporter>,
    /// The digest the control plane announced for the snapshot payload, or
    /// `None` to skip verification (a dev-only posture; CONTRACT §8
    /// requires the check in production).
    expected_sha256: Option<String>,
    db_path_on_own_volume: bool,
}

impl<B: GenerationBuilder + ?Sized, S: GenerationSwapper + ?Sized> RebuildOrchestrator<B, S> {
    pub fn new(
        builder: Arc<B>,
        swapper: Arc<S>,
        reporter: Arc<dyn RebuildReporter>,
        expected_sha256: Option<String>,
        db_path_on_own_volume: bool,
    ) -> Self {
        RebuildOrchestrator {
            builder,
            swapper,
            reporter,
            expected_sha256,
            db_path_on_own_volume,
        }
    }

    /// One rebuild pass from the raw snapshot payload. Every failure
    /// reports `last_error` and leaves the served generation untouched:
    /// no serving from a partial data set (CONTRACT §8).
    ///
    /// # Errors
    /// Returns the checksum, envelope, builder, or swapper error of the
    /// failed pass; the served generation stays untouched.
    pub async fn run_once(&self, payload: &[u8]) -> Result<RebuildOutcome, SyncError> {
        if let Some(expected) = self.expected_sha256.as_deref() {
            if let Err(e) = verify_payload(payload, expected) {
                return self.fail(e);
            }
        }
        let envelope = match parse_envelope(payload) {
            Ok(envelope) => envelope,
            Err(e) => return self.fail(e),
        };
        self.run_envelope(&envelope, payload.len() as u64).await
    }

    /// One rebuild pass from a parsed envelope. The importer calls this
    /// directly: a `schema_version 2` archive is parsed by the archive
    /// path before the build-and-swap pass runs, and the headroom gate
    /// still keys on the wire size the snapshot cost (CONTRACT §8).
    ///
    /// # Errors
    /// Returns the builder or swapper error of the failed pass; the served
    /// generation stays untouched.
    pub async fn run_envelope(
        &self,
        envelope: &SnapshotEnvelope,
        payload_len: u64,
    ) -> Result<RebuildOutcome, SyncError> {
        let required = required_free_bytes(payload_len, self.db_path_on_own_volume);
        let free = match self.builder.free_bytes() {
            Ok(free) => free,
            Err(e) => return self.fail(e),
        };
        if free < required {
            let outcome = RebuildOutcome::Blocked {
                required_bytes: required,
                free_bytes: free,
            };
            self.reporter.report(RebuildDetail {
                rebuild_blocked: true,
                last_error: Some(format!(
                    "rebuild needs {required} free bytes, the volume holds {free}"
                )),
                ..RebuildDetail::default()
            });
            tracing::warn!(
                required_bytes = required,
                free_bytes = free,
                "rebuild_blocked: the volume lacks the headroom for a rebuild"
            );
            return Ok(outcome);
        }
        self.reporter.report(RebuildDetail {
            rebuilding: true,
            ..RebuildDetail::default()
        });
        let built = self.builder.build(envelope).await;
        let generation = match built {
            Ok(generation) => generation,
            Err(e) => return self.fail(e),
        };
        if let Err(e) = self.swapper.swap(&generation).await {
            return self.fail(e);
        }
        self.reporter.report(RebuildDetail::default());
        tracing::info!(
            generation = %generation,
            position = envelope.position,
            "a rebuilt database swapped in; serving continues from the snapshot position"
        );
        Ok(RebuildOutcome::Completed {
            generation,
            position: envelope.position,
        })
    }

    fn fail(&self, error: SyncError) -> Result<RebuildOutcome, SyncError> {
        self.reporter.report(RebuildDetail {
            last_error: Some(error.to_string()),
            ..RebuildDetail::default()
        });
        tracing::warn!(error = %error, "a rebuild pass failed; the served generation is untouched");
        Err(error)
    }

    /// Reports the refused-heal state of CONTRACT §7.4: the hub refuses
    /// the signup while the PDP heals; retries continue until the ceiling.
    pub fn report_refused(&self, ceiling_at: Option<String>) {
        self.reporter.report(RebuildDetail {
            refused: true,
            ceiling_at,
            ..RebuildDetail::default()
        });
    }

    /// Reports the healing state of CONTRACT §7.4.
    pub fn report_healing(&self, healing: bool) {
        self.reporter.report(RebuildDetail {
            healing,
            ..RebuildDetail::default()
        });
    }
}

/// A [`GenerationBuilder`] over in-memory generations: the unit-test
/// stand-in and the shape the store has to satisfy.
#[derive(Default)]
#[cfg(test)]
pub(crate) struct MemoryGenerations {
    pub built: std::sync::Mutex<Vec<(String, u64)>>,
    pub free: std::sync::atomic::AtomicU64,
    counter: std::sync::atomic::AtomicU64,
}

#[cfg(test)]
#[async_trait]
impl GenerationBuilder for MemoryGenerations {
    async fn build(&self, envelope: &SnapshotEnvelope) -> Result<String, SyncError> {
        let n = self
            .counter
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let generation = format!("gen-{n}");
        self.built
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((generation.clone(), envelope.position));
        Ok(generation)
    }

    fn free_bytes(&self) -> Result<u64, SyncError> {
        Ok(self.free.load(std::sync::atomic::Ordering::SeqCst))
    }
}

#[cfg(test)]
#[async_trait]
impl GenerationSwapper for MemoryGenerations {
    async fn swap(&self, generation: &str) -> Result<(), SyncError> {
        let built = self
            .built
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !built.iter().any(|(name, _)| name == generation) {
            return Err(SyncError::Apply(format!(
                "generation {generation} was never built"
            )));
        }
        Ok(())
    }
}

/// A [`RebuildReporter`] that records the last detail: the unit-test
/// stand-in for the health adapter.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct RecordingReporter(pub std::sync::Mutex<Option<RebuildDetail>>);

#[cfg(test)]
impl RebuildReporter for RecordingReporter {
    fn report(&self, detail: RebuildDetail) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(detail);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope_payload(position: u64) -> Vec<u8> {
        let envelope = SnapshotEnvelope {
            position,
            bundle: b"bundle".to_vec(),
            schema: serde_json::json!({"actor": {"name": "string"}}),
            database: vec![7; 128],
        };
        serde_json::to_vec(&envelope).unwrap()
    }

    fn orchestrator(
        builder: Arc<MemoryGenerations>,
        swapper: Arc<MemoryGenerations>,
        reporter: Arc<RecordingReporter>,
        expected: Option<String>,
    ) -> RebuildOrchestrator<MemoryGenerations, MemoryGenerations> {
        RebuildOrchestrator::new(builder, swapper, reporter, expected, false)
    }

    #[tokio::test]
    async fn completes_a_build_and_swap() {
        let store = Arc::new(MemoryGenerations::default());
        store
            .free
            .store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let reporter = Arc::new(RecordingReporter::default());
        let orch = orchestrator(store.clone(), store.clone(), reporter.clone(), None);
        let outcome = orch.run_once(&envelope_payload(9)).await.unwrap();
        match outcome {
            RebuildOutcome::Completed {
                generation,
                position,
            } => {
                assert_eq!(position, 9);
                assert!(generation.starts_with("gen-"));
            }
            other @ RebuildOutcome::Blocked { .. } => {
                panic!("expected completion, got {other:?}")
            }
        }
        let detail = reporter.0.lock().unwrap().take().unwrap();
        assert!(!detail.rebuilding);
    }

    #[tokio::test]
    async fn blocks_without_headroom() {
        let store = Arc::new(MemoryGenerations::default());
        store.free.store(1, std::sync::atomic::Ordering::SeqCst);
        let reporter = Arc::new(RecordingReporter::default());
        let orch = orchestrator(store.clone(), store.clone(), reporter.clone(), None);
        let payload = envelope_payload(1);
        let outcome = orch.run_once(&payload).await.unwrap();
        match outcome {
            RebuildOutcome::Blocked { required_bytes, .. } => {
                assert_eq!(
                    required_bytes,
                    required_free_bytes(payload.len() as u64, false)
                );
            }
            other @ RebuildOutcome::Completed { .. } => {
                panic!("expected block, got {other:?}")
            }
        }
        let detail = reporter.0.lock().unwrap().take().unwrap();
        assert!(detail.rebuild_blocked);
        assert!(store.built.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn refuses_a_bad_checksum_before_building() {
        let store = Arc::new(MemoryGenerations::default());
        let reporter = Arc::new(RecordingReporter::default());
        let orch = orchestrator(
            store.clone(),
            store.clone(),
            reporter.clone(),
            Some("00".into()),
        );
        assert!(orch.run_once(&envelope_payload(1)).await.is_err());
        assert!(store.built.lock().unwrap().is_empty());
        assert!(reporter
            .0
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .last_error
            .is_some());
    }

    #[test]
    fn volume_factor_matches_the_contract() {
        assert_eq!(required_free_bytes(1000, false), 3200);
        assert_eq!(required_free_bytes(1000, true), 2200);
    }
}
