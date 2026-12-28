//! Change ingest (CONTRACT §8): pulls transactions from the change source
//! and applies them through the store with convergent merge, bounded by
//! `EDGE_PARALLELISM` (CONTRACT §5.3). The PDP never applies a write of its
//! own; everything it serves arrives through this path (ADR-006).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Semaphore;

use crate::source::{ChangeSource, EntryReport, Settlement};
use crate::types::{ApplyOutcome, ChangeTransaction, SyncError, TransactionId};

/// Where an ingest pass starts to ask the source for changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumePoint {
    /// Everything through this position is settled: ask for what follows
    /// it. Zero asks from the first change.
    After(u64),
    /// The applier knows of no position below which nothing is missing:
    /// ask for everything the source still holds. The applier settles
    /// whatever it already has as a replay.
    Everything,
}

/// What one ingest pass works against: where it starts, and which
/// generation of the applier that position belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PassStart {
    pub resume: ResumePoint,
    /// Names the generation within the applier's lifetime. An applier
    /// that never swaps its data has only one, zero.
    pub generation: u64,
}

/// The write side of the sync path. `edge-store` implements it; the
/// convergent-merge rules of CONTRACT §8 (strictly newer wins, atomic
/// transactions, replays have no effect) are enforced in that one place.
#[async_trait]
pub trait ChangeApplier: Send + Sync {
    /// Applies one transaction. Never fails on `Stale` or `Replayed`;
    /// those are settled outcomes, not errors.
    async fn apply(&self, tx: &ChangeTransaction) -> Result<ApplyOutcome, SyncError>;

    /// The position of the last settled transaction, or `None` before the
    /// first one. A reconnect resumes from here without re-fetching
    /// (CONTRACT §8), unless [`resume_point`](Self::resume_point) says
    /// otherwise.
    async fn applied_position(&self) -> Result<Option<u64>, SyncError>;

    /// Where the next pass resumes. The default follows
    /// [`applied_position`](Self::applied_position), which is right for a
    /// stream of contiguous positions. An applier whose entries may
    /// arrive below a position it already settled answers
    /// [`ResumePoint::Everything`]. An applier that still owes a durable
    /// write from a failed pass completes it here, before it answers.
    async fn resume_point(&self) -> Result<ResumePoint, SyncError> {
        Ok(ResumePoint::After(
            self.applied_position().await?.unwrap_or(0),
        ))
    }

    /// Starts a pass. The resume point and the generation must be read as
    /// one: an applier that swaps generations overrides this together
    /// with [`apply_in`](Self::apply_in).
    async fn begin_pass(&self) -> Result<PassStart, SyncError> {
        Ok(PassStart {
            resume: self.resume_point().await?,
            generation: 0,
        })
    }

    /// Applies one transaction of a pass that began on `generation`. An
    /// applier that serves another generation by now refuses it: the pass
    /// skipped what the old generation had, so its positions would cover
    /// changes the new one never saw.
    async fn apply_in(
        &self,
        _generation: u64,
        tx: &ChangeTransaction,
    ) -> Result<ApplyOutcome, SyncError> {
        self.apply(tx).await
    }

    /// Settles a whole window at once, one outcome per transaction in
    /// order, for an applier whose durable write covers many
    /// transactions. `None`, the default, leaves the window to the
    /// pipeline, which applies each transaction on its own within the
    /// `EDGE_PARALLELISM` bound. The window does not name its generation,
    /// so an applier that swaps generations leaves this at `None`.
    async fn apply_window(
        &self,
        _window: &[ChangeTransaction],
    ) -> Result<Option<Vec<ApplyOutcome>>, SyncError> {
        Ok(None)
    }

    /// Asked about a transaction that failed: why this applier could never
    /// apply it, whatever the state of its storage, or `None` when a retry
    /// may succeed. The answer tells an operator whether to look at the
    /// entry or at the store.
    async fn refuses(&self, _tx: &ChangeTransaction) -> Option<String> {
        None
    }
}

/// How many windows shorter than the limit one pass reads on behind: a
/// source may hand out a backlog in small windows. Bounded, so a steady
/// stream does not keep one pass going for ever.
const SHORT_WINDOWS: usize = 64;

/// How many failed transactions of one window [`ChangeApplier::refuses`]
/// is asked about; the others wait for a later window.
const REFUSAL_CHECKS: usize = 2;

/// How much work one pass of [`Ingestor::catch_up_once`] settled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestSummary {
    pub applied: u64,
    pub stale: u64,
    pub replayed: u64,
    /// The highest position the pass settled, if any.
    pub position: Option<u64>,
}

/// The ingest pipeline: source → apply → settled position.
pub struct Ingestor<A: ChangeApplier + ?Sized, S: ChangeSource + ?Sized> {
    applier: Arc<A>,
    source: Arc<S>,
    parallelism: usize,
    poll_interval: Duration,
    batch_limit: u32,
    /// What [`ChangeApplier::refuses`] said about the transactions that
    /// failed and have not settled since.
    refusals: Mutex<HashMap<TransactionId, Option<String>>>,
    /// Optional pass-result observer: called with `true` when a pass succeeds
    /// and `false` when a pass fails (e.g. a database or snapshot write error).
    on_pass: Option<Arc<dyn Fn(bool) + Send + Sync>>,
}

impl<A: ChangeApplier + ?Sized + 'static, S: ChangeSource + ?Sized + 'static> Ingestor<A, S> {
    /// `parallelism` is the `EDGE_PARALLELISM` bound of CONTRACT §5.3
    /// (default 4); the floor of 1 keeps the pipeline usable if a
    /// misconfiguration slips past validation.
    pub fn new(
        applier: Arc<A>,
        source: Arc<S>,
        parallelism: usize,
        poll_interval: Duration,
    ) -> Self {
        Ingestor {
            applier,
            source,
            parallelism: parallelism.max(1),
            poll_interval,
            batch_limit: 256,
            refusals: Mutex::default(),
            on_pass: None,
        }
    }

    /// Installs an observer notified with `true` after each succeeding pass
    /// and `false` after each failing pass.
    #[must_use]
    pub fn with_on_pass(mut self, observer: Arc<dyn Fn(bool) + Send + Sync>) -> Self {
        self.on_pass = Some(observer);
        self
    }

    /// One bounded pass: apply as many settled transactions as the batch
    /// window allows, and report each one to the source. A transaction that
    /// fails holds up neither the rest of its window nor the windows after
    /// it; it stays with the source, which offers it again. Only a window
    /// of which nothing settled ends the pass, for then the store itself is
    /// in trouble, or serves another generation.
    ///
    /// With [`ResumePoint::Everything`] every window asks from the start
    /// again: what settled has left the source, and an entry may arrive
    /// below any position. Only a source that returns the same window
    /// twice, and so keeps what it handed out, is read forward.
    ///
    /// # Errors
    /// Returns the error of the applied-position view, of the change
    /// source, or the first one of a transaction that did not settle. A
    /// generation swapped in during the pass ends it this way too; the
    /// next pass resumes from the position of the new generation.
    pub async fn catch_up_once(&self) -> Result<IngestSummary, SyncError> {
        let mut summary = IngestSummary::default();
        let PassStart { resume, generation } = self.applier.begin_pass().await?;
        let mut from = match resume {
            ResumePoint::After(position) => position + 1,
            ResumePoint::Everything => 1,
        };
        let mut previous: Vec<ChangeTransaction> = Vec::new();
        let mut failure = None;
        let mut short_windows = 0;
        loop {
            let batch = self.source.fetch(from, self.batch_limit).await?;
            let Some(last) = batch.iter().map(|tx| tx.position).max() else {
                break;
            };
            let results = match self.applier.apply_window(&batch).await {
                Ok(None) => self.apply_batch(generation, &batch).await,
                Ok(Some(outcomes)) if outcomes.len() == batch.len() => {
                    outcomes.into_iter().map(Ok).collect()
                }
                Ok(Some(_)) => vec![
                    Err(SyncError::Apply(
                        "the window settled without an outcome for each transaction".into()
                    ));
                    batch.len()
                ],
                Err(error) => vec![Err(error); batch.len()],
            };
            self.report(&batch, &results).await;
            let mut settled = false;
            for (tx, result) in batch.iter().zip(results) {
                match result {
                    Ok(outcome) => {
                        settled = true;
                        summary.position = summary.position.max(Some(tx.position));
                        match outcome {
                            ApplyOutcome::Applied => summary.applied += 1,
                            ApplyOutcome::Stale => summary.stale += 1,
                            ApplyOutcome::Replayed => summary.replayed += 1,
                        }
                    }
                    Err(error) => failure = failure.or(Some(error)),
                }
            }
            if !settled {
                break;
            }
            let short = batch.len() < self.batch_limit as usize;
            short_windows += usize::from(short);
            let read_forward = match resume {
                ResumePoint::After(_) if short_windows > SHORT_WINDOWS => break,
                ResumePoint::After(_) => true,
                ResumePoint::Everything if short => break,
                ResumePoint::Everything => {
                    from > 1
                        || batch
                            .iter()
                            .map(|tx| &tx.transaction_id)
                            .eq(previous.iter().map(|tx| &tx.transaction_id))
                }
            };
            if read_forward {
                from = from.max(last + 1);
            }
            previous = batch;
        }
        failure.map_or(Ok(summary), Err)
    }

    /// Tells the source what became of each transaction of one window.
    async fn report(
        &self,
        batch: &[ChangeTransaction],
        results: &[Result<ApplyOutcome, SyncError>],
    ) {
        let mut checks = 0;
        let mut entries = Vec::with_capacity(batch.len());
        for (transaction, result) in batch.iter().zip(results) {
            let settlement = match result {
                Ok(_) => {
                    self.refusals().remove(&transaction.transaction_id);
                    Settlement::Settled
                }
                Err(error) => {
                    let known = self.refusals().get(&transaction.transaction_id).cloned();
                    let refusal = match known {
                        Some(refusal) => refusal,
                        None if checks < REFUSAL_CHECKS => {
                            checks += 1;
                            let refusal = self.applier.refuses(transaction).await;
                            self.refusals()
                                .insert(transaction.transaction_id.clone(), refusal.clone());
                            refusal
                        }
                        None => None,
                    };
                    refusal.map_or_else(
                        || Settlement::Failed(error.to_string()),
                        Settlement::Refused,
                    )
                }
            };
            entries.push(EntryReport {
                transaction,
                settlement,
            });
        }
        self.source.report(&entries);
    }

    fn refusals(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<TransactionId, Option<String>>> {
        self.refusals.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Applies one batch concurrently; the semaphore bounds in-flight
    /// transactions. The convergent merge makes the application
    /// order-independent (CONTRACT §8), so out-of-order completion inside
    /// a batch is safe. One result per transaction, in order: a failure
    /// says nothing about the others.
    async fn apply_batch(
        &self,
        generation: u64,
        batch: &[ChangeTransaction],
    ) -> Vec<Result<ApplyOutcome, SyncError>> {
        let semaphore = Arc::new(Semaphore::new(self.parallelism));
        let mut handles = Vec::with_capacity(batch.len());
        for tx in batch {
            // Nothing closes the semaphore; without a permit the
            // transaction would only run beside the others.
            let permit = semaphore.clone().acquire_owned().await.ok();
            let applier = self.applier.clone();
            let tx = tx.clone();
            handles.push(tokio::spawn(async move {
                let outcome = applier.apply_in(generation, &tx).await;
                drop(permit);
                outcome
            }));
        }
        let mut results = Vec::with_capacity(handles.len());
        for (handle, tx) in handles.into_iter().zip(batch) {
            let result = handle
                .await
                .unwrap_or_else(|join| Err(SyncError::Apply(format!("ingest task failed: {join}"))));
            results.push(result.map_err(|e| {
                SyncError::Apply(format!("position {}: {e}", tx.position))
            }));
        }
        results
    }

    /// Runs until `shutdown` closes, catching up once per poll interval.
    /// The first pass of a boot that settles any transaction is the
    /// snapshot application and reports once at INFO — the observable
    /// success of the ingest stage, with the message counts and the
    /// through-position; every later pass stays at debug. The health
    /// reporting and the stale-episode transitions belong to the caller
    /// that owns the shared state (ADR-007).
    pub async fn run(self: Arc<Self>, shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut shutdown = shutdown;
        let mut snapshot_logged = false;
        loop {
            if *shutdown.borrow_and_update() {
                break;
            }
            match self.catch_up_once().await {
                Ok(summary) if summary.position.is_some() => {
                    if let Some(observer) = &self.on_pass {
                        observer(true);
                    }
                    if is_snapshot_pass(snapshot_logged, &summary) {
                        tracing::info!(
                            applied = summary.applied,
                            stale = summary.stale,
                            replayed = summary.replayed,
                            position = ?summary.position,
                            "the hub snapshot applied onto the store"
                        );
                        snapshot_logged = true;
                    } else {
                        tracing::debug!(
                            applied = summary.applied,
                            stale = summary.stale,
                            replayed = summary.replayed,
                            position = ?summary.position,
                            "ingest pass settled transactions"
                        );
                    }
                }
                Ok(_) => {
                    if let Some(observer) = &self.on_pass {
                        observer(true);
                    }
                }
                Err(e) => {
                    if let Some(observer) = &self.on_pass {
                        observer(false);
                    }
                    tracing::warn!(error = %e, "ingest pass failed; retrying");
                }
            }
            // Sleep for the interval, or wake early on shutdown.
            let _ = tokio::time::timeout(self.poll_interval, shutdown.changed()).await;
        }
    }
}

/// Whether this settled pass is the snapshot application of the boot: the
/// first pass that settles any transaction and has not logged yet. The
/// caller reports it once at INFO — one line per boot — and every later
/// pass stays at debug.
fn is_snapshot_pass(snapshot_logged: bool, summary: &IngestSummary) -> bool {
    !snapshot_logged && summary.position.is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::MemorySource;
    use crate::types::{ChangeOperation, OperationAction, TransactionId};
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    /// A store stand-in that applies the convergent merge per record:
    /// a write lands only if strictly newer than the stored version.
    #[derive(Default)]
    struct RecordingStore {
        records: Mutex<BTreeMap<String, u64>>,
        position: Mutex<Option<u64>>,
        seen: Mutex<Vec<u64>>,
    }

    #[async_trait]
    impl ChangeApplier for RecordingStore {
        async fn apply(&self, tx: &ChangeTransaction) -> Result<ApplyOutcome, SyncError> {
            let mut seen = self.seen.lock().unwrap();
            if seen.contains(&tx.position) {
                return Ok(ApplyOutcome::Replayed);
            }
            let mut records = self.records.lock().unwrap();
            let mut any_applied = false;
            for op in &tx.operations {
                let stored = records.get(&op.record).copied().unwrap_or(0);
                match op.action {
                    OperationAction::Set if op.version > stored => {
                        records.insert(op.record.clone(), op.version);
                        any_applied = true;
                    }
                    OperationAction::Delete if op.version > stored => {
                        records.remove(&op.record);
                        any_applied = true;
                    }
                    _ => {}
                }
            }
            seen.push(tx.position);
            *self.position.lock().unwrap() = Some(tx.position);
            Ok(if any_applied {
                ApplyOutcome::Applied
            } else {
                ApplyOutcome::Stale
            })
        }

        async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
            Ok(*self.position.lock().unwrap())
        }
    }

    fn tx(position: u64, version: u64, record: &str) -> ChangeTransaction {
        ChangeTransaction {
            transaction_id: TransactionId(format!("t{position}")),
            position,
            timestamp_millis: i64::try_from(version).expect("version fits in i64"),
            operations: vec![ChangeOperation {
                record: record.into(),
                action: OperationAction::Set,
                value: Some(serde_json::json!({"v": version})),
                version,
            }],
        }
    }

    fn ingestor(
        store: Arc<RecordingStore>,
        source: Arc<MemorySource>,
    ) -> Ingestor<RecordingStore, MemorySource> {
        Ingestor::new(store, source, 4, Duration::from_millis(10))
    }

    #[tokio::test]
    async fn applies_the_whole_window_in_order() {
        let store = Arc::new(RecordingStore::default());
        let source = Arc::new(MemorySource::new());
        for p in 1..=5u64 {
            source.publish(tx(p, 1_000 + p, "actor:1"));
        }
        let summary = ingestor(store.clone(), source.clone())
            .catch_up_once()
            .await
            .unwrap();
        assert_eq!(summary.applied, 5);
        assert_eq!(summary.position, Some(5));
        assert_eq!(store.applied_position().await.unwrap(), Some(5));
    }

    #[tokio::test]
    async fn resumes_from_the_applied_position() {
        let store = Arc::new(RecordingStore::default());
        let source = Arc::new(MemorySource::new());
        for p in 1..=3u64 {
            source.publish(tx(p, 1_000 + p, "actor:1"));
        }
        ingestor(store.clone(), source.clone())
            .catch_up_once()
            .await
            .unwrap();
        source.publish(tx(4, 1_004, "actor:1"));
        let summary = ingestor(store.clone(), source.clone())
            .catch_up_once()
            .await
            .unwrap();
        assert_eq!(summary.applied, 1);
        assert_eq!(summary.position, Some(4));
    }

    #[tokio::test]
    async fn replays_settle_without_effect() {
        let store = Arc::new(RecordingStore::default());
        let source = Arc::new(MemorySource::new());
        for p in 1..=3u64 {
            source.publish(tx(p, 1_000 + p, "actor:1"));
        }
        ingestor(store.clone(), source.clone())
            .catch_up_once()
            .await
            .unwrap();
        // Wind the store's position bookkeeping back to 1 while positions
        // 1 and 2 are already settled: the stream replays 2, which must
        // settle as Replayed, and 3, whose record version is already
        // stored, which must settle as Stale. Neither has an effect.
        *store.position.lock().unwrap() = Some(1);
        store.seen.lock().unwrap().truncate(2);
        let records_before = store.records.lock().unwrap().clone();
        let summary = ingestor(store.clone(), source.clone())
            .catch_up_once()
            .await
            .unwrap();
        assert_eq!(summary.replayed, 1);
        assert_eq!(summary.stale, 1);
        assert_eq!(summary.applied, 0);
        assert_eq!(summary.position, Some(3));
        assert_eq!(*store.records.lock().unwrap(), records_before);
    }

    #[tokio::test]
    async fn convergent_merge_drops_older_versions() {
        let store = Arc::new(RecordingStore::default());
        let source = Arc::new(MemorySource::new());
        // Position 2 carries an older record version than position 1; the
        // convergent merge must keep the newer value.
        source.publish(tx(1, 2_000, "actor:1"));
        source.publish(tx(2, 1_000, "actor:1"));
        let summary = ingestor(store.clone(), source.clone())
            .catch_up_once()
            .await
            .unwrap();
        assert_eq!(summary.applied, 1);
        assert_eq!(summary.stale, 1);
        assert_eq!(
            *store.records.lock().unwrap().get("actor:1").unwrap(),
            2_000
        );
    }

    #[tokio::test]
    async fn empty_stream_is_a_quiet_pass() {
        let store = Arc::new(RecordingStore::default());
        let source = Arc::new(MemorySource::new());
        let summary = ingestor(store, source).catch_up_once().await.unwrap();
        assert_eq!(summary, IngestSummary::default());
    }

    #[test]
    fn the_snapshot_pass_is_the_first_settled_pass_of_the_boot() {
        let summary = IngestSummary {
            applied: 3,
            stale: 1,
            replayed: 0,
            position: Some(4),
        };
        // The first pass that settles transactions: the snapshot pass.
        assert!(is_snapshot_pass(false, &summary));
        // Every later pass stays at debug — one line per boot.
        assert!(!is_snapshot_pass(true, &summary));
        // A pass that settles nothing is never the snapshot pass, even
        // before the first line: a quiet stream is not an application.
        let quiet = IngestSummary::default();
        assert!(!is_snapshot_pass(false, &quiet));
    }

    #[tokio::test]
    async fn the_snapshot_pass_logs_once_across_passes() {
        // Two settled passes in a row: the decision flips after the
        // first, so the boot reports the application exactly once.
        let store = Arc::new(RecordingStore::default());
        let source = Arc::new(MemorySource::new());
        for p in 1..=2u64 {
            source.publish(tx(p, 1_000 + p, "actor:1"));
        }
        let pipeline = ingestor(store.clone(), source.clone());
        let first = pipeline.catch_up_once().await.unwrap();
        assert!(is_snapshot_pass(false, &first));
        source.publish(tx(3, 1_003, "actor:1"));
        let second = pipeline.catch_up_once().await.unwrap();
        assert!(!is_snapshot_pass(true, &second));
    }

    /// An applier with two generations: the swap leaves nothing of what
    /// the first one settled.
    #[derive(Default)]
    struct SwappingStore {
        settled: Mutex<(u64, Vec<u64>)>,
    }

    #[async_trait]
    impl ChangeApplier for SwappingStore {
        async fn apply(&self, tx: &ChangeTransaction) -> Result<ApplyOutcome, SyncError> {
            self.settled.lock().unwrap().1.push(tx.position);
            Ok(ApplyOutcome::Applied)
        }

        async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
            Ok(self.settled.lock().unwrap().1.iter().max().copied())
        }

        async fn begin_pass(&self) -> Result<PassStart, SyncError> {
            let settled = self.settled.lock().unwrap();
            Ok(PassStart {
                resume: ResumePoint::After(settled.1.iter().max().copied().unwrap_or(0)),
                generation: settled.0,
            })
        }

        async fn apply_in(
            &self,
            generation: u64,
            tx: &ChangeTransaction,
        ) -> Result<ApplyOutcome, SyncError> {
            if self.settled.lock().unwrap().0 != generation {
                return Err(SyncError::Apply("superseded".into()));
            }
            self.apply(tx).await
        }
    }

    /// Swaps the generation before it hands out the second window.
    struct SwapBeforeTheSecondWindow {
        stream: MemorySource,
        store: Arc<SwappingStore>,
    }

    #[async_trait]
    impl ChangeSource for SwapBeforeTheSecondWindow {
        async fn fetch(&self, from: u64, limit: u32) -> Result<Vec<ChangeTransaction>, SyncError> {
            {
                let mut settled = self.store.settled.lock().unwrap();
                if from > 1 && settled.0 == 0 {
                    *settled = (1, Vec::new());
                }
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

        fn last_live(&self) -> Option<std::time::Instant> {
            self.stream.last_live()
        }
    }

    #[tokio::test]
    async fn a_swap_between_two_windows_ends_the_pass_and_the_next_starts_over() {
        let store = Arc::new(SwappingStore::default());
        let stream = MemorySource::new();
        for p in 1..=5u64 {
            stream.publish(tx(p, 1_000 + p, "actor:1"));
        }
        let source = Arc::new(SwapBeforeTheSecondWindow {
            stream,
            store: store.clone(),
        });
        let mut pipeline = Ingestor::new(store.clone(), source, 4, Duration::from_millis(10));
        pipeline.batch_limit = 2;

        assert!(pipeline.catch_up_once().await.is_err());
        assert_eq!(store.applied_position().await.unwrap(), None);
        pipeline.catch_up_once().await.unwrap();
        let mut settled = store.settled.lock().unwrap().1.clone();
        settled.sort_unstable();
        assert_eq!(settled, [1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn on_pass_observer_reports_write_failures_and_recovery() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct FlakyApplier {
            fail: Arc<AtomicBool>,
        }
        #[async_trait]
        impl ChangeApplier for FlakyApplier {
            async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
                Ok(None)
            }
            async fn apply(&self, _tx: &ChangeTransaction) -> Result<ApplyOutcome, SyncError> {
                if self.fail.load(Ordering::SeqCst) {
                    Err(SyncError::Apply("disk full".into()))
                } else {
                    Ok(ApplyOutcome::Applied)
                }
            }
        }

        let fail = Arc::new(AtomicBool::new(true));
        let applier = Arc::new(FlakyApplier { fail: Arc::clone(&fail) });
        let source = Arc::new(MemorySource::new());
        source.publish(tx(1, 1, "actor:alice"));
        let observed = Arc::new(Mutex::new(Vec::<bool>::new()));
        let obs_clone = Arc::clone(&observed);
        let ingestor = Arc::new(
            Ingestor::new(applier, source, 1, Duration::from_millis(10))
                .with_on_pass(Arc::new(move |ok| {
                    obs_clone.lock().unwrap().push(ok);
                })),
        );
        let (tx_stop, rx_stop) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(Arc::clone(&ingestor).run(rx_stop));
        tokio::time::sleep(Duration::from_millis(35)).await;
        assert!(
            observed.lock().unwrap().contains(&false),
            "failing write must report false to on_pass"
        );
        fail.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;
        let _ = tx_stop.send(true);
        let _ = task.await;
        assert!(
            *observed.lock().unwrap().last().unwrap(),
            "recovery must report true to on_pass"
        );
    }
}
