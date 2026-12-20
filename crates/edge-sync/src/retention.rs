//! Event-store retention (CONTRACT §8): removes changes that are applied,
//! covered by the served database, and at least
//! `EDGE_WAL_RETENTION_MIN_AGE_SECS` old, checking every
//! `EDGE_WAL_RETENTION_INTERVAL_SECS`. The newest change is always kept and
//! an unapplied change is never removed.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::source::ChangeSource;
use crate::types::SyncError;

/// The inputs the retention pass reads. `edge-store` implements the
/// position views; the change source provides the timestamps.
#[async_trait]
pub trait RetentionView: Send + Sync {
    /// The last settled position of the ingest path.
    async fn applied_position(&self) -> Result<Option<u64>, SyncError>;

    /// The stream position the served database covers: a snapshot-borne
    /// generation already contains everything at or below its base
    /// position, so those changes are redundant on the stream.
    async fn covered_through(&self) -> Result<Option<u64>, SyncError>;
}

/// The delete side: purges every change at or below `through` from the
/// durable local change stream, returning how many were removed.
#[async_trait]
pub trait WalPurge: Send + Sync {
    async fn purge_through(&self, through: u64) -> Result<u64, SyncError>;
}

/// The retention pass over the change source.
pub struct Retention<V: RetentionView + ?Sized, P: WalPurge + ?Sized> {
    view: Arc<V>,
    purge: Arc<P>,
    source: Arc<dyn ChangeSource>,
    interval: Duration,
    min_age: Duration,
}

impl<V: RetentionView + ?Sized, P: WalPurge + ?Sized> Retention<V, P> {
    pub fn new(
        view: Arc<V>,
        purge: Arc<P>,
        source: Arc<dyn ChangeSource>,
        interval: Duration,
        min_age: Duration,
    ) -> Self {
        Retention {
            view,
            purge,
            source,
            interval,
            min_age,
        }
    }

    /// One retention pass. The candidate horizon is the lower of the
    /// applied position and the position the served database covers; the
    /// age check walks back from it so the newest change survives even
    /// when everything else qualifies (CONTRACT §8).
    ///
    /// # Errors
    /// Returns the error of the applied-position view, of the change
    /// source, or of the purge that failed.
    pub async fn run_once(&self, now_millis: i64) -> Result<u64, SyncError> {
        let applied = self.view.applied_position().await?;
        let covered = self.view.covered_through().await?;
        let Some(horizon) = applied.min(covered) else {
            return Ok(0);
        };
        if horizon == 0 {
            return Ok(0);
        }
        // The newest change is never removed: hold the horizon one below
        // the top of the stream when the stream ends inside the horizon.
        let newest = self.source.newest().await?.unwrap_or(0);
        let mut through = horizon.min(newest.saturating_sub(1).max(horizon));
        if through == newest {
            through = newest.saturating_sub(1);
        }
        if through == 0 {
            return Ok(0);
        }
        // The age check: the change at `through` must be at least min_age
        // old. Walk back while the boundary change is too young.
        loop {
            let boundary_age = self.age_of(through, now_millis).await?;
            match boundary_age {
                Some(age) if age >= self.min_age => break,
                Some(_) => {
                    if through == 1 {
                        return Ok(0);
                    }
                    through -= 1;
                }
                None => break,
            }
        }
        self.purge.purge_through(through).await
    }

    async fn age_of(&self, position: u64, now_millis: i64) -> Result<Option<Duration>, SyncError> {
        let window = self.source.fetch(position, 1).await?;
        Ok(window.first().map(|tx| {
            let age_millis = (now_millis - tx.timestamp_millis).max(0).cast_unsigned();
            Duration::from_millis(age_millis)
        }))
    }

    /// Runs until `shutdown` closes, one pass per interval.
    pub async fn run(self, shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut shutdown = shutdown;
        loop {
            if *shutdown.borrow_and_update() {
                break;
            }
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
            match self.run_once(now).await {
                Ok(removed) if removed > 0 => {
                    tracing::debug!(removed, "retention reclaimed applied changes");
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "retention pass failed"),
            }
            // Sleep for the interval, or wake early on shutdown.
            let _ = tokio::time::timeout(self.interval, shutdown.changed()).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::MemorySource;
    use crate::types::{ChangeOperation, ChangeTransaction, OperationAction, TransactionId};
    use std::sync::Mutex;

    struct FixedView {
        applied: Option<u64>,
        covered: Option<u64>,
    }

    #[async_trait]
    impl RetentionView for FixedView {
        async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
            Ok(self.applied)
        }
        async fn covered_through(&self) -> Result<Option<u64>, SyncError> {
            Ok(self.covered)
        }
    }

    /// Records the purge horizon and applies it to the source, so the
    /// tests see the retained window move.
    struct RecordingPurge {
        source: Arc<MemorySource>,
        through: Mutex<Option<u64>>,
    }

    #[async_trait]
    impl WalPurge for RecordingPurge {
        async fn purge_through(&self, through: u64) -> Result<u64, SyncError> {
            self.source.purge_through(through);
            *self.through.lock().unwrap() = Some(through);
            Ok(through)
        }
    }

    fn tx(position: u64, age_millis: i64, now: i64) -> ChangeTransaction {
        ChangeTransaction {
            transaction_id: TransactionId(format!("t{position}")),
            position,
            timestamp_millis: now - age_millis,
            operations: vec![ChangeOperation {
                record: "actor:1".into(),
                action: OperationAction::Set,
                value: None,
                version: (now - age_millis) as u64,
            }],
        }
    }

    fn retention(
        view: FixedView,
        source: Arc<MemorySource>,
        purge: Arc<RecordingPurge>,
    ) -> Retention<FixedView, RecordingPurge> {
        Retention::new(
            Arc::new(view),
            purge,
            source,
            Duration::from_secs(300),
            Duration::from_secs(3600),
        )
    }

    fn purge_for(source: Arc<MemorySource>) -> Arc<RecordingPurge> {
        Arc::new(RecordingPurge {
            source: source.clone(),
            through: Mutex::new(None),
        })
    }

    #[tokio::test]
    async fn nothing_to_reclaim_before_anything_is_applied() {
        let source = Arc::new(MemorySource::new());
        let purge = purge_for(source.clone());
        let r = retention(
            FixedView {
                applied: None,
                covered: None,
            },
            source,
            purge.clone(),
        );
        assert_eq!(r.run_once(1_000_000).await.unwrap(), 0);
        assert!(purge.through.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn reclaims_applied_and_old_changes() {
        let now = 10_000_000;
        let source = Arc::new(MemorySource::new());
        for p in 1..=5u64 {
            source.publish(tx(p, 4 * 3600 * 1000, now));
        }
        let purge = purge_for(source.clone());
        let r = retention(
            FixedView {
                applied: Some(4),
                covered: Some(4),
            },
            source.clone(),
            purge.clone(),
        );
        // Horizon 4, newest 5: the pass may reclaim through 4 and must
        // leave the newest change in place.
        assert_eq!(r.run_once(now).await.unwrap(), 4);
        assert_eq!(*purge.through.lock().unwrap(), Some(4));
        assert_eq!(source.oldest_retained().await.unwrap(), 5);
    }

    #[tokio::test]
    async fn holds_back_when_the_boundary_change_is_young() {
        let now = 10_000_000;
        let source = Arc::new(MemorySource::new());
        for p in 1..=5u64 {
            source.publish(tx(p, if p <= 2 { 4 * 3600 * 1000 } else { 60 * 1000 }, now));
        }
        let purge = purge_for(source.clone());
        let r = retention(
            FixedView {
                applied: Some(4),
                covered: Some(4),
            },
            source.clone(),
            purge.clone(),
        );
        // Positions 3 and 4 are a minute old; only 1 and 2 clear min_age.
        assert_eq!(r.run_once(now).await.unwrap(), 2);
        assert_eq!(*purge.through.lock().unwrap(), Some(2));
    }

    #[tokio::test]
    async fn never_passes_the_applied_position() {
        let now = 10_000_000;
        let source = Arc::new(MemorySource::new());
        for p in 1..=5u64 {
            source.publish(tx(p, 4 * 3600 * 1000, now));
        }
        let purge = purge_for(source.clone());
        let r = retention(
            FixedView {
                applied: Some(2),
                covered: Some(5),
            },
            source.clone(),
            purge.clone(),
        );
        // Covered 5 but applied only 2: an unapplied change is never
        // removed (CONTRACT §8).
        assert_eq!(r.run_once(now).await.unwrap(), 2);
        assert_eq!(*purge.through.lock().unwrap(), Some(2));
    }
}
