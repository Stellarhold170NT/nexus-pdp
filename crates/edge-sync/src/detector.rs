//! The gap detector (CONTRACT §8): compares the applied position with the
//! oldest retained change of the stream. When the first change still needed
//! is older than the oldest retained change, the stream cannot close the
//! gap and only a rebuild can restore currency; serving continues stale.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::ingest::ChangeApplier;
use crate::source::ChangeSource;

/// A detected gap between the applied position and the oldest retained
/// change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Gap {
    pub applied: Option<u64>,
    pub oldest_retained: u64,
}

/// The verdict of one detection pass: the gap to rebuild against, or `None`
/// while the stream still holds everything the store needs.
#[must_use]
pub fn detect(applied: Option<u64>, oldest_retained: u64) -> Option<Gap> {
    let first_needed = applied.map_or(1, |p| p.saturating_add(1));
    (oldest_retained > first_needed).then_some(Gap {
        applied,
        oldest_retained,
    })
}

/// Polls the stream and the store and broadcasts gap verdicts. The rebuild
/// orchestrator subscribes to the watch channel; every update replaces the
/// previous verdict, so a healed gap clears the trigger.
pub struct GapDetector<A: ChangeApplier + ?Sized, S: ChangeSource + ?Sized> {
    applier: Arc<A>,
    source: Arc<S>,
    poll_interval: Duration,
}

impl<A: ChangeApplier + ?Sized, S: ChangeSource + ?Sized> GapDetector<A, S> {
    pub fn new(applier: Arc<A>, source: Arc<S>, poll_interval: Duration) -> Self {
        GapDetector {
            applier,
            source,
            poll_interval,
        }
    }

    /// One detection pass.
    ///
    /// # Errors
    /// Returns the error of the applied-position view or of the change
    /// source when either fails to report.
    pub async fn check_once(&self) -> Result<Option<Gap>, crate::types::SyncError> {
        let applied = self.applier.applied_position().await?;
        let oldest_retained = self.source.oldest_retained().await?;
        Ok(detect(applied, oldest_retained))
    }

    /// Runs until `shutdown` closes, polling once per interval (the
    /// `EDGE_GAP_POLL_SECS` cadence) and broadcasting each verdict.
    pub async fn run(self, verdicts: watch::Sender<Option<Gap>>, shutdown: watch::Receiver<bool>) {
        let mut shutdown = shutdown;
        loop {
            if *shutdown.borrow_and_update() {
                break;
            }
            match self.check_once().await {
                Ok(verdict) => {
                    if let Some(gap) = verdict {
                        tracing::warn!(
                            applied = ?gap.applied,
                            oldest_retained = gap.oldest_retained,
                            "the stream cannot close the gap; serving stale until a rebuild lands"
                        );
                    }
                    let _ = verdicts.send(verdict);
                }
                Err(e) => tracing::warn!(error = %e, "gap detection pass failed"),
            }
            // Sleep for the interval, or wake early on shutdown.
            let _ = tokio::time::timeout(self.poll_interval, shutdown.changed()).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_gap_while_the_stream_holds_the_next_change() {
        assert_eq!(detect(Some(9), 10), None);
        assert_eq!(detect(Some(9), 9), None);
    }

    #[test]
    fn gap_when_the_needed_change_is_gone() {
        let gap = detect(Some(9), 11).unwrap();
        assert_eq!(gap.applied, Some(9));
        assert_eq!(gap.oldest_retained, 11);
    }

    #[test]
    fn fresh_store_needs_position_one() {
        assert_eq!(detect(None, 1), None);
        assert!(detect(None, 2).is_some());
    }

    #[test]
    fn saturating_positions_never_wrap() {
        assert!(detect(Some(u64::MAX), u64::MAX).is_none());
    }
}
