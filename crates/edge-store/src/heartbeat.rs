//! The write-stall heartbeat of CONTRACT §6: every 30 seconds the store
//! writes one heartbeat row to its own namespace. A heartbeat write that
//! does not finish within 10 seconds is a slow write; three consecutive
//! slow writes mark `ingest` down (`stalled: true` under `ingest` in
//! `/health/detail`), the next successful write returns it to up. The
//! stall never affects readiness.

use std::sync::Mutex;
use std::time::Duration;

use edge_health::HealthState;

/// The heartbeat cadence of CONTRACT §6.
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);

/// The write budget of CONTRACT §6: a heartbeat write slower than this is
/// a slow write.
pub const WRITE_BUDGET: Duration = Duration::from_secs(10);

/// The consecutive-slow threshold of CONTRACT §6.
pub const SLOW_WRITES_TO_STALL: u32 = 3;

/// Tracks consecutive slow heartbeat writes and logs the transitions of
/// CONTRACT §6: ERROR `embedded database writes are stalled` when the
/// third consecutive slow write marks the stall, WARN when a successful
/// write recovers it.
#[derive(Debug, Default)]
pub struct WriteStallTracker {
    consecutive_slow: u32,
    stalled: bool,
}

impl WriteStallTracker {
    /// Reports one heartbeat write that finished within (`true`) or over
    /// (`false`) the budget. Returns whether the ingest block is stalled
    /// after this write.
    pub fn record(&mut self, completed_within_budget: bool) -> bool {
        if completed_within_budget {
            self.consecutive_slow = 0;
            if self.stalled {
                self.stalled = false;
                tracing::warn!("embedded database writes recovered; ingest is up again");
            }
        } else {
            self.consecutive_slow = self.consecutive_slow.saturating_add(1);
            if self.consecutive_slow >= SLOW_WRITES_TO_STALL && !self.stalled {
                self.stalled = true;
                tracing::error!("embedded database writes are stalled");
            }
        }
        self.stalled
    }

    #[must_use]
    pub fn stalled(&self) -> bool {
        self.stalled
    }
}

/// One heartbeat write: the future resolves to the duration the write took.
pub trait HeartbeatWrite: Send + Sync {
    fn write(&self) -> impl std::future::Future<Output = Duration> + Send;
}

/// The heartbeat ticker. The [`HeartbeatWrite`] performs the actual write;
/// the ticker classifies it against the budget, logs the stall
/// transitions, and reports into the one state owner (ADR-007).
pub struct HeartbeatTicker<W: HeartbeatWrite> {
    write: W,
    tracker: Mutex<WriteStallTracker>,
    health: Option<std::sync::Arc<HealthState>>,
}

impl<W: HeartbeatWrite> HeartbeatTicker<W> {
    /// A ticker over `write`; `health` receives
    /// [`HealthState::report_write_result`] when present.
    pub fn new(write: W, health: Option<std::sync::Arc<HealthState>>) -> Self {
        HeartbeatTicker {
            write,
            tracker: Mutex::new(WriteStallTracker::default()),
            health,
        }
    }

    /// Performs one heartbeat write and reports it. Returns whether the
    /// ingest block is stalled after this write.
    pub async fn tick_once(&self) -> bool {
        let took = self.write.write().await;
        let within = took <= WRITE_BUDGET;
        let stalled = {
            let mut tracker = self
                .tracker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tracker.record(within)
        };
        if let Some(health) = &self.health {
            health.report_write_result(within);
        }
        tracing::trace!(
            took_ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX),
            within_budget = within,
            "heartbeat write"
        );
        stalled
    }

    /// Runs one heartbeat every [`HEARTBEAT_INTERVAL`] until `shutdown`
    /// closes.
    pub async fn run(self: std::sync::Arc<Self>, shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut shutdown = shutdown;
        loop {
            if *shutdown.borrow_and_update() {
                break;
            }
            self.tick_once().await;
            let _ = tokio::time::timeout(HEARTBEAT_INTERVAL, shutdown.changed()).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// A scripted heartbeat write whose durations the test controls.
    struct Scripted {
        durations: Mutex<std::vec::IntoIter<Duration>>,
    }

    impl HeartbeatWrite for Scripted {
        fn write(&self) -> impl std::future::Future<Output = Duration> {
            let next = self
                .durations
                .lock()
                .unwrap()
                .next()
                .unwrap_or(Duration::from_millis(1));
            std::future::ready(next)
        }
    }

    #[test]
    fn three_slow_writes_mark_the_stall_and_one_success_recovers() {
        let mut tracker = WriteStallTracker::default();
        assert!(!tracker.record(true));
        assert!(!tracker.record(false));
        assert!(!tracker.record(false));
        assert!(!tracker.stalled());
        assert!(tracker.record(false));
        assert!(tracker.stalled());
        assert!(!tracker.record(true));
        assert!(!tracker.stalled());
    }

    #[test]
    fn the_stall_never_unmarks_itself_until_a_write_succeeds() {
        let mut tracker = WriteStallTracker::default();
        assert!(!tracker.record(false));
        assert!(!tracker.record(false));
        for _ in 0..8 {
            assert!(tracker.record(false));
        }
        assert!(!tracker.record(true));
        assert!(!tracker.record(true));
    }

    #[tokio::test]
    async fn the_ticker_reports_into_the_state_owner() {
        let health = Arc::new(HealthState::new(None));
        let ticker = HeartbeatTicker::new(
            Scripted {
                durations: Mutex::new(
                    vec![
                        Duration::from_millis(1),
                        Duration::from_secs(11),
                        Duration::from_secs(12),
                        Duration::from_secs(13),
                        Duration::from_millis(2),
                    ]
                    .into_iter(),
                ),
            },
            Some(health.clone()),
        );
        assert!(!ticker.tick_once().await);
        assert!(!ticker.tick_once().await);
        assert!(!ticker.tick_once().await);
        assert!(ticker.tick_once().await);
        assert!(health.detail_report().ingest.stalled);
        assert!(!health.detail_report().ingest.up);
        assert!(!ticker.tick_once().await);
        let ingest = health.detail_report().ingest;
        assert!(ingest.up);
        assert!(!ingest.stalled);
    }

    #[tokio::test]
    async fn a_write_exactly_on_the_budget_is_within_it() {
        let health = Arc::new(HealthState::new(None));
        let ticker = HeartbeatTicker::new(
            Scripted {
                durations: Mutex::new(
                    vec![
                        WRITE_BUDGET,
                        WRITE_BUDGET + Duration::from_nanos(1),
                        WRITE_BUDGET + Duration::from_nanos(2),
                        WRITE_BUDGET + Duration::from_nanos(3),
                    ]
                    .into_iter(),
                ),
            },
            Some(health.clone()),
        );
        assert!(!ticker.tick_once().await);
        assert!(!ticker.tick_once().await);
        assert!(!ticker.tick_once().await);
        assert!(ticker.tick_once().await);
    }
}
