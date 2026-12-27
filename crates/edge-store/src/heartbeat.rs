//! The write-stall heartbeat of CONTRACT §6: every 30 seconds the store
//! writes one heartbeat row to its own namespace. A heartbeat write that
//! does not finish within 10 seconds is a slow write; three consecutive
//! slow writes mark `ingest` down (`stalled: true` under `ingest` in
//! `/health/detail`), the next successful write returns it to up. The
//! stall never affects readiness.

use std::sync::{Arc, Mutex};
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
    write: Arc<W>,
    /// The write a tick gave up on, while it still runs. Ends with the
    /// ticker.
    in_flight: tokio::sync::Mutex<tokio::task::JoinSet<Duration>>,
    budget: Duration,
    tracker: Mutex<WriteStallTracker>,
    health: Option<std::sync::Arc<HealthState>>,
}

impl<W: HeartbeatWrite + 'static> HeartbeatTicker<W> {
    /// A ticker over `write`; `health` receives
    /// [`HealthState::report_write_result`] when present.
    pub fn new(write: W, health: Option<std::sync::Arc<HealthState>>) -> Self {
        HeartbeatTicker {
            write: Arc::new(write),
            in_flight: tokio::sync::Mutex::default(),
            budget: WRITE_BUDGET,
            tracker: Mutex::new(WriteStallTracker::default()),
            health,
        }
    }

    /// Performs one heartbeat write and reports it. Returns whether the
    /// ingest block is stalled after this write.
    pub async fn tick_once(&self) -> bool {
        let started = std::time::Instant::now();
        let within = self.write_within_budget().await;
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
            took_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            within_budget = within,
            "heartbeat write"
        );
        stalled
    }

    /// One heartbeat write on a task of its own, so that a write which
    /// never returns, or blocks its thread, still counts as slow once the
    /// budget is over. Only one runs at a time: while the write of an
    /// earlier tick is still going, another would pile up behind it, so
    /// the tick waits for that one first.
    async fn write_within_budget(&self) -> bool {
        let mut in_flight = self.in_flight.lock().await;
        while !in_flight.is_empty() {
            if tokio::time::timeout(self.budget, in_flight.join_next())
                .await
                .is_err()
            {
                return false;
            }
        }
        let write = Arc::clone(&self.write);
        in_flight.spawn(async move { write.write().await });
        match tokio::time::timeout(self.budget, in_flight.join_next()).await {
            Ok(Some(Ok(took))) => took <= self.budget,
            Ok(Some(Err(error))) => {
                tracing::warn!(%error, "the heartbeat write ended without a result");
                false
            }
            Ok(None) | Err(_) => false,
        }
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

    /// Counts the writes that have started and never ends one: by waiting,
    /// or by blocking its thread for longer than the test takes.
    struct Stuck {
        started: Arc<std::sync::atomic::AtomicU32>,
        blocks_the_thread: bool,
    }

    impl HeartbeatWrite for Stuck {
        async fn write(&self) -> Duration {
            self.started
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.blocks_the_thread {
                std::thread::sleep(Duration::from_secs(3));
            } else {
                std::future::pending::<()>().await;
            }
            Duration::from_millis(1)
        }
    }

    /// A write that never returns is slow (CONTRACT §6), three in a row
    /// are a stall, and they do not pile up on the stuck engine.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_that_never_returns_counts_as_slow() {
        for blocks_the_thread in [false, true] {
            let started = Arc::default();
            let health = Arc::new(HealthState::new(None));
            let mut ticker = HeartbeatTicker::new(
                Stuck {
                    started: Arc::clone(&started),
                    blocks_the_thread,
                },
                Some(health.clone()),
            );
            ticker.budget = Duration::from_millis(100);
            let ticks = async {
                assert!(!ticker.tick_once().await);
                assert!(!ticker.tick_once().await);
                assert!(ticker.tick_once().await);
            };
            tokio::time::timeout(Duration::from_secs(2), ticks)
                .await
                .expect("a tick waits for the write without a bound");
            assert!(health.detail_report().ingest.stalled);
            assert_eq!(started.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
    }
}
