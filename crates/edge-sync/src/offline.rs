//! Offline start, serve cap, and heal (CONTRACT §7.3, §7.4). An offline
//! start serves the volume's data only when all five volume conditions
//! hold; otherwise the start is refused and nothing is removed. The serve
//! cap and the heal ceiling stop the process with exit code 1 through the
//! shutdown trigger the binary wiring owns (ADR-008).

use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::types::SyncError;

/// How far a recorded timestamp may sit ahead of the container clock
/// before it is treated as unusable (CONTRACT §7.3).
pub const CLOCK_SKEW_TOLERANCE: Duration = Duration::from_secs(5);

/// The change-stream liveness threshold of the online heal (CONTRACT
/// §7.4): the stream has not been live for 540 seconds.
pub const HEAL_INACTIVITY: Duration = Duration::from_secs(540);

/// The warm window of the online heal: a stream live again on the same
/// position within 30 seconds resumes warm (CONTRACT §7.4).
pub const HEAL_WARM_WINDOW: Duration = Duration::from_secs(30);

/// The reconnect backoff of CONTRACT §7.4: ceiling starting at 2 seconds
/// and doubling to 60 seconds.
pub const RECONNECT_BACKOFF_START: Duration = Duration::from_secs(2);
pub const RECONNECT_BACKOFF_CEILING: Duration = Duration::from_secs(60);

/// The signup record at `EDGE_DATA_DIR/identity/last_signup.json`
/// (CONTRACT §7.3). `at_millis` is wall-clock milliseconds since the Unix
/// epoch; while connected and current the PDP rewrites it about every
/// hour, or every quarter of the max age when shorter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignupRecord {
    pub environment: String,
    pub account: String,
    pub at_millis: i64,
}

/// The `ACTIVE` marker in `EDGE_DB_PATH` (CONTRACT §7.3): names a database
/// this PDP built or served for the same environment and account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveMarker {
    pub environment: String,
    pub account: String,
    /// The generation directory the marker names.
    pub generation: String,
    /// The stream position the generation covers.
    pub position: u64,
}

/// The `FRESH` marker in `EDGE_DB_PATH` (CONTRACT §7.3): proves the data
/// was current; the PDP writes it every 30 seconds while serving and
/// current. A time ahead of the container clock does not count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FreshMarker {
    pub environment: String,
    pub account: String,
    pub at_millis: i64,
}

impl SignupRecord {
    #[must_use]
    pub fn path(data_dir: &Path) -> std::path::PathBuf {
        data_dir.join("identity").join("last_signup.json")
    }

    /// Reads the signup record; `None` when absent, an error when
    /// malformed (a malformed record must not silently authorize offline
    /// serving).
    ///
    /// # Errors
    /// Returns [`SyncError::Io`] when the record exists but cannot be
    /// read, or when it is not a valid signup record.
    pub fn read(data_dir: &Path) -> Result<Option<SignupRecord>, SyncError> {
        let path = Self::path(data_dir);
        match std::fs::read_to_string(&path) {
            Ok(raw) => serde_json::from_str(&raw)
                .map(Some)
                .map_err(|e| SyncError::Io(format!("signup record is malformed: {e}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(SyncError::Io(format!(
                "signup record at {}: {e}",
                path.display()
            ))),
        }
    }

    /// Writes the signup record, creating the identity directory. Used at
    /// signup and by the hourly refresh (CONTRACT §7.3).
    ///
    /// # Errors
    /// Returns [`SyncError::Io`] when the identity directory cannot be
    /// created or the record cannot be serialized or written.
    pub fn write(&self, data_dir: &Path) -> Result<(), SyncError> {
        let path = Self::path(data_dir);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                SyncError::Io(format!("identity directory {}: {e}", parent.display()))
            })?;
        }
        let raw = serde_json::to_string_pretty(self)
            .map_err(|e| SyncError::Io(format!("signup record: {e}")))?;
        std::fs::write(&path, raw)
            .map_err(|e| SyncError::Io(format!("signup record at {}: {e}", path.display())))
    }

    /// Removes the signup record after a start that reached the control
    /// plane and then failed (CONTRACT §7.3: any answer means reachable).
    ///
    /// # Errors
    /// Returns [`SyncError::Io`] when the record exists but cannot be
    /// removed.
    pub fn remove(data_dir: &Path) -> Result<(), SyncError> {
        let path = Self::path(data_dir);
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(SyncError::Io(format!(
                "signup record at {}: {e}",
                path.display()
            ))),
        }
    }

    /// The age of the record against the container clock, or `None` when
    /// it sits too far ahead of the clock to trust (CONTRACT §7.3).
    #[must_use]
    pub fn age(&self, now_millis: i64) -> Option<Duration> {
        // Both differences are pinned at zero by `.max(0)`, so neither
        // cast can lose the sign.
        let ahead = (self.at_millis - now_millis).max(0).cast_unsigned();
        if Duration::from_millis(ahead) > CLOCK_SKEW_TOLERANCE {
            None
        } else {
            Some(Duration::from_millis(
                (now_millis - self.at_millis).max(0).cast_unsigned()
            ))
        }
    }
}

/// The verdict of the offline-start eligibility check (CONTRACT §7.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OfflineVerdict {
    /// All five volume conditions hold; the start may serve offline for
    /// the remaining signup-record budget.
    Serve {
        /// Seconds until the serve cap stops the process (the signup
        /// record aging past `PDP_SIGNUP_RECORD_MAX_AGE_SECS`).
        serves_offline_for_secs: u64,
    },
    /// At least one condition fails; the start logs the ERROR line with
    /// this reason and exits, removing nothing.
    Refuse { reason: &'static str },
}

impl core::fmt::Display for OfflineVerdict {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            OfflineVerdict::Serve {
                serves_offline_for_secs,
            } => write!(f, "serve offline for {serves_offline_for_secs} seconds"),
            OfflineVerdict::Refuse { reason } => write!(f, "refused: {reason}"),
        }
    }
}

/// The inputs of the five volume conditions (CONTRACT §7.3).
#[derive(Debug, Clone, Default)]
pub struct OfflineInput<'a> {
    pub signup: Option<&'a SignupRecord>,
    pub active: Option<&'a ActiveMarker>,
    pub fresh: Option<&'a FreshMarker>,
    pub environment: &'a str,
    pub account: &'a str,
    /// The `ACTIVE` bookkeeping shows no lost or owed change.
    pub no_lost_or_owed: bool,
    /// The policy-data store holds every schema key the database recorded.
    pub policy_schema_complete: bool,
    /// Nothing on the volume indicates it is a copy of another PDP's
    /// volume.
    pub volume_is_original: bool,
    pub now_millis: i64,
    /// The `PDP_SIGNUP_RECORD_MAX_AGE_SECS` cap.
    pub signup_max_age: Duration,
}

/// Evaluates the five volume conditions in order and reports the first
/// failure as the refusal reason (CONTRACT §7.3).
#[must_use]
pub fn evaluate_offline_start(input: &OfflineInput<'_>) -> OfflineVerdict {
    let Some(signup) = input.signup else {
        return OfflineVerdict::Refuse {
            reason: "no signup record on the volume",
        };
    };
    if signup.environment != input.environment || signup.account != input.account {
        return OfflineVerdict::Refuse {
            reason: "the signup record belongs to another environment or account",
        };
    }
    let Some(age) = signup.age(input.now_millis) else {
        return OfflineVerdict::Refuse {
            reason: "the signup record sits more than five seconds ahead of the container clock",
        };
    };
    if age > input.signup_max_age {
        return OfflineVerdict::Refuse {
            reason: "the signup record is older than the signup record cap",
        };
    }
    let Some(active) = input.active else {
        return OfflineVerdict::Refuse {
            reason: "no ACTIVE database marker in the database directory",
        };
    };
    if active.environment != input.environment || active.account != input.account {
        return OfflineVerdict::Refuse {
            reason: "the ACTIVE marker belongs to another environment or account",
        };
    }
    if !input.no_lost_or_owed {
        return OfflineVerdict::Refuse {
            reason: "the ACTIVE database shows lost or owed changes",
        };
    }
    let Some(fresh) = input.fresh else {
        return OfflineVerdict::Refuse {
            reason: "no FRESH marker in the database directory",
        };
    };
    if fresh.environment != input.environment || fresh.account != input.account {
        return OfflineVerdict::Refuse {
            reason: "the FRESH marker belongs to another environment or account",
        };
    }
    // The difference is pinned at zero by `.max(0)`, so the cast cannot
    // lose the sign; the comparison runs in `Duration` space.
    if Duration::from_millis((fresh.at_millis - input.now_millis).max(0).cast_unsigned())
        > CLOCK_SKEW_TOLERANCE
    {
        return OfflineVerdict::Refuse {
            reason: "the FRESH marker sits ahead of the container clock",
        };
    }
    if !input.policy_schema_complete {
        return OfflineVerdict::Refuse {
            reason: "the policy-data store does not hold every schema key the database recorded",
        };
    }
    if !input.volume_is_original {
        return OfflineVerdict::Refuse {
            reason: "the volume looks like a copy of another PDP's volume",
        };
    }
    OfflineVerdict::Serve {
        serves_offline_for_secs: input.signup_max_age.saturating_sub(age).as_secs(),
    }
}

/// Why the shutdown trigger fired (CONTRACT §7.4). The binary wiring turns
/// `ServeCap` and `HealCeiling` into the ADR-008 shutdown with exit code 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// The signup record aged past the cap without catch-up: ERROR
    /// `this edge booted offline and has not caught up with the hub since`.
    ServeCap,
    /// The heal ceiling passed: ERROR `this edge was healing a cut past
    /// the WAL consumer reap`.
    HealCeiling,
}

/// Watches the signup record and fires the serve cap when it ages past
/// the cap without catch-up. Both clocks are checked: the monotonic
/// deadline guards a broken wall clock, and the wall clock guards a
/// container resumed from suspension (CONTRACT §7.4).
pub struct ServeCap {
    wall_deadline_millis: i64,
    monotonic_deadline: std::time::Instant,
    max_age: Duration,
}

impl ServeCap {
    /// Arms the cap from the signup record's timestamp and the container
    /// clock at arming.
    #[must_use]
    pub fn arm(at_millis: i64, now_millis: i64, max_age: Duration) -> Self {
        // The difference is pinned at zero by `.max(0)`, so the cast
        // cannot lose the sign.
        let age = (now_millis - at_millis).max(0).cast_unsigned();
        let budget = max_age.saturating_sub(Duration::from_millis(age));
        // The cap comes from `PDP_SIGNUP_RECORD_MAX_AGE_SECS` (days), far
        // below `i64::MAX` milliseconds; saturate on the pathological
        // overflow instead of truncating.
        let max_age_millis = i64::try_from(max_age.as_millis()).unwrap_or(i64::MAX);
        ServeCap {
            wall_deadline_millis: at_millis.saturating_add(max_age_millis),
            monotonic_deadline: std::time::Instant::now() + budget,
            max_age,
        }
    }

    /// `Some(StopReason::ServeCap)` when either clock passed the cap.
    /// `catching_up` lifts the cap (CONTRACT §7.4: only catching up lifts
    /// it).
    #[must_use]
    pub fn check(&self, now_millis: i64, catching_up: bool) -> Option<StopReason> {
        if catching_up {
            return None;
        }
        let wall_hit = now_millis >= self.wall_deadline_millis;
        let monotonic_hit = std::time::Instant::now() >= self.monotonic_deadline;
        (wall_hit || monotonic_hit).then_some(StopReason::ServeCap)
    }

    /// The remaining budget before the cap, for the
    /// `serves_offline_for_secs` log field (CONTRACT §7.3).
    #[must_use]
    pub fn remaining(&self, now_millis: i64) -> Duration {
        // The difference is pinned at zero by `.max(0)`, so the cast
        // cannot lose the sign.
        let left = (self.wall_deadline_millis - now_millis).max(0).cast_unsigned();
        Duration::from_millis(left).min(self.max_age)
    }
}

/// The reconnect backoff of CONTRACT §7.4: starts at 2 seconds, doubles
/// up to 60 seconds, and resets after a successful signup.
#[derive(Debug, Clone)]
pub struct ReconnectBackoff {
    next: Duration,
}

impl Default for ReconnectBackoff {
    fn default() -> Self {
        ReconnectBackoff {
            next: RECONNECT_BACKOFF_START,
        }
    }
}

impl Iterator for ReconnectBackoff {
    type Item = Duration;

    fn next(&mut self) -> Option<Duration> {
        let delay = self.next;
        self.next = (self.next * 2).min(RECONNECT_BACKOFF_CEILING);
        Some(delay)
    }
}

impl ReconnectBackoff {
    /// A signup (or a warm resume) resets the backoff.
    pub fn reset(&mut self) {
        self.next = RECONNECT_BACKOFF_START;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signup(now: i64, age_millis: i64) -> SignupRecord {
        SignupRecord {
            environment: "env-1".into(),
            account: "acc-1".into(),
            at_millis: now - age_millis,
        }
    }

    fn active() -> ActiveMarker {
        ActiveMarker {
            environment: "env-1".into(),
            account: "acc-1".into(),
            generation: "gen-1".into(),
            position: 10,
        }
    }

    fn fresh(now: i64) -> FreshMarker {
        FreshMarker {
            environment: "env-1".into(),
            account: "acc-1".into(),
            at_millis: now,
        }
    }

    // `PDP_SIGNUP_RECORD_MAX_AGE_SECS` names the cap in seconds (7 days
    // here); the stable `Duration` API has no larger-unit constructor to
    // express it.
    #[allow(clippy::duration_suboptimal_units)]
    fn input<'a>(
        signup: Option<&'a SignupRecord>,
        active: Option<&'a ActiveMarker>,
        fresh: Option<&'a FreshMarker>,
        now: i64,
    ) -> OfflineInput<'a> {
        OfflineInput {
            signup,
            active,
            fresh,
            environment: "env-1",
            account: "acc-1",
            no_lost_or_owed: true,
            policy_schema_complete: true,
            volume_is_original: true,
            now_millis: now,
            signup_max_age: Duration::from_secs(604_800),
        }
    }

    const NOW: i64 = 1_800_000_000_000;

    #[test]
    fn all_conditions_hold_serves_offline() {
        let s = signup(NOW, 3_600_000);
        let a = active();
        let f = fresh(NOW);
        let verdict = evaluate_offline_start(&input(Some(&s), Some(&a), Some(&f), NOW));
        match verdict {
            OfflineVerdict::Serve {
                serves_offline_for_secs,
            } => {
                assert_eq!(serves_offline_for_secs, 604_800 - 3_600);
            }
            other @ OfflineVerdict::Refuse { .. } => panic!("expected serve, got {other:?}"),
        }
    }

    #[test]
    fn missing_signup_record_refuses() {
        let a = active();
        let f = fresh(NOW);
        let verdict = evaluate_offline_start(&input(None, Some(&a), Some(&f), NOW));
        assert_eq!(
            verdict,
            OfflineVerdict::Refuse {
                reason: "no signup record on the volume"
            }
        );
    }

    #[test]
    fn identity_mismatch_refuses() {
        let mut s = signup(NOW, 1_000);
        s.account = "other".into();
        let a = active();
        let f = fresh(NOW);
        let verdict = evaluate_offline_start(&input(Some(&s), Some(&a), Some(&f), NOW));
        assert!(matches!(verdict, OfflineVerdict::Refuse { .. }));
    }

    #[test]
    fn clock_skew_refuses() {
        let mut s = signup(NOW, 0);
        s.at_millis = NOW + 10_000;
        let a = active();
        let f = fresh(NOW);
        let verdict = evaluate_offline_start(&input(Some(&s), Some(&a), Some(&f), NOW));
        assert_eq!(
            verdict,
            OfflineVerdict::Refuse {
                reason:
                    "the signup record sits more than five seconds ahead of the container clock",
            }
        );
    }

    #[test]
    fn copied_volume_refuses() {
        let s = signup(NOW, 1_000);
        let a = active();
        let f = fresh(NOW);
        let mut inp = input(Some(&s), Some(&a), Some(&f), NOW);
        inp.volume_is_original = false;
        assert!(matches!(
            evaluate_offline_start(&inp),
            OfflineVerdict::Refuse { .. }
        ));
    }

    #[test]
    fn incomplete_policy_schema_refuses() {
        let s = signup(NOW, 1_000);
        let a = active();
        let f = fresh(NOW);
        let mut inp = input(Some(&s), Some(&a), Some(&f), NOW);
        inp.policy_schema_complete = false;
        assert!(matches!(
            evaluate_offline_start(&inp),
            OfflineVerdict::Refuse { .. }
        ));
    }

    #[test]
    fn serve_cap_fires_at_the_deadline_and_lifts_while_catching_up() {
        let cap = ServeCap::arm(NOW - 1000, NOW, Duration::from_secs(10));
        assert!(cap.check(NOW, false).is_none());
        assert!(cap.check(NOW + 9_000, false).is_some());
        assert!(cap.check(NOW + 9_000, true).is_none());
        assert_eq!(cap.remaining(NOW), Duration::from_secs(9));
    }

    #[test]
    fn signup_record_round_trips_through_the_volume() {
        let dir = std::env::temp_dir().join(format!("edge-sync-offline-{}", std::process::id()));
        let record = signup(NOW, 1_000);
        record.write(&dir).unwrap();
        let back = SignupRecord::read(&dir).unwrap().unwrap();
        assert_eq!(back, record);
        SignupRecord::remove(&dir).unwrap();
        assert!(SignupRecord::read(&dir).unwrap().is_none());
        SignupRecord::remove(&dir).unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn backoff_doubles_to_the_ceiling_and_resets() {
        let mut backoff = ReconnectBackoff::default();
        assert_eq!(backoff.next(), Some(Duration::from_secs(2)));
        assert_eq!(backoff.next(), Some(Duration::from_secs(4)));
        for _ in 0..6 {
            backoff.next();
        }
        assert_eq!(backoff.next(), Some(Duration::from_secs(60)));
        backoff.reset();
        assert_eq!(backoff.next(), Some(Duration::from_secs(2)));
    }

    #[test]
    fn age_of_a_fresh_record_is_zero() {
        let s = signup(NOW, 0);
        assert_eq!(s.age(NOW), Some(Duration::ZERO));
    }
}
