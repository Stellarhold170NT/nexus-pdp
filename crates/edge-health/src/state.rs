//! The single state owner behind both health ports (ADR-007).

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;

/// The ten gating components of CONTRACT §6.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Component {
    NatsLeaf,
    HubLink,
    WalMirror,
    KvSource,
    PolicyFilesSource,
    PolicyDataSource,
    EmbeddedDb,
    Opa,
    QueryLoopback,
    BundleServer,
}

pub const GATING_COMPONENTS: [Component; 10] = [
    Component::NatsLeaf,
    Component::HubLink,
    Component::WalMirror,
    Component::KvSource,
    Component::PolicyFilesSource,
    Component::PolicyDataSource,
    Component::EmbeddedDb,
    Component::Opa,
    Component::QueryLoopback,
    Component::BundleServer,
];

impl Component {
    pub fn name(self) -> &'static str {
        match self {
            Component::NatsLeaf => "nats_leaf",
            Component::HubLink => "hub_link",
            Component::WalMirror => "wal_mirror",
            Component::KvSource => "kv_source",
            Component::PolicyFilesSource => "policy_files_source",
            Component::PolicyDataSource => "policy_data_source",
            Component::EmbeddedDb => "embedded_db",
            Component::Opa => "opa",
            Component::QueryLoopback => "query_loopback",
            Component::BundleServer => "bundle_server",
        }
    }

    /// The components whose absence after serving keeps readiness at 200
    /// with `"state": "serving_stale"` (CONTRACT §6).
    fn staleness_tolerable(self) -> bool {
        matches!(
            self,
            Component::HubLink | Component::WalMirror | Component::KvSource
        )
    }
}

/// Per-component status; `Rejected` is the hub-link-specific refusal state
/// of CONTRACT §6 and always breaks readiness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComponentStatus {
    Up,
    Down,
    Rejected,
}

impl ComponentStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            ComponentStatus::Up => "up",
            ComponentStatus::Down => "down",
            ComponentStatus::Rejected => "rejected",
        }
    }
}

impl Serialize for ComponentStatus {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

/// The six state values of CONTRACT §6.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthStateValue {
    Starting,
    Stalled,
    Ready,
    ServingStale,
    NotReady,
    ShuttingDown,
}

impl HealthStateValue {
    pub fn as_str(self) -> &'static str {
        match self {
            HealthStateValue::Starting => "starting",
            HealthStateValue::Stalled => "stalled",
            HealthStateValue::Ready => "ready",
            HealthStateValue::ServingStale => "serving_stale",
            HealthStateValue::NotReady => "not_ready",
            HealthStateValue::ShuttingDown => "shutting_down",
        }
    }
}

/// A supervised child's restart count and last exit code, reported by the
/// supervisor for `/health/detail`.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct ChildDetail {
    pub restarts: u64,
    pub last_exit_code: Option<i32>,
}

/// Change-stream position versus the oldest retained change, reported by
/// the sync path for `/health/detail`.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct StreamPosition {
    pub applied: u64,
    pub oldest_retained: u64,
}

/// The `cold_rebuild` detail keys of CONTRACT §6.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ColdRebuild {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub rebuilding: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub healing: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub refused: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ceiling_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub rebuild_blocked: bool,
}

/// The write-stall fields of CONTRACT §6: three consecutive writes that do
/// not finish within the budget mark `ingest` down; the next successful
/// write returns it to up.
#[derive(Debug, Clone, Default)]
struct WriteStall {
    consecutive_slow: u32,
    stalled_since: Option<Instant>,
}

impl WriteStall {
    fn stalled(&self) -> bool {
        self.consecutive_slow >= 3
    }
}

/// Readiness verdict shared by both ports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Readiness {
    pub ready: bool,
    pub state: HealthStateValue,
}

/// The `/health` and `/health/ready` body.
#[derive(Debug, Clone, Serialize)]
pub struct HealthReport {
    pub state: HealthStateValue,
    /// Readiness in the CONTRACT §6 sense: 200 only when every gating
    /// component is up, with the serving-stale tolerance after the PDP has
    /// served.
    pub ready: bool,
    pub components: Vec<ComponentReport>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ComponentReport {
    pub name: &'static str,
    pub status: ComponentStatus,
    /// The offline-start marker of CONTRACT §7.3: the hub link reads down
    /// with `"local_only": true` while the PDP serves only the local
    /// volume's data. `/health/detail` carries it for the `hub_link`
    /// entry; `/health` does not.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_only: Option<bool>,
}

/// The `/health/detail` body: staleness fields, child restarts, stream
/// position, write-stall and decision-log shipping status.
#[derive(Debug, Clone, Serialize)]
pub struct DetailReport {
    pub state: HealthStateValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stale_on: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stale_seconds: Option<u64>,
    pub stale_limit_exceeded: bool,
    pub components: Vec<ComponentReport>,
    pub children: Vec<ChildReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream: Option<StreamPosition>,
    pub ingest: IngestReport,
    pub decision_log_shipping: bool,
    pub cold_rebuild: ColdRebuild,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChildReport {
    pub name: &'static str,
    pub restarts: u64,
    pub last_exit_code: Option<i32>,
}

/// The `ingest` block of `/health/detail` (CONTRACT §6); it never gates
/// readiness.
#[derive(Debug, Clone, Serialize)]
pub struct IngestReport {
    pub up: bool,
    pub stalled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stalled_since: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stalled_seconds: Option<u64>,
}

#[derive(Debug)]
struct Inner {
    components: Vec<(Component, ComponentStatus)>,
    served_once: bool,
    /// The wall-clock moment the stale episode began (CONTRACT §7.1):
    /// the first loss of the control plane, or, for an offline start,
    /// the `FRESH` time of the served data. Wall clock, not a monotonic
    /// instant, because an offline start's anchor lies in the past.
    stale_anchor: Option<SystemTime>,
    stale_on: Option<String>,
    shutting_down: bool,
    last_component_change: Instant,
    children: Vec<(Component, ChildDetail)>,
    stream: Option<StreamPosition>,
    decision_log_shipping: bool,
    write_stall: WriteStall,
    cold_rebuild: ColdRebuild,
    /// Whether the PDP currently serves only the local volume's data
    /// after an offline start (CONTRACT §7.3); `/health/detail` marks
    /// the `hub_link` entry with `"local_only": true` while it reads
    /// down.
    hub_local_only: bool,
    policy_missing: bool,
}

fn start_episode(inner: &mut Inner) {
    let anchor = SystemTime::now();
    inner.stale_anchor = Some(anchor);
    inner.stale_on = Some(rfc3339(anchor));
}

/// The whole seconds since `anchor`, clamped at zero: a moment ahead of
/// the container clock (CONTRACT §7.3) reads as no staleness yet.
fn wall_seconds_since(anchor: SystemTime) -> u64 {
    SystemTime::now()
        .duration_since(anchor)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The one owner of readiness and staleness (ADR-007). The supervisor, the
/// sync path, and the store report into it; both health servers only read.
pub struct HealthState {
    max_stale: Option<Duration>,
    inner: std::sync::Mutex<Inner>,
}

impl HealthState {
    /// Creates the state at process start; every gating component begins
    /// down, so readiness is 503 until each one reports up.
    pub fn new(max_stale: Option<Duration>) -> Self {
        HealthState {
            max_stale,
            inner: std::sync::Mutex::new(Inner {
                components: GATING_COMPONENTS
                    .iter()
                    .map(|c| (*c, ComponentStatus::Down))
                    .collect(),
                served_once: false,
                stale_anchor: None,
                stale_on: None,
                shutting_down: false,
                last_component_change: Instant::now(),
                children: Vec::new(),
                stream: None,
                decision_log_shipping: false,
                write_stall: WriteStall::default(),
                cold_rebuild: ColdRebuild::default(),
                hub_local_only: false,
                policy_missing: false,
            }),
        }
    }

    /// Reports a gating component's status. A staleness-tolerable component
    /// going down after the PDP has served starts the stale episode at that
    /// moment (the first loss of the control plane, CONTRACT §7.1); the
    /// sync path reports episode starts that are not component transitions
    /// (a serving rebuild, an offline start) through
    /// [`HealthState::begin_stale_episode`].
    pub fn set_component(&self, component: Component, status: ComponentStatus) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(slot) = inner.components.iter_mut().find(|(c, _)| *c == component) else {
            return;
        };
        if slot.1 == status {
            return;
        }
        let was_up = slot.1 == ComponentStatus::Up;
        slot.1 = status;
        inner.last_component_change = Instant::now();
        if inner.served_once
            && was_up
            && component.staleness_tolerable()
            && inner.stale_anchor.is_none()
        {
            start_episode(&mut inner);
        }
    }

    /// Reports that the PDP has served at least one decision; the
    /// staleness tolerance of CONTRACT §6 applies from this point on.
    pub fn mark_served(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.served_once = true;
    }

    /// Starts the stale episode at the first loss of the control plane
    /// (CONTRACT §7.1); later calls inside the same episode change nothing.
    pub fn begin_stale_episode(&self) {
        self.begin_stale_episode_at(SystemTime::now());
    }

    /// Starts the stale episode anchored at `anchor` (CONTRACT §7.1): an
    /// offline start's episode begins at the `FRESH` time of the served
    /// data, which lies in the past, so `stale_on` and the stale seconds
    /// count from that moment. Later calls inside the same episode change
    /// nothing.
    pub fn begin_stale_episode_at(&self, anchor: SystemTime) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if inner.stale_anchor.is_none() {
            inner.stale_anchor = Some(anchor);
            inner.stale_on = Some(rfc3339(anchor));
        }
    }

    /// Ends the stale episode; the PDP is current again.
    pub fn end_stale_episode(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.stale_anchor = None;
        inner.stale_on = None;
    }

    /// Reports whether the PDP serves only the local volume's data after
    /// an offline start (CONTRACT §7.3); `/health/detail` marks the
    /// `hub_link` entry with `"local_only": true` while it reads down,
    /// and the offline boot clears the report when the pipeline returns
    /// to the online gate.
    pub fn set_hub_local_only(&self, local_only: bool) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.hub_local_only = local_only;
    }

    /// Marks the shutdown transition of ADR-008.
    pub fn set_shutting_down(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.shutting_down = true;
    }

    /// Reports a supervised child's restart count and last exit code.
    pub fn set_child_detail(&self, component: Component, detail: ChildDetail) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match inner.children.iter_mut().find(|(c, _)| *c == component) {
            Some(slot) => slot.1 = detail,
            None => inner.children.push((component, detail)),
        }
    }

    /// Reports the change-stream position versus the oldest retained change.
    pub fn set_stream_position(&self, position: StreamPosition) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.stream = Some(position);
    }

    /// Reports whether decision logs are shipping to the control plane.
    pub fn set_decision_log_shipping(&self, shipping: bool) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.decision_log_shipping = shipping;
    }

    /// Reports one write-heartbeat result from the store: `false` is a write
    /// that did not finish within the budget of CONTRACT §6. Three
    /// consecutive slow writes mark `ingest` down; one success returns it
    /// to up.
    pub fn report_write_result(&self, completed_within_budget: bool) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let stall = &mut inner.write_stall;
        if completed_within_budget {
            stall.consecutive_slow = 0;
            stall.stalled_since = None;
        } else {
            stall.consecutive_slow = stall.consecutive_slow.saturating_add(1);
            if stall.stalled() && stall.stalled_since.is_none() {
                stall.stalled_since = Some(Instant::now());
            }
        }
    }

    /// Reports the rebuild-orchestrator detail of CONTRACT §6.
    pub fn set_cold_rebuild(&self, detail: ColdRebuild) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.cold_rebuild = detail;
    }

    /// The whole seconds since the stale episode began, or `None` while the
    /// PDP is current. Call once per request, at its start, and reuse the
    /// value for `X-Permit-Stale-Seconds` and `input.stale_seconds`
    /// (CONTRACT §7.1); the value is not recomputed mid-request.
    pub fn snapshot_stale_seconds(&self) -> Option<u64> {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.stale_anchor.map(wall_seconds_since)
    }

    /// Whether the stale episode has run past `max_stale`. The elapsed
    /// duration is compared at full resolution: truncating it to whole
    /// seconds first would never pass a sub-second limit, so a zero limit
    /// (the no-tolerance setting) would not fire while the episode is
    /// still under a second old.
    fn stale_limit_exceeded(inner: &Inner, max_stale: Option<Duration>) -> bool {
        match (inner.stale_anchor, max_stale) {
            (Some(anchor), Some(limit)) => SystemTime::now()
                .duration_since(anchor)
                .map(|elapsed| elapsed > limit)
                // A moment ahead of the container clock (CONTRACT §7.3)
                // counts as no staleness yet.
                .unwrap_or(false),
            _ => false,
        }
    }

    fn evaluate(&self, inner: &Inner) -> Readiness {
        if inner.shutting_down {
            return Readiness {
                ready: false,
                state: HealthStateValue::ShuttingDown,
            };
        }
        let rejected = inner
            .components
            .iter()
            .any(|(_, status)| *status == ComponentStatus::Rejected);
        let downs: Vec<Component> = inner
            .components
            .iter()
            .filter(|&(_, s)| *s != ComponentStatus::Up)
            .map(|(c, _)| *c)
            .collect();

        let stale_active = inner.stale_anchor.is_some();
        let limit_hit = Self::stale_limit_exceeded(inner, self.max_stale);

        let state = if rejected || inner.policy_missing {
            // A hub link reading `rejected`, or OPA lacking its decision
            // document, always gives 503 (CONTRACT §6).
            Self::immature_or_not_ready(inner)
        } else if downs.is_empty() {
            if stale_active {
                if limit_hit {
                    HealthStateValue::NotReady
                } else {
                    HealthStateValue::ServingStale
                }
            } else {
                HealthStateValue::Ready
            }
        } else if inner.served_once && downs.iter().all(|c| c.staleness_tolerable()) {
            if limit_hit {
                HealthStateValue::NotReady
            } else {
                HealthStateValue::ServingStale
            }
        } else {
            Self::immature_or_not_ready(inner)
        };

        Readiness {
            ready: matches!(state, HealthStateValue::Ready | HealthStateValue::ServingStale),
            state,
        }
    }

    fn immature_or_not_ready(inner: &Inner) -> HealthStateValue {
        if !inner.served_once {
            if inner.last_component_change.elapsed() >= Duration::from_secs(60) {
                HealthStateValue::Stalled
            } else {
                HealthStateValue::Starting
            }
        } else {
            HealthStateValue::NotReady
        }
    }

    /// The readiness verdict both ports mirror (R4).
    /// Records whether OPA answered without the decision document
    /// (missing or empty policy bundle). While true, readiness stays false
    /// so a loadable but empty bundle is never reported as ready.
    pub fn set_policy_missing(&self, missing: bool) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.policy_missing = missing;
    }

    pub fn readiness(&self) -> Readiness {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.evaluate(&inner)
    }

    /// The `/health` and `/health/ready` body.
    pub fn health_report(&self) -> HealthReport {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let verdict = self.evaluate(&inner);
        HealthReport {
            state: verdict.state,
            ready: verdict.ready,
            components: inner
                .components
                .iter()
                .map(|(c, s)| ComponentReport {
                    name: c.name(),
                    status: *s,
                    // `/health` carries the status only; the offline-start
                    // marker belongs to `/health/detail` (CONTRACT §7.3).
                    local_only: None,
                })
                .collect(),
        }
    }

    /// The `/health/detail` body.
    pub fn detail_report(&self) -> DetailReport {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let verdict = self.evaluate(&inner);
        let stale_seconds = inner.stale_anchor.map(wall_seconds_since);
        let ingest_up = !inner.write_stall.stalled();
        let ingest = IngestReport {
            up: ingest_up,
            stalled: !ingest_up,
            stalled_since: inner.write_stall.stalled_since.map(|_| rfc3339_now()),
            stalled_seconds: inner
                .write_stall
                .stalled_since
                .map(|s| s.elapsed().as_secs()),
        };
        DetailReport {
            state: verdict.state,
            stale_on: inner.stale_on.clone(),
            stale_seconds,
            stale_limit_exceeded: Self::stale_limit_exceeded(&inner, self.max_stale),
            components: inner
                .components
                .iter()
                .map(|(c, s)| ComponentReport {
                    name: c.name(),
                    status: *s,
                    // The offline-start marker rides the `hub_link` entry
                    // while it reads down (CONTRACT §7.3).
                    local_only: (c == &Component::HubLink
                        && inner.hub_local_only
                        && *s == ComponentStatus::Down)
                        .then_some(true),
                })
                .collect(),
            children: inner
                .children
                .iter()
                .map(|(c, d)| ChildReport {
                    name: c.name(),
                    restarts: d.restarts,
                    last_exit_code: d.last_exit_code,
                })
                .collect(),
            stream: inner.stream,
            ingest,
            decision_log_shipping: inner.decision_log_shipping,
            cold_rebuild: inner.cold_rebuild.clone(),
        }
    }
}

/// RFC 3339 UTC timestamp for the wall-clock fields of CONTRACT §6 and
/// §7 (`stale_on`, `stalled_since`); std has no formatter, so the calendar
/// conversion is explicit.
fn rfc3339(at: SystemTime) -> String {
    let secs = at
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let (y, m, d) = civil_from_days(days as i64);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3_600,
        (rem % 3_600) / 60,
        rem % 60
    )
}

fn rfc3339_now() -> String {
    rfc3339(SystemTime::now())
}

/// Howard Hinnant's civil-from-days conversion.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_is_503_until_every_gating_component_reports_up() {
        let state = HealthState::new(None);
        let r = state.readiness();
        assert!(!r.ready);
        assert_eq!(r.state, HealthStateValue::Starting);
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        let r = state.readiness();
        assert!(r.ready);
        assert_eq!(r.state, HealthStateValue::Ready);
    }

    #[test]
    fn a_rejected_hub_link_always_breaks_readiness() {
        let state = HealthState::new(None);
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        state.set_component(Component::HubLink, ComponentStatus::Rejected);
        let r = state.readiness();
        assert!(!r.ready);
    }

    #[test]
    fn after_serving_the_staleness_tolerable_components_keep_readiness_200() {
        let state = HealthState::new(None);
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        state.mark_served();
        state.set_component(Component::HubLink, ComponentStatus::Down);
        let r = state.readiness();
        assert!(r.ready);
        assert_eq!(r.state, HealthStateValue::ServingStale);

        state.set_component(Component::WalMirror, ComponentStatus::Down);
        assert!(state.readiness().ready);

        state.set_component(Component::Opa, ComponentStatus::Down);
        let r = state.readiness();
        assert!(!r.ready);
        assert_eq!(r.state, HealthStateValue::NotReady);
    }

    #[test]
    fn past_the_stale_limit_readiness_drops_to_not_ready() {
        let state = HealthState::new(Some(Duration::from_secs(0)));
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        state.begin_stale_episode();
        let r = state.readiness();
        assert!(!r.ready);
        assert_eq!(r.state, HealthStateValue::NotReady);
        assert!(state.detail_report().stale_limit_exceeded);
    }

    #[test]
    fn without_a_limit_a_stale_episode_keeps_serving() {
        let state = HealthState::new(None);
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        state.begin_stale_episode();
        let r = state.readiness();
        assert!(r.ready);
        assert_eq!(r.state, HealthStateValue::ServingStale);
        assert!(state.snapshot_stale_seconds().is_some());
        state.end_stale_episode();
        assert_eq!(state.readiness().state, HealthStateValue::Ready);
        assert_eq!(state.snapshot_stale_seconds(), None);
    }

    #[test]
    fn an_offline_start_anchors_the_stale_episode_at_the_fresh_time() {
        // An offline start's episode begins at the FRESH time of the
        // served data (CONTRACT §7.1): the anchor lies in the past, and
        // the stale seconds count from it, not from the boot moment.
        let state = HealthState::new(None);
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        let fresh = SystemTime::now() - Duration::from_secs(90);
        state.begin_stale_episode_at(fresh);
        let detail = state.detail_report();
        assert_eq!(detail.stale_seconds, Some(90));
        assert_eq!(detail.stale_on.as_deref(), Some(rfc3339(fresh).as_str()));
        assert_eq!(state.snapshot_stale_seconds(), Some(90));
        // A later begin inside the same episode changes nothing.
        state.begin_stale_episode();
        let detail = state.detail_report();
        assert_eq!(detail.stale_on.as_deref(), Some(rfc3339(fresh).as_str()));
        // A FRESH time ahead of the container clock does not count as
        // staleness (CONTRACT §7.3): the seconds clamp at zero.
        let state = HealthState::new(None);
        state.begin_stale_episode_at(SystemTime::now() + Duration::from_secs(600));
        assert_eq!(state.detail_report().stale_seconds, Some(0));
    }

    #[test]
    fn the_detail_report_marks_the_down_hub_link_local_only_while_offline() {
        // The offline-start observable of CONTRACT §7.3: `hub_link` reads
        // down with `"local_only": true` in `/health/detail`, the marker
        // disappears when the link leaves down, and `/health` never
        // carries it.
        let state = HealthState::new(None);
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        state.set_hub_local_only(true);
        state.set_component(Component::HubLink, ComponentStatus::Down);
        let detail = state.detail_report();
        let hub = detail
            .components
            .iter()
            .find(|c| c.name == "hub_link")
            .unwrap();
        assert_eq!(hub.status, ComponentStatus::Down);
        assert_eq!(hub.local_only, Some(true));
        // The other entries stay clean, and /health carries no marker.
        assert!(detail
            .components
            .iter()
            .filter(|c| c.name != "hub_link")
            .all(|c| c.local_only.is_none()));
        assert!(state
            .health_report()
            .components
            .iter()
            .all(|c| c.local_only.is_none()));
        // A link that left down is not local-only anymore.
        state.set_component(Component::HubLink, ComponentStatus::Up);
        let hub = state
            .detail_report()
            .components
            .into_iter()
            .find(|c| c.name == "hub_link")
            .unwrap();
        assert_eq!(hub.local_only, None);
        // Back online: the offline boot clears the report.
        state.set_hub_local_only(false);
        state.set_component(Component::HubLink, ComponentStatus::Down);
        let hub = state
            .detail_report()
            .components
            .into_iter()
            .find(|c| c.name == "hub_link")
            .unwrap();
        assert_eq!(hub.local_only, None);
    }

    #[test]
    fn a_non_staleness_tolerable_down_before_serving_reports_starting() {
        let state = HealthState::new(None);
        state.set_component(Component::Opa, ComponentStatus::Up);
        let r = state.readiness();
        assert!(!r.ready);
        assert_eq!(r.state, HealthStateValue::Starting);
    }

    #[test]
    fn three_slow_writes_mark_ingest_down_and_one_success_restores_it() {
        let state = HealthState::new(None);
        state.report_write_result(false);
        state.report_write_result(false);
        let detail = state.detail_report();
        assert!(detail.ingest.up);
        state.report_write_result(false);
        let detail = state.detail_report();
        assert!(!detail.ingest.up);
        assert!(detail.ingest.stalled);
        state.report_write_result(true);
        let detail = state.detail_report();
        assert!(detail.ingest.up);
        assert!(!detail.ingest.stalled);
    }

    #[test]
    fn component_names_match_the_contract_vocabulary() {
        assert_eq!(Component::NatsLeaf.name(), "nats_leaf");
        assert_eq!(Component::HubLink.name(), "hub_link");
        assert_eq!(Component::WalMirror.name(), "wal_mirror");
        assert_eq!(Component::KvSource.name(), "kv_source");
        assert_eq!(
            Component::PolicyFilesSource.name(),
            "policy_files_source"
        );
        assert_eq!(
            Component::PolicyDataSource.name(),
            "policy_data_source"
        );
        assert_eq!(Component::EmbeddedDb.name(), "embedded_db");
        assert_eq!(Component::Opa.name(), "opa");
        assert_eq!(Component::QueryLoopback.name(), "query_loopback");
        assert_eq!(Component::BundleServer.name(), "bundle_server");
        assert_eq!(GATING_COMPONENTS.len(), 10);
    }

    #[test]
    fn rfc3339_stamp_shapes_like_the_contract_wants() {
        let stamp = rfc3339_now();
        let bytes = stamp.as_bytes();
        assert_eq!(bytes[4], b'-');
        assert_eq!(bytes[7], b'-');
        assert_eq!(bytes[10], b'T');
        assert!(stamp.ends_with('Z'));
    }

    #[test]
    fn health_state_values_serialize_as_contract_snake_case() {
        for (value, expected) in [
            (HealthStateValue::Starting, "\"starting\""),
            (HealthStateValue::Stalled, "\"stalled\""),
            (HealthStateValue::Ready, "\"ready\""),
            (HealthStateValue::ServingStale, "\"serving_stale\""),
            (HealthStateValue::NotReady, "\"not_ready\""),
            (HealthStateValue::ShuttingDown, "\"shutting_down\""),
        ] {
            let json = serde_json::to_string(&value).unwrap();
            assert_eq!(json, expected);
            let report = HealthReport {
                ready: matches!(value, HealthStateValue::Ready | HealthStateValue::ServingStale),
                state: value,
                components: Vec::new(),
            };
            let body: serde_json::Value = serde_json::to_value(&report).unwrap();
            assert_eq!(body["state"], value.as_str());
        }
    }

    #[test]
    fn policy_missing_marks_health_not_ready_until_cleared() {
        let state = HealthState::new(None);
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        state.mark_served();
        assert_eq!(state.readiness().state, HealthStateValue::Ready);
        assert!(state.readiness().ready);

        state.set_policy_missing(true);
        assert_eq!(state.readiness().state, HealthStateValue::NotReady);
        assert!(!state.readiness().ready);

        state.set_policy_missing(false);
        assert_eq!(state.readiness().state, HealthStateValue::Ready);
        assert!(state.readiness().ready);
    }
}
