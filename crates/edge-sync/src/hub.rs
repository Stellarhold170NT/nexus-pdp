//! The hub-dependent pipeline (CONTRACT §7.3, §7.4): the identity signup
//! (a NATS request/reply on `opal.signup.<sub>` with the bundle's
//! bootstrap user JWT), the leaf-link status of the local NATS child, and
//! the component statuses of the five hub-dependent components.
//!
//! The leaf-link signal is the local nats-server child's `/leafz`
//! monitoring endpoint (CONTRACT §1: the monitoring port is loopback): a
//! connected outbound remote shows as one spoke entry (`leafnodes >= 1`
//! with `is_spoke: true`, verified against nats-server v2.15.3); a lost
//! link empties the list. The four change-source components (the WAL, the
//! KV and the policy buckets) are filled by the hub data feed, a
//! connection of its own, so they report the feed's state
//! ([`run_pipeline_with_feed`]); without one ([`run_pipeline`]) they
//! follow the leaf link.

use std::time::Duration;

use edge_health::{Component, ComponentStatus};
use serde::Deserialize;
use tokio::sync::watch;

use crate::hub_source::FeedState;
use crate::offline::{OfflineVerdict, ReconnectBackoff, SignupRecord};
use crate::signup::{probe_hub, HubAddress, HubReachability, SignupClient, SignupOutcome};
use crate::types::SyncError;

/// The five hub-dependent gating components (CONTRACT §7.1, §7.3): they
/// gate the cold start in online mode and follow the hub link in offline
/// mode.
pub const HUB_COMPONENTS: [Component; 5] = [
    Component::HubLink,
    Component::WalMirror,
    Component::KvSource,
    Component::PolicyFilesSource,
    Component::PolicyDataSource,
];

/// The source components that follow the hub data feed through a loss of
/// the control plane (CONTRACT §6: their loss keeps an edge that has
/// served ready, serving stale).
const FEED_COMPONENTS: [Component; 2] = [Component::WalMirror, Component::KvSource];

/// The source components that hold what the feed brought. The policy an
/// edge has loaded survives the loss of the control plane, so once up they
/// go down only for a fault of their own (CONTRACT §6, §7.1).
const POLICY_COMPONENTS: [Component; 2] =
    [Component::PolicyFilesSource, Component::PolicyDataSource];

/// The five local gating components (CONTRACT §7.3): the cold-start gate
/// of an offline serve — the components that serve the volume without the
/// hub.
pub const LOCAL_COMPONENTS: [Component; 5] = [
    Component::Opa,
    Component::NatsLeaf,
    Component::EmbeddedDb,
    Component::QueryLoopback,
    Component::BundleServer,
];

/// The full ten-component gate of an online start (CONTRACT §7.1): the
/// local components plus the hub-dependent ones.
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

/// The HTTP timeout of one monitoring probe; the monitor is a loopback
/// child that answers in microseconds, so a slower answer means the
/// child is gone.
pub const MONITOR_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// The leaf-link status of one `/leafz` answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeafLink {
    /// The monitor answered and names at least one connected spoke: the
    /// link is up.
    Up,
    /// The monitor answered with no spoke entry: the child is healthy but
    /// the link is down (the hub is unreachable or refused the link).
    Down,
    /// The monitor did not answer: the local NATS child is not ready.
    MonitorDown,
}

/// The `/leafz` document of the local monitor (the fields this path
/// consumes).
#[derive(Debug, Clone, Deserialize)]
struct LeafzDocument {
    #[serde(default)]
    leafnodes: u32,
    #[serde(default)]
    leafs: Vec<LeafzEntry>,
}

/// One `/leafz` leaf entry.
#[derive(Debug, Clone, Deserialize)]
struct LeafzEntry {
    #[serde(default)]
    is_spoke: bool,
}

/// Classifies a `/leafz` answer body.
#[must_use]
pub fn classify_leafz(body: &str) -> LeafLink {
    let Ok(document) = serde_json::from_str::<LeafzDocument>(body) else {
        return LeafLink::MonitorDown;
    };
    let spoke_connected = document.leafnodes > 0 && document.leafs.iter().any(|e| e.is_spoke);
    if spoke_connected {
        LeafLink::Up
    } else {
        LeafLink::Down
    }
}

/// Probes the local NATS monitor's `/leafz` endpoint with a plain
/// HTTP/1.1 GET over the loopback. The monitor answer is small JSON; the
/// read ends with the connection (`Connection: close`).
///
/// # Errors
/// Returns [`SyncError::Hub`] when the probe cannot complete — the
/// monitor did not answer within [`MONITOR_PROBE_TIMEOUT`], refused the
/// connection, or answered with a non-200 status. A successful answer
/// classifies through [`classify_leafz`].
pub async fn probe_leaf_link(monitor_port: u16) -> Result<LeafLink, SyncError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let probe = async {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", monitor_port)).await?;
        let request = format!(
            "GET /leafz HTTP/1.1\r\nhost: 127.0.0.1:{monitor_port}\r\n\
             connection: close\r\nuser-agent: edge-pdp\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await?;
        Ok::<Vec<u8>, std::io::Error>(response)
    };
    let response = tokio::time::timeout(MONITOR_PROBE_TIMEOUT, probe)
        .await
        .map_err(|_| {
            SyncError::Hub(format!(
                "the NATS monitor on 127.0.0.1:{monitor_port} did not answer within {} seconds",
                MONITOR_PROBE_TIMEOUT.as_secs()
            ))
        })?
        .map_err(|e| SyncError::Hub(format!("the NATS monitor probe failed: {e}")))?;
    let raw = String::from_utf8_lossy(&response);
    let body = raw
        .split_once("\r\n\r\n")
        .map_or(raw.as_ref(), |(_, body)| body);
    let head = raw.split("\r\n\r\n").next().unwrap_or_default();
    let status_ok = head
        .lines()
        .next()
        .is_some_and(|line| line.contains(" 200 "));
    if !status_ok {
        return Err(SyncError::Hub(format!(
            "the NATS monitor answered with an unexpected status: {}",
            head.lines().next().unwrap_or("no status line")
        )));
    }
    Ok(classify_leafz(body))
}

/// What one pipeline tick decided about the gate (CONTRACT §7.3): the
/// cold-start gate waits for the hub components in online mode and for
/// the local components only in an offline serve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateSet {
    /// The hub is reachable (or the link is up): all ten components gate.
    Online,
    /// The hub is unreachable and the volume qualified for an offline
    /// serve: the local components gate, the hub components stay down.
    Offline,
}

impl GateSet {
    /// The components this gate set waits for.
    #[must_use]
    pub fn components(self) -> &'static [Component] {
        match self {
            GateSet::Online => &GATING_COMPONENTS,
            GateSet::Offline => &LOCAL_COMPONENTS,
        }
    }
}

/// The inputs of the hub pipeline (CONTRACT §7.3): the identity bundle,
/// the control-plane address, the local surfaces the pipeline reports
/// on, and the data-feed grant slot the signup publishes into.
#[derive(Clone)]
pub struct HubPipelineConfig {
    /// The bundle inside `PDP_API_KEY`.
    pub bundle: crate::bundle::BootstrapCredsBundle,
    /// The control-plane base URL (`PDP_BACKEND_URL`).
    pub backend_url: String,
    /// The local NATS monitoring port (the `/leafz` endpoint).
    pub monitor_port: u16,
    /// How often the leaf link is polled (`EDGE_LEAFZ_POLL_SECS`).
    pub leafz_poll: Duration,
    /// The data directory the signup record lives in.
    pub data_dir: std::path::PathBuf,
    /// The signup-record cap (`PDP_SIGNUP_RECORD_MAX_AGE_SECS`).
    pub signup_max_age: Duration,
    /// The stale-serve limit (`PDP_MAX_STALE_SECS`): an offline start whose
    /// `FRESH` data is already older refuses to serve (CONTRACT §7.3).
    pub max_stale: Option<Duration>,
    /// The served-generation state the offline verdict compares the
    /// ACTIVE marker against; `None` at a first boot.
    pub served: Option<ServedState>,
    /// The FRESH marker time the volume holds, in wall-clock millis;
    /// `None` when the volume holds none.
    pub fresh_at_millis: Option<i64>,
    /// Whether the volume holds a complete policy bundle and schema data
    /// (CONTRACT §7.3 condition 4).
    pub policy_schema_complete: bool,
    /// Whether the volume carries its original persisted signup identity
    /// (CONTRACT §7.3 condition 5).
    pub volume_is_original: bool,
    /// The slot the signup publishes the data-feed grant into (the issued
    /// credentials and the provisioned consumers the feed dials under);
    /// `None` where the feed is not driven (the unit tests).
    pub feed_grant_slot:
        Option<tokio::sync::watch::Sender<Option<std::sync::Arc<crate::signup::FeedGrant>>>>,
}

/// A conservative default for the leafz poll when the inventory leaves it
/// unset: one second keeps the gate responsive without hammering the
/// loopback monitor.
pub const DEFAULT_LEAFZ_POLL: Duration = Duration::from_secs(1);

/// The outcome of the signup phase, decided once per start (CONTRACT
/// §7.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignupPhase {
    /// The hub was reachable and accepted the signup: online mode.
    Online,
    /// The hub was unreachable and the volume qualifies for an offline
    /// serve. Carries the serve budget the WARN line reports.
    Offline { serves_offline_for_secs: u64 },
    /// The hub answered and refused the signup: the pipeline retries
    /// through the reconnect backoff (CONTRACT §7.4).
    Refused { reason: String },
    /// The hub was unreachable and the volume does not qualify for an
    /// offline start (CONTRACT §7.3): the start must stop without retrying.
    OfflineRefused { reason: String },
    /// The hub is reachable, but this build cannot perform the exchange
    /// it demands — a NATS URL whose transport it does not speak
    /// (`ws://`/`tls://`/`nats+tls://`, or an unknown scheme). The
    /// deterministic local gap is neither a refusal (the hub never saw
    /// the signup) nor unreachability (the probe answered): the signup
    /// record stays, the gate stays closed, no retry can change the
    /// condition, and the startup readiness deadline stops the boot.
    Unsupported { reason: String },
}

/// Runs the signup phase once (CONTRACT §7.3): the TCP reachability probe
/// first (unreachable means: no byte before refused, reset, closed, or
/// five seconds of silence), then the signup round trip — a NATS
/// request/reply on `opal.signup.<the JWT's sub claim>` with the bundle's
/// bootstrap user JWT, the greeting's demands answered (the JWT auth
/// token, the signed NKEY nonce proof when the greeting carries the
/// challenge), answered by the hub's status document. On unreachability
/// the five volume conditions decide offline serve or refusal; on an
/// exchange this build cannot perform (a NATS URL whose transport it does
/// not speak) the phase is the deterministic [`SignupPhase::Unsupported`].
///
/// # Errors
/// Returns [`SyncError::Hub`] when the local volume state cannot be read
/// (a malformed signup record must not silently authorize offline
/// serving), the bundle identity cannot be parsed, or the exchange
/// failed without a hub answer.
pub async fn run_signup_phase(config: &HubPipelineConfig) -> Result<SignupPhase, SyncError> {
    let address = HubAddress::of(&config.bundle)?;
    if let HubReachability::Unreachable { reason } = probe_hub(&address).await {
        tracing::warn!(
            hub = %address.host,
            %reason,
            "the hub is unreachable: evaluating the offline start conditions"
        );
        return offline_verdict(config).map(|verdict| match verdict {
            OfflineVerdict::Serve {
                serves_offline_for_secs,
            } => {
                // CONTRACT §7.3: with PDP_MAX_STALE_SECS set and the data
                // already older than it, the start never serves — not_ready,
                // port 7000 never opens, exit at the startup readiness
                // deadline.
                if let Some(limit) = config.max_stale {
                    let age_secs = config.fresh_at_millis.map_or(i64::MAX, |fresh| {
                        now_millis().saturating_sub(fresh) / 1000
                    });
                    if age_secs > i64::try_from(limit.as_secs()).unwrap_or(i64::MAX) {
                        let text = format!(
                            "the FRESH data is {age_secs} seconds old, past PDP_MAX_STALE_SECS ({secs})",
                            secs = limit.as_secs()
                        );
                        tracing::error!(
                            %text,
                            "the hub is unreachable, and this boot may not serve this volume without it"
                        );
                        return SignupPhase::OfflineRefused { reason: text };
                    }
                }
                SignupPhase::Offline {
                    serves_offline_for_secs,
                }
            }
            OfflineVerdict::Refuse { reason } => {
                tracing::error!(
                    %reason,
                    "the hub is unreachable, and this boot may not serve this volume without it"
                );
                SignupPhase::OfflineRefused {
                    reason: reason.to_string(),
                }
            }
        });
    }
    let client = SignupClient::new(&config.bundle);
    match client.signup_in(Some(&config.data_dir)).await? {
        SignupOutcome::SignedUp { feed } => {
            tracing::info!("the hub accepted the signup");
            if let Some(slot) = config.feed_grant_slot.as_ref() {
                // A hub that issued no credentials serves the feed under
                // the bootstrap pair: publish that, so the feed that
                // waits for this slot always starts.
                let grant = feed.unwrap_or_else(|| {
                    std::sync::Arc::new(crate::signup::FeedGrant::bootstrap(&config.bundle))
                });
                let _ = slot.send(Some(grant));
            }
            let record = SignupRecord {
                environment: config.bundle.env_hex()?,
                account: config.bundle.account_pub.clone(),
                at_millis: now_millis(),
            };
            record.write(&config.data_dir)?;
            Ok(SignupPhase::Online)
        }
        SignupOutcome::Refused { status } => {
            // Any answer means reachable, so the offline path never
            // applies (CONTRACT §7.3); the signup record the volume holds
            // no longer describes a current signup (CONTRACT §7.4: the
            // retry follows the reconnect backoff).
            SignupRecord::remove(&config.data_dir)?;
            tracing::warn!(
                status,
                "the hub refused the signup: retrying with the reconnect backoff"
            );
            Ok(SignupPhase::Refused {
                reason: format!("the hub refused the signup with status {status}"),
            })
        }
        SignupOutcome::Unsupported { reason } => {
            // The probe answered, so the hub is reachable; the exchange
            // itself needs a dependency this build does not carry. Not a
            // refusal (the hub never saw the signup: the record stays)
            // and not unreachable (the offline path never applies): the
            // gate stays closed, no retry can change the condition, and
            // the startup readiness deadline stops the boot.
            tracing::error!(
                %reason,
                "this build cannot perform the hub signup"
            );
            Ok(SignupPhase::Unsupported { reason })
        }
    }
}

/// The offline verdict of [`crate::offline::evaluate_offline_start`] for
/// the volume state this wiring can read: the signup record, the ACTIVE
/// and FRESH markers, and the identity the bundle carries.
///
/// The `no_lost_or_owed`, `policy_schema_complete`, and
/// `volume_is_original` conditions stand in for edge-store bookkeeping
/// surfaces that do not exist yet: the store refuses to open a lost
/// generation (edge-store `markers`), so a successfully opened store at
/// the ACTIVE generation with the position the marker names is the
/// honest `no_lost_or_owed` subset; the schema-coverage and
/// volume-originality artifacts are pending their edge-store surfaces.
///
/// # Errors
/// Returns the volume-read error of the marker reads or the bundle
/// identity parse.
pub fn offline_verdict(
    config: &HubPipelineConfig,
) -> Result<crate::offline::OfflineVerdict, SyncError> {
    use crate::offline::{evaluate_offline_start, ActiveMarker, FreshMarker, OfflineInput};
    let signup = SignupRecord::read(&config.data_dir)?;
    let environment = config.bundle.env_hex()?;
    let account = config.bundle.account_pub.clone();
    // The store surface of an offline start: the wiring passes the
    // generation and position the open store reports, so the marker
    // comparison runs against what is actually served.
    let (no_lost_or_owed, active) = match &config.served {
        Some(served) => (
            served.covered_through >= served.marker_position,
            Some(ActiveMarker {
                environment: environment.clone(),
                account: account.clone(),
                generation: served.generation.clone(),
                position: served.marker_position,
            }),
        ),
        None => (false, None),
    };
    let fresh = config.fresh_at_millis.map(|at_millis| FreshMarker {
        environment: environment.clone(),
        account: account.clone(),
        at_millis,
    });
    let input = OfflineInput {
        signup: signup.as_ref(),
        active: active.as_ref(),
        fresh: fresh.as_ref(),
        environment: &environment,
        account: &account,
        no_lost_or_owed,
        policy_schema_complete: config.policy_schema_complete,
        volume_is_original: config.volume_is_original,
        now_millis: now_millis(),
        signup_max_age: config.signup_max_age,
    };
    Ok(evaluate_offline_start(&input))
}

/// The wall-clock milliseconds since the Unix epoch.
#[must_use]
pub fn now_millis() -> i64 {
    use std::time::UNIX_EPOCH;
    std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// The served-generation state the offline verdict compares the ACTIVE
/// marker against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedState {
    /// The generation the store serves.
    pub generation: String,
    /// The position the ACTIVE marker names.
    pub marker_position: u64,
    /// The position the store covers.
    pub covered_through: u64,
}

/// How the pipeline reports component statuses and gate changes.
pub trait HubReporter: Send + Sync {
    /// Reports one component status.
    fn report(&self, component: Component, status: ComponentStatus);
    /// Reports the gate set the cold-start gate waits for.
    fn gate(&self, gate: GateSet);
    /// Requests the ADR-008 shutdown with the reason (the serve cap or a
    /// refused offline start, CONTRACT §7.3, §7.4).
    fn stop(&self, reason: &str);
}

/// Drives the hub pipeline against a reporter: the signup phase once,
/// then the leaf-link poll loop with the reconnect backoff for a refused
/// signup (CONTRACT §7.4). An unsupported signup feeds the gate nothing:
/// its hub-dependent components are held down for good, so the online
/// gate the wiring arms stays closed until the startup readiness
/// deadline stops the boot (CONTRACT §7.3). Runs until the reporter's
/// lifetime ends; the wiring holds it as a background task.
///
/// The source components follow the leaf link here, which does not see a
/// dead data feed: [`run_pipeline_with_feed`] does.
///
/// # Errors
/// Returns the volume-read error of a failed offline evaluation; the
/// poll loop itself runs until cancelled.
pub async fn run_pipeline(
    config: &HubPipelineConfig,
    reporter: &dyn HubReporter,
) -> Result<(), SyncError> {
    drive_pipeline(config, reporter, None).await
}

/// [`run_pipeline`] with the four source components reported from the
/// state of the hub data feed, whatever the leaf link says: `wal_mirror`
/// and `kv_source` are down while the feed is dead and up once it is
/// connected. `policy_files_source` and `policy_data_source` are down
/// until the feed has first been up. That is reported once; from then on
/// their status belongs to whoever watches the loaded policy.
///
/// `hub_link` keeps following the leaf link, except that it reads
/// `rejected` while the hub rejects this edge's credentials
/// ([`FeedState::Rejected`]).
///
/// The feed must run beside this pipeline from the start
/// ([`crate::HubChangeSource::supervise`] over the receiver of the
/// config's `feed_grant_slot`): the online gate waits for the source
/// components, so a feed that waited for the gate would never let it
/// open.
///
/// An offline start (CONTRACT §7.3) keeps its sources up, served from the
/// volume, until the feed has made its first attempt after the
/// reconnect, and it returns to the online gate, which ends the stale
/// episode and lifts the serve cap, only once the feed is up.
///
/// # Errors
/// Returns the volume-read error of a failed offline evaluation; the
/// poll loop itself runs until cancelled.
pub async fn run_pipeline_with_feed(
    config: &HubPipelineConfig,
    reporter: &dyn HubReporter,
    feed: watch::Receiver<FeedState>,
) -> Result<(), SyncError> {
    drive_pipeline(config, reporter, Some(feed)).await
}

/// The feed state the pipeline reports; a feed whose source is gone reads
/// as down.
fn feed_state(feed: &watch::Receiver<FeedState>) -> FeedState {
    if feed.has_changed().is_err() {
        return FeedState::Down;
    }
    *feed.borrow()
}

async fn initial_signup_phase(
    config: &HubPipelineConfig,
    reporter: &dyn HubReporter,
    backoff: &mut ReconnectBackoff,
) -> SignupPhase {
    loop {
        match run_signup_phase(config).await {
            Ok(phase) => {
                backoff.reset();
                return phase;
            }
            Err(error) => {
                hold_hub_components_down(reporter);
                let delay = backoff
                    .next()
                    .unwrap_or(crate::offline::RECONNECT_BACKOFF_CEILING);
                tracing::warn!(
                    %error,
                    retry_in_ms = delay.as_millis(),
                    "the hub signup failed without an answer: retrying with the reconnect backoff"
                );
                tokio::time::sleep(delay).await;
            }
        }
    }
}

async fn drive_pipeline(
    config: &HubPipelineConfig,
    reporter: &dyn HubReporter,
    feed: Option<watch::Receiver<FeedState>>,
) -> Result<(), SyncError> {
    let mut backoff = ReconnectBackoff::default();
    let mut phase = initial_signup_phase(config, reporter, &mut backoff).await;
    apply_signup_phase(&phase, reporter);
    if let SignupPhase::OfflineRefused { reason } = &phase {
        reporter.stop(reason);
        return Ok(());
    }
    // The offline serve budget of a Serve phase, armed from the signup
    // record the volume holds (CONTRACT §7.4).
    let mut serve_cap = match &phase {
        SignupPhase::Offline { .. } => {
            let signup = SignupRecord::read(&config.data_dir)?;
            signup.as_ref().map(|record| {
                crate::offline::ServeCap::arm(record.at_millis, now_millis(), config.signup_max_age)
            })
        }
        _ => None,
    };
    let address = HubAddress::of(&config.bundle)?;
    // The sources serve the volume after an offline start; they keep that
    // status until the feed itself has something to report.
    let mut serving_volume = matches!(phase, SignupPhase::Offline { .. });
    // Whether the policy sources have been up; an offline start serves
    // the policy of its volume.
    let mut policy_held = serving_volume;
    // Whether the last tick saw the link and the feed up.
    let mut current = false;
    loop {
        let wait = match &phase {
            SignupPhase::Refused { .. } => backoff
                .next()
                .unwrap_or(crate::offline::RECONNECT_BACKOFF_CEILING),
            _ => config.leafz_poll,
        };
        tokio::time::sleep(wait).await;
        if let Some(cap) = &serve_cap {
            if let Some(reason) = cap.check(now_millis(), false) {
                reporter.stop(match reason {
                    crate::offline::StopReason::ServeCap => {
                        "this edge booted offline and has not caught up with the hub since"
                    }
                    crate::offline::StopReason::HealCeiling => {
                        "this edge was healing a cut past the WAL consumer reap"
                    }
                });
                return Ok(());
            }
        }
        // The leaf link of the local child decides the hub component
        // statuses; a refused signup retries through the backoff. An
        // unsupported signup never feeds the gate: its condition is
        // deterministic (a missing dependency no retry can change), so
        // the hub-dependent components are held down for good and the
        // local leaf link's answer cannot lift them (CONTRACT §7.3) —
        // the online gate the wiring arms stays closed until the
        // startup readiness deadline stops the boot.
        if matches!(phase, SignupPhase::Unsupported { .. }) {
            hold_hub_components_down(reporter);
        } else {
            let link = probe_leaf_link(config.monitor_port)
                .await
                .unwrap_or(LeafLink::MonitorDown);
            // Without a feed the sources follow the link.
            let sources = feed
                .as_ref()
                .map_or_else(|| link_as_feed(&link), feed_state);
            if matches!(phase, SignupPhase::Online) && sources != FeedState::Starting {
                serving_volume = false;
            }
            report_hub_link(&link, sources, reporter);
            if !serving_volume {
                report_sources(sources, &mut policy_held, reporter);
            }
            let now_current = matches!(phase, SignupPhase::Online)
                && link == LeafLink::Up
                && sources == FeedState::Up;
            if now_current && !current {
                // Back online: the reporter ends the stale episode the
                // loss began, and only this lifts the serve cap
                // (CONTRACT §7.1, §7.4).
                serve_cap = None;
                reporter.gate(GateSet::Online);
            }
            current = now_current;
        }
        if matches!(phase, SignupPhase::Refused { .. }) {
            match probe_hub(&address).await {
                HubReachability::Unreachable { .. } => {}
                HubReachability::Reachable => {
                    if let Ok(next) = run_signup_phase(config).await {
                        if matches!(next, SignupPhase::Online) {
                            backoff.reset();
                        }
                        phase = next;
                        serving_volume = matches!(phase, SignupPhase::Offline { .. });
                        policy_held |= serving_volume;
                        apply_signup_phase(&phase, reporter);
                    }
                }
            }
        } else if matches!(phase, SignupPhase::Offline { .. }) {
            // The offline serve heals when the hub answers again
            // (CONTRACT §7.4): the signup re-runs and, on success, the
            // pipeline returns to online gating and lifts the serve cap
            // once the sources are up.
            if let HubReachability::Reachable = probe_hub(&address).await {
                if let Ok(next) = run_signup_phase(config).await {
                    if matches!(next, SignupPhase::Online) {
                        phase = next;
                    }
                }
            }
        }
    }
}

/// Applies one signup phase to the reporter: the component statuses and
/// the gate set (CONTRACT §7.3).
fn apply_signup_phase(phase: &SignupPhase, reporter: &dyn HubReporter) {
    match phase {
        SignupPhase::Online => {
            reporter.gate(GateSet::Online);
        }
        SignupPhase::Offline {
            serves_offline_for_secs,
        } => {
            tracing::warn!(
                serves_offline_for_secs,
                "the hub is unreachable: booting offline"
            );
            reporter.gate(GateSet::Offline);
            reporter.report(Component::HubLink, ComponentStatus::Down);
            // The four source components serve the local volume's assets
            // while offline: they report up with the local store, stale
            // with the episode the wiring began.
            for component in FEED_COMPONENTS.into_iter().chain(POLICY_COMPONENTS) {
                reporter.report(component, ComponentStatus::Up);
            }
        }
        SignupPhase::Refused { .. } | SignupPhase::OfflineRefused { .. } => {
            // The refusal reason is logged at the decision site (the
            // CONTRACT §7.5 ERROR/WARN prefixes); the gate stays closed
            // and the startup readiness deadline stops the boot.
            hold_hub_components_down(reporter);
        }
        SignupPhase::Unsupported { .. } => {
            // The reason is logged at the decision site (the CONTRACT
            // §7.5 ERROR/WARN prefixes). The condition is deterministic
            // (a missing dependency no retry can change), so the
            // pipeline loop arms no signup re-run for it and the
            // hub-dependent components are held down from the start:
            // the online gate the wiring arms stays closed on them
            // until the startup readiness deadline stops the boot.
            hold_hub_components_down(reporter);
        }
    }
}

/// Holds the five hub-dependent components down (CONTRACT §7.3): the
/// fail-closed posture of a start that cannot perform the signup — no
/// probe answer may lift them, so the gate stays closed until the
/// startup readiness deadline stops the boot.
fn hold_hub_components_down(reporter: &dyn HubReporter) {
    for component in HUB_COMPONENTS {
        reporter.report(component, ComponentStatus::Down);
    }
}

/// The source status a pipeline without a feed derives from the link.
fn link_as_feed(link: &LeafLink) -> FeedState {
    match link {
        LeafLink::Up => FeedState::Up,
        LeafLink::Down | LeafLink::MonitorDown => FeedState::Down,
    }
}

/// Reports the leaf link as `hub_link` (CONTRACT §7.1); a hub that rejects
/// this edge's credentials reads as `rejected` whatever the link says
/// (CONTRACT §6).
fn report_hub_link(link: &LeafLink, feed: FeedState, reporter: &dyn HubReporter) {
    let status = match (feed, link) {
        (FeedState::Rejected, _) => ComponentStatus::Rejected,
        (_, LeafLink::Up) => ComponentStatus::Up,
        (_, LeafLink::Down | LeafLink::MonitorDown) => ComponentStatus::Down,
    };
    reporter.report(Component::HubLink, status);
}

/// Reports what the feed delivers as the source components: only a
/// connected feed is up. The policy components are left alone once they
/// have been up (`policy_held`).
fn report_sources(feed: FeedState, policy_held: &mut bool, reporter: &dyn HubReporter) {
    let status = match feed {
        FeedState::Up => ComponentStatus::Up,
        FeedState::Starting | FeedState::Down | FeedState::Rejected => ComponentStatus::Down,
    };
    for component in FEED_COMPONENTS {
        reporter.report(component, status);
    }
    if !*policy_held {
        for component in POLICY_COMPONENTS {
            reporter.report(component, status);
        }
        *policy_held = feed == FeedState::Up;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// A reporter that records the reports for the assertions.
    #[derive(Default)]
    struct RecordingReporter {
        reports: Mutex<Vec<(Component, ComponentStatus)>>,
        gates: Mutex<Vec<GateSet>>,
        stops: Mutex<Vec<String>>,
    }

    impl HubReporter for RecordingReporter {
        fn report(&self, component: Component, status: ComponentStatus) {
            self.reports.lock().unwrap().push((component, status));
        }
        fn gate(&self, gate: GateSet) {
            self.gates.lock().unwrap().push(gate);
        }
        fn stop(&self, reason: &str) {
            self.stops.lock().unwrap().push(reason.to_string());
        }
    }

    #[test]
    fn a_connected_spoke_classifies_the_link_up() {
        let body = r#"{"server_id":"NABC","now":"2026-12-22T23:01:30Z","leafnodes":1,
            "leafs":[{"id":5,"name":"fake-hub","is_spoke":true,"account":"$G",
            "ip":"127.0.0.1","port":7424,"rtt":"2.687ms","in_msgs":0,"out_msgs":0,
            "in_bytes":0,"out_bytes":0,"subscriptions":5,"compression":"s2_uncompressed"}]}"#;
        assert_eq!(classify_leafz(body), LeafLink::Up);
    }

    #[test]
    fn an_empty_leafz_classifies_the_link_down() {
        let body = r#"{"server_id":"NABC","now":"2026-12-22T23:01:35Z","leafnodes":0,"leafs":[]}"#;
        assert_eq!(classify_leafz(body), LeafLink::Down);
    }

    #[test]
    fn a_non_spoke_leaf_does_not_count_as_the_hub_link() {
        let body = r#"{"leafnodes":1,"leafs":[{"id":1,"name":"other-spoke","is_spoke":false}]}"#;
        assert_eq!(classify_leafz(body), LeafLink::Down);
    }

    #[test]
    fn a_malformed_body_classifies_the_monitor_down() {
        assert_eq!(classify_leafz("not json"), LeafLink::MonitorDown);
    }

    #[tokio::test]
    async fn the_leafz_probe_reads_the_local_monitor() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 1024];
            let n = stream.read(&mut buf).await.unwrap();
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            assert!(request.starts_with("GET /leafz HTTP/1.1\r\n"));
            let body = r#"{"leafnodes":1,"leafs":[{"is_spoke":true}]}"#;
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });
        assert_eq!(probe_leaf_link(port).await.unwrap(), LeafLink::Up);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn the_leafz_probe_times_out_when_the_monitor_is_gone() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        assert!(probe_leaf_link(port).await.is_err());
    }

    #[test]
    fn the_gate_sets_name_the_contract_component_lists() {
        assert_eq!(GateSet::Offline.components().len(), 5);
        assert_eq!(GateSet::Online.components().len(), 10);
        assert!(GateSet::Online.components().contains(&Component::HubLink));
        assert!(!GateSet::Offline.components().contains(&Component::HubLink));
    }

    #[tokio::test]
    async fn an_unreachable_hub_refuses_a_first_boot_offline_start() {
        let dir = std::env::temp_dir().join(format!("hub-pipeline-{}", std::process::id()));
        let config = crate::signup::test_support::test_config(|bundle| HubPipelineConfig {
            bundle,
            backend_url: "http://127.0.0.1:1".into(),
            monitor_port: 1,
            leafz_poll: Duration::from_millis(10),
            data_dir: dir.clone(),
            signup_max_age: Duration::from_secs(60),
            max_stale: None,
            served: None,
            fresh_at_millis: None,
            policy_schema_complete: true,
            volume_is_original: true,
            feed_grant_slot: None,
        });
        // No signup record on the volume: the five conditions refuse.
        let phase = run_signup_phase(&config).await.unwrap();
        match phase {
            SignupPhase::OfflineRefused { reason } => {
                assert_eq!(reason, "no signup record on the volume");
            }
            other => panic!("expected refusal, got {other:?}"),
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn an_unreachable_hub_with_a_qualifying_volume_boots_offline() {
        let dir = std::env::temp_dir().join(format!("hub-pipeline-2-{}", std::process::id()));
        let config = crate::signup::test_support::test_config(|bundle| HubPipelineConfig {
            bundle,
            backend_url: "http://127.0.0.1:1".into(),
            monitor_port: 1,
            leafz_poll: Duration::from_millis(10),
            data_dir: dir.clone(),
            signup_max_age: Duration::from_secs(60),
            max_stale: None,
            served: None,
            fresh_at_millis: None,
            policy_schema_complete: true,
            volume_is_original: true,
            feed_grant_slot: None,
        });
        // A signup record for the bundle's identity: the volume qualifies
        // once the ACTIVE and FRESH state is reported by the wiring.
        let record = SignupRecord {
            environment: config.bundle.env_hex().unwrap(),
            account: config.bundle.account_pub.clone(),
            at_millis: now_millis(),
        };
        record.write(&dir).unwrap();
        let mut served_config = config.clone();
        served_config.served = Some(ServedState {
            generation: "gen-1".into(),
            marker_position: 10,
            covered_through: 10,
        });
        served_config.fresh_at_millis = Some(now_millis());
        let phase = run_signup_phase(&served_config).await.unwrap();
        match phase {
            SignupPhase::Offline {
                serves_offline_for_secs,
            } => assert!(serves_offline_for_secs <= 60),
            other => panic!("expected offline serve, got {other:?}"),
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_tls_bundle_boots_to_the_deterministic_unsupported_phase() {
        // A live TCP peer answers the probe (the hub is reachable), but
        // the tls NATS URL is a transport this build does not carry (the
        // plain wire and the wss WebSocket-TLS transport are): the phase
        // is the deterministic Unsupported, the signup record stays, and
        // the gate never opens.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                if let Ok((stream, _)) = listener.accept().await {
                    drop(stream);
                }
            }
        });
        let dir = std::env::temp_dir().join(format!("hub-pipeline-tls-{}", std::process::id()));
        let mut bundle = crate::signup::test_support::valid_bundle();
        bundle.nats_url = format!("tls://127.0.0.1:{port}");
        let record = SignupRecord {
            environment: bundle.env_hex().unwrap(),
            account: bundle.account_pub.clone(),
            at_millis: now_millis(),
        };
        record.write(&dir).unwrap();
        let config = HubPipelineConfig {
            bundle,
            backend_url: "http://127.0.0.1:1".into(),
            monitor_port: 1,
            leafz_poll: Duration::from_millis(10),
            data_dir: dir.clone(),
            signup_max_age: Duration::from_secs(60),
            max_stale: None,
            served: None,
            fresh_at_millis: None,
            policy_schema_complete: true,
            volume_is_original: true,
            feed_grant_slot: None,
        };
        let phase = run_signup_phase(&config).await.unwrap();
        match phase {
            SignupPhase::Unsupported { reason } => {
                assert!(reason.contains("TLS"), "{reason}");
            }
            other => panic!("expected the deterministic unsupported phase, got {other:?}"),
        }
        // Not a refusal: the hub never saw the signup, so the record the
        // volume holds stays (the offline path never applies either).
        assert!(SignupRecord::read(&dir).unwrap().is_some());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn an_unsupported_signup_holds_the_hub_components_down_and_the_gate_closed() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        // The strongest Up feed the loop could see: the hub answers the
        // reachability probe (live peer), the local monitor answers with
        // a connected spoke, and the tls bundle makes the signup
        // deterministically Unsupported. The pipeline must still never
        // lift the hub-dependent components: the online gate the wiring
        // arms (edge-pdp arms `GateSet::Online`) stays closed on them
        // until the startup readiness deadline stops the boot.
        let hub = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hub_port = hub.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                if let Ok((stream, _)) = hub.accept().await {
                    drop(stream);
                }
            }
        });
        let monitor = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let monitor_port = monitor.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                if let Ok((mut stream, _)) = monitor.accept().await {
                    let mut buf = vec![0u8; 1024];
                    let _ = stream.read(&mut buf).await;
                    let body = r#"{"leafnodes":1,"leafs":[{"is_spoke":true}]}"#;
                    let _ = stream
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                                 content-length: {}\r\nconnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                }
            }
        });
        let dir =
            std::env::temp_dir().join(format!("hub-pipeline-unsupported-{}", std::process::id()));
        let mut bundle = crate::signup::test_support::valid_bundle();
        bundle.nats_url = format!("tls://127.0.0.1:{hub_port}");
        let config = HubPipelineConfig {
            bundle,
            backend_url: "http://127.0.0.1:1".into(),
            monitor_port,
            leafz_poll: Duration::from_millis(10),
            data_dir: dir.clone(),
            signup_max_age: Duration::from_secs(60),
            max_stale: None,
            served: None,
            fresh_at_millis: None,
            policy_schema_complete: true,
            volume_is_original: true,
            feed_grant_slot: None,
        };
        let reporter = Arc::new(RecordingReporter::default());
        let task_reporter = Arc::clone(&reporter);
        let task = tokio::spawn(async move {
            let _ = run_pipeline(&config, task_reporter.as_ref()).await;
        });
        // Let several leafz ticks pass before aborting the loop.
        tokio::time::sleep(Duration::from_millis(150)).await;
        task.abort();
        let _ = task.await;
        let reports = reporter.reports.lock().unwrap().clone();
        assert!(
            !reports.is_empty(),
            "the pipeline never reported the held-down hub components"
        );
        for (component, status) in &reports {
            if HUB_COMPONENTS.contains(component) {
                assert_eq!(
                    status,
                    &ComponentStatus::Down,
                    "{component:?} was lifted while the signup is unsupported"
                );
            }
        }
        // Every hub component was held down from the start (the phase
        // application precedes the loop's ticks).
        for component in HUB_COMPONENTS {
            assert!(
                reports.iter().any(|(c, _)| c == &component),
                "{component:?} was never reported down"
            );
        }
        // The gate predicate the wiring runs (edge-pdp
        // `cold_start_gate_open` over the last reported gate set, which
        // it arms as `Online`): every component of the gate set must
        // report up; an unreported component reads down.
        let gate = reporter
            .gates
            .lock()
            .unwrap()
            .last()
            .cloned()
            .unwrap_or(GateSet::Online);
        let gate_open = gate.clone().components().iter().all(|component| {
            reports
                .iter()
                .rev()
                .find_map(|(c, status)| (c == component).then_some(*status))
                .is_some_and(|status| status == ComponentStatus::Up)
        });
        assert!(
            !gate_open,
            "the {gate:?} gate opened on an unsupported signup"
        );
        // No gate report ever dropped the hub components from the gate.
        assert!(
            !reporter.gates.lock().unwrap().contains(&GateSet::Offline),
            "an offline gate report opened the gate on an unsupported signup"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn an_offline_start_with_fresh_data_older_than_max_stale_refuses_to_serve() {
        let dir = std::env::temp_dir().join(format!("hub-pipeline-4-{}", std::process::id()));
        let config = crate::signup::test_support::test_config(|bundle| HubPipelineConfig {
            bundle,
            backend_url: "http://127.0.0.1:1".into(),
            monitor_port: 1,
            leafz_poll: Duration::from_millis(10),
            data_dir: dir.clone(),
            signup_max_age: Duration::from_secs(60),
            max_stale: Some(Duration::from_secs(120)),
            served: None,
            fresh_at_millis: None,
            policy_schema_complete: true,
            volume_is_original: true,
            feed_grant_slot: None,
        });
        // The volume qualifies for the offline serve, but the FRESH time is
        // past the stale limit: CONTRACT §7.3 — not_ready, the port never
        // opens, exit at the startup readiness deadline.
        let record = SignupRecord {
            environment: config.bundle.env_hex().unwrap(),
            account: config.bundle.account_pub.clone(),
            at_millis: now_millis(),
        };
        record.write(&dir).unwrap();
        let mut stale_config = config.clone();
        stale_config.served = Some(ServedState {
            generation: "gen-1".into(),
            marker_position: 10,
            covered_through: 10,
        });
        stale_config.fresh_at_millis = Some(now_millis() - 121_000);
        let phase = run_signup_phase(&stale_config).await.unwrap();
        match phase {
            SignupPhase::OfflineRefused { reason } => {
                assert!(reason.contains("PDP_MAX_STALE_SECS"), "{reason}");
            }
            other => panic!("expected refusal, got {other:?}"),
        }
        // The signup record survives a refusal: removing nothing (§7.3).
        assert!(SignupRecord::read(&dir).unwrap().is_some());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn the_offline_verdict_refuses_a_stale_signup_record() {
        let dir = std::env::temp_dir().join(format!("hub-pipeline-3-{}", std::process::id()));
        let config = crate::signup::test_support::test_config(|bundle| HubPipelineConfig {
            bundle,
            backend_url: "http://127.0.0.1:1".into(),
            monitor_port: 1,
            leafz_poll: Duration::from_secs(1),
            data_dir: dir.clone(),
            signup_max_age: Duration::from_secs(60),
            max_stale: None,
            served: None,
            fresh_at_millis: None,
            policy_schema_complete: true,
            volume_is_original: true,
            feed_grant_slot: None,
        });
        let record = SignupRecord {
            environment: config.bundle.env_hex().unwrap(),
            account: config.bundle.account_pub.clone(),
            at_millis: now_millis() - 61_000,
        };
        record.write(&dir).unwrap();
        let verdict = offline_verdict(&config).unwrap();
        assert_eq!(
            verdict,
            crate::offline::OfflineVerdict::Refuse {
                reason: "the signup record is older than the signup record cap"
            }
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Maps one link probe onto the five components, the way a pipeline
    /// without a feed reports it.
    fn report_link(link: &LeafLink, reporter: &dyn HubReporter) {
        let sources = link_as_feed(link);
        report_hub_link(link, sources, reporter);
        report_sources(sources, &mut false, reporter);
    }

    #[test]
    fn the_reporter_sees_the_component_statuses_of_a_link_change() {
        let reporter = RecordingReporter::default();
        report_link(&LeafLink::Up, &reporter);
        let reports = reporter.reports.lock().unwrap();
        assert_eq!(reports.len(), 5);
        assert_eq!(reports[0], (Component::HubLink, ComponentStatus::Up));
        assert_eq!(reports[1], (Component::WalMirror, ComponentStatus::Up));
        drop(reports);
        report_link(&LeafLink::Down, &reporter);
        let reports = reporter.reports.lock().unwrap();
        assert_eq!(reports[5], (Component::HubLink, ComponentStatus::Down));
    }

    /// A local monitor whose link answer the test can switch.
    async fn serve_monitor(up: watch::Receiver<bool>) -> u16 {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let monitor = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = monitor.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = monitor.accept().await {
                let mut buf = vec![0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let body = if *up.borrow() {
                    r#"{"leafnodes":1,"leafs":[{"is_spoke":true}]}"#
                } else {
                    r#"{"leafnodes":0,"leafs":[]}"#
                };
                let _ = stream
                    .write_all(
                        format!("HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n{body}").as_bytes(),
                    )
                    .await;
            }
        });
        port
    }

    /// Answers every signup on `listener` with the legacy accepted status.
    fn serve_signups(listener: tokio::net::TcpListener) {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let mut reader = tokio::io::BufReader::new(stream);
                let _ = reader
                    .get_mut()
                    .write_all(b"INFO {\"server_id\":\"NTEST\"}\r\n")
                    .await;
                let mut line = String::new();
                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    if line.ends_with("PING\r\n") {
                        let _ = reader
                            .get_mut()
                            .write_all(b"PONG\r\nMSG _INBOX.x 1 14\r\n{\"status\":200}\r\n")
                            .await;
                    }
                    line.clear();
                }
            }
        });
    }

    impl RecordingReporter {
        /// The last status of every hub-dependent component, `hub_link`
        /// first.
        fn hub_statuses(&self) -> Vec<Option<ComponentStatus>> {
            let reports = self.reports.lock().unwrap();
            HUB_COMPONENTS
                .iter()
                .map(|component| {
                    reports
                        .iter()
                        .rev()
                        .find(|(c, _)| c == component)
                        .map(|(_, status)| *status)
                })
                .collect()
        }

        /// Waits until `hub_link` reads `link`, the WAL and KV sources read
        /// `sources` and the two policy sources read `policy`.
        async fn expect(
            &self,
            link: ComponentStatus,
            sources: ComponentStatus,
            policy: ComponentStatus,
        ) {
            let wanted = [link, sources, sources, policy, policy].map(Some);
            let deadline = std::time::Instant::now() + Duration::from_secs(8);
            while self.hub_statuses() != wanted {
                assert!(
                    std::time::Instant::now() < deadline,
                    "expected {wanted:?}, got {:?}",
                    self.hub_statuses()
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    /// The config of a feed-aware pipeline run against a local hub.
    fn feed_config(name: &str, hub_port: u16, monitor_port: u16) -> HubPipelineConfig {
        let mut bundle = crate::signup::test_support::valid_bundle();
        bundle.nats_url = format!("nats://127.0.0.1:{hub_port}");
        HubPipelineConfig {
            bundle,
            backend_url: "http://127.0.0.1:1".into(),
            monitor_port,
            leafz_poll: Duration::from_millis(10),
            data_dir: std::env::temp_dir().join(format!("hub-feed-{name}-{}", std::process::id())),
            signup_max_age: Duration::from_secs(60),
            max_stale: None,
            served: None,
            fresh_at_millis: None,
            policy_schema_complete: true,
            volume_is_original: true,
            feed_grant_slot: None,
        }
    }

    /// The leaf link stays up all along: a dead feed alone takes the WAL
    /// and KV sources down, the policy sources hold once they have been up,
    /// and the recovery reports the edge online again, which ends the
    /// stale episode.
    #[tokio::test]
    async fn the_sources_follow_the_feed_and_not_the_leaf_link() {
        use ComponentStatus::{Down, Up};
        let hub = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hub_port = hub.local_addr().unwrap().port();
        serve_signups(hub);
        let (link, link_rx) = watch::channel(true);
        let mut config = feed_config("sources", hub_port, serve_monitor(link_rx).await);
        let (slot, grants) = watch::channel(None);
        config.feed_grant_slot = Some(slot);
        let dir = config.data_dir.clone();
        let (feed, feed_rx) = watch::channel(FeedState::Starting);
        let reporter = Arc::new(RecordingReporter::default());
        let task_reporter = Arc::clone(&reporter);
        let task = tokio::spawn(async move {
            run_pipeline_with_feed(&config, task_reporter.as_ref(), feed_rx).await
        });
        reporter.expect(Up, Down, Down).await;
        feed.send(FeedState::Down).unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        reporter.expect(Up, Down, Down).await;
        assert!(
            grants.borrow().is_some(),
            "a signup without issued credentials still hands the feed a grant"
        );
        feed.send(FeedState::Up).unwrap();
        reporter.expect(Up, Up, Up).await;
        for lost in [FeedState::Down, FeedState::Starting] {
            feed.send(lost).unwrap();
            reporter.expect(Up, Down, Up).await;
            let online_reports = reporter.gates.lock().unwrap().len();
            feed.send(FeedState::Up).unwrap();
            reporter.expect(Up, Up, Up).await;
            tokio::time::sleep(Duration::from_millis(60)).await;
            let gates = reporter.gates.lock().unwrap().clone();
            assert_eq!(gates.len(), online_reports + 1, "one report per recovery");
            assert_eq!(gates.last(), Some(&GateSet::Online));
        }
        link.send(false).unwrap();
        reporter.expect(Down, Up, Up).await;
        // The feed is gone for good: its last word does not stand.
        drop(feed);
        reporter.expect(Down, Down, Up).await;
        task.abort();
        let _ = task.await;
        std::fs::remove_dir_all(&dir).ok();
    }

    /// An offline start serves the volume with its sources up, whatever
    /// the link reads. After the reconnect they stay up until the feed has
    /// tried, and the online gate waits for the feed.
    #[tokio::test]
    async fn an_offline_serve_keeps_its_sources_until_the_feed_is_back() {
        use ComponentStatus::{Down, Up};
        let hub = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hub_port = hub.local_addr().unwrap().port();
        drop(hub);
        let (_link, link_rx) = watch::channel(true);
        let (_held, held_rx) = watch::channel(false);
        let mut config = feed_config("offline", hub_port, serve_monitor(held_rx).await);
        SignupRecord {
            environment: config.bundle.env_hex().unwrap(),
            account: config.bundle.account_pub.clone(),
            at_millis: now_millis(),
        }
        .write(&config.data_dir)
        .unwrap();
        config.served = Some(ServedState {
            generation: "gen-1".into(),
            marker_position: 10,
            covered_through: 10,
        });
        config.fresh_at_millis = Some(now_millis());
        let (slot, mut grants) = watch::channel(None);
        config.feed_grant_slot = Some(slot);
        let dir = config.data_dir.clone();
        let (feed, feed_rx) = watch::channel(FeedState::Starting);
        let reporter = Arc::new(RecordingReporter::default());
        let task_reporter = Arc::clone(&reporter);
        let mut linked = config.clone();
        linked.monitor_port = serve_monitor(link_rx).await;
        let offline_reporter = Arc::clone(&reporter);
        let offline_feed = feed_rx.clone();
        // First run: the hub stays away for many ticks.
        let offline = tokio::spawn(async move {
            run_pipeline_with_feed(&config, offline_reporter.as_ref(), offline_feed).await
        });
        reporter.expect(Down, Up, Up).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(reporter.hub_statuses()[1..], [Some(Up); 4]);
        offline.abort();
        let _ = offline.await;

        // Second run: the hub returns during the offline serve.
        let online = tokio::spawn(async move {
            run_pipeline_with_feed(&linked, task_reporter.as_ref(), feed_rx).await
        });
        reporter.expect(Up, Up, Up).await;
        serve_signups(
            tokio::net::TcpListener::bind(("127.0.0.1", hub_port))
                .await
                .unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(8), grants.wait_for(Option::is_some))
            .await
            .expect("the offline serve signs up again")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(reporter.hub_statuses()[1..], [Some(Up); 4]);
        assert!(!reporter.gates.lock().unwrap().contains(&GateSet::Online));
        feed.send(FeedState::Down).unwrap();
        reporter.expect(Up, Down, Up).await;
        feed.send(FeedState::Up).unwrap();
        reporter.expect(Up, Up, Up).await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            reporter.gates.lock().unwrap().last(),
            Some(&GateSet::Online)
        );
        assert!(reporter.stops.lock().unwrap().is_empty());
        online.abort();
        let _ = online.await;
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Reports onto the real health state the way the binary wires it: an
    /// online report ends the stale episode.
    struct HealthReporter(Arc<edge_health::HealthState>);

    impl HubReporter for HealthReporter {
        fn report(&self, component: Component, status: ComponentStatus) {
            self.0.set_component(component, status);
        }
        fn gate(&self, gate: GateSet) {
            if gate == GateSet::Online {
                self.0.end_stale_episode();
            }
        }
        fn stop(&self, reason: &str) {
            panic!("unexpected stop: {reason}");
        }
    }

    /// Waits until readiness reads `expected`, then checks the verdict and
    /// whether a stale episode runs.
    async fn expect_readiness(
        health: &edge_health::HealthState,
        expected: edge_health::HealthStateValue,
        ready: bool,
        stale: bool,
    ) {
        let deadline = std::time::Instant::now() + Duration::from_secs(8);
        while health.readiness().state != expected
            || health.snapshot_stale_seconds().is_some() != stale
        {
            assert!(
                std::time::Instant::now() < deadline,
                "expected {expected:?} (stale: {stale}), got {:?}",
                health.detail_report()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(health.readiness().ready, ready);
    }

    /// CONTRACT §6 and §7.1 over the real health state. A dead feed keeps
    /// the gate of an edge that never served closed. Once it has served,
    /// the loss of the feed alone starts the stale episode at 200, and only
    /// the link and the feed together end it.
    #[tokio::test]
    async fn a_lost_feed_serves_stale_until_link_and_feed_are_both_back() {
        use edge_health::HealthStateValue::{NotReady, Ready, ServingStale, Starting};
        let hub = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hub_port = hub.local_addr().unwrap().port();
        serve_signups(hub);
        let (link, link_rx) = watch::channel(true);
        let config = feed_config("stale", hub_port, serve_monitor(link_rx).await);
        let dir = config.data_dir.clone();
        let (feed, feed_rx) = watch::channel(FeedState::Down);
        // The second edge tolerates no staleness (PDP_MAX_STALE_SECS=0).
        let health = Arc::new(edge_health::HealthState::new(None));
        let strict = Arc::new(edge_health::HealthState::new(Some(Duration::ZERO)));
        let mut tasks = Vec::new();
        for state in [&health, &strict] {
            for component in LOCAL_COMPONENTS {
                state.set_component(component, ComponentStatus::Up);
            }
            let reporter = HealthReporter(Arc::clone(state));
            let (config, feed) = (config.clone(), feed_rx.clone());
            tasks.push(tokio::spawn(async move {
                run_pipeline_with_feed(&config, &reporter, feed).await
            }));
        }
        let hub_link_up = |state: &edge_health::HealthState| {
            state
                .health_report()
                .components
                .iter()
                .any(|c| c.name == "hub_link" && c.status == ComponentStatus::Up)
        };
        while !hub_link_up(&health) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        expect_readiness(&health, Starting, false, false).await;

        feed.send(FeedState::Up).unwrap();
        expect_readiness(&health, Ready, true, false).await;
        expect_readiness(&strict, Ready, true, false).await;
        health.mark_served();
        strict.mark_served();

        feed.send(FeedState::Down).unwrap();
        expect_readiness(&health, ServingStale, true, true).await;
        expect_readiness(&strict, NotReady, false, true).await;
        assert!(hub_link_up(&health), "the leaf link was up all along");

        // The feed returns while the link is gone: still behind.
        link.send(false).unwrap();
        while hub_link_up(&health) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        feed.send(FeedState::Up).unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        expect_readiness(&health, ServingStale, true, true).await;
        link.send(true).unwrap();
        expect_readiness(&health, Ready, true, false).await;
        expect_readiness(&strict, Ready, true, false).await;

        // Rejected credentials drop readiness, and the edge is stale.
        feed.send(FeedState::Rejected).unwrap();
        expect_readiness(&health, NotReady, false, true).await;
        assert!(health
            .health_report()
            .components
            .iter()
            .any(|c| c.name == "hub_link" && c.status == ComponentStatus::Rejected));
        feed.send(FeedState::Up).unwrap();
        expect_readiness(&health, Ready, true, false).await;
        for task in tasks {
            task.abort();
            let _ = task.await;
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The pipeline without a feed follows the same rule for the link, and
    /// a policy source that its owner took down is not lifted again.
    #[test]
    fn the_policy_sources_are_reported_until_they_have_been_up() {
        let reporter = RecordingReporter::default();
        let mut held = false;
        report_sources(FeedState::Down, &mut held, &reporter);
        assert_eq!(reporter.reports.lock().unwrap().len(), 4);
        report_sources(FeedState::Up, &mut held, &reporter);
        reporter.report(Component::PolicyFilesSource, ComponentStatus::Down);
        for feed in [FeedState::Down, FeedState::Rejected, FeedState::Up] {
            report_sources(feed, &mut held, &reporter);
        }
        let reports = reporter.reports.lock().unwrap();
        let last = |component| {
            reports
                .iter()
                .rev()
                .find(|(c, _)| *c == component)
                .unwrap()
                .1
        };
        assert_eq!(last(Component::WalMirror), ComponentStatus::Up);
        assert_eq!(last(Component::PolicyDataSource), ComponentStatus::Up);
        assert_eq!(last(Component::PolicyFilesSource), ComponentStatus::Down);
    }

    #[tokio::test]
    async fn offline_start_enforces_schema_completeness_and_volume_originality() {
        let dir = std::env::temp_dir().join(format!("nexus-i096-conds-{}", std::process::id())); let _ = std::fs::create_dir_all(&dir);
        let base = crate::signup::test_support::test_config(|bundle| {
            let env = bundle.env_hex().unwrap();
            let account = bundle.account_pub.clone();
            SignupRecord {
                environment: env,
                account,
                at_millis: now_millis() - 10_000,
            }
            .write(&dir)
            .unwrap();
            HubPipelineConfig {
                bundle,
                backend_url: "https://api.example.test".into(),
                monitor_port: 1,
                leafz_poll: Duration::from_millis(50),
                data_dir: dir.clone(),
                signup_max_age: Duration::from_secs(3600),
                max_stale: None,
                served: Some(ServedState {
                    generation: "gen-1".into(),
                    marker_position: 10,
                    covered_through: 10,
                }),
                fresh_at_millis: Some(now_millis() - 5_000),
                policy_schema_complete: true,
                volume_is_original: true,
                feed_grant_slot: None,
            }
        });
        let mut missing_schema = base.clone();
        missing_schema.policy_schema_complete = false;
        let phase = run_signup_phase(&missing_schema).await.unwrap();
        assert!(matches!(phase, SignupPhase::OfflineRefused { .. }), "{phase:?}");

        let mut cloned_vol = base;
        cloned_vol.volume_is_original = false;
        let phase = run_signup_phase(&cloned_vol).await.unwrap();
        assert!(matches!(phase, SignupPhase::OfflineRefused { .. }), "{phase:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn offline_refused_stops_the_pipeline_instead_of_retrying() {
        let dir = std::env::temp_dir().join(format!("nexus-i096-stops-{}", std::process::id())); let _ = std::fs::create_dir_all(&dir);
        let config = crate::signup::test_support::test_config(|bundle| HubPipelineConfig {
            bundle,
            backend_url: "https://api.example.test".into(),
            monitor_port: 1,
            leafz_poll: Duration::from_millis(20),
            data_dir: dir.clone(),
            signup_max_age: Duration::from_secs(3600),
            max_stale: None,
            served: None,
            fresh_at_millis: None,
            policy_schema_complete: false,
            volume_is_original: false,
            feed_grant_slot: None,
        });
        let reporter = RecordingReporter::default();
        tokio::time::timeout(Duration::from_secs(2), run_pipeline(&config, &reporter))
            .await
            .expect("OfflineRefused must exit without retrying")
            .unwrap();
        assert!(
            !reporter.stops.lock().unwrap().is_empty(),
            "OfflineRefused must signal stop"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
