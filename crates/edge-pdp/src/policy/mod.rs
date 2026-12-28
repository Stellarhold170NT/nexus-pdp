//! The way of the policy from the KV snapshot into the engine.
//!
//! The snapshot store holds what the control plane published: the policy
//! archive and the policy-data entries. This module offers both to the
//! engine through the bundle loopback, asks the engine what it loaded, and
//! alone decides the two policy components of the health state (CONTRACT
//! §6): they read up once the engine holds the policy, not when bytes
//! arrived.

mod archive;
mod data;

pub(crate) fn has_complete_schema(entries: &[edge_sync::kv_snapshot::PolicyDataEntry], environment: &str) -> bool {
    data::PolicyDocument::of(entries, environment).is_complete()
}
mod lane;

use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use edge_config::Config;
use edge_health::{Component, ComponentStatus, HealthState};
use edge_query::BundleHolder;
use edge_sync::kv_snapshot::KvSnapshotStore;
use edge_sync::GateSet;
use tokio::sync::watch;

use crate::engine::{DATA_BUNDLE, POLICY_BUNDLE};
use data::PolicyDocument;
use lane::{Lane, Seen};

/// How often the engine is asked while it has something to load.
const POLL: Duration = Duration::from_millis(200);
/// How long one question to the engine may take.
const ENGINE_TIMEOUT: Duration = Duration::from_secs(2);


/// The one owner of the stale episode (CONTRACT §7.1), which has two
/// causes here: the control plane is away, or it published a policy this
/// edge cannot use. The episode ends when neither holds.
pub struct Staleness {
    state: Arc<HealthState>,
    causes: Mutex<Causes>,
}

const CAUSE_OFFLINE: u8 = 1 << 0;
const CAUSE_POLICY: u8 = 1 << 1;
const CAUSE_DB_WRITE: u8 = 1 << 2;
const CAUSE_KV_WRITE: u8 = 1 << 3;
const CAUSE_REBUILD: u8 = 1 << 4;

#[derive(Default)]
struct Causes {
    bits: u8,
}

impl Causes {
    fn has(&self, mask: u8) -> bool {
        (self.bits & mask) != 0
    }

    fn set(&mut self, mask: u8, active: bool) {
        if active {
            self.bits |= mask;
        } else {
            self.bits &= !mask;
        }
    }

    fn any(&self) -> bool {
        self.bits != 0
    }
}

impl Staleness {
    pub fn new(state: Arc<HealthState>) -> Self {
        Self { state, causes: Mutex::new(Causes::default()) }
    }

    /// The edge serves its volume, current as of `since`.
    pub fn offline_since(&self, since: SystemTime) {
        self.causes().set(CAUSE_OFFLINE, true);
        self.state.begin_stale_episode_at(since);
    }

    /// The control plane is reached and every source is current.
    pub fn online(&self) {
        let mut causes = self.causes();
        causes.set(CAUSE_OFFLINE, false);
        if !causes.any() {
            self.state.end_stale_episode();
        }
    }

    /// Whether the engine runs an older policy than the one published.
    fn policy_behind(&self, behind: bool) {
        self.set_cause(CAUSE_POLICY, behind);
    }

    /// Whether embedded database ingest writes are currently failing.
    pub fn db_write_failed(&self, failed: bool) {
        self.set_cause(CAUSE_DB_WRITE, failed);
    }

    /// Whether KV snapshot persistence writes are currently failing.
    pub fn kv_write_failed(&self, failed: bool) {
        self.set_cause(CAUSE_KV_WRITE, failed);
    }

    /// Whether a cold-start rebuild or unapplicable-entry block is active.
    pub fn rebuilding(&self, active: bool) {
        self.set_cause(CAUSE_REBUILD, active);
    }

    fn set_cause(&self, mask: u8, active: bool) {
        let mut causes = self.causes();
        if causes.has(mask) == active {
            return;
        }
        causes.set(mask, active);
        if active {
            self.state.begin_stale_episode();
        } else if !causes.any() && self.sources_up() {
            // A source that is still lost keeps the episode going; its
            // return ends it.
            self.state.end_stale_episode();
        }
    }

    fn causes(&self) -> std::sync::MutexGuard<'_, Causes> {
        self.causes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn sources_up(&self) -> bool {
        let sources = [Component::HubLink, Component::WalMirror, Component::KvSource];
        let report = self.state.health_report();
        sources.iter().all(|source| {
            report
                .components
                .iter()
                .any(|c| c.name == source.name() && c.status == ComponentStatus::Up)
        })
    }
}

/// Carries the policy into the engine for the life of the process.
pub struct PolicyPlane {
    environment: String,
    store: Arc<KvSnapshotStore>,
    engine: EngineApi,
    policy: Lane,
    data: Lane,
    /// Whether the data the engine is offered has every schema document.
    data_complete: bool,
    staleness: Arc<Staleness>,
    upstream: Upstream,
}

/// What tells whether the snapshot is current.
pub struct Upstream {
    pub gate: watch::Receiver<GateSet>,
    pub kv_caught_up: watch::Receiver<bool>,
}

/// The two holders of the bundle loopback.
pub struct BundleHolders {
    pub policy: Arc<BundleHolder>,
    pub data: Arc<BundleHolder>,
}

impl PolicyPlane {
    /// # Errors
    /// Returns an error when the client of the engine cannot be built.
    pub fn new(
        config: &Config,
        environment: &str,
        store: Arc<KvSnapshotStore>,
        holders: BundleHolders,
        staleness: Arc<Staleness>,
        upstream: Upstream,
    ) -> Result<Self, String> {
        // The files name the environment: a volume that changes hands must
        // not lend one environment the policy of another.
        let dir = config.storage.data_dir.join("policy");
        let open = |name, holder, dir: &Path| {
            Lane::open(name, holder, &dir.join(format!("{name}-{environment}.tar.gz")))
        };
        Ok(Self {
            environment: environment.to_string(),
            store,
            engine: EngineApi::new(config)?,
            policy: open(POLICY_BUNDLE, holders.policy, &dir),
            data: open(DATA_BUNDLE, holders.data, &dir),
            data_complete: false,
            staleness,
            upstream,
        })
    }

    /// Runs until `closing` turns true.
    pub async fn run(mut self, mut closing: watch::Receiver<bool>) {
        let mut revision = self.store.subscribe();
        let mut unread = true;
        let mut current = false;
        loop {
            if *closing.borrow_and_update() {
                return;
            }
            // Asked before anything new is offered, so that an old failure
            // is known as one.
            let seen = if unread || self.policy.is_pending() || self.data.is_pending() {
                self.engine.loaded().await
            } else {
                None
            };
            if let Some((policy, data)) = &seen {
                self.policy.observe(policy);
                self.data.observe(data);
            }
            if unread {
                unread = false;
                let (policy, data) = seen.unwrap_or_default();
                self.offer_policy(&policy);
                self.offer_data(&data);
            }
            let offline = *self.upstream.gate.borrow() == GateSet::Offline;
            let caught_up = *self.upstream.kv_caught_up.borrow();
            current |= offline || caught_up;
            self.report(current);

            let settled = current && !self.policy.is_pending() && !self.data.is_pending();
            tokio::select! {
                changed = revision.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    unread = true;
                }
                changed = self.upstream.kv_caught_up.changed(), if !current => {
                    if changed.is_err() {
                        return;
                    }
                }
                changed = self.upstream.gate.changed(), if !current => {
                    if changed.is_err() {
                        return;
                    }
                }
                () = tokio::time::sleep(POLL), if !settled => {}
                changed = closing.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        }
    }

    fn offer_policy(&mut self, seen: &Seen) {
        if let Some(bundle) = self.store.policy_bundle() {
            self.policy.propose(bundle.bytes, true, seen);
        } else {
            if self.policy.was_offered() {
                tracing::error!("the control plane holds no policy bundle; the last good one stays in use");
            }
            self.policy.substitute(seen);
        }
    }

    fn offer_data(&mut self, seen: &Seen) {
        let document = PolicyDocument::of(&self.store.policy_data(), &self.environment);
        let built = document
            .bundle()
            .map(|bundle| (document.is_complete(), bundle))
            .map_err(|e| e.to_string());
        match built {
            Ok((complete, bundle)) => {
                // Until it is complete the first time, the data is still
                // arriving. Later on, what is gone was removed, and the
                // engine must stop granting it.
                if complete || self.data.was_offered() {
                    self.data.propose(bundle.into(), complete, seen);
                    self.data_complete = complete;
                }
            }
            Err(error) => {
                tracing::error!("the policy data is unusable, the last good one stays in use: {error}");
                self.data.substitute(seen);
                self.data_complete = self.data.was_offered();
            }
        }
    }

    /// Reports both components, and the lag as a stale episode.
    fn report(&self, current: bool) {
        let status = |up| if up { ComponentStatus::Up } else { ComponentStatus::Down };
        self.staleness.state.set_component(
            Component::PolicyFilesSource,
            status(current && self.policy.is_held()),
        );
        self.staleness.state.set_component(
            Component::PolicyDataSource,
            status(current && self.data.is_held() && self.data_complete),
        );
        let behind = [&self.policy, &self.data]
            .iter()
            .any(|lane| lane.is_held() && lane.is_behind());
        self.staleness.policy_behind(behind);
    }
}

/// The questions this module asks the engine.
struct EngineApi {
    http: reqwest::Client,
    base_url: String,
    token: String,
}

impl EngineApi {
    fn new(config: &Config) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(ENGINE_TIMEOUT)
            .build()
            .map_err(|e| format!("the engine client: {e}"))?;
        let token = config.inventory.opa_listener_token.as_ref();
        Ok(Self {
            http,
            base_url: format!("http://127.0.0.1:{}", config.storage.opa_port),
            token: token.map_or_else(String::new, |token| token.expose().to_string()),
        })
    }

    /// What the engine reports about the policy and the policy data;
    /// `None` while it does not answer.
    async fn loaded(&self) -> Option<(Seen, Seen)> {
        let active = self.get("/v1/data/system/bundles").await?;
        let status = self.get("/v1/status").await?;
        let seen = |name: &str| {
            let report = &status["result"]["bundles"][name];
            // A code without an HTTP status is about the content. A missing
            // bundle (404) is no failure of a bundle.
            let refused = report["code"].is_string() && report["http_code"].is_null();
            Seen {
                active: active["result"][name]["etag"].as_str().map(str::to_string),
                failed: report["last_request"]
                    .as_str()
                    .filter(|_| refused)
                    .map(str::to_string),
            }
        };
        Some((seen(POLICY_BUNDLE), seen(DATA_BUNDLE)))
    }

    async fn get(&self, path: &str) -> Option<serde_json::Value> {
        let response = self
            .http
            .get(format!("{}{path}", self.base_url))
            .bearer_auth(&self.token)
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?;
        serde_json::from_slice(&response.bytes().await.ok()?).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stale(state: &HealthState) -> bool {
        state.snapshot_stale_seconds().is_some()
    }

    #[test]
    fn the_stale_episode_ends_only_when_no_cause_is_left() {
        let state = Arc::new(HealthState::new(None));
        let staleness = Staleness::new(Arc::clone(&state));
        for source in [Component::HubLink, Component::WalMirror, Component::KvSource] {
            state.set_component(source, ComponentStatus::Up);
        }
        // The return of the control plane does not mend the policy.
        staleness.offline_since(SystemTime::now());
        staleness.policy_behind(true);
        staleness.online();
        assert!(stale(&state));
        staleness.policy_behind(false);
        assert!(!stale(&state));
        // A mended policy does not bring the control plane back.
        staleness.offline_since(SystemTime::now());
        staleness.policy_behind(true);
        staleness.policy_behind(false);
        assert!(stale(&state));
        staleness.online();
        assert!(!stale(&state));
        // The same for a source lost while the edge serves.
        staleness.policy_behind(true);
        state.set_component(Component::KvSource, ComponentStatus::Down);
        staleness.policy_behind(false);
        assert!(stale(&state));
        staleness.online();
        assert!(!stale(&state));
    }

    #[test]
    fn failing_db_or_kv_writes_mark_stale_and_block_fresh_until_recovered() {
        let state = Arc::new(HealthState::new(None));
        for component in edge_sync::GATING_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        state.mark_served();
        let staleness = Staleness::new(Arc::clone(&state));
        assert_eq!(state.readiness().state, edge_health::HealthStateValue::Ready);

        // Failing DB write online immediately leaves Ready (blocks FRESH).
        staleness.db_write_failed(true);
        assert!(stale(&state));
        assert_eq!(
            state.readiness().state,
            edge_health::HealthStateValue::ServingStale
        );

        // Failing KV write keeps stale even after DB recovers.
        staleness.kv_write_failed(true);
        staleness.db_write_failed(false);
        assert!(stale(&state));
        assert_eq!(
            state.readiness().state,
            edge_health::HealthStateValue::ServingStale
        );

        // Once both recover, Ready resumes.
        staleness.kv_write_failed(false);
        assert!(!stale(&state));
        assert_eq!(state.readiness().state, edge_health::HealthStateValue::Ready);
    }
}
