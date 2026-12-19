//! Environment configuration for the PDP process.
//!
//! The configuration surface is the environment only (ADR-004): image-baked
//! defaults form the base layer, operator environment overrides it, and the
//! documented fatal validations stop the start instead of masking a
//! misconfiguration.

mod memory;
mod secret;
mod validate;

use std::collections::HashMap;
use std::time::Duration;

pub use memory::{available_memory_bytes, MEMORY_FLOOR_BYTES};
pub use secret::Secret;

use validate::validate;

/// Image-baked defaults (CONTRACT §5.6): the base layer under operator env.
const DEFAULT_DB_PATH: &str = "/var/lib/edge-pdp/db";
const DEFAULT_DATA_DIR: &str = "/var/lib/edge-pdp";
const DEFAULT_RUNTIME_DIR: &str = "/tmp/edge-pdp";
const DEFAULT_PUBLIC_PORT: u16 = 7000;
const DEFAULT_HEALTH_PORT: u16 = 7001;
const DEFAULT_QUERY_PORT: u16 = 7002;
const DEFAULT_BUNDLE_PORT: u16 = 7003;
const DEFAULT_OPA_PORT: u16 = 8181;
const DEFAULT_NATS_CLIENT_PORT: u16 = 4222;
const DEFAULT_NATS_MONITOR_PORT: u16 = 8222;
const DEFAULT_OPA_BIN: &str = "/usr/local/bin/opa";
const DEFAULT_NATS_BIN: &str = "/usr/local/bin/nats-server";
/// Stream names verified in the reference binary (ARCH-BLUEPRINT §4).
const DEFAULT_WAL_STREAM: &str = "LOCAL_WAL";
const DEFAULT_SNAP_STREAM: &str = "EDGE_SNAP_STREAM";
const DEFAULT_SIGNUP_RECORD_MAX_AGE_SECS: u64 = 604_800;

/// Startup readiness deadline of CONTRACT §7.3 when
/// `EDGE_BOOT_READINESS_DEADLINE_SECS` is unset.
pub const DEFAULT_BOOT_READINESS_DEADLINE_SECS: u64 = 120;

/// A source of environment variables; the seam keeps the fatal validations
/// testable without mutating process state.
pub trait VarSource {
    fn get(&mut self, name: &str) -> Option<String>;
    fn names(&self) -> Vec<String>;
}

/// The process environment as a [`VarSource`].
pub struct ProcessEnv;

impl VarSource for ProcessEnv {
    fn get(&mut self, name: &str) -> Option<String> {
        std::env::var(name).ok()
    }

    fn names(&self) -> Vec<String> {
        std::env::vars().map(|(k, _)| k).collect()
    }
}

/// A map-backed [`VarSource`] for tests.
#[derive(Default)]
pub struct EnvMap(pub HashMap<String, String>);

impl VarSource for EnvMap {
    fn get(&mut self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }

    fn names(&self) -> Vec<String> {
        self.0.keys().cloned().collect()
    }
}

/// Startup configuration error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// A fatal validation of ADR-004 or an unusable variable value.
    Fatal(String),
    /// The memory floor of CONTRACT §5.7 is not met; the process exits 78.
    MemoryFloor {
        available_bytes: u64,
        floor_bytes: u64,
    },
}

impl core::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ConfigError::Fatal(msg) => write!(f, "configuration error: {msg}"),
            ConfigError::MemoryFloor {
                available_bytes,
                floor_bytes,
            } => write!(
                f,
                "configuration error: embedded database memory floor is not met: \
                 {available_bytes} bytes available, {floor_bytes} bytes required"
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Which credential the startup exchange uses (CONTRACT §5.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialSource {
    EnvironmentKey,
    ProjectKey,
    OrganizationKey,
}

/// Credentials and control-plane addressing (CONTRACT §5.1).
#[derive(Debug, Clone)]
pub struct Credentials {
    /// The credential the startup exchange uses.
    pub source: CredentialSource,
    /// `PDP_API_KEY` — the Nexus PDP API key of the one served environment.
    pub api_key: Option<Secret>,
    /// `PDP_PROJECT_API_KEY`.
    pub project_api_key: Option<Secret>,
    /// `PDP_ORG_API_KEY`.
    pub org_api_key: Option<Secret>,
    /// `PDP_ACTIVE_PROJECT`.
    pub active_project: Option<String>,
    /// `PDP_ACTIVE_ENV`.
    pub active_env: Option<String>,
    /// `PDP_BACKEND_URL` — validated at startup even when `PDP_API_KEY` is set.
    pub backend_url: String,
    /// `PDP_CONTROL_PLANE`.
    pub control_plane: Option<String>,
}

/// Storage locations and the port plan (CONTRACT §5.2, §1).
#[derive(Debug, Clone)]
pub struct Storage {
    /// `EDGE_DB_PATH`.
    pub db_path: std::path::PathBuf,
    /// `EDGE_DATA_DIR`.
    pub data_dir: std::path::PathBuf,
    /// `PDP_RUNTIME_DIR` — absolute, symlink-free, never under the data or
    /// database directory.
    pub runtime_dir: std::path::PathBuf,
    /// `EDGE_PUBLIC_PORT`.
    pub public_port: u16,
    /// `EDGE_HEALTH_PORT`.
    pub health_port: u16,
    /// `EDGE_QUERY_PORT` — loopback only.
    pub query_port: u16,
    /// `EDGE_BUNDLE_PORT` — loopback only.
    pub bundle_port: u16,
    /// `EDGE_OPA_PORT` — loopback only.
    pub opa_port: u16,
    /// `EDGE_NATS_CLIENT_PORT` — loopback only.
    pub nats_client_port: u16,
    /// `EDGE_NATS_MONITOR_PORT` — loopback only.
    pub nats_monitor_port: u16,
}

/// Behavior and tuning (CONTRACT §5.3).
#[derive(Debug, Clone)]
pub struct Behavior {
    /// `RUST_LOG`.
    pub log_filter: String,
    /// `PDP_DEBUG`.
    pub debug: bool,
    /// `OPA_TIMEOUT_MS`.
    pub opa_timeout: Duration,
    /// `QUERY_DEFAULT_TIMEOUT_MS`.
    pub query_timeout: Duration,
    /// `PDP_ABAC_LIST_TIMEOUT_MS` — not published; unset keeps the default.
    pub abac_list_timeout: Option<Duration>,
    /// `EDGE_PARALLELISM`.
    pub parallelism: usize,
    /// `EDGE_DECISION_LOG_OPT_OUT`.
    pub decision_log_opt_out: bool,
    /// `EDGE_DRAIN_TIMEOUT_SECS`.
    pub drain_timeout: Duration,
    /// `EDGE_CHILD_TERMINATION_TIMEOUT_SECS`.
    pub child_termination_timeout: Duration,
    /// `EDGE_WAL_RETENTION_INTERVAL_SECS`.
    pub wal_retention_interval: Duration,
    /// `EDGE_WAL_RETENTION_MIN_AGE_SECS`.
    pub wal_retention_min_age: Duration,
    /// `PDP_LOCAL_FACTS_WAIT_TIMEOUT` — a non-number stops startup.
    pub local_facts_wait_timeout: f64,
    /// `PDP_LOCAL_FACTS_TIMEOUT_POLICY` — only `ignore` passes startup.
    pub local_facts_timeout_policy: String,
}

/// The supervised children: binaries and log levels (CONTRACT §5.4, §5.6).
#[derive(Debug, Clone)]
pub struct Children {
    /// `EDGE_OPA_BIN`.
    pub opa_bin: std::path::PathBuf,
    /// `EDGE_NATS_BIN`.
    pub nats_bin: std::path::PathBuf,
    /// `EDGE_OPA_LOG_LEVEL`; unset follows `RUST_LOG`.
    pub opa_log_level: Option<OpaLogLevel>,
    /// `EDGE_NATS_LOG_LEVEL`; unset follows `RUST_LOG`.
    pub nats_log_level: Option<NatsLogLevel>,
}

/// OPA log levels accepted from `EDGE_OPA_LOG_LEVEL` (CONTRACT §5.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpaLogLevel {
    Debug,
    Info,
    Error,
}

/// NATS log levels accepted from `EDGE_NATS_LOG_LEVEL` (CONTRACT §5.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatsLogLevel {
    Info,
    Debug,
    Trace,
}

/// Offline and stale serving (CONTRACT §5.5).
#[derive(Debug, Clone)]
pub struct Offline {
    /// `PDP_MAX_STALE_SECS`; unset means no limit.
    pub max_stale: Option<Duration>,
    /// `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME`.
    pub allow_unprotected_volume: bool,
    /// `PDP_SIGNUP_RECORD_MAX_AGE_SECS`.
    pub signup_record_max_age: Duration,
}

/// Process-wide log surface (CONTRACT §5.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Json,
}

/// Variables the reference binary reads beyond the documented pages
/// (IMAGE-FOOTPRINT §4). Each field names its variable, so a variable the
/// reference reads is never silently dropped.
#[derive(Debug, Clone, Default)]
pub struct Inventory {
    /// `PDP_DECISION_LOG_TOKEN`.
    pub decision_log_token: Option<Secret>,
    /// `PDP_SIGNUP_FENCED_WAIT_SECS`.
    pub signup_fenced_wait: Option<Duration>,
    /// `PDP_TENANT_ATTRIBUTES_MAX_READ_BYTES`.
    pub tenant_attributes_max_read_bytes: Option<u64>,
    /// `PDP_TENANT_ATTRIBUTES_MAX_ADDED_BYTES`.
    pub tenant_attributes_max_added_bytes: Option<u64>,
    /// `PDP_OPA_BUNDLE_POLLING_MIN_DELAY_SECONDS`.
    pub opa_bundle_polling_min_delay: Option<Duration>,
    /// `PDP_OPA_BUNDLE_POLLING_MAX_DELAY_SECONDS`.
    pub opa_bundle_polling_max_delay: Option<Duration>,
    /// `PDP_OPA_DECISION_LOG_UPLOAD_SIZE_LIMIT`.
    pub opa_decision_log_upload_size_limit: Option<u64>,
    /// `PDP_ROOT_TENANT`.
    pub root_tenant: Option<String>,
    /// `EDGE_METRICS_TOKEN`.
    pub metrics_token: Option<Secret>,
    /// `EDGE_QUERY_LOOPBACK_TOKEN`.
    pub query_loopback_token: Option<Secret>,
    /// `EDGE_OPA_LISTENER_TOKEN`.
    pub opa_listener_token: Option<Secret>,
    /// `EDGE_CHILD_HEALTHY_TIMEOUT_SECS`.
    pub child_healthy_timeout: Option<Duration>,
    /// `EDGE_CHILD_HEALTH_INTERVAL_SECS`.
    pub child_health_interval: Option<Duration>,
    /// `EDGE_CHILD_INITIAL_STARTUP_DELAY_SECS`.
    pub child_initial_startup_delay: Option<Duration>,
    /// `EDGE_CHILD_RESTART_INTERVAL_SECS`.
    pub child_restart_interval: Option<Duration>,
    /// `EDGE_BOOT_READINESS_DEADLINE_SECS`.
    pub boot_readiness_deadline: Option<Duration>,
    /// `EDGE_COLDSTART_REQUEST_TIMEOUT_SECS`.
    pub coldstart_request_timeout: Option<Duration>,
    /// `EDGE_COLDSTART_SUBJECT_BASE`.
    pub coldstart_subject_base: Option<String>,
    /// `EDGE_LEAFZ_POLL_SECS`.
    pub leafz_poll: Option<Duration>,
    /// `EDGE_LEAF_LINK_FAILURE_THRESHOLD`.
    pub leaf_link_failure_threshold: Option<u32>,
    /// `EDGE_GAP_POLL_SECS`.
    pub gap_poll: Option<Duration>,
    /// `EDGE_SOURCE_ACTIVE_THRESHOLD_SECS`.
    pub source_active_threshold: Option<Duration>,
    /// `EDGE_PING_INTERVAL_SECS`.
    pub ping_interval: Option<Duration>,
    /// `EDGE_NATS_PING_MAX`.
    pub nats_ping_max: Option<u32>,
    /// `EDGE_WAL_LOCAL_STREAM`.
    pub wal_local_stream: String,
    /// `EDGE_WAL_DEAD_LETTER_STREAM`.
    pub wal_dead_letter_stream: Option<String>,
    /// `EDGE_WAL_DEAD_LETTER_MAX_MIB`.
    pub wal_dead_letter_max_mib: Option<u64>,
    /// `EDGE_WAL_INFLIGHT_BYTES`.
    pub wal_inflight_bytes: Option<u64>,
    /// `EDGE_KV_LOCAL_BUCKET`.
    pub kv_local_bucket: Option<String>,
    /// `EDGE_SNAP_STREAM`.
    pub snap_stream: String,
    /// `EDGE_SNAP_SUBJECT_BASE`.
    pub snap_subject_base: Option<String>,
    /// `EDGE_SNAP_LOCAL_STREAM`.
    pub snap_local_stream: Option<String>,
    /// `EDGE_POLICY_FILES_BUCKET`.
    pub policy_files_bucket: Option<String>,
    /// `EDGE_POLICY_DATA_BUCKET`.
    pub policy_data_bucket: Option<String>,
    /// `EDGE_BUNDLE_FALLBACK_DELAY_SECS`.
    pub bundle_fallback_delay: Option<Duration>,
    /// `EDGE_BUNDLE_WARN_ON_DEFAULT`.
    pub bundle_warn_on_default: Option<bool>,
    /// `EDGE_HUB_API_PREFIX`.
    pub hub_api_prefix: Option<String>,
    /// `EDGE_DECISION_LOG_CONSOLE`.
    pub decision_log_console: Option<bool>,
    /// `EDGE_DECISION_LOG_INGRESS_URL`.
    pub decision_log_ingress_url: Option<String>,
    /// `EDGE_DECISION_LOG_INGRESS_ROUTE`.
    pub decision_log_ingress_route: Option<String>,
    /// `EDGE_NATS_CREDS_FILE`.
    pub nats_creds_file: Option<std::path::PathBuf>,
    /// `EDGE_OPA_STATUS_PROMETHEUS`.
    pub opa_status_prometheus: Option<bool>,
}

/// The typed process configuration.
#[derive(Debug, Clone)]
pub struct Config {
    pub credentials: Credentials,
    pub storage: Storage,
    pub behavior: Behavior,
    pub children: Children,
    pub offline: Offline,
    pub log_format: LogFormat,
    /// `SURREAL_ROCKSDB_*` names that are set; they do not change the serving
    /// database and are reported as a startup warning (CONTRACT §5.7).
    pub surreal_rocksdb_overrides: Vec<String>,
    pub inventory: Inventory,
    /// Non-fatal findings the operator should see at startup.
    pub warnings: Vec<String>,
}

impl Config {
    /// Reads the process environment over the image-baked defaults.
    pub fn from_env() -> Result<Config, ConfigError> {
        let mut source = ProcessEnv;
        Self::load(&mut source, available_memory_bytes)
    }

    /// Loads the configuration from an arbitrary variable source.
    pub fn load(
        source: &mut dyn VarSource,
        memory_reader: fn() -> Option<u64>,
    ) -> Result<Config, ConfigError> {
        let mut warnings = Vec::new();
        let mut vars = Vars {
            source,
            warnings: &mut warnings,
        };

        let credentials = vars.credentials()?;
        let storage = vars.storage()?;
        let behavior = vars.behavior()?;
        let children = vars.children()?;
        let offline = vars.offline()?;
        let log_format = vars.log_format()?;
        let inventory = vars.inventory()?;
        let surreal_rocksdb_overrides = vars.surreal_rocksdb_overrides();

        if behavior.opa_timeout <= behavior.query_timeout {
            warnings.push(
                "OPA_TIMEOUT_MS should stay above QUERY_DEFAULT_TIMEOUT_MS; a data query \
                 may otherwise consume the whole decision deadline"
                    .to_string(),
            );
        }

        validate(&credentials, &behavior, &offline)?;

        if let Some(available_bytes) = memory_reader() {
            if available_bytes < MEMORY_FLOOR_BYTES {
                return Err(ConfigError::MemoryFloor {
                    available_bytes,
                    floor_bytes: MEMORY_FLOOR_BYTES,
                });
            }
        }

        Ok(Config {
            credentials,
            storage,
            behavior,
            children,
            offline,
            log_format,
            surreal_rocksdb_overrides,
            inventory,
            warnings,
        })
    }
}

struct Vars<'a> {
    source: &'a mut dyn VarSource,
    warnings: &'a mut Vec<String>,
}

impl Vars<'_> {
    fn credentials(&mut self) -> Result<Credentials, ConfigError> {
        let api_key = self.secret("PDP_API_KEY")?;
        let project_api_key = self.secret("PDP_PROJECT_API_KEY")?;
        let org_api_key = self.secret("PDP_ORG_API_KEY")?;
        let active_project = self.string("PDP_ACTIVE_PROJECT")?;
        let active_env = self.string("PDP_ACTIVE_ENV")?;
        let backend_url = self
            .string("PDP_BACKEND_URL")?
            .unwrap_or_else(|| "https://api.permit.io".to_string());
        let control_plane = self.string("PDP_CONTROL_PLANE")?;

        let source = match (&api_key, &project_api_key, &org_api_key) {
            (Some(_), _, _) => {
                if project_api_key.is_some() || org_api_key.is_some() {
                    self.warnings.push(
                        "PDP_API_KEY takes precedence; a project or organization key set \
                         alongside it is not used"
                            .to_string(),
                    );
                }
                CredentialSource::EnvironmentKey
            }
            (None, Some(_), org) => {
                if active_env.is_none() {
                    return Err(ConfigError::Fatal(
                        "PDP_PROJECT_API_KEY requires PDP_ACTIVE_ENV".to_string(),
                    ));
                }
                if org.is_some() {
                    self.warnings.push(
                        "PDP_PROJECT_API_KEY takes precedence; the organization key set \
                         alongside it is not used"
                            .to_string(),
                    );
                }
                CredentialSource::ProjectKey
            }
            (None, None, Some(_)) => {
                if active_project.is_none() || active_env.is_none() {
                    return Err(ConfigError::Fatal(
                        "PDP_ORG_API_KEY requires PDP_ACTIVE_PROJECT and PDP_ACTIVE_ENV"
                            .to_string(),
                    ));
                }
                CredentialSource::OrganizationKey
            }
            (None, None, None) => {
                return Err(ConfigError::Fatal(
                    "no credential found: set PDP_API_KEY, or a project or organization \
                     key with its active scope"
                        .to_string(),
                ));
            }
        };

        Ok(Credentials {
            source,
            api_key,
            project_api_key,
            org_api_key,
            active_project,
            active_env,
            backend_url,
            control_plane,
        })
    }

    fn storage(&mut self) -> Result<Storage, ConfigError> {
        let db_path: std::path::PathBuf = self
            .string("EDGE_DB_PATH")?
            .unwrap_or_else(|| DEFAULT_DB_PATH.to_string())
            .into();
        let data_dir: std::path::PathBuf = self
            .string("EDGE_DATA_DIR")?
            .unwrap_or_else(|| DEFAULT_DATA_DIR.to_string())
            .into();
        let runtime_dir: std::path::PathBuf = self
            .string("PDP_RUNTIME_DIR")?
            .unwrap_or_else(|| DEFAULT_RUNTIME_DIR.to_string())
            .into();
        if !runtime_dir.is_absolute() {
            return Err(ConfigError::Fatal(
                "PDP_RUNTIME_DIR must be an absolute path".to_string(),
            ));
        }
        if runtime_dir.is_symlink() {
            return Err(ConfigError::Fatal(
                "PDP_RUNTIME_DIR must not be a symlink".to_string(),
            ));
        }
        if runtime_dir.starts_with(&data_dir) || runtime_dir.starts_with(&db_path) {
            return Err(ConfigError::Fatal(
                "PDP_RUNTIME_DIR must not live under EDGE_DATA_DIR or EDGE_DB_PATH".to_string(),
            ));
        }
        Ok(Storage {
            db_path,
            data_dir,
            runtime_dir,
            public_port: self.port("EDGE_PUBLIC_PORT", DEFAULT_PUBLIC_PORT)?,
            health_port: self.port("EDGE_HEALTH_PORT", DEFAULT_HEALTH_PORT)?,
            query_port: self.port("EDGE_QUERY_PORT", DEFAULT_QUERY_PORT)?,
            bundle_port: self.port("EDGE_BUNDLE_PORT", DEFAULT_BUNDLE_PORT)?,
            opa_port: self.port("EDGE_OPA_PORT", DEFAULT_OPA_PORT)?,
            nats_client_port: self.port("EDGE_NATS_CLIENT_PORT", DEFAULT_NATS_CLIENT_PORT)?,
            nats_monitor_port: self.port("EDGE_NATS_MONITOR_PORT", DEFAULT_NATS_MONITOR_PORT)?,
        })
    }

    fn behavior(&mut self) -> Result<Behavior, ConfigError> {
        Ok(Behavior {
            log_filter: self
                .string("RUST_LOG")?
                .unwrap_or_else(|| "info".to_string()),
            debug: self.bool("PDP_DEBUG")?,
            opa_timeout: self.duration_ms("OPA_TIMEOUT_MS", 2_000)?,
            query_timeout: self.duration_ms("QUERY_DEFAULT_TIMEOUT_MS", 1_000)?,
            abac_list_timeout: self
                .u64("PDP_ABAC_LIST_TIMEOUT_MS")?
                .map(Duration::from_millis),
            parallelism: self
                .u64("EDGE_PARALLELISM")?
                .unwrap_or(4)
                .try_into()
                .map_err(|_| ConfigError::Fatal("EDGE_PARALLELISM is out of range".to_string()))?,
            decision_log_opt_out: self.bool("EDGE_DECISION_LOG_OPT_OUT")?,
            drain_timeout: self.duration_secs_required("EDGE_DRAIN_TIMEOUT_SECS", 10)?,
            child_termination_timeout: self
                .duration_secs_required("EDGE_CHILD_TERMINATION_TIMEOUT_SECS", 30)?,
            wal_retention_interval: self
                .duration_secs_required("EDGE_WAL_RETENTION_INTERVAL_SECS", 300)?,
            wal_retention_min_age: self
                .duration_secs_required("EDGE_WAL_RETENTION_MIN_AGE_SECS", 3_600)?,
            local_facts_wait_timeout: self.f64("PDP_LOCAL_FACTS_WAIT_TIMEOUT", 10.0)?,
            local_facts_timeout_policy: self
                .string("PDP_LOCAL_FACTS_TIMEOUT_POLICY")?
                .unwrap_or_else(|| "ignore".to_string()),
        })
    }

    fn children(&mut self) -> Result<Children, ConfigError> {
        let opa_log_level = match self.string("EDGE_OPA_LOG_LEVEL")? {
            None => None,
            Some(v) => match v.as_str() {
                "debug" => Some(OpaLogLevel::Debug),
                "info" => Some(OpaLogLevel::Info),
                "error" => Some(OpaLogLevel::Error),
                other => {
                    self.warnings.push(format!(
                        "EDGE_OPA_LOG_LEVEL value {other:?} is not one of debug, info, error; \
                         the child follows RUST_LOG instead"
                    ));
                    None
                }
            },
        };
        let nats_log_level = match self.string("EDGE_NATS_LOG_LEVEL")? {
            None => None,
            Some(v) => match v.as_str() {
                "info" => Some(NatsLogLevel::Info),
                "debug" => Some(NatsLogLevel::Debug),
                "trace" => Some(NatsLogLevel::Trace),
                other => {
                    self.warnings.push(format!(
                        "EDGE_NATS_LOG_LEVEL value {other:?} is not one of info, debug, trace; \
                         the child follows RUST_LOG instead"
                    ));
                    None
                }
            },
        };
        Ok(Children {
            opa_bin: self
                .string("EDGE_OPA_BIN")?
                .unwrap_or_else(|| DEFAULT_OPA_BIN.to_string())
                .into(),
            nats_bin: self
                .string("EDGE_NATS_BIN")?
                .unwrap_or_else(|| DEFAULT_NATS_BIN.to_string())
                .into(),
            opa_log_level,
            nats_log_level,
        })
    }

    fn offline(&mut self) -> Result<Offline, ConfigError> {
        Ok(Offline {
            max_stale: self.duration_secs("PDP_MAX_STALE_SECS", 0)?,
            allow_unprotected_volume: self.bool("PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME")?,
            signup_record_max_age: self
                .duration_secs("PDP_SIGNUP_RECORD_MAX_AGE_SECS", DEFAULT_SIGNUP_RECORD_MAX_AGE_SECS)?
                .unwrap_or_else(|| Duration::from_secs(DEFAULT_SIGNUP_RECORD_MAX_AGE_SECS)),
        })
    }

    fn log_format(&mut self) -> Result<LogFormat, ConfigError> {
        match self.string("EDGE_LOG_FORMAT")? {
            None => Ok(LogFormat::Json),
            Some(v) if v == "json" => Ok(LogFormat::Json),
            Some(v) => {
                self.warnings.push(format!(
                    "EDGE_LOG_FORMAT value {v:?} is not json; the process logs json"
                ));
                Ok(LogFormat::Json)
            }
        }
    }

    fn surreal_rocksdb_overrides(&mut self) -> Vec<String> {
        let mut names: Vec<String> = self
            .source
            .names()
            .into_iter()
            .filter(|k| k.starts_with("SURREAL_ROCKSDB_"))
            .collect();
        names.sort();
        if !names.is_empty() {
            self.warnings.push(format!(
                "SURREAL_ROCKSDB_* variables ({}) do not change the serving database \
                 memory; only the cold-start load step reads them",
                names.join(", ")
            ));
        }
        names
    }

    fn inventory(&mut self) -> Result<Inventory, ConfigError> {
        Ok(Inventory {
            decision_log_token: self.secret("PDP_DECISION_LOG_TOKEN")?,
            signup_fenced_wait: self.duration_secs("PDP_SIGNUP_FENCED_WAIT_SECS", 0)?,
            tenant_attributes_max_read_bytes: self.u64("PDP_TENANT_ATTRIBUTES_MAX_READ_BYTES")?,
            tenant_attributes_max_added_bytes: self.u64("PDP_TENANT_ATTRIBUTES_MAX_ADDED_BYTES")?,
            opa_bundle_polling_min_delay: self
                .u64("PDP_OPA_BUNDLE_POLLING_MIN_DELAY_SECONDS")?
                .map(Duration::from_secs),
            opa_bundle_polling_max_delay: self
                .u64("PDP_OPA_BUNDLE_POLLING_MAX_DELAY_SECONDS")?
                .map(Duration::from_secs),
            opa_decision_log_upload_size_limit: self.u64(
                "PDP_OPA_DECISION_LOG_UPLOAD_SIZE_LIMIT",
            )?,
            root_tenant: self.string("PDP_ROOT_TENANT")?,
            metrics_token: self.secret("EDGE_METRICS_TOKEN")?,
            query_loopback_token: self.secret("EDGE_QUERY_LOOPBACK_TOKEN")?,
            opa_listener_token: self.secret("EDGE_OPA_LISTENER_TOKEN")?,
            child_healthy_timeout: self.duration_secs("EDGE_CHILD_HEALTHY_TIMEOUT_SECS", 0)?,
            child_health_interval: self.duration_secs("EDGE_CHILD_HEALTH_INTERVAL_SECS", 0)?,
            child_initial_startup_delay: self
                .duration_secs("EDGE_CHILD_INITIAL_STARTUP_DELAY_SECS", 0)?,
            child_restart_interval: self.duration_secs("EDGE_CHILD_RESTART_INTERVAL_SECS", 0)?,
            boot_readiness_deadline: self.duration_secs("EDGE_BOOT_READINESS_DEADLINE_SECS", 0)?,
            coldstart_request_timeout: self.duration_secs("EDGE_COLDSTART_REQUEST_TIMEOUT_SECS", 0)?,
            coldstart_subject_base: self.string("EDGE_COLDSTART_SUBJECT_BASE")?,
            leafz_poll: self.duration_secs("EDGE_LEAFZ_POLL_SECS", 0)?,
            leaf_link_failure_threshold: self.u32("EDGE_LEAF_LINK_FAILURE_THRESHOLD")?,
            gap_poll: self.duration_secs("EDGE_GAP_POLL_SECS", 0)?,
            source_active_threshold: self.duration_secs("EDGE_SOURCE_ACTIVE_THRESHOLD_SECS", 0)?,
            ping_interval: self.duration_secs("EDGE_PING_INTERVAL_SECS", 0)?,
            nats_ping_max: self.u32("EDGE_NATS_PING_MAX")?,
            wal_local_stream: self
                .string("EDGE_WAL_LOCAL_STREAM")?
                .unwrap_or_else(|| DEFAULT_WAL_STREAM.to_string()),
            wal_dead_letter_stream: self.string("EDGE_WAL_DEAD_LETTER_STREAM")?,
            wal_dead_letter_max_mib: self.u64("EDGE_WAL_DEAD_LETTER_MAX_MIB")?,
            wal_inflight_bytes: self.u64("EDGE_WAL_INFLIGHT_BYTES")?,
            kv_local_bucket: self.string("EDGE_KV_LOCAL_BUCKET")?,
            snap_stream: self
                .string("EDGE_SNAP_STREAM")?
                .unwrap_or_else(|| DEFAULT_SNAP_STREAM.to_string()),
            snap_subject_base: self.string("EDGE_SNAP_SUBJECT_BASE")?,
            snap_local_stream: self.string("EDGE_SNAP_LOCAL_STREAM")?,
            policy_files_bucket: self.string("EDGE_POLICY_FILES_BUCKET")?,
            policy_data_bucket: self.string("EDGE_POLICY_DATA_BUCKET")?,
            bundle_fallback_delay: self.duration_secs("EDGE_BUNDLE_FALLBACK_DELAY_SECS", 0)?,
            bundle_warn_on_default: self.bool_option("EDGE_BUNDLE_WARN_ON_DEFAULT")?,
            hub_api_prefix: self.string("EDGE_HUB_API_PREFIX")?,
            decision_log_console: self.bool_option("EDGE_DECISION_LOG_CONSOLE")?,
            decision_log_ingress_url: self.string("EDGE_DECISION_LOG_INGRESS_URL")?,
            decision_log_ingress_route: self.string("EDGE_DECISION_LOG_INGRESS_ROUTE")?,
            nats_creds_file: self
                .string("EDGE_NATS_CREDS_FILE")?
                .map(std::path::PathBuf::from),
            opa_status_prometheus: self.bool_option("EDGE_OPA_STATUS_PROMETHEUS")?,
        })
    }

    fn string(&mut self, name: &str) -> Result<Option<String>, ConfigError> {
        match self.source.get(name) {
            None => Ok(None),
            Some(v) if v.is_empty() => Ok(None),
            Some(v) => Ok(Some(v)),
        }
    }

    fn secret(&mut self, name: &str) -> Result<Option<Secret>, ConfigError> {
        self.string(name).map(|v| v.map(Secret::from))
    }

    fn bool(&mut self, name: &str) -> Result<bool, ConfigError> {
        match self.string(name)? {
            None => Ok(false),
            Some(v) if v == "true" => Ok(true),
            Some(v) if v == "false" => Ok(false),
            Some(v) => Err(ConfigError::Fatal(format!(
                "{name} must be true or false, got {v:?}"
            ))),
        }
    }

    fn bool_option(&mut self, name: &str) -> Result<Option<bool>, ConfigError> {
        match self.string(name)? {
            None => Ok(None),
            Some(v) if v == "true" => Ok(Some(true)),
            Some(v) if v == "false" => Ok(Some(false)),
            Some(v) => Err(ConfigError::Fatal(format!(
                "{name} must be true or false, got {v:?}"
            ))),
        }
    }

    fn u64(&mut self, name: &str) -> Result<Option<u64>, ConfigError> {
        match self.string(name)? {
            None => Ok(None),
            Some(v) => v.parse().map(Some).map_err(|_| {
                ConfigError::Fatal(format!(
                    "{name} must be a non-negative integer, got {v:?}"
                ))
            }),
        }
    }

    fn u32(&mut self, name: &str) -> Result<Option<u32>, ConfigError> {
        match self.string(name)? {
            None => Ok(None),
            Some(v) => v.parse().map(Some).map_err(|_| {
                ConfigError::Fatal(format!(
                    "{name} must be an integer up to 4294967295, got {v:?}"
                ))
            }),
        }
    }

    fn f64(&mut self, name: &str, default: f64) -> Result<f64, ConfigError> {
        match self.string(name)? {
            None => Ok(default),
            Some(v) => v.parse()
                .map_err(|_| ConfigError::Fatal(format!("{name} must be a number, got {v:?}"))),
        }
    }

    fn duration_secs(
        &mut self,
        name: &str,
        default: u64,
    ) -> Result<Option<Duration>, ConfigError> {
        match self.u64(name)? {
            None if default == 0 => Ok(None),
            None => Ok(Some(Duration::from_secs(default))),
            Some(secs) => Ok(Some(Duration::from_secs(secs))),
        }
    }

    fn duration_secs_required(&mut self, name: &str, default: u64) -> Result<Duration, ConfigError> {
        Ok(self.duration_secs(name, default)?.unwrap_or_else(|| Duration::from_secs(default)))
    }

    fn duration_ms(&mut self, name: &str, default: u64) -> Result<Duration, ConfigError> {
        Ok(Duration::from_millis(self.u64(name)?.unwrap_or(default)))
    }

    fn port(&mut self, name: &str, default: u16) -> Result<u16, ConfigError> {
        match self.u64(name)? {
            None => Ok(default),
            Some(v) => u16::try_from(v).map_err(|_| {
                ConfigError::Fatal(format!(
                    "{name} must be a port number up to 65535, got {v}"
                ))
            }),
        }
    }
}

#[cfg(test)]
mod tests;
