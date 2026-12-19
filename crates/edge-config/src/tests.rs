//! Hermetic tests for the environment parsing and the fatal validations.

use std::time::Duration;

use crate::{Config, ConfigError, CredentialSource, EnvMap, MEMORY_FLOOR_BYTES};

fn source(vars: &[(&str, &str)]) -> EnvMap {
    let mut map = EnvMap::default();
    for (k, v) in vars {
        map.0.insert((*k).to_string(), (*v).to_string());
    }
    map
}

fn all_memory() -> Option<u64> {
    Some(8 * 1024 * 1024 * 1024)
}

fn load_ok(vars: &[(&str, &str)]) -> Config {
    let mut src = source(vars);
    Config::load(&mut src, all_memory).expect("configuration should load")
}

fn load_err(vars: &[(&str, &str)]) -> ConfigError {
    let mut src = source(vars);
    match Config::load(&mut src, all_memory) {
        Err(e) => e,
        Ok(_) => panic!("configuration should fail"),
    }
}

#[test]
fn image_baked_defaults_form_the_base_layer() {
    let cfg = load_ok(&[("PDP_API_KEY", "k")]);
    assert_eq!(cfg.storage.public_port, 7000);
    assert_eq!(cfg.storage.health_port, 7001);
    assert_eq!(cfg.storage.query_port, 7002);
    assert_eq!(cfg.storage.bundle_port, 7003);
    assert_eq!(cfg.storage.opa_port, 8181);
    assert_eq!(cfg.storage.nats_client_port, 4222);
    assert_eq!(cfg.storage.nats_monitor_port, 8222);
    assert_eq!(cfg.children.opa_bin, std::path::PathBuf::from("/usr/local/bin/opa"));
    assert_eq!(
        cfg.children.nats_bin,
        std::path::PathBuf::from("/usr/local/bin/nats-server")
    );
    assert_eq!(cfg.log_format, crate::LogFormat::Json);
    assert_eq!(cfg.offline.signup_record_max_age, Duration::from_secs(604_800));
    assert_eq!(cfg.behavior.opa_timeout, Duration::from_millis(2_000));
    assert_eq!(cfg.behavior.query_timeout, Duration::from_millis(1_000));
    assert_eq!(cfg.behavior.local_facts_timeout_policy, "ignore");
}

#[test]
fn operator_environment_overrides_the_base_layer() {
    let cfg = load_ok(&[
        ("PDP_API_KEY", "k"),
        ("EDGE_PUBLIC_PORT", "17000"),
        ("EDGE_OPA_BIN", "/opt/opa"),
        ("OPA_TIMEOUT_MS", "3000"),
        ("EDGE_NATS_CLIENT_PORT", "14222"),
    ]);
    assert_eq!(cfg.storage.public_port, 17000);
    assert_eq!(cfg.children.opa_bin, std::path::PathBuf::from("/opt/opa"));
    assert_eq!(cfg.behavior.opa_timeout, Duration::from_millis(3_000));
    assert_eq!(cfg.storage.nats_client_port, 14222);
}

#[test]
fn api_key_wins_over_the_other_keys_with_a_warning() {
    let cfg = load_ok(&[
        ("PDP_API_KEY", "env"),
        ("PDP_PROJECT_API_KEY", "proj"),
        ("PDP_ACTIVE_ENV", "default"),
        ("PDP_ORG_API_KEY", "org"),
        ("PDP_ACTIVE_PROJECT", "p"),
    ]);
    assert_eq!(cfg.credentials.source, CredentialSource::EnvironmentKey);
    assert!(cfg
        .warnings
        .iter()
        .any(|w| w.contains("PDP_API_KEY takes precedence")));
}

#[test]
fn a_project_key_requires_the_active_environment() {
    let err = load_err(&[("PDP_PROJECT_API_KEY", "proj")]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("PDP_ACTIVE_ENV")));
}

#[test]
fn an_org_key_requires_project_and_environment() {
    let err = load_err(&[("PDP_ORG_API_KEY", "org"), ("PDP_ACTIVE_ENV", "default")]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("PDP_ACTIVE_PROJECT")));
}

#[test]
fn a_project_key_beats_an_org_key() {
    let cfg = load_ok(&[
        ("PDP_PROJECT_API_KEY", "proj"),
        ("PDP_ACTIVE_ENV", "default"),
        ("PDP_ORG_API_KEY", "org"),
        ("PDP_ACTIVE_PROJECT", "p"),
    ]);
    assert_eq!(cfg.credentials.source, CredentialSource::ProjectKey);
}

#[test]
fn no_credential_at_all_is_fatal() {
    let err = load_err(&[]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("no credential found")));
}

#[test]
fn a_non_https_backend_url_is_fatal() {
    let err = load_err(&[("PDP_API_KEY", "k"), ("PDP_BACKEND_URL", "http://api.permit.io")]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("https")));
}

#[test]
fn http_to_loopback_stays_valid() {
    let cfg = load_ok(&[
        ("PDP_API_KEY", "k"),
        ("PDP_BACKEND_URL", "http://127.0.0.1:9000"),
    ]);
    assert_eq!(cfg.credentials.backend_url, "http://127.0.0.1:9000");
}

#[test]
fn zero_stale_limit_is_fatal_but_one_passes() {
    let err = load_err(&[("PDP_API_KEY", "k"), ("PDP_MAX_STALE_SECS", "0")]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("PDP_MAX_STALE_SECS")));
    let cfg = load_ok(&[("PDP_API_KEY", "k"), ("PDP_MAX_STALE_SECS", "1")]);
    assert_eq!(cfg.offline.max_stale, Some(Duration::from_secs(1)));
}

#[test]
fn zero_signup_record_max_age_is_fatal() {
    let err = load_err(&[("PDP_API_KEY", "k"), ("PDP_SIGNUP_RECORD_MAX_AGE_SECS", "0")]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("PDP_SIGNUP_RECORD_MAX_AGE_SECS")));
}

#[test]
fn a_non_numeric_wait_timeout_is_fatal() {
    let err = load_err(&[("PDP_API_KEY", "k"), ("PDP_LOCAL_FACTS_WAIT_TIMEOUT", "abc")]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("PDP_LOCAL_FACTS_WAIT_TIMEOUT")));
}

#[test]
fn a_timeout_policy_other_than_ignore_is_fatal() {
    let err = load_err(&[("PDP_API_KEY", "k"), ("PDP_LOCAL_FACTS_TIMEOUT_POLICY", "fail")]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("PDP_LOCAL_FACTS_TIMEOUT_POLICY")));
}

#[test]
fn a_memory_below_the_floor_fails_with_the_memory_floor_error() {
    fn tiny() -> Option<u64> {
        Some(MEMORY_FLOOR_BYTES - 1)
    }
    let mut src = source(&[("PDP_API_KEY", "k")]);
    match Config::load(&mut src, tiny) {
        Err(ConfigError::MemoryFloor {
            available_bytes,
            floor_bytes,
        }) => {
            assert_eq!(available_bytes, MEMORY_FLOOR_BYTES - 1);
            assert_eq!(floor_bytes, MEMORY_FLOOR_BYTES);
        }
        other => panic!("expected the memory floor error, got {other:?}"),
    }
}

#[test]
fn a_malformed_boolean_is_fatal() {
    let err = load_err(&[("PDP_API_KEY", "k"), ("PDP_DEBUG", "yes")]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("PDP_DEBUG")));
}

#[test]
fn a_malformed_port_is_fatal() {
    let err = load_err(&[("PDP_API_KEY", "k"), ("EDGE_PUBLIC_PORT", "70000")]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("EDGE_PUBLIC_PORT")));
}

#[test]
fn a_runtime_dir_under_the_data_dir_is_fatal() {
    let err = load_err(&[
        ("PDP_API_KEY", "k"),
        ("PDP_RUNTIME_DIR", "/var/lib/edge-pdp/creds"),
    ]);
    assert!(matches!(err, ConfigError::Fatal(m) if m.contains("PDP_RUNTIME_DIR")));
}

#[test]
fn surreal_rocksdb_variables_warn_without_failing() {
    let cfg = load_ok(&[
        ("PDP_API_KEY", "k"),
        ("SURREAL_ROCKSDB_BLOCK_CACHE_SIZE", "1"),
        ("PDP_MAX_STALE_SECS", "5"),
    ]);
    assert_eq!(cfg.surreal_rocksdb_overrides, vec!["SURREAL_ROCKSDB_BLOCK_CACHE_SIZE".to_string()]);
    assert!(cfg.warnings.iter().any(|w| w.contains("SURREAL_ROCKSDB_")));
}

#[test]
fn an_opa_timeout_at_or_below_the_query_timeout_warns() {
    let cfg = load_ok(&[
        ("PDP_API_KEY", "k"),
        ("OPA_TIMEOUT_MS", "1000"),
        ("QUERY_DEFAULT_TIMEOUT_MS", "1000"),
    ]);
    assert!(cfg.warnings.iter().any(|w| w.contains("OPA_TIMEOUT_MS")));
}

#[test]
fn secrets_never_leak_into_the_warning_channel() {
    let cfg = load_ok(&[
        ("PDP_API_KEY", "super-secret-env-key"),
        ("PDP_PROJECT_API_KEY", "super-secret-project-key"),
        ("PDP_ACTIVE_ENV", "default"),
    ]);
    let dumped = format!("{cfg:?}");
    assert!(!dumped.contains("super-secret-env-key"));
    assert!(!dumped.contains("super-secret-project-key"));
}
