//! The startup-fatal validations of ADR-004.

use std::time::Duration;

use crate::{Behavior, ConfigError, Credentials, Offline};

/// Applies every documented fatal validation in ADR-004 order:
///
/// 1. `PDP_BACKEND_URL` must be https, except localhost and loopback.
/// 2. `PDP_MAX_STALE_SECS` and `PDP_SIGNUP_RECORD_MAX_AGE_SECS` must be at
///    least 1 when set; `0` fails startup.
/// 3. A non-numeric `PDP_LOCAL_FACTS_WAIT_TIMEOUT` or a policy other than
///    `ignore` stops startup.
/// 4. The memory floor below 2304 MiB is checked by the caller, which maps it
///    to exit code 78.
pub fn validate(
    credentials: &Credentials,
    behavior: &Behavior,
    offline: &Offline,
) -> Result<(), ConfigError> {
    validate_backend_url(&credentials.backend_url)?;
    validate_min_one("PDP_MAX_STALE_SECS", offline.max_stale)?;
    validate_min_one("PDP_SIGNUP_RECORD_MAX_AGE_SECS", Some(offline.signup_record_max_age))?;
    if behavior.local_facts_timeout_policy != "ignore" {
        return Err(ConfigError::Fatal(format!(
            "PDP_LOCAL_FACTS_TIMEOUT_POLICY must be \"ignore\", got {:?}",
            behavior.local_facts_timeout_policy
        )));
    }
    Ok(())
}

fn validate_backend_url(url: &str) -> Result<(), ConfigError> {
    let (scheme, rest) = url.split_once("://").ok_or_else(|| {
        ConfigError::Fatal(format!(
            "PDP_BACKEND_URL must be an absolute URL with a scheme, got {url:?}"
        ))
    })?;
    let host = extract_host(rest);
    let local = host == "localhost"
        || host.starts_with("127.")
        || host == "::1"
        || host == "[::1]"
        || host == "[::ffff:127.0.0.1]";
    if scheme.eq_ignore_ascii_case("https") || local {
        Ok(())
    } else {
        Err(ConfigError::Fatal(format!(
            "PDP_BACKEND_URL must use https except for localhost and loopback, got {url:?}"
        )))
    }
}

fn extract_host(rest: &str) -> String {
    let after_authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if let Some((_, tail)) = after_authority.split_once('[') {
        if let Some((host, _)) = tail.split_once(']') {
            return format!("[{host}]").to_ascii_lowercase();
        }
    }
    after_authority
        .split(':')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase()
}

fn validate_min_one(name: &str, value: Option<Duration>) -> Result<(), ConfigError> {
    match value {
        None => Ok(()),
        Some(v) if v.is_zero() => Err(ConfigError::Fatal(format!(
            "{name} must be at least 1 when set; 0 fails startup"
        ))),
        Some(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn credentials(url: &str) -> Credentials {
        Credentials {
            source: crate::CredentialSource::EnvironmentKey,
            api_key: Some(crate::Secret::from("k".to_string())),
            project_api_key: None,
            org_api_key: None,
            active_project: None,
            active_env: None,
            backend_url: url.to_string(),
            control_plane: None,
        }
    }

    fn behavior() -> Behavior {
        Behavior {
            log_filter: "info".to_string(),
            debug: false,
            opa_timeout: Duration::from_millis(2_000),
            query_timeout: Duration::from_millis(1_000),
            abac_list_timeout: None,
            parallelism: 4,
            decision_log_opt_out: false,
            drain_timeout: Duration::from_secs(10),
            child_termination_timeout: Duration::from_secs(30),
            wal_retention_interval: Duration::from_secs(300),
            wal_retention_min_age: Duration::from_secs(3_600),
            local_facts_wait_timeout: 10.0,
            local_facts_timeout_policy: "ignore".to_string(),
        }
    }

    fn offline(max_stale: Option<Duration>) -> Offline {
        Offline {
            max_stale,
            allow_unprotected_volume: false,
            signup_record_max_age: Duration::from_secs(604_800),
        }
    }

    #[test]
    fn https_backend_url_passes() {
        assert!(validate(&credentials("https://api.permit.io"), &behavior(), &offline(None)).is_ok());
    }

    #[test]
    fn http_is_fatal_except_localhost_and_loopback() {
        assert!(validate(&credentials("http://api.permit.io"), &behavior(), &offline(None)).is_err());
        assert!(validate(&credentials("http://localhost:9000"), &behavior(), &offline(None)).is_ok());
        assert!(validate(&credentials("http://127.0.0.1:9000"), &behavior(), &offline(None)).is_ok());
        assert!(validate(&credentials("http://[::1]:9000"), &behavior(), &offline(None)).is_ok());
    }

    #[test]
    fn a_url_without_a_scheme_is_fatal() {
        assert!(validate(&credentials("api.permit.io"), &behavior(), &offline(None)).is_err());
    }

    #[test]
    fn zero_stale_and_signup_limits_are_fatal() {
        assert!(validate(&credentials("https://api.permit.io"), &behavior(), &offline(Some(Duration::ZERO))).is_err());
        assert!(validate(&credentials("https://api.permit.io"), &behavior(), &offline(Some(Duration::from_secs(1)))).is_ok());
        let mut off = offline(None);
        off.signup_record_max_age = Duration::ZERO;
        assert!(validate(&credentials("https://api.permit.io"), &behavior(), &off).is_err());
    }

    #[test]
    fn a_non_ignore_timeout_policy_is_fatal() {
        let mut b = behavior();
        b.local_facts_timeout_policy = "fail".to_string();
        assert!(validate(&credentials("https://api.permit.io"), &b, &offline(None)).is_err());
        b.local_facts_timeout_policy = "IGNORE".to_string();
        assert!(validate(&credentials("https://api.permit.io"), &b, &offline(None)).is_err());
    }
}
