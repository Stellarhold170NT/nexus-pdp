//! What the policy engine child starts from: its configuration, the rule
//! that guards its API, and the per-boot credentials between the two.
//!
//! The engine loads two bundles from the bundle loopback. The policy is
//! the archive of the control plane, byte for byte. The policy data (the
//! role and resource schema) is an archive this process builds, mounted at
//! `data.data`, where the policy of an edge reads it (`PDP_RUNTIME=edge`).
//! The engine needs no NATS link this way: it starts and restarts from
//! what this process holds, whether or not the control plane is there.
//!
//! No credential is ever an argument of the child. The files lie in the
//! runtime directory, readable by their owner only.

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use edge_config::{Config, Secret};
use edge_supervisor::ChildSpec;
use sha2::{Digest, Sha256};

/// The engine's name of the control plane's policy bundle.
pub const POLICY_BUNDLE: &str = "policy";
/// The engine's name of the policy-data bundle.
pub const DATA_BUNDLE: &str = "policy_data";

/// How long the engine asks the loopback to hold a poll.
const LONG_POLL_SECS: u64 = 30;

/// Fills in the credentials the configuration leaves unset: the bearer the
/// engine presents to the query loopback, and the bearer it asks for
/// itself. They live as long as this process.
pub fn ensure_credentials(config: &mut Config) {
    let inventory = &mut config.inventory;
    for token in [
        &mut inventory.query_loopback_token,
        &mut inventory.opa_listener_token,
    ] {
        token.get_or_insert_with(random_token);
    }
}

fn random_token() -> Secret {
    Secret::from(hex(&rand::random::<[u8; 32]>()))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

/// The engine child: [`ChildSpec::opa`] with its configuration and its API
/// guard, both written anew for this boot.
///
/// # Errors
/// Returns the error of a file that cannot be written, or an error when
/// [`ensure_credentials`] was not called before.
pub fn child_spec(config: &Config) -> std::io::Result<ChildSpec> {
    let inventory = &config.inventory;
    let (Some(query_token), Some(listener_token)) =
        (&inventory.query_loopback_token, &inventory.opa_listener_token)
    else {
        return Err(std::io::Error::other("the engine credentials are not set"));
    };
    let dir = config.storage.runtime_dir.join("engine");
    std::fs::create_dir_all(&dir)?;
    let settings = write_private(
        &dir.join("config.json"),
        engine_config(config, query_token).to_string().as_bytes(),
    )?;
    let guard = write_private(&dir.join("authz.rego"), api_guard(listener_token).as_bytes())?;
    let mut spec = ChildSpec::opa(config);
    spec.args.extend([
        "--authentication=token".to_string(),
        "--authorization=basic".to_string(),
        "--config-file".to_string(),
        settings.display().to_string(),
        guard.display().to_string(),
    ]);
    Ok(spec)
}

/// Picks an available loopback port for the isolated `user_permissions` OPA.
///
/// # Errors
/// Returns the bind error if no loopback port can be reserved.
pub fn pick_loopback_port() -> std::io::Result<u16> {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
    Ok(listener.local_addr()?.port())
}

/// Builds the isolated OPA child spec on `port` sharing the primary engine's
/// config and authz guard (ADR-011).
///
/// # Errors
/// Returns the error of [`child_spec`].
pub fn isolated_child_spec(config: &Config, port: u16) -> std::io::Result<ChildSpec> {
    let mut spec = child_spec(config)?;
    if let Some(pos) = spec.args.iter().position(|a| a == "--addr") {
        if let Some(slot) = spec.args.get_mut(pos + 1) {
            *slot = format!("127.0.0.1:{port}");
        }
    }
    spec.probe = None;
    spec.ready = None;
    Ok(spec)
}

/// Runs the isolated `user_permissions` OPA child independently of the primary
/// supervisor (ADR-011). A crash in `permitio.query_engine.all_user_roles`
/// restarts only this child and never affects the primary OPA or readiness.
pub async fn supervise_isolated_opa(
    spec: ChildSpec,
    mut closing: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        if *closing.borrow_and_update() {
            return;
        }
        let mut cmd = tokio::process::Command::new(&spec.program);
        cmd.args(&spec.args)
            .envs(spec.env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true);
        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(err) => {
                tracing::warn!(error = %err, "isolated OPA failed to spawn; retrying");
                let _ = tokio::time::timeout(Duration::from_millis(500), closing.changed()).await;
                continue;
            }
        };
        tokio::select! {
            status = child.wait() => {
                if *closing.borrow_and_update() {
                    return;
                }
                tracing::warn!(?status, "isolated user_permissions OPA exited; restarting");
                let _ = tokio::time::timeout(Duration::from_millis(200), closing.changed()).await;
            }
            _ = closing.changed() => {
                if *closing.borrow_and_update() {
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    return;
                }
            }
        }
    }
}

fn engine_config(config: &Config, query_token: &Secret) -> serde_json::Value {
    let whole_secs = |delay: Option<Duration>, default: u64| {
        delay.map_or(default, |delay| delay.as_secs().max(1))
    };
    let min = whole_secs(config.inventory.opa_bundle_polling_min_delay, 1);
    let max = whole_secs(config.inventory.opa_bundle_polling_max_delay, 2).max(min);
    let bundle = |resource: &str| {
        serde_json::json!({
            "service": "bundle_loopback",
            "resource": resource,
            "polling": {
                "min_delay_seconds": min,
                "max_delay_seconds": max,
                "long_polling_timeout_seconds": LONG_POLL_SECS,
            },
        })
    };
    serde_json::json!({
        "services": {
            "bundle_loopback": {
                "url": format!("http://127.0.0.1:{}", config.storage.bundle_port),
            },
        },
        "bundles": {
            POLICY_BUNDLE: bundle("bundle"),
            DATA_BUNDLE: bundle("policy-data/bundle"),
        },
        // The status API tells why a bundle was not activated. With neither
        // of the two sinks set it would post its reports to the loopback.
        "status": { "console": false, "prometheus": true },
        "plugins": {
            "permitio": {
                "query_engine": {
                    "enabled": true,
                    "base_url": format!("http://127.0.0.1:{}", config.storage.query_port),
                    "health_endpoint": "/health",
                    "auth_token": query_token.expose(),
                },
            },
        },
    })
}

/// The guard of the engine's API. Only the health route is open. Its
/// configuration route would show the credential of the query loopback, so
/// it answers nobody. A decision is refused until both bundles are active:
/// a freshly started engine must not pass an unloaded policy for a denial.
/// The file holds a digest, not the bearer.
fn api_guard(listener_token: &Secret) -> String {
    format!(
        r#"package system.authz

default allow := false

allow if {{
	input.method == "GET"
	input.path == ["health"]
}}

known if crypto.sha256(input.identity) == "{digest}"

allow if {{
	known
	input.method == "GET"
	input.path in [["v1", "status"], ["v1", "data", "system", "bundles"]]
}}

allow if {{
	known
	input.method == "POST"
	array.slice(input.path, 0, 3) == ["v1", "data", "permit"]
	data.system.bundles.{POLICY_BUNDLE}.etag
	data.system.bundles.{DATA_BUNDLE}.etag
}}
"#,
        digest = hex(&Sha256::digest(listener_token.expose())),
    )
}

/// Writes a file only its owner can read and returns its path. The bytes
/// go to a new file that then takes the name, so neither the permissions
/// nor the target of a file left there before matter.
pub fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<PathBuf> {
    let fresh = path.with_extension("tmp");
    match std::fs::remove_file(&fresh) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&fresh)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&fresh, path)?;
    Ok(path.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(vars: &[(&str, &str)]) -> Config {
        let mut env = edge_config::EnvMap::default();
        env.0.insert("PDP_API_KEY".to_string(), "k".to_string());
        for (name, value) in vars {
            env.0.insert((*name).to_string(), (*value).to_string());
        }
        Config::load(&mut env, || Some(8 * 1024 * 1024 * 1024)).unwrap()
    }

    #[test]
    fn unset_credentials_are_generated_and_set_ones_kept() {
        let mut one = config(&[("EDGE_QUERY_LOOPBACK_TOKEN", "mine")]);
        ensure_credentials(&mut one);
        assert_eq!(one.inventory.query_loopback_token.unwrap().expose(), "mine");
        let generated = one.inventory.opa_listener_token.unwrap();
        assert_eq!(generated.expose().len(), 64);
        let mut two = config(&[]);
        ensure_credentials(&mut two);
        assert_ne!(two.inventory.opa_listener_token.unwrap(), generated);
    }

    #[test]
    fn the_child_gets_no_credential_as_an_argument() {
        let dir = std::env::temp_dir().join(format!("edge-pdp-engine-{}", std::process::id()));
        let mut config = config(&[("PDP_RUNTIME_DIR", dir.to_str().unwrap())]);
        assert!(child_spec(&config).is_err());
        ensure_credentials(&mut config);
        let spec = child_spec(&config).unwrap();
        let query = config.inventory.query_loopback_token.clone().unwrap();
        let listener = config.inventory.opa_listener_token.clone().unwrap();
        let settings = std::fs::read_to_string(dir.join("engine/config.json")).unwrap();
        let guard = std::fs::read_to_string(dir.join("engine/authz.rego")).unwrap();
        assert!(settings.contains(query.expose()));
        for secret in [&query, &listener] {
            assert!(!spec.args.iter().any(|arg| arg.contains(secret.expose())));
            assert!(!spec.env.iter().any(|(_, value)| value.contains(secret.expose())));
            assert!(!guard.contains(secret.expose()));
        }
        assert!(!settings.contains(listener.expose()));
        #[cfg(unix)]
        for file in ["config.json", "authz.rego"] {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(dir.join("engine").join(file)).unwrap().permissions();
            assert_eq!(mode.mode() & 0o777, 0o600, "{file}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_polling_delays_follow_the_configuration() {
        let config = config(&[
            ("PDP_OPA_BUNDLE_POLLING_MIN_DELAY_SECONDS", "4"),
            ("PDP_OPA_BUNDLE_POLLING_MAX_DELAY_SECONDS", "3"),
        ]);
        let settings = engine_config(&config, &Secret::from("t".to_string()));
        for bundle in [POLICY_BUNDLE, DATA_BUNDLE] {
            let polling = &settings["bundles"][bundle]["polling"];
            assert_eq!(polling["min_delay_seconds"], 4);
            assert_eq!(polling["max_delay_seconds"], 4);
        }
    }
}
