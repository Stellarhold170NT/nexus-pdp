//! Translation from the configuration to concrete child specifications.

use edge_config::{Config, NatsLogLevel, OpaLogLevel};
use edge_health::Component;

use crate::HealthProbe;

/// One supervised child: the program to run, its arguments, and the
/// optional HTTP probe the monitor loop watches.
#[derive(Debug, Clone)]
pub struct ChildSpec {
    pub component: Component,
    pub program: std::path::PathBuf,
    pub args: Vec<String>,
    /// Variables of the child's environment, on top of the inherited one.
    /// The configuration of this process (`PDP_*`, `EDGE_*`) is not
    /// inherited: it carries credentials no child needs.
    pub env: Vec<(String, String)>,
    pub probe: Option<HealthProbe>,
    /// Answers 200 once the child can do its work. Until then the
    /// component reads down, and the child is left running. `None` takes
    /// a started child for a ready one.
    pub ready: Option<HealthProbe>,
}

/// The engine is ready once every bundle is active. The two plug-ins of
/// the vendor build that follow the control plane do not count: an edge
/// serves without it.
const OPA_READY: &str = "/health?bundles&plugins&exclude-plugin=nats&exclude-plugin=permitio";

impl ChildSpec {
    /// The OPA child: the policy engine on loopback
    /// (CONTRACT §1, IMAGE-FOOTPRINT §5: the binary dials
    /// `http://127.0.0.1:8181`). `PDP_RUNTIME=edge` is what makes the
    /// policy read its data from the engine's own memory. The wiring adds
    /// the configuration file that names the bundles.
    pub fn opa(config: &Config) -> ChildSpec {
        let mut args = vec![
            "run".to_string(),
            "--server".to_string(),
            "--addr".to_string(),
            format!("127.0.0.1:{}", config.storage.opa_port),
        ];
        if let Some(level) = config.children.opa_log_level {
            args.push("--log-level".to_string());
            args.push(opa_level(level).to_string());
        }
        ChildSpec {
            component: Component::Opa,
            program: config.children.opa_bin.clone(),
            args,
            env: vec![("PDP_RUNTIME".to_string(), "edge".to_string())],
            probe: Some(HealthProbe::loopback(
                config.storage.opa_port,
                "/health",
            )),
            ready: Some(HealthProbe::loopback(config.storage.opa_port, OPA_READY)),
        }
    }

    /// The NATS leaf child: client and monitoring ports on loopback
    /// (CONTRACT §1); the hub link configuration arrives with the sync
    /// path, which owns the leaf credentials.
    pub fn nats(config: &Config) -> ChildSpec {
        let mut args = vec![
            "--addr".to_string(),
            "127.0.0.1".to_string(),
            "--port".to_string(),
            config.storage.nats_client_port.to_string(),
            "--http_port".to_string(),
            config.storage.nats_monitor_port.to_string(),
        ];
        if let Some(level) = config.children.nats_log_level {
            args.push("--log_level".to_string());
            args.push(nats_level(level).to_string());
        }
        if let Some(creds) = config.inventory.nats_creds_file.as_ref() {
            args.push("--creds".to_string());
            args.push(creds.display().to_string());
        }
        ChildSpec {
            component: Component::NatsLeaf,
            program: config.children.nats_bin.clone(),
            args,
            env: Vec::new(),
            probe: Some(HealthProbe::loopback(
                config.storage.nats_monitor_port,
                "/healthz",
            )),
            ready: None,
        }
    }
}

fn opa_level(level: OpaLogLevel) -> &'static str {
    match level {
        OpaLogLevel::Debug => "debug",
        OpaLogLevel::Info => "info",
        OpaLogLevel::Error => "error",
    }
}

fn nats_level(level: NatsLogLevel) -> &'static str {
    match level {
        NatsLogLevel::Info => "info",
        NatsLogLevel::Debug => "debug",
        NatsLogLevel::Trace => "trace",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        let mut vars = edge_config::EnvMap::default();
        vars.0.insert("PDP_API_KEY".to_string(), "k".to_string());
        Config::load(&mut vars, || Some(8 * 1024 * 1024 * 1024)).unwrap()
    }

    #[test]
    fn opa_spec_runs_in_server_mode_on_loopback_with_a_probe() {
        let cfg = config();
        let spec = ChildSpec::opa(&cfg);
        assert_eq!(spec.component, Component::Opa);
        assert!(spec.args.contains(&"--server".to_string()));
        assert!(spec
            .args
            .windows(2)
            .any(|w| w[0] == "--addr" && w[1] == "127.0.0.1:8181"));
        let probe = spec.probe.unwrap();
        assert_eq!(probe.port, 8181);
        assert_eq!(probe.path, "/health");
        assert_eq!(probe.host, "127.0.0.1");
        // Alive is not ready: that takes the bundles.
        let ready = spec.ready.unwrap();
        assert_eq!(ready.port, 8181);
        assert!(ready.path.starts_with("/health?bundles&"));
        assert_eq!(spec.env, [("PDP_RUNTIME".to_string(), "edge".to_string())]);
    }

    #[test]
    fn nats_spec_binds_loopback_client_and_monitor_ports() {
        let cfg = config();
        let spec = ChildSpec::nats(&cfg);
        assert_eq!(spec.component, Component::NatsLeaf);
        assert!(spec
            .args
            .windows(2)
            .any(|w| w[0] == "--addr" && w[1] == "127.0.0.1"));
        assert!(spec
            .args
            .windows(2)
            .any(|w| w[0] == "--port" && w[1] == "4222"));
        assert!(spec
            .args
            .windows(2)
            .any(|w| w[0] == "--http_port" && w[1] == "8222"));
        let probe = spec.probe.unwrap();
        assert_eq!(probe.port, 8222);
        assert_eq!(probe.path, "/healthz");
    }

    #[test]
    fn child_log_levels_translate_to_their_flags() {
        let mut vars = edge_config::EnvMap::default();
        vars.0.insert("PDP_API_KEY".to_string(), "k".to_string());
        vars.0.insert("EDGE_OPA_LOG_LEVEL".to_string(), "debug".to_string());
        vars.0.insert("EDGE_NATS_LOG_LEVEL".to_string(), "trace".to_string());
        let cfg = Config::load(&mut vars, || Some(8 * 1024 * 1024 * 1024)).unwrap();
        let opa = ChildSpec::opa(&cfg);
        assert!(opa.args.windows(2).any(|w| w[0] == "--log-level" && w[1] == "debug"));
        let nats = ChildSpec::nats(&cfg);
        assert!(nats.args.windows(2).any(|w| w[0] == "--log_level" && w[1] == "trace"));
    }
}
