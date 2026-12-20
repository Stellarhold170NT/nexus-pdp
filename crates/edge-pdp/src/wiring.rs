//! Wiring for the authentication surface (CONTRACT §2, ARCH-BLUEPRINT §3).
//!
//! `edge-pdp` carries no logic beyond wiring: this module adapts the Nexus
//! PDP API key loaded by `edge-config` into the bearer verifier that
//! `edge-health` owns for its guarded surfaces, backed by the constant-time
//! comparison of `edge-auth`.

use std::sync::Arc;

use edge_config::{Config, Secret};
use edge_health::BearerVerifier;

/// Verifies a presented bearer token against the configured Nexus PDP API
/// key in constant time, with no network call (R5). Without a configured
/// key nothing verifies, so every guarded surface fails closed
/// (CONTRACT §2).
struct NexusKeyVerifier {
    api_key: Option<Secret>,
}

impl BearerVerifier for NexusKeyVerifier {
    fn verify(&self, token: &str) -> bool {
        self.api_key
            .as_ref()
            .is_some_and(|key| edge_auth::constant_time_eq(token, key.expose()))
    }
}

/// The verifier for the bearer-guarded surfaces (CONTRACT §2, §6). It is
/// always present; each guarded route decides whether to enforce it.
pub fn bearer_verifier(config: &Config) -> Arc<dyn BearerVerifier> {
    Arc::new(NexusKeyVerifier {
        api_key: config.credentials.api_key.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(api_key: Option<&str>) -> Config {
        let mut vars = edge_config::EnvMap::default();
        if let Some(key) = api_key {
            vars.0.insert("PDP_API_KEY".to_string(), key.to_string());
        }
        Config::load(&mut vars, || Some(8 * 1024 * 1024 * 1024)).unwrap()
    }

    #[test]
    fn the_configured_key_verifies_in_constant_time() {
        let verifier = bearer_verifier(&config(Some("nexus-pdp-api-key")));
        assert!(verifier.verify("nexus-pdp-api-key"));
        assert!(!verifier.verify("nexus-pdp-api-keY"));
        assert!(!verifier.verify("nexus-pdp-api-key-extra"));
        assert!(!verifier.verify("nexus-pdp-api-ke"));
        assert!(!verifier.verify(""));
    }

    #[test]
    fn without_a_configured_key_nothing_verifies() {
        let verifier = bearer_verifier(&config(None));
        assert!(!verifier.verify(""));
        assert!(!verifier.verify("nexus-pdp-api-key"));
    }
}
