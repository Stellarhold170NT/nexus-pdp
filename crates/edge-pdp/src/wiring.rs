//! Wiring for the public and authenticated surfaces (CONTRACT §2, §6;
//! ARCH-BLUEPRINT §3).
//!
//! `edge-pdp` carries no logic beyond wiring: this module adapts the Nexus
//! PDP API key loaded by `edge-config` into the bearer verifier that
//! `edge-health` owns for its guarded surfaces, backed by the constant-time
//! comparison of `edge-auth`, and assembles the single router served on the
//! public port from the health routes of `edge-health` and the decision and
//! `AuthZen` endpoints of `edge-authz`.

use std::sync::Arc;

use axum::Router;
use edge_config::{Config, Secret};
use edge_health::{BearerVerifier, HealthState, public_health_router};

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

/// The router of the public port (CONTRACT §6, ARCH-BLUEPRINT §3). The
/// health routes of port 7000 (`/health`, `/healthy`, `/ready`) sit beside
/// the decision and `AuthZen` endpoints of `edge-authz`, which map each
/// request to its Rego query (`permit.check`, `permit.bulk_check`,
/// `permit.user_permissions`, `permit.authorized_users`, `permit.abac`) and
/// evaluate it against OPA on loopback 8181 through the OPA client built
/// from `EDGE_OPA_PORT` and `EDGE_OPA_LISTENER_TOKEN`. The policy needs the
/// environment it decides for; without one every decision is a denial.
pub fn public_router(
    state: Arc<HealthState>,
    config: &Config,
    environment: Option<String>,
    isolated_opa_port: Option<u16>,
) -> Router {
    let isolated_url = isolated_opa_port.map(|p| format!("http://127.0.0.1:{p}"));
    let authz = edge_authz::AuthzState::from_config_with_isolated_opa(
        config,
        Arc::clone(&state),
        isolated_url,
    );
    authz.set_env_id(environment);
    public_health_router(state).merge(edge_authz::public_router(authz))
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    fn config(api_key: Option<&str>) -> Config {
        let mut vars = edge_config::EnvMap::default();
        if let Some(key) = api_key {
            vars.0.insert("PDP_API_KEY".to_string(), key.to_string());
        } else {
            // The config still needs a credential to load; a project key
            // leaves the Nexus PDP API key unset, which is exactly the
            // no-configured-key situation the guarded surfaces must fail
            // closed on.
            vars.0
                .insert("PDP_PROJECT_API_KEY".to_string(), "project-key".to_string());
            vars.0.insert("PDP_ACTIVE_ENV".to_string(), "env".to_string());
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

    #[tokio::test]
    async fn the_public_router_serves_the_health_and_decision_surfaces() {
        let state = Arc::new(HealthState::new(None));
        let router = public_router(Arc::clone(&state), &config(Some("key-1")), None, None);

        // The port-7000 health routes are mounted (CONTRACT §6): /health
        // answers 200 from the moment the port opens, /ready mirrors the
        // readiness verdict and is 503 before the first ready report.
        let response = router
            .clone()
            .oneshot(Request::builder().uri("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = router
            .clone()
            .oneshot(Request::builder().uri("/ready").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            serde_json::json!({"status": "error"})
        );

        // The decision endpoints are mounted (CONTRACT §3.1): a missing
        // bearer answers the JSON 401 body before any body parsing — with a
        // body that is not valid JSON, the 401 still wins — and no OPA call
        // is needed to reach that answer.
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/allowed")
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        r#"{"user":{"key":"u"},"action":"read","resource":{"type":"document"}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            serde_json::json!({"message": "Unauthorized"})
        );

        // The bearer-before-body order: the same missing bearer with a body
        // that would otherwise fail parsing answers 401, not the 400 the
        // malformed JSON would earn once the body is read.
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/allowed")
                    .header("Content-Type", "application/json")
                    .body(Body::from("{not json"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            serde_json::json!({"message": "Unauthorized"})
        );
    }

    #[tokio::test]
    async fn the_public_router_keeps_the_routes_apart_from_either_router_alone() {
        // A route owned by each side of the merge must answer, so a silent
        // merge failure cannot drop one surface while the other still works.
        let state = Arc::new(HealthState::new(None));
        let router = public_router(Arc::clone(&state), &config(Some("key-1")), None, None);
        for (method, path) in [
            ("GET", "/health"),
            ("GET", "/healthy"),
            ("GET", "/ready"),
            ("POST", "/allowed"),
            ("POST", "/allowed/bulk"),
            ("POST", "/user-permissions"),
            ("POST", "/authorized_users"),
            ("POST", "/user-tenants"),
            ("POST", "/access/v1/evaluation"),
            ("POST", "/access/v1/evaluations"),
            ("POST", "/access/v1/search/subject"),
            ("POST", "/access/v1/search/resource"),
            ("POST", "/access/v1/search/action"),
            ("GET", "/.well-known/authzen-configuration"),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_ne!(
                response.status(),
                StatusCode::NOT_FOUND,
                "{method} {path} must be routed"
            );
        }
    }
}
