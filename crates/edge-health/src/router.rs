//! The health routers of ports 7001 and 7000.

use std::sync::Arc;

use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::get;
use axum::{Json, Router};

use crate::state::HealthState;

/// Answers whether a presented bearer token is the expected one. The
/// constant-time comparison of R5 belongs to the auth layer; this port lets
/// the wiring inject that implementation when it exists.
pub trait BearerVerifier: Send + Sync {
    fn verify(&self, token: &str) -> bool;
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({"message": "Unauthorized"})),
    )
        .into_response()
}

/// Port 7001: `/health` (200 from process start), `/health/ready`
/// (200 only when every gating component is up, with the serving-stale
/// tolerance), and `/health/detail` behind the bearer.
pub fn health_router(
    state: Arc<HealthState>,
    detail_verifier: Option<Arc<dyn BearerVerifier>>,
) -> Router {
    let health_state = Arc::clone(&state);
    let ready_state = Arc::clone(&state);
    let detail_state = Arc::clone(&state);
    Router::new()
        .route(
            "/health",
            get(move || async move {
                // R1: 200 from process start, including during cold start.
                Json(health_state.health_report())
            }),
        )
        .route(
            "/health/ready",
            get(move || async move {
                let report = ready_state.health_report();
                let body = serde_json::json!({"state": report.state.as_str()});
                if report.ready {
                    (StatusCode::OK, Json(body)).into_response()
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
                }
            }),
        )
        .route(
            "/health/detail",
            get(move |headers: HeaderMap| async move {
                let Some(verifier) = detail_verifier.as_ref() else {
                    // Fail closed when no verifier is wired.
                    return unauthorized();
                };
                let presented = headers
                    .get(AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(bearer_token);
                match presented {
                    Some(token) if verifier.verify(token) => {
                        Json(detail_state.detail_report()).into_response()
                    }
                    _ => unauthorized(),
                }
            }),
        )
        .with_state(state)
}

fn bearer_token(value: &str) -> Option<&str> {
    let (scheme, rest) = value.split_once(' ')?;
    if scheme != "Bearer" && scheme != "bearer" {
        return None;
    }
    let token = rest.trim();
    if token.is_empty() {
        None
    } else {
        Some(token)
    }
}

/// Port 7000 health routes: `/health` and `/healthy` return 200
/// unconditionally once the port is open (R3); `/ready` mirrors
/// `:7001 /health/ready` with the two-value body (R4).
pub fn public_health_router(state: Arc<HealthState>) -> Router {
    let ready_state = Arc::clone(&state);
    Router::new()
        .route(
            "/health",
            get(|| async { Json(serde_json::json!({"status": "ok"})) }),
        )
        .route(
            "/healthy",
            get(|| async { Json(serde_json::json!({"status": "ok"})) }),
        )
        .route(
            "/ready",
            get(move || async move {
                let report = ready_state.health_report();
                let ok = report.ready;
                let body = if ok {
                    serde_json::json!({"status": "ok"})
                } else {
                    serde_json::json!({"status": "error"})
                };
                if ok {
                    (StatusCode::OK, Json(body)).into_response()
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
                }
            }),
        )
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    use super::*;
    use crate::state::{Component, ComponentStatus, GATING_COMPONENTS};

    async fn call(router: Router, path: &str) -> (StatusCode, axum::body::Bytes) {
        let response = router
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        (status, body)
    }

    fn ready_state() -> Arc<HealthState> {
        let state = Arc::new(HealthState::new(None));
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        state
    }

    #[tokio::test]
    async fn health_answers_200_from_start_and_ready_follows_the_gating_components() {
        let state = Arc::new(HealthState::new(None));
        let router = health_router(Arc::clone(&state), None);

        let (status, _) = call(router.clone(), "/health").await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(router.clone(), "/health/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        let (status, body) = call(router, "/health/ready").await;
        assert_eq!(status, StatusCode::OK);
        assert!(String::from_utf8_lossy(&body).contains("\"ready\""));
    }

    #[tokio::test]
    async fn the_two_ports_mirror_the_readiness_verdict() {
        let state = Arc::new(HealthState::new(None));
        let private = health_router(Arc::clone(&state), None);
        let public = public_health_router(Arc::clone(&state));

        let (p7001, _) = call(private.clone(), "/health/ready").await;
        let (p7000, body) = call(public.clone(), "/ready").await;
        assert_eq!(p7001, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(p7000, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"status": "error"}));

        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        let (p7001, _) = call(private, "/health/ready").await;
        let (p7000, body) = call(public, "/ready").await;
        assert_eq!(p7001, StatusCode::OK);
        assert_eq!(p7000, StatusCode::OK);
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"status": "ok"}));
    }

    #[tokio::test]
    async fn serving_stale_keeps_both_ports_at_200() {
        let state = ready_state();
        state.mark_served();
        state.set_component(Component::HubLink, ComponentStatus::Down);
        let private = health_router(Arc::clone(&state), None);
        let public = public_health_router(Arc::clone(&state));

        let (p7001, _) = call(private, "/health/ready").await;
        let (p7000, _) = call(public, "/ready").await;
        assert_eq!(p7001, StatusCode::OK);
        assert_eq!(p7000, StatusCode::OK);
    }

    #[tokio::test]
    async fn past_the_stale_limit_both_ports_drop_to_503() {
        let state = Arc::new(HealthState::new(Some(Duration::ZERO)));
        for c in GATING_COMPONENTS {
            state.set_component(c, ComponentStatus::Up);
        }
        state.begin_stale_episode();
        let private = health_router(Arc::clone(&state), None);
        let public = public_health_router(Arc::clone(&state));

        let (p7001, _) = call(private, "/health/ready").await;
        let (p7000, _) = call(public, "/ready").await;
        assert_eq!(p7001, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(p7000, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn detail_fails_closed_without_a_verifier_and_behind_a_wrong_token() {
        let state = ready_state();
        let router = health_router(Arc::clone(&state), None);
        let (status, _) = call(router, "/health/detail").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        struct Reject;
        impl BearerVerifier for Reject {
            fn verify(&self, _token: &str) -> bool {
                false
            }
        }
        let router = health_router(Arc::clone(&state), Some(Arc::new(Reject)));
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/health/detail")
                    .header("Authorization", "Bearer nope")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn detail_accepts_a_verified_bearer_with_the_contract_capitalization() {
        struct Accept;
        impl BearerVerifier for Accept {
            fn verify(&self, _token: &str) -> bool {
                true
            }
        }
        let state = ready_state();
        for (header, expected) in [
            ("Bearer tok", StatusCode::OK),
            ("bearer tok", StatusCode::OK),
            ("BEARER tok", StatusCode::UNAUTHORIZED),
        ] {
            let router = health_router(Arc::clone(&state), Some(Arc::new(Accept)));
            let response = router
                .oneshot(
                    Request::builder()
                        .uri("/health/detail")
                        .header("Authorization", header)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "header {header:?}");
        }
    }
}
