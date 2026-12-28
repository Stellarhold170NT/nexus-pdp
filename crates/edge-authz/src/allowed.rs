//! The decision endpoints of CONTRACT §3.1–3.2: `POST /allowed` and
//! `POST /allowed/bulk`.

use std::sync::Arc;

use axum::extract::State;
use axum::response::Response;
use axum::Json;
use serde_json::Value;

use crate::bearer::{require_bearer, BearerPresent};
use crate::error::ApiError;
use crate::evaluate::{build_opa_input, run_allowed, run_bulk};
use crate::extract::PlainJson;
use crate::queries::{AllowedQuery, BulkAuthorizationResult};
use crate::{finish_decision, AuthzState, StaleSnapshot};
use axum::response::IntoResponse;

/// `POST /allowed` (CONTRACT §3.1): a request with no bearer token answers
/// the 401 JSON body before any body parsing ([`BearerPresent`] runs ahead
/// of the body extractor), a presented token is verified after the body
/// failures keep their §2 statuses, the check runs with the whole-decision
/// deadline, and a failed or resultless query answers the normal deny.
pub(crate) async fn allowed_handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    _bearer_present: BearerPresent,
    PlainJson(query): PlainJson<AllowedQuery>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }

    let input = match serde_json::to_value(&query) {
        Ok(value) => build_opa_input(value, snapshot, state.debug),
        Err(err) => {
            tracing::error!("Failed to serialize the check: {err}");
            return ApiError::serialization(&err).into_response();
        }
    };
    let decision = match run_allowed(&state, input).await {
        Ok(decision) => decision,
        Err(err) => {
            tracing::error!("Failed to send request to OPA: {err}");
            return err.into_response();
        }
    };
    finish_decision((axum::http::StatusCode::OK, Json(decision)).into_response(), snapshot)
}

/// `POST /allowed/bulk` (CONTRACT §3.2): the body is a JSON array of check
/// objects; the answer carries one decision per item in request order.
pub(crate) async fn allowed_bulk_handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    PlainJson(queries): PlainJson<Vec<AllowedQuery>>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }

    // The OPA input of the bulk call is `{"checks": [...]}` — the whole
    // bulk query is the input, so `stale_seconds` rides beside `checks`.
    let mut checks = Vec::with_capacity(queries.len());
    for query in &queries {
        match serde_json::to_value(query) {
            Ok(value) => checks.push(value),
            Err(err) => {
                tracing::error!("Failed to serialize a bulk check: {err}");
                return ApiError::serialization(&err).into_response();
            }
        }
    }
    let mut input = serde_json::Map::new();
    input.insert("checks".to_string(), Value::Array(checks.clone()));
    let input = build_opa_input(Value::Object(input), snapshot, state.debug);

    let decisions = match run_bulk(&state, checks, input).await {
        Ok(decisions) => decisions,
        Err(err) => {
            tracing::error!("Failed to send request to OPA: {err}");
            return err.into_response();
        }
    };
    finish_decision(
        (
            axum::http::StatusCode::OK,
            Json(BulkAuthorizationResult { allow: decisions }),
        )
            .into_response(),
        snapshot,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bearer::tests::auth_header;
    use crate::test_support::fixture;
    use crate::{AuthzConfig, MAX_BODY_BYTES};
    use edge_health::HealthState;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::post;
    use axum::Router;
    use serde_json::json;
    use tower::ServiceExt;

    fn router(state: Arc<AuthzState>) -> Router {
        Router::new()
            .route("/allowed", post(allowed_handler))
            .route("/allowed/bulk", post(allowed_bulk_handler))
            .with_state(state)
    }

    async fn post_json(router: Router, path: &str, body: &str) -> Response {
        router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("Authorization", auth_header("right"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    async fn post_without_bearer(router: Router, body: &str) -> Response {
        router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/allowed")
                    .header("Content-Type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    const CHECK: &str = r#"{"user":{"key":"u"},"action":"read","resource":{"type":"document"}}"#;

    #[tokio::test]
    async fn an_allowed_check_answers_the_opa_decision() {
        let (state, opa) = fixture(Some("right")).await;
        let response = post_json(router(state), "/allowed", CHECK).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(answer, json!({"allow": true, "result": true}));

        let calls = opa.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/v1/data/permit/check");
        assert_eq!(calls[0].1["user"]["key"], "u");
        assert_eq!(calls[0].1["action"], "read");
        assert_eq!(calls[0].1["resource"]["type"], "document");
        // Optional and empty fields stay off the wire.
        assert_eq!(calls[0].1["context"], json!({"env_id": "env"}));
        assert!(calls[0].1.get("sdk").is_none());
        assert!(calls[0].1.get("use_debugger").is_none());
        assert!(calls[0].1.get("stale_seconds").is_none());
        assert!(calls[0].1.get("tenant").is_none());
    }

    #[tokio::test]
    async fn a_top_level_tenant_rides_the_opa_input() {
        let (state, opa) = fixture(Some("right")).await;
        let body = r#"{"tenant":"t-1","user":{"key":"u"},"action":"read","resource":{"type":"document"}}"#;
        let response = post_json(router(state), "/allowed", body).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let calls = opa.calls();
        assert_eq!(calls[0].1["tenant"], "t-1");
        // The policy reads the tenant of the resource.
        assert_eq!(calls[0].1["resource"]["tenant"], "t-1");
    }

    #[tokio::test]
    async fn a_missing_bearer_answers_401_before_the_body_is_parsed() {
        // No bearer at all: the 401 wins over every body failure — a body
        // that is not valid JSON would answer 400 and a missing content
        // type 415 if the body were touched first.
        let (state, opa) = fixture(Some("right")).await;
        let response = post_without_bearer(router(state), "{not json").await;
        assert_eq!(response.status(), axum::http::StatusCode::UNAUTHORIZED);
        let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({"message": "Unauthorized"})
        );
        opa.expect_no_calls();
    }

    #[tokio::test]
    async fn a_request_without_any_authorization_header_answers_401_before_the_content_type() {
        // The body is dropped without a Content-Type header at all, so the
        // 415 the body extractor would answer is never reached.
        let (state, opa) = fixture(Some("right")).await;
        let response = router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/allowed")
                    .body(Body::from(CHECK))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::UNAUTHORIZED);
        opa.expect_no_calls();
    }

    #[tokio::test]
    async fn a_bulk_check_answers_one_decision_per_item_in_order() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"allow": [
            {"allow": true, "result": true},
            {"allow": false, "result": false}
        ]}}));
        let body = format!("[{CHECK},{CHECK}]");
        let response = post_json(router(state), "/allowed/bulk", &body).await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            answer,
            json!({"allow": [{"allow": true, "result": true}, {"allow": false, "result": false}]})
        );

        let calls = opa.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/v1/data/permit/bulk_check");
        assert_eq!(calls[0].1["checks"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn an_opa_outage_answers_the_gateway_error() {
        // A port nothing listens on makes the OPA hop fail.
        let state = AuthzState::new(
            AuthzConfig {
                user_permissions_opa_base_url: None,
                opa_base_url: "http://127.0.0.1:1".to_string(),
                opa_bearer: None,
                api_key: Some("right".to_string().into()),
                debug: false,
                decision_timeout: std::time::Duration::from_millis(300),
                list_timeout: std::time::Duration::from_millis(300),
                cache: None,
            },
            Arc::new(HealthState::new(None)),
        );
        state.set_env_id(Some("env".to_string()));
        let response = post_json(router(state), "/allowed", CHECK).await;
        assert_eq!(response.status(), axum::http::StatusCode::BAD_GATEWAY);
        let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(answer["detail"].as_str().unwrap().contains("OPA"));
    }

    #[tokio::test]
    async fn a_body_over_the_limit_answers_413_as_plain_text() {
        let (state, opa) = fixture(Some("right")).await;
        let big = "x".repeat(MAX_BODY_BYTES + 1);
        let body = format!(r#"[{{"user":{{"key":"{big}"}},"action":"read","resource":{{"type":"d"}}}}]"#);
        let response = post_json(router(state), "/allowed/bulk", &body).await;
        assert_eq!(response.status(), axum::http::StatusCode::PAYLOAD_TOO_LARGE);
        let bytes = axum::body::to_bytes(response.into_body(), 128).await.unwrap();
        assert!(serde_json::from_slice::<Value>(&bytes).is_err());
        opa.expect_no_calls();
    }
}
