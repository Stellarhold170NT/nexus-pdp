//! `POST /access/v1/evaluation` (CONTRACT §3.6): one access decision in
//! `AuthZen` form, answered like `POST /allowed`.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::authzen::common::AuthZenError;
use crate::authzen::schema::{AuthZenAction, AuthZenResource, AuthZenSubject};
use crate::bearer::require_bearer;
use crate::error::ApiError;
use crate::evaluate::{build_opa_input, run_allowed};
use crate::extract::PlainJson;
use crate::queries::AllowedQuery;
use crate::{finish_decision, AuthzState, StaleSnapshot};

/// The access-evaluation request.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AccessEvaluationRequest {
    /// Subject (user) making the request
    pub subject: AuthZenSubject,
    /// Resource being accessed
    pub resource: AuthZenResource,
    /// Action being performed
    pub action: AuthZenAction,
    /// Context for the evaluation
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
}

/// The access-evaluation answer.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AccessEvaluationResponse {
    /// The decision whether to allow or deny the action
    pub decision: bool,
    /// Optional additional context
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
}

impl From<AccessEvaluationRequest> for AllowedQuery {
    fn from(request: AccessEvaluationRequest) -> Self {
        AllowedQuery {
            user: request.subject.into(),
            action: request.action.name,
            // The AuthZen tenant rides in the resource; the /allowed
            // top-level tenant stays unset on the converted query.
            tenant: None,
            resource: request.resource.into(),
            context: request.context.unwrap_or_default(),
            // The SDK identifier the replaced code base stamped on AuthZen
            // queries.
            sdk: Some("authzen".to_string()),
        }
    }
}

impl From<crate::queries::AllowedResult> for AccessEvaluationResponse {
    fn from(result: crate::queries::AllowedResult) -> Self {
        let context = result.debug.or(result.query);
        AccessEvaluationResponse { decision: result.allow, context }
    }
}

/// `POST /access/v1/evaluation`: the body is parsed before the token;
/// missing `subject`, `action`, or `resource` answers 400 (CONTRACT §3.6,
/// answered like `POST /allowed`).
pub(crate) async fn handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    PlainJson(request): PlainJson<AccessEvaluationRequest>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }

    let query = AllowedQuery::from(request);
    let input = match serde_json::to_value(&query) {
        Ok(value) => build_opa_input(value, snapshot, state.debug),
        Err(err) => {
            tracing::error!("Failed to serialize the evaluation: {err}");
            return ApiError::serialization(&err).into_response();
        }
    };
    match run_allowed(&state, input).await {
        Ok(decision) => finish_decision(
            (
                StatusCode::OK,
                Json(AccessEvaluationResponse::from(decision)),
            )
                .into_response(),
            snapshot,
        ),
        Err(err) => AuthZenError::from(err).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bearer::tests::auth_header;
    use crate::test_support::fixture;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::post;
    use axum::Router;
    use serde_json::json;
    use tower::ServiceExt;

    fn router(state: Arc<AuthzState>) -> Router {
        Router::new()
            .route("/access/v1/evaluation", post(handler))
            .with_state(state)
    }

    const REQUEST: &str = r#"{
        "subject": {"type": "user", "id": "alice"},
        "resource": {"type": "document", "id": "123"},
        "action": {"name": "read"}
    }"#;

    #[tokio::test]
    async fn an_evaluation_answers_the_authzen_decision_shape() {
        let (state, opa) = fixture(Some("right")).await;
        let response = router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/access/v1/evaluation")
                    .header("Authorization", auth_header("right"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(REQUEST))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(answer, json!({"decision": true}));

        let calls = opa.calls();
        assert_eq!(calls[0].0, "/v1/data/permit/check");
        assert_eq!(calls[0].1["user"]["key"], "alice");
        assert_eq!(calls[0].1["action"], "read");
        assert_eq!(calls[0].1["sdk"], "authzen");
        assert_eq!(calls[0].1["resource"]["key"], "123");
    }

    #[tokio::test]
    async fn a_wrong_token_answers_the_json_401_body_before_opa() {
        let (state, opa) = fixture(Some("right")).await;
        let response = router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/access/v1/evaluation")
                    .header("Authorization", "Bearer wrong")
                    .header("Content-Type", "application/json")
                    .body(Body::from(REQUEST))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = axum::body::to_bytes(response.into_body(), 256).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({"message": "Unauthorized"})
        );
        opa.expect_no_calls();
    }
}
