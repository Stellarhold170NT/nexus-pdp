//! `POST /access/v1/evaluations` (CONTRACT §3.6): a batch of access
//! decisions in `AuthZen` form, answered like `POST /allowed/bulk`. The two
//! Nexus checks ([A9]) run after the token: an item without `subject`,
//! `action`, or `resource` (and no top-level value) gets 400 plain text,
//! and an empty `evaluations` array gets 400 with the JSON body
//! `{"evaluations": []}`.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fmt::Write as _;

use crate::authzen::common::AuthZenError;
use crate::authzen::evaluation::AccessEvaluationRequest;
use crate::authzen::schema::{AuthZenAction, AuthZenResource, AuthZenSubject};
use crate::bearer::require_bearer;
use crate::error::ApiError;
use crate::evaluate::{build_opa_input, run_bulk};
use crate::extract::PlainJson;
use crate::queries::AllowedQuery;
use crate::{finish_decision, AuthzState, StaleSnapshot};

/// The batch request: per-item fields override the top-level defaults.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AccessEvaluationsRequest {
    /// Subject (user) making the request - used as default for all evaluations
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject: Option<AuthZenSubject>,

    /// Resource being accessed - used as default for all evaluations
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource: Option<AuthZenResource>,

    /// Action being performed - used as default for all evaluations
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action: Option<AuthZenAction>,

    /// Context for the evaluation - used as default for all evaluations
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,

    /// List of individual evaluations to perform
    pub evaluations: Vec<IndividualEvaluation>,

    /// Options for controlling evaluation behavior
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<HashMap<String, Value>>,
}

/// One item of the batch request.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct IndividualEvaluation {
    /// Subject (user) making the request - overrides the default
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject: Option<AuthZenSubject>,

    /// Resource being accessed - overrides the default
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource: Option<AuthZenResource>,

    /// Action being performed - overrides the default
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action: Option<AuthZenAction>,

    /// Context for the evaluation - overrides the default
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
}

/// The batch answer: one entry per item, in request order.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AccessEvaluationsResponse {
    /// List of evaluation results
    pub evaluations: Vec<EvaluationResult>,
}

/// One entry of the batch answer.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct EvaluationResult {
    /// The decision whether to allow or deny the action
    pub decision: bool,
    /// Optional additional context
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
}

impl From<crate::queries::AllowedResult> for EvaluationResult {
    fn from(result: crate::queries::AllowedResult) -> Self {
        let context = result.debug.or(result.query);
        EvaluationResult { decision: result.allow, context }
    }
}

/// Converts one item to an OPA query, using the top-level defaults and
/// listing every missing field in order.
fn convert_to_allowed_query(
    evaluation: &IndividualEvaluation,
    defaults: &AccessEvaluationsRequest,
) -> Result<AllowedQuery, Vec<&'static str>> {
    let subject = evaluation.subject.as_ref().or(defaults.subject.as_ref());
    let resource = evaluation.resource.as_ref().or(defaults.resource.as_ref());
    let action = evaluation.action.as_ref().or(defaults.action.as_ref());

    let mut context = defaults.context.clone().unwrap_or_default();
    if let Some(eval_context) = &evaluation.context {
        context.extend(eval_context.clone());
    }

    let (Some(subject), Some(resource), Some(action)) = (subject, resource, action) else {
        let mut missing_fields = Vec::new();
        if subject.is_none() {
            missing_fields.push("subject");
        }
        if resource.is_none() {
            missing_fields.push("resource");
        }
        if action.is_none() {
            missing_fields.push("action");
        }
        return Err(missing_fields);
    };

    Ok(AllowedQuery::from(AccessEvaluationRequest {
        subject: subject.clone(),
        resource: resource.clone(),
        action: action.clone(),
        context: Some(context),
    }))
}

/// `POST /access/v1/evaluations`: both Nexus checks run after the token
/// ([A9]); the batch itself is one OPA call.
pub(crate) async fn handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    PlainJson(request): PlainJson<AccessEvaluationsRequest>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }

    if request.evaluations.is_empty() {
        // The Nexus variant of the empty-batch answer ([A9]): JSON, not the
        // replaced code base's plain-text invalid_request.
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"evaluations": []})),
        )
            .into_response();
    }

    let mut queries = Vec::with_capacity(request.evaluations.len());
    let mut missing_details = Vec::new();
    for (idx, evaluation) in request.evaluations.iter().enumerate() {
        match convert_to_allowed_query(evaluation, &request) {
            Ok(query) => queries.push(query),
            Err(missing_fields) => missing_details.push((idx, evaluation, missing_fields)),
        }
    }
    if !missing_details.is_empty() {
        let mut error_msg = String::from("Invalid evaluations request:\n");
        for (idx, evaluation, missing) in missing_details {
            let evaluation_json = serde_json::to_string_pretty(evaluation)
                .unwrap_or_else(|_| "Unable to serialize".to_string());
            let _ = writeln!(
                error_msg,
                "- Evaluation at position {}: Missing required fields: {}\n  Provided evaluation: {}\n",
                idx,
                missing.join(", "),
                evaluation_json
            );
        }
        error_msg.push_str("\nPlease provide all required fields (subject, resource, action) either in individual evaluations or at the request level.");
        tracing::warn!("{error_msg}");
        return AuthZenError::invalid_request(error_msg).into_response();
    }

    // The OPA input of the bulk call is `{"checks": [...]}`.
    let mut checks = Vec::with_capacity(queries.len());
    let mut failed = None;
    for query in &queries {
        match serde_json::to_value(query) {
            Ok(value) => checks.push(value),
            Err(err) => {
                failed = Some(err);
                break;
            }
        }
    }
    if let Some(err) = failed {
        tracing::error!("Failed to serialize an evaluation: {err}");
        return ApiError::serialization(&err).into_response();
    }
    let mut input = serde_json::Map::new();
    input.insert("checks".to_string(), Value::Array(checks.clone()));
    let input = build_opa_input(Value::Object(input), snapshot, state.debug);

    match run_bulk(&state, checks, input).await {
        Ok(decisions) => {
            let results = decisions.into_iter().map(Into::into).collect();
            finish_decision(
                (StatusCode::OK, Json(AccessEvaluationsResponse { evaluations: results }))
                    .into_response(),
                snapshot,
            )
        }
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
    use tower::ServiceExt;

    fn router(state: Arc<AuthzState>) -> Router {
        Router::new()
            .route("/access/v1/evaluations", post(handler))
            .with_state(state)
    }

    async fn post_json(
        router: Router,
        body: &str,
        authorization: Option<&str>,
    ) -> Response {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/access/v1/evaluations")
            .header("Content-Type", "application/json");
        if let Some(authorization) = authorization {
            builder = builder.header("Authorization", authorization);
        }
        router
            .oneshot(builder.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn the_batch_answers_one_decision_per_item_in_order() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"allow": [
            {"allow": true, "result": true}, {"allow": false, "result": false}
        ]}})).await;

        let body = r#"{
            "subject": {"type": "user", "id": "alice"},
            "evaluations": [
                {"resource": {"type": "document", "id": "1"}, "action": {"name": "read"}},
                {"resource": {"type": "document", "id": "2"}, "action": {"name": "delete"}}
            ]
        }"#;
        let response = post_json(router(state), body, Some(auth_header("right").as_str())).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            answer,
            json!({"evaluations": [{"decision": true}, {"decision": false}]})
        );

        let calls = opa.calls().await;
        assert_eq!(calls[0].0, "/v1/data/permit/bulk");
        assert_eq!(calls[0].1["checks"][0]["resource"]["key"], "1");
        assert_eq!(calls[0].1["checks"][1]["resource"]["key"], "2");
    }

    #[tokio::test]
    async fn an_empty_evaluations_array_answers_the_json_400_body() {
        let (state, opa) = fixture(Some("right")).await;
        let response = post_json(
            router(state),
            r#"{"evaluations": []}"#,
            Some(auth_header("right").as_str()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(response.into_body(), 256).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({"evaluations": []})
        );
        opa.expect_no_calls().await;
    }

    #[tokio::test]
    async fn an_item_missing_fields_answers_the_detailed_plain_text_400() {
        let (state, opa) = fixture(Some("right")).await;
        let body = r#"{"evaluations": [{}, {"resource": {"type": "document"}}]}"#;
        let response = post_json(
            router(state),
            body,
            Some(auth_header("right").as_str()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(text.contains("Evaluation at position 0"));
        assert!(text.contains("subject, resource, action"));
        assert!(text.contains("Evaluation at position 1"));
        assert!(text.contains("resource, action"));
        opa.expect_no_calls().await;
    }

    #[tokio::test]
    async fn both_nexus_checks_run_after_the_token() {
        let (state, opa) = fixture(Some("right")).await;
        let response = post_json(router(state), r#"{"evaluations": []}"#, None).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = axum::body::to_bytes(response.into_body(), 256).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({"message": "Unauthorized"})
        );
        opa.expect_no_calls().await;
    }
}
