//! The list endpoints of CONTRACT §3.3–3.5: `POST /user-permissions`,
//! `POST /authorized_users`, and `POST /user-tenants`. All three run on the
//! list deadline (`PDP_ABAC_LIST_TIMEOUT_MS`) and answer an empty listing —
//! never an error — when OPA has no result (R10).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;

use crate::bearer::require_bearer;
use crate::error::ApiError;
use crate::evaluate::{
    build_opa_input, run_authorized_users, run_user_permissions, run_user_tenants,
};
use crate::extract::PlainJson;
use crate::queries::{AuthorizedUsersQuery, UserPermissionsQuery, UserTenantsQuery};
use crate::{finish_decision, AuthzState, StaleSnapshot};

/// `POST /user-permissions` (CONTRACT §3.3): an object keyed by
/// `__tenant:<key>` for tenants and `<type>:<key>` for instances.
pub(crate) async fn user_permissions_handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    PlainJson(query): PlainJson<UserPermissionsQuery>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }

    let input = match serde_json::to_value(&query) {
        Ok(value) => build_opa_input(value, snapshot, state.debug),
        Err(err) => {
            tracing::error!("Failed to serialize the query: {err}");
            return ApiError::serialization(&err).into_response();
        }
    };
    match run_user_permissions(&state, input).await {
        Ok(permissions) => {
            finish_decision((StatusCode::OK, Json(permissions)).into_response(), snapshot)
        }
        Err(err) => {
            tracing::error!("Failed to send request to OPA: {err}");
            err.into_response()
        }
    }
}

/// `POST /authorized_users` (CONTRACT §3.4): the users granted the action
/// on the resource, keyed by user key.
pub(crate) async fn authorized_users_handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    PlainJson(query): PlainJson<AuthorizedUsersQuery>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }

    let input = match serde_json::to_value(&query) {
        Ok(value) => build_opa_input(value, snapshot, state.debug),
        Err(err) => {
            tracing::error!("Failed to serialize the query: {err}");
            return ApiError::serialization(&err).into_response();
        }
    };
    match run_authorized_users(&state, &query.resource, input).await {
        Ok(result) => {
            finish_decision((StatusCode::OK, Json(result)).into_response(), snapshot)
        }
        Err(err) => {
            tracing::error!("Failed to send request to OPA: {err}");
            err.into_response()
        }
    }
}

/// `POST /user-tenants` (CONTRACT §3.5): the tenants the user holds, as a
/// list of `{key, attributes}` entries. The endpoint is horizon-only in the
/// replaced code base; the rebuild reads the tenants from the entries of the
/// user permissions.
pub(crate) async fn user_tenants_handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    PlainJson(query): PlainJson<UserTenantsQuery>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }

    let input = match serde_json::to_value(&query) {
        Ok(value) => build_opa_input(value, snapshot, state.debug),
        Err(err) => {
            tracing::error!("Failed to serialize the query: {err}");
            return ApiError::serialization(&err).into_response();
        }
    };
    match run_user_tenants(&state, input).await {
        Ok(tenants) => {
            finish_decision((StatusCode::OK, Json(tenants)).into_response(), snapshot)
        }
        Err(err) => {
            tracing::error!("Failed to send request to OPA: {err}");
            err.into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bearer::tests::auth_header;
    use serde_json::Value;
    use crate::test_support::fixture;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::post;
    use axum::Router;
    use serde_json::json;
    use tower::ServiceExt;

    fn router(state: Arc<AuthzState>) -> Router {
        Router::new()
            .route("/user-permissions", post(user_permissions_handler))
            .route("/authorized_users", post(authorized_users_handler))
            .route("/user-tenants", post(user_tenants_handler))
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

    #[tokio::test]
    async fn user_permissions_answers_the_permissions_map() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"permissions": {
            "__tenant:acme": {"tenant": {"key": "acme"}, "permissions": ["read"], "roles": ["viewer"]},
            "document:123": {"resource": {"key": "123", "type": "document"}, "permissions": ["edit"]}
        }}}));

        let body = r#"{"user":{"key":"u"},"tenants":["acme"],"context":{}}"#;
        let response = post_json(router(state), "/user-permissions", body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(answer["__tenant:acme"]["permissions"], json!(["read"]));
        assert_eq!(answer["document:123"]["resource"]["type"], "document");

        let calls = opa.calls();
        assert_eq!(calls[0].0, "/v1/data/permit/user_permissions");
        assert_eq!(calls[0].1["tenants"], json!(["acme"]));
        assert_eq!(calls[0].1["context"], json!({"env_id": "env"}));
    }

    #[tokio::test]
    async fn authorized_users_answers_the_assignments() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"authorized_users": {
            "resource": "document:123",
            "tenant": "default",
            "users": {"alice": [{"user": "alice", "tenant": "default", "resource": "document:123", "role": "reader"}]}
        }}}));

        let body = r#"{"action":"read","resource":"document:123"}"#;
        let response = post_json(router(state), "/authorized_users", body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(answer["resource"], "document:123");
        assert_eq!(answer["users"]["alice"][0]["role"], "reader");

        let calls = opa.calls();
        assert_eq!(calls[0].0, "/v1/data/permit/authorized_users");
        // A bare-string resource becomes the object shape on the wire.
        assert_eq!(calls[0].1["resource"], json!({"type": "document", "key": "123"}));
    }

    #[tokio::test]
    async fn user_tenants_answers_the_tenant_list() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"permissions": {
            "__tenant:acme": {"tenant": {"key": "acme"}, "permissions": [], "roles": ["viewer"]},
            "document:1": {"tenant": {"key": "acme"}, "permissions": ["document:read"]},
            "document:2": {"tenant": {"key": "other", "attributes": {"tier": 1}}, "permissions": ["document:read"]}
        }}}));

        let body = r#"{"user":{"key":"u"}}"#;
        let response = post_json(router(state), "/user-tenants", body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            answer,
            json!([{"key": "acme"}, {"key": "other", "attributes": {"tier": 1}}])
        );

        let calls = opa.calls();
        assert_eq!(calls[0].0, "/v1/data/permit/user_permissions");
        assert_eq!(calls[0].1["user"]["key"], "u");
    }

    #[tokio::test]
    async fn an_empty_opa_answer_is_the_empty_listing_not_an_error() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({}));

        for path in ["/user-permissions", "/authorized_users", "/user-tenants"] {
            let body = match path {
                "/authorized_users" => r#"{"action":"read","resource":{"type":"document"}}"#,
                _ => r#"{"user":{"key":"u"}}"#,
            };
            let response = post_json(router(Arc::clone(&state)), path, body).await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
            let answer: Value = serde_json::from_slice(&bytes).unwrap();
            match path {
                "/user-permissions" => assert_eq!(answer, json!({})),
                "/authorized_users" => {
                    assert_eq!(answer["users"], json!({}));
                    assert_eq!(answer["resource"], "document:*");
                    assert_eq!(answer["tenant"], "default");
                }
                _ => assert_eq!(answer, json!([])),
            }
        }
    }
}
