//! The three `AuthZen` searches (CONTRACT §3.6): subject search answered
//! like `POST /authorized_users`, resource and action search answered like
//! `POST /user-permissions`. No pagination: every result comes back in one
//! response and `page.next_token` is always empty.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::authzen::common::{AuthZenError, PageRequest, PageResponse};
use crate::authzen::schema::{
    take_tenant, AuthZenAction, AuthZenResource, AuthZenSubject, SubjectSearchSubject,
};
use crate::bearer::require_bearer;
use crate::error::ApiError;
use crate::evaluate::{
    build_opa_input, run_authorized_users, run_user_permissions, TENANT_TYPE,
};
use crate::extract::PlainJson;
use crate::ids;
use crate::queries::{AuthorizedUsersQuery, UserPermissionsQuery};
use crate::{finish_decision, AuthzState, StaleSnapshot};

fn empty_page() -> PageResponse {
    PageResponse { next_token: None }
}

// ---------------------------------------------------------------- subject

/// The subject-search request: which subjects of `type` can perform the
/// action on the resource.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct SubjectSearchRequest {
    /// Subject being searched for
    pub subject: SubjectSearchSubject,
    /// Resource being accessed
    pub resource: AuthZenResource,
    /// Action being performed
    pub action: AuthZenAction,
    /// Context for the evaluation
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
    /// Pagination token for subsequent pages (accepted, unused)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<PageRequest>,
}

/// The subject-search answer.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct SubjectSearchResponse {
    /// List of subjects with access
    pub results: Vec<AuthZenSubject>,
    /// Pagination information (always an empty token)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<PageResponse>,
    /// Optional additional context
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
}

impl From<SubjectSearchRequest> for AuthorizedUsersQuery {
    fn from(request: SubjectSearchRequest) -> Self {
        AuthorizedUsersQuery {
            action: request.action.name,
            resource: request.resource.into(),
            context: request.context.unwrap_or_default(),
            sdk: Some("authzen".to_string()),
        }
    }
}

pub(crate) async fn subject_handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    PlainJson(request): PlainJson<SubjectSearchRequest>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }
    let query = AuthorizedUsersQuery::from(request);
    let input = match serde_json::to_value(&query) {
        Ok(value) => build_opa_input(value, snapshot, state.debug),
        Err(err) => {
            tracing::error!("Failed to serialize the search: {err}");
            return ApiError::serialization(&err).into_response();
        }
    };
    let result = match run_authorized_users(&state, &query.resource, input).await {
        Ok(result) => result,
        Err(err) => return AuthZenError::from(err).into_response(),
    };
    // Every user with at least one granting assignment becomes a subject.
    let subjects = result
        .users
        .iter()
        .filter(|(_, assignments)| !assignments.is_empty())
        .map(|(user_key, _)| AuthZenSubject {
            r#type: "user".to_string(),
            id: user_key.clone(),
            properties: None,
        })
        .collect();
    finish_decision(
        (
            StatusCode::OK,
            Json(SubjectSearchResponse {
                results: subjects,
                page: Some(empty_page()),
                context: None,
            }),
        )
            .into_response(),
        snapshot,
    )
}

// --------------------------------------------------------------- resource

/// The resource-search request. The action is required by the protocol but
/// does not filter the answer: every resource of the type the subject has
/// any permission on comes back (CONTRACT §3.6).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct ResourceSearchRequest {
    /// Subject making the request
    pub subject: AuthZenSubject,
    /// Resource being accessed
    pub resource: AuthZenResource,
    /// Action being performed
    pub action: AuthZenAction,
    /// Context for the evaluation
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
    /// Pagination token for subsequent pages (accepted, unused)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<PageRequest>,
}

/// The resource-search answer.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct ResourceSearchResponse {
    /// List of resources the subject can access
    pub results: Vec<AuthZenResource>,
    /// Pagination information (always an empty token)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<PageResponse>,
    /// Optional additional context
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
}

impl From<ResourceSearchRequest> for UserPermissionsQuery {
    fn from(request: ResourceSearchRequest) -> Self {
        let tenant = take_tenant(&mut request.resource.properties.unwrap_or_default());
        UserPermissionsQuery {
            user: request.subject.into(),
            tenants: tenant.map(|tenant| vec![tenant]),
            resources: None,
            resource_types: Some(vec![request.resource.r#type]),
            context: request.context,
        }
    }
}

pub(crate) async fn resource_handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    PlainJson(request): PlainJson<ResourceSearchRequest>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }
    let query = UserPermissionsQuery::from(request);
    let input = match serde_json::to_value(&query) {
        Ok(value) => build_opa_input(value, snapshot, state.debug),
        Err(err) => {
            tracing::error!("Failed to serialize the search: {err}");
            return ApiError::serialization(&err).into_response();
        }
    };
    let permissions = match run_user_permissions(&state, input).await {
        Ok(permissions) => permissions,
        Err(err) => return AuthZenError::from(err).into_response(),
    };
    // One entry per unique instance the permissions name: the instance is
    // the type together with the key, so two types that share a key stay
    // two entries.
    let mut unique_resources: HashMap<(String, String), AuthZenResource> = HashMap::new();
    for entry in permissions.values() {
        // A role without any permission lists its resource too.
        if entry.permissions.is_empty() {
            continue;
        }
        if let Some(details) = &entry.resource {
            let properties = if details.attributes.is_empty() {
                None
            } else {
                Some(details.attributes.clone())
            };
            unique_resources.insert(
                (details.r#type.clone(), details.key.clone()),
                AuthZenResource {
                    r#type: details.r#type.clone(),
                    id: Some(details.key.clone()),
                    properties,
                },
            );
        }
    }
    finish_decision(
        (
            StatusCode::OK,
            Json(ResourceSearchResponse {
                results: unique_resources.into_values().collect(),
                page: Some(empty_page()),
                context: None,
            }),
        )
            .into_response(),
        snapshot,
    )
}

// ----------------------------------------------------------------- action

/// The action-search request: what actions the subject can perform on the
/// resource. A `tenant` in the resource's `properties` scopes the search to
/// that tenant (CONTRACT §3.6).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct ActionSearchRequest {
    /// Subject making the request
    pub subject: AuthZenSubject,
    /// Resource being accessed
    pub resource: AuthZenResource,
    /// Context for the evaluation
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
    /// Pagination parameters (accepted, unused)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<PageRequest>,
}

/// The action-search answer.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct ActionSearchResponse {
    /// List of actions the subject can perform
    pub results: Vec<AuthZenAction>,
    /// Pagination information (always an empty token)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<PageResponse>,
    /// Optional additional context
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, Value>>,
}

impl From<ActionSearchRequest> for UserPermissionsQuery {
    fn from(request: ActionSearchRequest) -> Self {
        let tenant = take_tenant(&mut request.resource.properties.unwrap_or_default());
        let mut types = vec![request.resource.r#type];
        let mut instances = request
            .resource
            .id
            .map(|id| vec![format!("{}:{id}", types[0])]);
        // The roles in the tenant are listed on the tenant itself, which the
        // filters have to let through.
        if let Some(tenant) = &tenant {
            types.push(TENANT_TYPE.to_string());
            if let Some(instances) = &mut instances {
                instances.push(format!("{TENANT_TYPE}:{tenant}"));
            }
        }
        UserPermissionsQuery {
            user: request.subject.into(),
            tenants: tenant.map(|tenant| vec![tenant]),
            resources: instances,
            resource_types: Some(types),
            context: request.context,
        }
    }
}

pub(crate) async fn action_handler(
    State(state): State<Arc<AuthzState>>,
    snapshot: StaleSnapshot,
    headers: axum::http::HeaderMap,
    PlainJson(request): PlainJson<ActionSearchRequest>,
) -> Response {
    if let Err(response) = require_bearer(&state, &headers) {
        return response;
    }
    let resource_ok = match &request.resource.id {
        Some(id) => ids::is_own_instance(&request.resource.r#type, id),
        None => ids::is_own(&request.resource.r#type),
    };
    if !resource_ok {
        return finish_decision(
            (
                StatusCode::OK,
                Json(ActionSearchResponse {
                    results: Vec::new(),
                    page: Some(empty_page()),
                    context: None,
                }),
            )
                .into_response(),
            snapshot,
        );
    }
    let resource_type = request.resource.r#type.clone();
    let query = UserPermissionsQuery::from(request);
    let input = match serde_json::to_value(&query) {
        Ok(value) => build_opa_input(value, snapshot, state.debug),
        Err(err) => {
            tracing::error!("Failed to serialize the search: {err}");
            return ApiError::serialization(&err).into_response();
        }
    };
    let permissions = match run_user_permissions(&state, input).await {
        Ok(permissions) => permissions,
        Err(err) => return AuthZenError::from(err).into_response(),
    };
    // The union of every entry's permissions, deduplicated and ordered. A
    // role may grant permissions on other types too, each one written as
    // `TYPE:ACTION`.
    let mut all_permissions: Vec<String> = permissions
        .values()
        .flat_map(|entry| entry.permissions.iter())
        .filter(|name| {
            name.split_once(':')
                .is_none_or(|(kind, _)| kind == resource_type)
        })
        .cloned()
        .collect();
    all_permissions.sort();
    all_permissions.dedup();
    let results = all_permissions
        .into_iter()
        .map(|name| AuthZenAction { name, properties: None })
        .collect();
    finish_decision(
        (
            StatusCode::OK,
            Json(ActionSearchResponse {
                results,
                page: Some(empty_page()),
                context: None,
            }),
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
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::post;
    use axum::Router;
    use serde_json::json;
    use tower::ServiceExt;

    fn router(state: Arc<AuthzState>) -> Router {
        Router::new()
            .route("/access/v1/search/subject", post(subject_handler))
            .route("/access/v1/search/resource", post(resource_handler))
            .route("/access/v1/search/action", post(action_handler))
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
    async fn the_subject_search_answers_the_users_with_grants() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"authorized_users": {
            "resource": "document:123", "tenant": "default",
            "users": {
                "alice": [{"user": "alice", "tenant": "default", "resource": "document:123", "role": "reader"}],
                "bob": []
            }
        }}}));

        let body = r#"{
            "subject": {"type": "user"},
            "resource": {"type": "document", "id": "123"},
            "action": {"name": "read"}
        }"#;
        let response = post_json(router(state), "/access/v1/search/subject", body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        // Only users with at least one grant; bob has none.
        assert_eq!(answer["results"], json!([{"type": "user", "id": "alice"}]));
        assert_eq!(answer["page"]["next_token"], Value::Null);

        let calls = opa.calls();
        assert_eq!(calls[0].0, "/v1/data/permit/authorized_users");
        assert_eq!(calls[0].1["action"], "read");
        assert_eq!(calls[0].1["sdk"], "authzen");
    }

    #[tokio::test]
    async fn the_resource_search_ignores_the_action_and_lists_instances() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"permissions": {
            "one": {"resource": {"key": "1", "type": "document", "attributes": {"title": "One"}}, "permissions": ["read"]},
            "two": {"resource": {"key": "2", "type": "document"}, "permissions": ["edit"]}
        }}}));

        let body = r#"{
            "subject": {"type": "user", "id": "alice"},
            "resource": {"type": "document"},
            "action": {"name": "read"}
        }"#;
        let response = post_json(router(state), "/access/v1/search/resource", body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        let results = answer["results"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        assert!(results.iter().any(|r| r["id"] == "1"));
        assert!(results.iter().any(|r| r["id"] == "2"));

        let calls = opa.calls();
        assert_eq!(calls[0].0, "/v1/data/permit/user_permissions");
        assert_eq!(calls[0].1["resource_types"], json!(["document"]));
        // The action never reaches the query: resource search does not
        // filter by it (CONTRACT §3.6).
        assert!(calls[0].1.get("action").is_none());
    }

    #[tokio::test]
    async fn the_resource_search_scopes_to_the_properties_tenant() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"permissions": {}}}));

        let body = r#"{
            "subject": {"type": "user", "id": "alice"},
            "resource": {"type": "document", "properties": {"tenant": "acme"}},
            "action": {"name": "read"}
        }"#;
        let response = post_json(router(state), "/access/v1/search/resource", body).await;
        assert_eq!(response.status(), StatusCode::OK);

        let calls = opa.calls();
        assert_eq!(calls[0].1["tenants"], json!(["acme"]));
    }

    #[tokio::test]
    async fn the_action_search_scopes_to_the_properties_tenant() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"permissions": {
            "document:1": {"permissions": ["read", "edit", "read"]}
        }}}));

        let body = r#"{
            "subject": {"type": "user", "id": "alice"},
            "resource": {"type": "document", "id": "1", "properties": {"tenant": "acme"}}
        }"#;
        let response = post_json(router(state), "/access/v1/search/action", body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            answer["results"],
            json!([{"name": "edit"}, {"name": "read"}])
        );

        let calls = opa.calls();
        assert_eq!(calls[0].0, "/v1/data/permit/user_permissions");
        assert_eq!(calls[0].1["tenants"], json!(["acme"]));
        assert_eq!(
            calls[0].1["resource_instances"],
            json!(["document:1", "__tenant:acme"])
        );
        assert_eq!(calls[0].1["resource_types"], json!(["document", "__tenant"]));
    }

    #[tokio::test]
    async fn the_resource_search_keeps_instances_that_share_a_key_across_types() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"permissions": {
            "one": {"resource": {"key": "1", "type": "document"}, "permissions": ["read"]},
            "two": {"resource": {"key": "1", "type": "folder"}, "permissions": ["read"]}
        }}}));

        let body = r#"{
            "subject": {"type": "user", "id": "alice"},
            "resource": {"type": "document"},
            "action": {"name": "read"}
        }"#;
        let response = post_json(router(state), "/access/v1/search/resource", body).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let answer: Value = serde_json::from_slice(&bytes).unwrap();
        // document:1 and folder:1 are two instances; the search answers both.
        let results = answer["results"].as_array().unwrap();
        assert_eq!(results.len(), 2, "both instances are listed: {results:?}");
        assert!(
            results
                .iter()
                .any(|r| r["type"] == "document" && r["id"] == "1")
        );
        assert!(
            results
                .iter()
                .any(|r| r["type"] == "folder" && r["id"] == "1")
        );
    }

    #[tokio::test]
    async fn a_wrong_token_answers_the_json_401_body_on_every_search() {
        let (state, opa) = fixture(Some("right")).await;
        // Valid bodies: the 401 must come from the token check, not from
        // the body validation that runs before it (CONTRACT §2).
        let cases: &[(&str, &str)] = &[
            (
                "/access/v1/search/subject",
                r#"{"subject":{"type":"user"},"resource":{"type":"document","id":"1"},"action":{"name":"read"}}"#,
            ),
            (
                "/access/v1/search/resource",
                r#"{"subject":{"type":"user","id":"u"},"resource":{"type":"document"},"action":{"name":"read"}}"#,
            ),
            (
                "/access/v1/search/action",
                r#"{"subject":{"type":"user","id":"u"},"resource":{"type":"document","id":"1"}}"#,
            ),
        ];
        let router = router(state);
        for (path, body) in cases {
            // A wrong token: the helper's `right` one would authenticate.
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(*path)
                        .header("Authorization", "Bearer wrong")
                        .header("Content-Type", "application/json")
                        .body(Body::from((*body).to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{path}");
            let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
            let answer: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(answer["message"], "Unauthorized", "{path}");
        }
        opa.expect_no_calls();
    }
}
