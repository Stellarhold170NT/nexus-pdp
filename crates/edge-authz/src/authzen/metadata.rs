//! `GET /.well-known/authzen-configuration` (CONTRACT §3.6): the discovery
//! document. It answers without a token ([A9]) and builds the base URL from
//! the `Host` header and `X-Forwarded-Proto` — the first comma-separated
//! value, compared without case; an unknown value is never reflected.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};

use crate::AuthzState;

/// The discovery document.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AuthZenMetadataResponse {
    pub policy_decision_point: String,
    pub access_evaluation_endpoint: String,
    pub access_evaluations_endpoint: String,
    pub search_subject_endpoint: String,
    pub search_action_endpoint: String,
    pub search_resource_endpoint: String,
}

/// The scheme a TLS-terminating proxy saw, from `X-Forwarded-Proto`. Only
/// the first comma-separated value counts (the proxy nearest the client),
/// trimmed and compared without case. Returns one of the two literals
/// `"http"` or `"https"`, so no header text reaches the response; any other
/// value, or no header, returns `None`.
fn forwarded_proto(headers: &HeaderMap) -> Option<&'static str> {
    let value = headers.get("x-forwarded-proto")?.to_str().ok()?;
    let first = value.split(',').next()?.trim();
    if first.eq_ignore_ascii_case("https") {
        Some("https")
    } else if first.eq_ignore_ascii_case("http") {
        Some("http")
    } else {
        None
    }
}

pub(crate) async fn handler(
    State(_state): State<Arc<AuthzState>>,
    request: Request,
) -> Response {
    // The scheme comes from the proxy, then the request URI, then `http`.
    let (parts, _) = request.into_parts();
    let scheme = forwarded_proto(&parts.headers)
        .map(str::to_string)
        .or_else(|| parts.uri.scheme().map(std::string::ToString::to_string))
        .unwrap_or_else(|| "http".to_string());

    // The authority comes from the Host header, then the request URI, then
    // the default public port of the rebuild (EDGE_PUBLIC_PORT, 7000).
    let authority = parts
        .headers
        .get(axum::http::header::HOST)
        .and_then(|host| host.to_str().ok())
        .map(str::to_string)
        .or_else(|| parts.uri.authority().map(ToString::to_string))
        .unwrap_or_else(|| "localhost:7000".to_string());

    let base_url = format!("{scheme}://{authority}");
    let metadata = AuthZenMetadataResponse {
        policy_decision_point: base_url.clone(),
        access_evaluation_endpoint: format!("{base_url}/access/v1/evaluation"),
        access_evaluations_endpoint: format!("{base_url}/access/v1/evaluations"),
        search_subject_endpoint: format!("{base_url}/access/v1/search/subject"),
        search_resource_endpoint: format!("{base_url}/access/v1/search/resource"),
        search_action_endpoint: format!("{base_url}/access/v1/search/action"),
    };
    (StatusCode::OK, Json(metadata)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fixture;
    use axum::body::Body;
    use axum::routing::get;
    use axum::Router;
    use serde_json::Value;
    use tower::ServiceExt;

    async fn router() -> Router {
        let (state, _opa) = fixture(Some("right")).await;
        Router::new()
            .route(
                "/.well-known/authzen-configuration",
                get(handler),
            )
            .with_state(state)
    }

    async fn discovery(uri: &str, forwarded_proto: Option<&str>) -> Value {
        let mut builder = axum::http::Request::builder().method("GET").uri(uri);
        if let Some(proto) = forwarded_proto {
            builder = builder.header("X-Forwarded-Proto", proto);
        }
        let response = router().await
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn assert_all_urls(metadata: &Value, expected_base: &str) {
        assert_eq!(metadata["policy_decision_point"], expected_base);
        for (field, path) in [
            ("access_evaluation_endpoint", "/access/v1/evaluation"),
            ("access_evaluations_endpoint", "/access/v1/evaluations"),
            ("search_subject_endpoint", "/access/v1/search/subject"),
            ("search_action_endpoint", "/access/v1/search/action"),
            ("search_resource_endpoint", "/access/v1/search/resource"),
        ] {
            assert_eq!(metadata[field], format!("{expected_base}{path}"), "{field}");
        }
    }

    #[tokio::test]
    async fn discovery_answers_without_a_token() {
        // No Authorization header at all.
        let response = router().await
            .oneshot(
                axum::http::Request::builder()
                    .method("GET")
                    .uri("/.well-known/authzen-configuration")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn the_base_url_follows_the_host_header_then_the_uri_authority() {
        // The Host header wins over the request authority.
        let response = axum::http::Request::builder()
            .method("GET")
            .uri("/.well-known/authzen-configuration")
            .header("Host", "custom.example.com:8443")
            .body(Body::empty())
            .unwrap();
        let response = router().await.oneshot(response).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
        let metadata: Value = serde_json::from_slice(&bytes).unwrap();
        assert_all_urls(&metadata, "http://custom.example.com:8443");

        // Without a Host header the request authority names the PDP.
        let metadata = discovery(
            "https://pdp.example.com:7000/.well-known/authzen-configuration",
            None,
        )
        .await;
        assert_all_urls(&metadata, "https://pdp.example.com:7000");
    }

    #[tokio::test]
    async fn the_forwarded_proto_is_the_first_value_any_case() {
        let metadata = discovery(
            "/.well-known/authzen-configuration",
            Some(" HTTPS , http"),
        )
        .await;
        assert_all_urls(&metadata, "https://localhost:7000");
    }

    #[tokio::test]
    async fn an_unknown_forwarded_proto_is_never_reflected() {
        let metadata = discovery(
            "/.well-known/authzen-configuration",
            Some("https://evil"),
        )
        .await;
        assert_all_urls(&metadata, "http://localhost:7000");

        let metadata = discovery(
            "https://pdp.example.com/.well-known/authzen-configuration",
            Some("ftp"),
        )
        .await;
        assert_all_urls(&metadata, "https://pdp.example.com");
    }
}
