//! The loopback servers behind OPA (CONTRACT §1): the query loopback on
//! 7002, which resolves relationship data for OPA, and the bundle loopback
//! on 7003, which serves OPA the Rego bundle. Both bind loopback only; the
//! binding and the server lifecycle belong to the binary wiring. The
//! store-backed query source of the `store` module evaluates the actor,
//! relation and attribute facts of the embedded database (ARCH-BLUEPRINT
//! §3: the loopback reads the store).

#![cfg_attr(test, allow(clippy::unwrap_used))]

use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};

use edge_config::Secret;

pub mod store;

/// The database-backed side of the query loopback. The store-backed
/// implementation is [`store::StoreSource`]; the routes, the token gate,
/// and the response pass-through below are the loopback contract.
#[async_trait]
pub trait QuerySource: Send + Sync {
    async fn abac_evaluate(&self, body: Bytes) -> Response;
    async fn abac_evaluate_bulk(&self, body: Bytes) -> Response;
    async fn actor_triples(&self, actor_id: String) -> Response;
    async fn instance_triples(&self, instance_id: String) -> Response;
    async fn tenant_attributes(&self, body: Bytes) -> Response;
}

/// The bundle provider: the current Rego bundle bytes, or `None` while no
/// bundle has been assembled.
#[async_trait]
pub trait BundleSource: Send + Sync {
    async fn current_bundle(&self) -> Option<Bytes>;
}

#[derive(Clone)]
struct QueryState {
    token: Option<Secret>,
    source: Arc<dyn QuerySource>,
}

/// The query loopback of CONTRACT §1 (IMAGE-FOOTPRINT §3: the internal
/// `/v1/abac/...`, `/v1/actors/...`, `/v1/instances/...`, and
/// `/v1/tenants/attributes` routes). Every route requires the bearer
/// `EDGE_QUERY_LOOPBACK_TOKEN`; with the token unset the loopback fails
/// closed and serves nothing.
pub fn query_router(token: Option<Secret>, source: Arc<dyn QuerySource>) -> Router {
    let state = QueryState { token, source };
    Router::new()
        .route(
            "/v1/abac/evaluate",
            post(|State(state): State<QueryState>, body: Bytes| async move {
                state.source.abac_evaluate(body).await
            }),
        )
        .route(
            "/v1/abac/evaluate/bulk",
            post(|State(state): State<QueryState>, body: Bytes| async move {
                state.source.abac_evaluate_bulk(body).await
            }),
        )
        .route(
            "/v1/actors/{actor_id}/triples",
            get(
                |State(state): State<QueryState>, Path(actor_id): Path<String>| async move {
                    state.source.actor_triples(actor_id).await
                },
            ),
        )
        .route(
            "/v1/instances/{instance_id}/triples",
            get(
                |State(state): State<QueryState>, Path(instance_id): Path<String>| async move {
                    state.source.instance_triples(instance_id).await
                },
            ),
        )
        .route(
            "/v1/tenants/attributes",
            post(|State(state): State<QueryState>, body: Bytes| async move {
                state.source.tenant_attributes(body).await
            }),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_loopback_token,
        ))
        .with_state(state)
}

async fn require_loopback_token(
    State(state): State<QueryState>,
    headers: HeaderMap,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    let Some(expected) = state.token.as_ref() else {
        return unauthorized();
    };
    let presented = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(bearer_token);
    match presented {
        Some(token) if constant_time_eq(token, expected.expose()) => next.run(request).await,
        _ => unauthorized(),
    }
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({"message": "Unauthorized"})),
    )
        .into_response()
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

/// Compares without short-circuiting on content, so a caller probing the
/// loopback token learns at most the length of the expected value.
fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// The bundle loopback of CONTRACT §1.
///
/// The cited sources settle neither the route path nor any credential for
/// this loopback (CONTRACT §1 lists none), so this skeleton serves the
/// bundle bytes unauthenticated at a single mount and the differential run
/// against 0.8.4 settles path and authentication before the rebuild
/// hard-codes either.
pub fn bundle_router(source: Arc<dyn BundleSource>) -> Router {
    Router::new().route(
        "/bundle",
        get(|| async move {
            match source.current_bundle().await {
                Some(bytes) => (
                    [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
                    bytes,
                )
                    .into_response(),
                None => (StatusCode::NOT_FOUND, "no bundle assembled").into_response(),
            }
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    struct FixedQuery;

    #[async_trait]
    impl QuerySource for FixedQuery {
        async fn abac_evaluate(&self, _body: Bytes) -> Response {
            (StatusCode::OK, "evaluated").into_response()
        }
        async fn abac_evaluate_bulk(&self, _body: Bytes) -> Response {
            (StatusCode::OK, "evaluated-bulk").into_response()
        }
        async fn actor_triples(&self, _actor_id: String) -> Response {
            (StatusCode::OK, "actor").into_response()
        }
        async fn instance_triples(&self, _instance_id: String) -> Response {
            (StatusCode::OK, "instance").into_response()
        }
        async fn tenant_attributes(&self, _body: Bytes) -> Response {
            (StatusCode::OK, "tenant").into_response()
        }
    }

    struct NoBundle;

    #[async_trait]
    impl BundleSource for NoBundle {
        async fn current_bundle(&self) -> Option<Bytes> {
            None
        }
    }

    fn token() -> Secret {
        Secret::from("loopback-token".to_string())
    }

    async fn call(
        router: Router,
        method: &str,
        path: &str,
        authorization: Option<&str>,
        body: &'static str,
    ) -> (StatusCode, String) {
        let mut builder = Request::builder().method(method).uri(path);
        if let Some(auth) = authorization {
            builder = builder.header("Authorization", auth);
        }
        let response = router
            .oneshot(builder.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&bytes).to_string())
    }

    #[tokio::test]
    async fn the_query_loopback_fails_closed_without_a_token() {
        let router = query_router(None, Arc::new(FixedQuery));
        let (status, _) = call(
            router,
            "POST",
            "/v1/abac/evaluate",
            Some("Bearer loopback-token"),
            "{}",
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn the_query_loopback_rejects_a_wrong_or_absent_token() {
        let router = query_router(Some(token()), Arc::new(FixedQuery));
        for auth in [None, Some("Bearer wrong"), Some("BEARER loopback-token")] {
            let (status, _) = call(router.clone(), "POST", "/v1/abac/evaluate", auth, "{}").await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "auth {auth:?}");
        }
    }

    #[tokio::test]
    async fn the_query_loopback_serves_verified_calls_on_every_route() {
        let router = query_router(Some(token()), Arc::new(FixedQuery));
        let (status, body) = call(
            router.clone(),
            "POST",
            "/v1/abac/evaluate",
            Some("Bearer loopback-token"),
            "{}",
        )
        .await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, "evaluated"));

        let (status, _) = call(
            router.clone(),
            "POST",
            "/v1/abac/evaluate/bulk",
            Some("bearer loopback-token"),
            "{}",
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            router.clone(),
            "GET",
            "/v1/actors/a1/triples",
            Some("Bearer loopback-token"),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            router.clone(),
            "GET",
            "/v1/instances/i1/triples",
            Some("Bearer loopback-token"),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            router,
            "POST",
            "/v1/tenants/attributes",
            Some("Bearer loopback-token"),
            "{}",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn the_bundle_loopback_answers_404_without_a_bundle() {
        let router = bundle_router(Arc::new(NoBundle));
        let (status, _) = call(router, "GET", "/bundle", None, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn the_bundle_loopback_serves_the_current_bundle() {
        struct WithBundle;
        #[async_trait]
        impl BundleSource for WithBundle {
            async fn current_bundle(&self) -> Option<Bytes> {
                Some(Bytes::from_static(b"rego-bundle-bytes"))
            }
        }
        let router = bundle_router(Arc::new(WithBundle));
        let (status, body) = call(router, "GET", "/bundle", None, "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "rego-bundle-bytes");
    }

    #[test]
    fn the_token_compare_only_leaks_length() {
        assert!(constant_time_eq("abc", "abc"));
        assert!(!constant_time_eq("abc", "abd"));
        assert!(!constant_time_eq("abc", "abcd"));
    }
}
