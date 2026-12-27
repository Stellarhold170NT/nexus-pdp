//! The loopback servers behind OPA (CONTRACT §1): the query loopback on
//! 7002, which resolves relationship data for OPA, and the bundle loopback
//! on 7003, which serves OPA the Rego bundle. Both bind loopback only; the
//! binding and the server lifecycle belong to the binary wiring. The
//! store-backed query source of the `store` module evaluates the actor,
//! relation and attribute facts of the embedded database (ARCH-BLUEPRINT
//! §3: the loopback reads the store).

#![cfg_attr(test, allow(clippy::unwrap_used))]

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::{to_bytes, Body, Bytes};
use axum::extract::State;
use axum::http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, ETAG, IF_NONE_MATCH};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};

use edge_config::Secret;

mod bundle;
pub mod store;
mod triples;
mod wire;

pub use bundle::{Bundle, BundleHolder, BundleSource};
pub use wire::{PathId, TriplesQuery};

/// The deadline of a request without `X-Timeout`, unless the wiring sets
/// another: the default of `QUERY_DEFAULT_TIMEOUT_MS` (CONTRACT §5.3).
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(1);
/// The longest deadline a request may ask for, the most OPA asks for.
const MAX_TIMEOUT: Duration = Duration::from_secs(30);
/// The answer limit without `X-Max-Response-Bytes`, and the largest one a
/// request may ask for: the default and the maximum of the plug-in.
const DEFAULT_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 128 * 1024 * 1024;
/// The longest time one long poll of the bundle is held.
const MAX_BUNDLE_WAIT: Duration = Duration::from_secs(120);
/// The content type that tells OPA the bundle server supports long polls.
const BUNDLE_CONTENT_TYPE: &str = "application/vnd.openpolicyagent.bundles";

pub(crate) const ABAC_TIMEOUT: &str = "ABAC_TIMEOUT";
const ABAC_TOO_LARGE: &str = "ABAC_RESPONSE_TOO_LARGE";
pub(crate) const TIMEOUT: &str = "QUERY_TIMEOUT";
pub(crate) const TOO_LARGE: &str = "QUERY_RESPONSE_TOO_LARGE";

/// The bounds one request runs under.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub deadline: Instant,
    pub max_response_bytes: usize,
}

impl Limits {
    /// Reads `X-Timeout` (milliseconds) and `X-Max-Response-Bytes`.
    fn from_headers(headers: &HeaderMap, default_timeout: Duration) -> Result<Self, &'static str> {
        let timeout = match number(headers, "x-timeout")? {
            Some(millis) => Duration::from_millis(millis).min(MAX_TIMEOUT),
            None => default_timeout,
        };
        let max_response_bytes = match number(headers, "x-max-response-bytes")? {
            Some(bytes) => {
                usize::try_from(bytes).map_or(MAX_RESPONSE_BYTES, |b| b.min(MAX_RESPONSE_BYTES))
            }
            None => DEFAULT_RESPONSE_BYTES,
        };
        Ok(Self {
            deadline: Instant::now() + timeout,
            max_response_bytes,
        })
    }

    /// Fails once the deadline passed. Sources call this between store
    /// reads, so that work nobody waits for stops.
    pub(crate) fn check(&self) -> Result<(), triples::ReadError> {
        if Instant::now() < self.deadline {
            Ok(())
        } else {
            Err(triples::ReadError::Deadline)
        }
    }
}

/// One positive number in a header, `None` when the header is absent.
fn number(headers: &HeaderMap, name: &str) -> Result<Option<u64>, &'static str> {
    let Some(value) = headers.get(name) else {
        return Ok(None);
    };
    value
        .to_str()
        .ok()
        .and_then(|text| text.trim().parse::<u64>().ok())
        .filter(|&number| number > 0)
        .map(Some)
        .ok_or("a limit header is not a positive number")
}

/// The database-backed side of the query loopback. The store-backed
/// implementation is [`store::StoreSource`]; the routes, the token gate,
/// and the request limits below are the loopback contract.
///
/// The loopback runs every call on a thread that may block and stops
/// waiting at the deadline; an implementation that makes several reads
/// checks the deadline between them.
#[async_trait]
pub trait QuerySource: Send + Sync {
    async fn abac_evaluate(&self, body: Bytes, limits: Limits) -> Response;
    async fn abac_evaluate_bulk(&self, body: Bytes, limits: Limits) -> Response;
    /// The assignments and relationships behind the roles of one actor.
    /// An unknown actor is 200 with empty lists; a failed read is an
    /// error status, because OPA takes empty lists for "no roles".
    async fn actor_triples(&self, id: PathId, query: TriplesQuery, limits: Limits) -> Response;
    /// The same behind the users of one instance.
    async fn instance_triples(&self, id: PathId, query: TriplesQuery, limits: Limits) -> Response;
    async fn tenant_attributes(&self, body: Bytes, limits: Limits) -> Response;
}

#[derive(Clone)]
struct QueryState {
    token: Option<Secret>,
    source: Arc<dyn QuerySource>,
    default_timeout: Duration,
}

/// The query loopback of CONTRACT §1 (IMAGE-FOOTPRINT §3: the internal
/// `/v1/abac/...`, `/v1/actors/...`, `/v1/instances/...`, and
/// `/v1/tenants/attributes` routes). Every route requires the bearer
/// `EDGE_QUERY_LOOPBACK_TOKEN`; with the token unset the loopback fails
/// closed and serves nothing. Only `GET /health` asks for no bearer: OPA
/// probes it once at start and exits unless it answers 2xx, so it reports
/// 503 while the token is unset.
pub fn query_router(token: Option<Secret>, source: Arc<dyn QuerySource>) -> Router {
    query_router_with_timeout(token, source, DEFAULT_TIMEOUT)
}

/// [`query_router`] with the deadline of requests that name none.
pub fn query_router_with_timeout(
    token: Option<Secret>,
    source: Arc<dyn QuerySource>,
    default_timeout: Duration,
) -> Router {
    let state = QueryState {
        token,
        source,
        default_timeout,
    };
    Router::new()
        .route("/v1/abac/evaluate", post(abac_evaluate))
        .route("/v1/abac/evaluate/bulk", post(abac_evaluate_bulk))
        .route("/v1/actors/{*rest}", get(actor_triples))
        .route("/v1/instances/{*rest}", get(instance_triples))
        .route("/v1/tenants/attributes", post(tenant_attributes))
        .fallback(|| async { StatusCode::NOT_FOUND })
        .layer(middleware::from_fn_with_state(
            state.clone(),
            require_loopback_token,
        ))
        .route("/health", get(health))
        .with_state(state)
}

async fn health(State(state): State<QueryState>) -> Response {
    let (status, text) = match state.token {
        Some(_) => (StatusCode::OK, "ok"),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            "no loopback token is configured",
        ),
    };
    (status, Json(serde_json::json!({ "status": text }))).into_response()
}

async fn abac_evaluate(
    State(state): State<QueryState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let source = Arc::clone(&state.source);
    bounded(&state, &headers, ABAC_CODES, move |limits| async move {
        source.abac_evaluate(body, limits).await
    })
    .await
}

async fn abac_evaluate_bulk(
    State(state): State<QueryState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let source = Arc::clone(&state.source);
    bounded(&state, &headers, ABAC_CODES, move |limits| async move {
        source.abac_evaluate_bulk(body, limits).await
    })
    .await
}

async fn tenant_attributes(
    State(state): State<QueryState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let source = Arc::clone(&state.source);
    bounded(&state, &headers, QUERY_CODES, move |limits| async move {
        source.tenant_attributes(body, limits).await
    })
    .await
}

async fn actor_triples(State(state): State<QueryState>, headers: HeaderMap, uri: Uri) -> Response {
    let (id, query) = match triples_request(&uri, "/v1/actors/") {
        Ok(request) => request,
        Err(refusal) => return *refusal,
    };
    let source = Arc::clone(&state.source);
    bounded(&state, &headers, QUERY_CODES, move |limits| async move {
        source.actor_triples(id, query, limits).await
    })
    .await
}

async fn instance_triples(
    State(state): State<QueryState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let (id, query) = match triples_request(&uri, "/v1/instances/") {
        Ok(request) => request,
        Err(refusal) => return *refusal,
    };
    let source = Arc::clone(&state.source);
    bounded(&state, &headers, QUERY_CODES, move |limits| async move {
        source.instance_triples(id, query, limits).await
    })
    .await
}

/// Reads one triples request line, or the refusal it gets: 400 for a line
/// the plug-in does not write, 409 for one that more than one id leads to.
fn triples_request(uri: &Uri, prefix: &str) -> Result<(PathId, TriplesQuery), Box<Response>> {
    let Some(raw) = wire::triples_id(uri.path(), prefix) else {
        return Err(Box::new(StatusCode::NOT_FOUND.into_response()));
    };
    let id = wire::path_id(raw).map_err(|refusal| match refusal {
        wire::Refusal::Malformed(reason) => Box::new(refused(reason)),
        wire::Refusal::Ambiguous(reason) => Box::new(ambiguous(reason)),
    })?;
    let query = wire::triples_query(uri.query()).map_err(|reason| Box::new(refused(reason)))?;
    Ok((id, query))
}

/// The error codes of one route family for a passed deadline and for an
/// answer over the limit.
type Codes = (&'static str, &'static str);
const ABAC_CODES: Codes = (ABAC_TIMEOUT, ABAC_TOO_LARGE);
const QUERY_CODES: Codes = (TIMEOUT, TOO_LARGE);

/// Runs one source call within the limits of its request: 504 once the
/// deadline passed, 422 for an answer over the size limit. The store
/// blocks the thread it is read on, so the call gets a thread of its own
/// and the deadline holds even while a read is stuck. The call itself ends
/// at the deadline too: one that still waits for its turn at the store
/// must not take it once the answer is out.
async fn bounded<F>(
    state: &QueryState,
    headers: &HeaderMap,
    codes: Codes,
    call: impl FnOnce(Limits) -> F,
) -> Response
where
    F: std::future::Future<Output = Response> + Send + 'static,
{
    let limits = match Limits::from_headers(headers, state.default_timeout) {
        Ok(limits) => limits,
        Err(reason) => return refused(reason),
    };
    let work = call(limits);
    let runtime = tokio::runtime::Handle::current();
    let task = tokio::task::spawn_blocking(move || {
        // A call that waited for a free thread past its deadline is not
        // started any more.
        limits.check().ok()?;
        runtime.block_on(async {
            tokio::time::timeout_at(limits.deadline.into(), work)
                .await
                .ok()
        })
    });
    let mut response = match tokio::time::timeout_at(limits.deadline.into(), task).await {
        Ok(Ok(Some(response))) => within_size(response, codes.1, limits).await,
        Ok(Ok(None)) | Err(_) => timed_out(codes.0),
        Ok(Err(_)) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    if let Some(id) = headers.get("x-corr-id") {
        response.headers_mut().insert("x-corr-id", id.clone());
    }
    response
}

async fn within_size(response: Response, code: &'static str, limits: Limits) -> Response {
    if !response.status().is_success() {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    match to_bytes(body, limits.max_response_bytes).await {
        Ok(bytes) => {
            parts.headers.remove(CONTENT_LENGTH);
            Response::from_parts(parts, Body::from(bytes))
        }
        Err(_) => too_large(code, limits),
    }
}

pub(crate) fn timed_out(code: &str) -> Response {
    (
        StatusCode::GATEWAY_TIMEOUT,
        Json(serde_json::json!({ "code": code })),
    )
        .into_response()
}

pub(crate) fn too_large(code: &str, limits: Limits) -> Response {
    let body = serde_json::json!({ "code": code, "limit_bytes": limits.max_response_bytes });
    (StatusCode::UNPROCESSABLE_ENTITY, Json(body)).into_response()
}

fn refused(reason: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "message": reason })),
    )
        .into_response()
}

pub(crate) fn ambiguous(reason: &str) -> Response {
    (
        StatusCode::CONFLICT,
        Json(serde_json::json!({ "message": reason })),
    )
        .into_response()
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

/// The bundle loopback of CONTRACT §1: `GET /bundle` for the bundle
/// service of OPA.
///
/// The answer carries a strong `ETag` over the content and the content
/// type that switches OPA to long polling. A request whose
/// `If-None-Match` names the current bundle gets 304; with
/// `Prefer: wait=SECONDS` it is held until a new bundle is published or
/// the time is up. While nothing is published the answer is 404 at once.
/// The cited sources list no credential for this loopback, so it asks for
/// none.
pub fn bundle_router(source: Arc<dyn BundleSource>) -> Router {
    Router::new().route(
        "/bundle",
        get(|headers: HeaderMap| async move { serve_bundle(source.as_ref(), &headers).await }),
    )
}

async fn serve_bundle(source: &dyn BundleSource, headers: &HeaderMap) -> Response {
    let Some(mut bundle) = source.current_bundle().await else {
        return (StatusCode::NOT_FOUND, "no bundle assembled").into_response();
    };
    if holds(headers, bundle.etag()) {
        if let Some(wait) = preferred_wait(headers) {
            let _ = tokio::time::timeout(wait, source.changed_from(bundle.etag())).await;
            match source.current_bundle().await {
                Some(current) => bundle = current,
                None => return (StatusCode::NOT_FOUND, "no bundle assembled").into_response(),
            }
        }
    }
    let described = [
        (ETAG, bundle.etag().to_string()),
        (CONTENT_TYPE, BUNDLE_CONTENT_TYPE.to_string()),
    ];
    if holds(headers, bundle.etag()) {
        (StatusCode::NOT_MODIFIED, described).into_response()
    } else {
        (described, bundle.bytes().clone()).into_response()
    }
}

/// Whether `If-None-Match` names the tag. A `*` does not count: it says
/// nothing about which bundle the caller holds.
fn holds(headers: &HeaderMap, etag: &str) -> bool {
    headers
        .get_all(IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .any(|tag| tag.strip_prefix("W/").unwrap_or(tag) == etag)
}

/// The `wait` preference in seconds, as in
/// `Prefer: modes=snapshot,delta;wait=10`.
fn preferred_wait(headers: &HeaderMap) -> Option<Duration> {
    headers
        .get_all("prefer")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split([',', ';']))
        .find_map(|item| {
            item.trim()
                .strip_prefix("wait=")?
                .trim()
                .parse::<u64>()
                .ok()
        })
        .map(|seconds| Duration::from_secs(seconds).min(MAX_BUNDLE_WAIT))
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
        async fn abac_evaluate(&self, _body: Bytes, _limits: Limits) -> Response {
            (StatusCode::OK, "evaluated").into_response()
        }
        async fn abac_evaluate_bulk(&self, _body: Bytes, _limits: Limits) -> Response {
            (StatusCode::OK, "evaluated-bulk").into_response()
        }
        async fn actor_triples(
            &self,
            _id: PathId,
            _query: TriplesQuery,
            _limits: Limits,
        ) -> Response {
            (StatusCode::OK, "actor").into_response()
        }
        async fn instance_triples(
            &self,
            _id: PathId,
            _query: TriplesQuery,
            _limits: Limits,
        ) -> Response {
            (StatusCode::OK, "instance").into_response()
        }
        async fn tenant_attributes(&self, _body: Bytes, _limits: Limits) -> Response {
            (StatusCode::OK, "tenant").into_response()
        }
    }

    struct NoBundle;

    #[async_trait]
    impl BundleSource for NoBundle {
        async fn current_bundle(&self) -> Option<Bundle> {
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
            async fn current_bundle(&self) -> Option<Bundle> {
                Some(Bundle::new("rego-bundle-bytes"))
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

    async fn get_with(router: &Router, path: &str, headers: &[(&str, &str)]) -> Response {
        let mut builder = Request::builder().uri(path);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        router
            .clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn only_health_answers_without_the_bearer() {
        let router = query_router(Some(token()), Arc::new(FixedQuery));
        assert_eq!(
            get_with(&router, "/health", &[]).await.status(),
            StatusCode::OK
        );
        for path in [
            "/v1/actors/user:a/triples",
            "/v1/instances/a:b/c/triples",
            "/v1/actors/x",
            "/other",
            "/",
        ] {
            assert_eq!(
                get_with(&router, path, &[]).await.status(),
                StatusCode::UNAUTHORIZED,
                "{path}"
            );
        }
        let router = query_router(None, Arc::new(FixedQuery));
        assert_eq!(
            get_with(&router, "/health", &[]).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    /// Echoes the id and the filters it was asked with.
    struct EchoQuery;

    #[async_trait]
    impl QuerySource for EchoQuery {
        async fn abac_evaluate(&self, _body: Bytes, _limits: Limits) -> Response {
            // A stuck read: the thread is blocked, not the task.
            std::thread::sleep(Duration::from_millis(500));
            StatusCode::OK.into_response()
        }
        async fn abac_evaluate_bulk(&self, _body: Bytes, _limits: Limits) -> Response {
            "x".repeat(100).into_response()
        }
        async fn actor_triples(
            &self,
            id: PathId,
            query: TriplesQuery,
            _limits: Limits,
        ) -> Response {
            format!("{} {:?}", id.id, query.tenants).into_response()
        }
        async fn instance_triples(
            &self,
            id: PathId,
            _query: TriplesQuery,
            _limits: Limits,
        ) -> Response {
            id.id.into_response()
        }
        async fn tenant_attributes(&self, _body: Bytes, _limits: Limits) -> Response {
            StatusCode::OK.into_response()
        }
    }

    const BEARER: (&str, &str) = ("Authorization", "Bearer loopback-token");

    async fn text(response: Response) -> String {
        String::from_utf8(to_bytes(response.into_body(), 1024).await.unwrap().to_vec()).unwrap()
    }

    #[tokio::test]
    async fn an_id_reaches_the_source_whole_or_not_at_all() {
        let router = query_router(Some(token()), Arc::new(EchoQuery));
        for (path, want) in [
            (
                "/v1/actors/user:a/b/triples?env_id=e&tenants=t1",
                "user:a/b [\"t1\"]",
            ),
            ("/v1/actors/user:a%20b/triples?env_id=e", "user:a b []"),
            (
                "/v1/actors/user:x/triples/triples?env_id=e",
                "user:x/triples []",
            ),
            ("/v1/instances/doc:a/b/triples?env_id=e", "doc:a/b"),
        ] {
            let response = get_with(&router, path, &[BEARER]).await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            assert_eq!(text(response).await, want);
        }
        for (path, status) in [
            ("/v1/actors/user:a?b/triples&env_id=e", 404),
            ("/v1/actors/user:a?env_id=e", 404),
            ("/v1/actors/user:x/triples?y/triples&env_id=e", 400),
            (
                "/v1/actors/user:x/triples?resources=doc/triples&env_id=e",
                400,
            ),
            // What is left of `user:x/triples?tenants=t1#y`.
            ("/v1/actors/user:x/triples?tenants=t1&env_id=e", 400),
        ] {
            assert_eq!(
                get_with(&router, path, &[BEARER]).await.status().as_u16(),
                status,
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn the_limit_headers_bound_a_request() {
        let router = query_router(Some(token()), Arc::new(EchoQuery));
        let post = |path: &'static str, header: (&'static str, &'static str)| {
            let request = Request::builder()
                .method("POST")
                .uri(path)
                .header(BEARER.0, BEARER.1)
                .header(header.0, header.1)
                .header("X-Corr-Id", "c1")
                .body(Body::from("{}"))
                .unwrap();
            router.clone().oneshot(request)
        };
        let started = Instant::now();
        let response = post("/v1/abac/evaluate", ("X-Timeout", "50"))
            .await
            .unwrap();
        assert!(started.elapsed() < Duration::from_millis(400));
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(response.headers()["x-corr-id"], "c1");
        assert_eq!(text(response).await, r#"{"code":"ABAC_TIMEOUT"}"#);

        let response = post("/v1/abac/evaluate/bulk", ("X-Max-Response-Bytes", "99"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            text(response).await,
            r#"{"code":"ABAC_RESPONSE_TOO_LARGE","limit_bytes":99}"#
        );
        let response = post("/v1/abac/evaluate/bulk", ("X-Max-Response-Bytes", "100"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        for value in ["0", "-1", "soon"] {
            let response = post("/v1/abac/evaluate/bulk", ("X-Timeout", value))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{value}");
        }
    }

    #[test]
    fn a_deadline_is_the_asked_one_the_default_or_the_longest() {
        let within = |asked: Option<&str>| {
            let mut headers = HeaderMap::new();
            if let Some(asked) = asked {
                headers.insert("x-timeout", asked.parse().unwrap());
            }
            let before = Instant::now();
            let limits = Limits::from_headers(&headers, Duration::from_secs(7)).unwrap();
            limits.deadline.duration_since(before)
        };
        let near = |got: Duration, want: u64| {
            got >= Duration::from_secs(want) && got < Duration::from_secs(want + 2)
        };
        assert!(near(within(None), 7));
        assert!(near(within(Some("20000")), 20));
        for long in ["30001", "3600000", "18446744073709551615"] {
            assert!(near(within(Some(long)), 30), "{long}");
        }
    }

    /// A store with one lock and a read that blocks its thread.
    #[derive(Default)]
    struct OneAtATime {
        lock: tokio::sync::Mutex<()>,
        started: std::sync::atomic::AtomicUsize,
    }

    impl OneAtATime {
        async fn read(&self) -> Response {
            let _turn = self.lock.lock().await;
            self.started
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            std::thread::sleep(Duration::from_millis(50));
            StatusCode::OK.into_response()
        }
    }

    #[async_trait]
    impl QuerySource for OneAtATime {
        async fn abac_evaluate(&self, _body: Bytes, _limits: Limits) -> Response {
            self.read().await
        }
        async fn abac_evaluate_bulk(&self, _body: Bytes, _limits: Limits) -> Response {
            self.read().await
        }
        async fn actor_triples(&self, _: PathId, _: TriplesQuery, _: Limits) -> Response {
            self.read().await
        }
        async fn instance_triples(&self, _: PathId, _: TriplesQuery, _: Limits) -> Response {
            self.read().await
        }
        async fn tenant_attributes(&self, _body: Bytes, _limits: Limits) -> Response {
            self.read().await
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_burst_that_timed_out_leaves_the_store_free() {
        let store = Arc::new(OneAtATime::default());
        let router = query_router(Some(token()), Arc::clone(&store) as Arc<dyn QuerySource>);
        let calls: Vec<_> = (0..200)
            .map(|_| {
                let router = router.clone();
                tokio::spawn(async move {
                    let headers = [BEARER, ("X-Timeout", "300")];
                    get_with(&router, "/v1/actors/user:a/triples", &headers)
                        .await
                        .status()
                })
            })
            .collect();
        let mut late = 0;
        for call in calls {
            late += usize::from(call.await.unwrap() == StatusCode::GATEWAY_TIMEOUT);
        }
        assert!(late > 150, "{late} calls timed out");
        // One read may still run; nothing else waits for the store.
        let freed = Instant::now();
        drop(store.lock.lock().await);
        assert!(freed.elapsed() < Duration::from_secs(1));
        tokio::time::sleep(Duration::from_millis(300)).await;
        let started = store.started.load(std::sync::atomic::Ordering::Relaxed);
        assert!(started < 50, "{started} calls read the store");
    }

    #[tokio::test]
    async fn a_bundle_is_sent_once_per_content() {
        let holder = Arc::new(BundleHolder::default());
        let router = bundle_router(Arc::clone(&holder) as Arc<dyn BundleSource>);
        assert_eq!(
            get_with(&router, "/bundle", &[("Prefer", "wait=5")])
                .await
                .status(),
            StatusCode::NOT_FOUND
        );
        let etag = holder.publish("one");
        let response = get_with(&router, "/bundle", &[]).await;
        assert_eq!(response.headers()[ETAG], etag.as_str());
        assert_eq!(response.headers()[CONTENT_TYPE], BUNDLE_CONTENT_TYPE);
        assert_eq!(text(response).await, "one");
        let response = get_with(&router, "/bundle", &[("If-None-Match", &etag)]).await;
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(response.headers()[ETAG], etag.as_str());
        assert_eq!(response.headers()[CONTENT_TYPE], BUNDLE_CONTENT_TYPE);
        for other in ["\"else\"", "*"] {
            let response = get_with(&router, "/bundle", &[("If-None-Match", other)]).await;
            assert_eq!(response.status(), StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn a_long_poll_ends_with_the_next_bundle_the_wait_or_the_close() {
        let holder = Arc::new(BundleHolder::default());
        let router = bundle_router(Arc::clone(&holder) as Arc<dyn BundleSource>);
        let etag = holder.publish("one");
        let poll = |wait: &'static str| {
            let (router, etag) = (router.clone(), etag.clone());
            tokio::spawn(async move {
                let started = Instant::now();
                let headers = [("If-None-Match", etag.as_str()), ("Prefer", wait)];
                (
                    get_with(&router, "/bundle", &headers).await,
                    started.elapsed(),
                )
            })
        };
        let (response, waited) = poll("modes=snapshot,delta;wait=1").await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert!(waited >= Duration::from_secs(1));

        let waiting = poll("modes=snapshot,delta;wait=60");
        tokio::time::sleep(Duration::from_millis(50)).await;
        holder.publish("one");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "the same content is no new bundle");
        holder.publish("two");
        let (response, waited) = waiting.await.unwrap();
        assert_eq!(text(response).await, "two");
        assert!(waited < Duration::from_secs(30), "woken, not timed out");

        let etag = Bundle::new("two").etag().to_string();
        let headers = [("If-None-Match", etag.as_str()), ("Prefer", "wait=60")];
        let started = Instant::now();
        let (response, ()) = tokio::join!(get_with(&router, "/bundle", &headers), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            holder.close();
        });
        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    }
}
