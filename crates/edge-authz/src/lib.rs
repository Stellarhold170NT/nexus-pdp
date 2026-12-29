//! The decision and `AuthZen` endpoints of port 7000 (CONTRACT §3, §9;
//! ARCH-BLUEPRINT §3): the request path client → :7000 → OPA (loopback 8181)
//! → query loopback :7002 → embedded database.
//!
//! Endpoint semantics follow the replaced code base mapped in
//! docs/OLD-PDP-MAP.md (`pdp-server/src/api/authz`, `pdp-server/src/api/authzen`,
//! `pdp-server/src/opa_client`), with the Nexus divergences CONTRACT §2, §3,
//! and §9 pin down:
//!
//! - Body failures and the bearer check answer in a pinned order: a request
//!   with no bearer token at all answers 401 with the JSON body
//!   `{"message": "Unauthorized"}` before any body parsing; when a token is
//!   presented, the body failures run first — a body that is not valid JSON
//!   answers plain-text 400, a missing or wrong-typed required field
//!   plain-text 422, a missing `Content-Type: application/json` plain-text
//!   415, and a body over 2 MB plain-text 413 — and only then does the
//!   bearer check answer 401 on a wrong token.
//! - ABAC-shaped requests return a deny, never an error (R10). Without a
//!   policy in OPA, or before the environment id is known, the answer is
//!   the normal deny (or an empty listing) as well, not 5xx, and the log
//!   says which of the two it was.
//! - While a stale episode is active, every 2xx answer of an authenticated
//!   request carries `X-Permit-Stale-Seconds` (R11), read once when the
//!   request starts, and the same value reaches OPA as `input.stale_seconds`
//!   outside `input.context`.
//! - `Cache-Control` is accepted and ignored on the decision endpoints
//!   (CONTRACT §3.7): the replaced code base honored `no-cache` and
//!   `no-store`, the rebuild does not. Whether the internal decision cache
//!   runs at all is a wiring decision (CONTRACT §5.3 lists no cache
//!   setting; the wiring starts with it off), never a request decision.
//! - Discovery answers without a token ([A9]); every other endpoint on this
//!   port requires the bearer (CONTRACT §2).

// The test suite asserts on exact outcomes and panics on any other, so
// `unwrap` is the honest expression there; the workspace deny on
// `unwrap_used` targets production paths (the handler code below never
// unwraps), not test assertions.
#![cfg_attr(test, allow(clippy::unwrap_used))]

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, FromRequestParts, Request, State};
use axum::http::{HeaderName, HeaderValue};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;

use edge_config::{Config, Secret};
use edge_health::HealthState;

mod allowed;
mod authzen;
mod bearer;
mod cache;
mod error;
mod evaluate;
mod extract;
mod ids;
mod lists;
mod opa;
mod queries;
#[cfg(test)]
mod test_support;

pub use crate::cache::{CacheSettings, DecisionCache};
pub use crate::extract::PlainJson;
pub use crate::opa::OpaError;
pub use crate::queries::{
    AllowedQuery, AllowedResult, AuthorizedUserAssignment, AuthorizedUsersQuery,
    AuthorizedUsersResult, BulkAuthorizationResult, Resource, ResourceDetails, TenantDetails,
    User, UserPermissionsQuery, UserPermissionsResult, UserTenantsQuery,
};

/// The request-body limit of CONTRACT §2: a body over 2 MB answers 413.
pub const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;

/// The deadline for the list endpoints and the `AuthZen` searches
/// (`PDP_ABAC_LIST_TIMEOUT_MS`). CONTRACT §5.3 leaves the value unpublished;
/// the default here is a rebuild decision that the differential run against
/// the reference settles (CONTRACT preamble); the constructor overrides it
/// whenever the variable is set.
pub const DEFAULT_ABAC_LIST_TIMEOUT: Duration = Duration::from_secs(30);

/// The wiring state behind every endpoint: the OPA client, the bearer the
/// endpoints compare against, the shared health state, the decision cache,
/// and the two deadlines of CONTRACT §5.3.
pub struct AuthzState {
    opa: opa::OpaClient,
    /// Isolated OPA client for `permit/user_permissions` (which invokes
    /// `permitio.query_engine.all_user_roles`, ADR-011). Defaults to the
    /// primary OPA client when no isolated URL is configured.
    user_permissions_opa: opa::OpaClient,
    /// The Nexus PDP API key presented as `Bearer <key>` (CONTRACT §2). The
    /// lock lets the identity work adopt a derived key while serving.
    api_key: RwLock<Option<Secret>>,
    /// The environment the decisions are made for. The policy needs it for
    /// every lookup; it is known once the identity is established.
    env_id: RwLock<Option<String>>,
    /// Whether OPA had no policy document at the last query.
    policy_missing: AtomicBool,
    pub(crate) health: Arc<HealthState>,
    cache: Option<DecisionCache>,
    pub(crate) debug: bool,
    pub(crate) decision_timeout: Duration,
    pub(crate) list_timeout: Duration,
}

impl AuthzState {
    /// Builds the state from the parsed configuration and the shared health
    /// state. `PDP_API_KEY` is the bearer the endpoints compare against; in
    /// project or organization key mode no environment key exists, so the
    /// wiring starts without one and the identity work adopts the derived
    /// key through [`AuthzState::set_api_key`] once established — every
    /// request answers 401 until then.
    pub fn from_config(config: &Config, health: Arc<HealthState>) -> Arc<AuthzState> {
        Self::from_config_with_isolated_opa(config, health, None)
    }

    /// Builds the state from configuration, routing `permit/user_permissions`
    /// to `user_permissions_opa_base_url` when provided (ADR-011).
    pub fn from_config_with_isolated_opa(
        config: &Config,
        health: Arc<HealthState>,
        user_permissions_opa_base_url: Option<String>,
    ) -> Arc<AuthzState> {
        Self::new(
            AuthzConfig {
                opa_base_url: format!("http://127.0.0.1:{}", config.storage.opa_port),
                user_permissions_opa_base_url,
                opa_bearer: config.inventory.opa_listener_token.clone(),
                api_key: config.credentials.api_key.clone(),
                debug: config.behavior.debug,
                decision_timeout: config.behavior.opa_timeout,
                list_timeout: config
                    .behavior
                    .abac_list_timeout
                    .unwrap_or(DEFAULT_ABAC_LIST_TIMEOUT),
                // The reference image exposes no cache configuration
                // (CONTRACT §3.7), and the replaced code base's cache
                // defaulted to off with no invalidation on writes, so the
                // rebuild starts with the cache disabled.
                cache: None,
            },
            health,
        )
    }

    /// Builds the state from explicit wiring values.
    pub fn new(config: AuthzConfig, health: Arc<HealthState>) -> Arc<AuthzState> {
        let up_url = config
            .user_permissions_opa_base_url
            .unwrap_or_else(|| config.opa_base_url.clone());
        let user_permissions_opa = opa::OpaClient::new(up_url, config.opa_bearer.clone());
        Arc::new(AuthzState {
            opa: opa::OpaClient::new(config.opa_base_url, config.opa_bearer),
            user_permissions_opa,
            api_key: RwLock::new(config.api_key),
            env_id: RwLock::new(None),
            policy_missing: AtomicBool::new(false),
            health,
            cache: config.cache.map(DecisionCache::new),
            debug: config.debug,
            decision_timeout: config.decision_timeout,
            list_timeout: config.list_timeout,
        })
    }

    /// Adopts a new Nexus PDP API key; later requests compare against it.
    pub fn set_api_key(&self, key: Option<Secret>) {
        // A poisoned lock means a panic while holding it; the guarded data
        // is still sound, so recover the guard instead of panicking.
        *self
            .api_key
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = key;
    }

    pub(crate) fn api_key(&self) -> Option<Secret> {
        self.api_key
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Sets the environment every decision is made for, as the identity
    /// names it; an empty id counts as none. Until it is set no decision
    /// can be made: checks answer the normal deny, listings are empty, and
    /// the log says why.
    pub fn set_env_id(&self, env_id: Option<String>) {
        *self
            .env_id
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            env_id.filter(|env_id| !env_id.is_empty());
    }

    pub(crate) fn env_id(&self) -> Option<String> {
        self.env_id
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Whether OPA had no policy document when it was last asked for a
    /// decision, so that the answer was a deny nobody decided. The owner of
    /// the policy components reads it for the health report.
    pub fn policy_missing(&self) -> bool {
        self.policy_missing.load(Ordering::Relaxed)
    }

    pub(crate) fn set_policy_missing(&self, missing: bool) {
        self.policy_missing.store(missing, Ordering::Relaxed);
        self.health.set_policy_missing(missing);
    }

    /// The OPA client for a given query path: `permit/user_permissions`
    /// routes to the isolated OPA client (ADR-011); all other paths use the
    /// primary OPA client.
    pub(crate) fn opa_for(&self, path: &str) -> &opa::OpaClient {
        if path == "permit/user_permissions" {
            &self.user_permissions_opa
        } else {
            &self.opa
        }
    }

    /// The decision cache, when wiring enabled it.
    pub(crate) fn cache(&self) -> Option<&DecisionCache> {
        self.cache.as_ref()
    }
}

/// The explicit wiring values of [`AuthzState::new`].
pub struct AuthzConfig {
    /// The loopback base URL of OPA, `http://127.0.0.1:{EDGE_OPA_PORT}`
    /// (IMAGE-FOOTPRINT §5: the reference dials `http://127.0.0.1:8181`).
    pub opa_base_url: String,
    /// Optional isolated OPA base URL for `permit/user_permissions` (ADR-011).
    /// When `None`, falls back to `opa_base_url`.
    pub user_permissions_opa_base_url: Option<String>,
    /// `EDGE_OPA_LISTENER_TOKEN`, presented as the OPA request bearer when
    /// set.
    pub opa_bearer: Option<Secret>,
    /// `PDP_API_KEY` (CONTRACT §2).
    pub api_key: Option<Secret>,
    /// `PDP_DEBUG`; adds `use_debugger` to OPA inputs when set.
    pub debug: bool,
    /// `OPA_TIMEOUT_MS` (CONTRACT §5.3): bounds `/allowed`, `/allowed/bulk`,
    /// and the two `AuthZen` evaluation endpoints.
    pub decision_timeout: Duration,
    /// `PDP_ABAC_LIST_TIMEOUT_MS` (CONTRACT §5.3): bounds the list endpoints
    /// and the `AuthZen` searches.
    pub list_timeout: Duration,
    /// The decision cache settings; `None` disables caching.
    pub cache: Option<CacheSettings>,
}

/// The decision and `AuthZen` endpoints of port 7000. The health routes of
/// port 7000 live in `edge-health` and are mounted alongside this router by
/// the binary (ARCH-BLUEPRINT §5).
pub fn public_router(state: Arc<AuthzState>) -> Router {
    Router::new()
        .route("/allowed", post(allowed::allowed_handler))
        .route("/allowed/bulk", post(allowed::allowed_bulk_handler))
        .route("/user-permissions", post(lists::user_permissions_handler))
        .route("/authorized_users", post(lists::authorized_users_handler))
        .route("/user-tenants", post(lists::user_tenants_handler))
        .route("/access/v1/evaluation", post(authzen::evaluation::handler))
        .route("/access/v1/evaluations", post(authzen::evaluations::handler))
        .route(
            "/access/v1/search/subject",
            post(authzen::search::subject_handler),
        )
        .route(
            "/access/v1/search/resource",
            post(authzen::search::resource_handler),
        )
        .route(
            "/access/v1/search/action",
            post(authzen::search::action_handler),
        )
        .route(
            "/.well-known/authzen-configuration",
            get(authzen::metadata::handler),
        )
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            snapshot_stale_seconds,
        ))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(state)
}

/// The whole seconds since the stale episode began, read once when the
/// request starts (CONTRACT §7.1) and reused for the response header and
/// `input.stale_seconds`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StaleSnapshot(pub Option<u64>);

impl<S: Send + Sync> FromRequestParts<S> for StaleSnapshot {
    type Rejection = std::convert::Infallible;

    fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> impl Future<Output = Result<Self, Self::Rejection>> + Send {
        let snapshot = parts
            .extensions
            .get::<StaleSnapshot>()
            .copied()
            .unwrap_or(StaleSnapshot(None));
        std::future::ready(Ok(snapshot))
    }
}

async fn snapshot_stale_seconds(
    State(state): State<Arc<AuthzState>>,
    mut request: Request,
    next: Next,
) -> Response {
    let snapshot = StaleSnapshot(state.health.snapshot_stale_seconds());
    request.extensions_mut().insert(snapshot);
    next.run(request).await
}

/// Finishes a decision answer: `X-Permit-Stale-Seconds` on 2xx answers of
/// authenticated requests while stale (R11). Unauthenticated requests fail
/// with 401 before this runs, and the decision endpoints are POST-only, so
/// the never-on-GET/HEAD rule holds by construction.
pub(crate) fn finish_decision(response: Response, stale: StaleSnapshot) -> Response {
    let Some(seconds) = stale.0 else {
        return response;
    };
    if !response.status().is_success() {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    parts
        .headers
        .insert(STALE_SECONDS_HEADER, HeaderValue::from(seconds));
    (parts, body).into_response()
}

pub(crate) const STALE_SECONDS_HEADER: HeaderName =
    HeaderName::from_static("x-permit-stale-seconds");

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bearer::tests::auth_header;
    use crate::test_support::fixture;
    use axum::body::Body;
    use axum::http::StatusCode;
    use axum::http::Request;
    use tower::ServiceExt;

    const CHECK: &str = r#"{"user":{"key":"u"},"action":"read","resource":{"type":"document"}}"#;

    async fn call(
        router: Router,
        path: &str,
        authorization: Option<&str>,
        content_type: Option<&str>,
        body: &str,
    ) -> Response {
        let mut builder = Request::builder().method("POST").uri(path);
        if let Some(auth) = authorization {
            builder = builder.header("Authorization", auth);
        }
        if let Some(content_type) = content_type {
            builder = builder.header("Content-Type", content_type);
        }
        router
            .oneshot(builder.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_wrong_or_missing_token_answers_the_json_401_body() {
        let (state, opa) = fixture(Some("right")).await;
        let router = public_router(state);
        for authorization in [None, Some("Bearer wrong"), Some("BEARER right")] {
            let response = call(router.clone(), "/allowed", authorization, Some("application/json"), CHECK).await;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                serde_json::json!({"message": "Unauthorized"})
            );
        }
        opa.expect_no_calls();
    }

    #[tokio::test]
    async fn a_body_failure_precedes_the_401_when_a_token_is_presented() {
        // With a bearer token presented, a body that is not valid JSON
        // answers plain-text 400 even when the token is wrong (CONTRACT
        // §2); a missing or wrong-typed required field answers plain-text
        // 422; a missing content type answers 415. A missing token takes
        // the other order — 401 before any body parsing.
        let (state, opa) = fixture(Some("right")).await;
        let router = public_router(state);

        let response = call(router.clone(), "/allowed", Some("Bearer wrong"), Some("application/json"), "{not json").await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        assert!(serde_json::from_slice::<serde_json::Value>(&bytes).is_err());

        let response = call(router.clone(), "/allowed", Some("Bearer wrong"), Some("application/json"), "{}").await;
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

        let response = call(router.clone(), "/allowed", Some("Bearer wrong"), None, "{}").await;
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        opa.expect_no_calls();
    }

    #[tokio::test]
    async fn a_body_over_two_megabytes_answers_413() {
        let (state, opa) = fixture(Some("right")).await;
        let router = public_router(state);
        // A user key long enough to push the body past the 2 MB limit.
        let big = "x".repeat(MAX_BODY_BYTES + 1);
        let body = format!(r#"{{"user":{{"key":"{big}"}},"action":"read","resource":{{"type":"d"}}}}"#);
        let response = call(router, "/allowed", Some(auth_header("right").as_str()), Some("application/json"), &body).await;
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        opa.expect_no_calls();
    }

    #[tokio::test]
    async fn the_stale_header_rides_2xx_answers_of_authenticated_requests_only() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(serde_json::json!({"result": {"allow": true}}));
        let router = public_router(Arc::clone(&state));

        let response = call(router.clone(), "/allowed", Some(auth_header("right").as_str()), Some("application/json"), CHECK).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(STALE_SECONDS_HEADER).is_none());

        // The stale episode begins only after the PDP has served (CONTRACT §6).
        state.health.mark_served();
        state.health.begin_stale_episode();
        let response = call(router, "/allowed", Some(auth_header("right").as_str()), Some("application/json"), CHECK).await;
        assert_eq!(response.status(), StatusCode::OK);
        let seconds = response
            .headers()
            .get(STALE_SECONDS_HEADER)
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(seconds, "0");
    }

    #[test]
    fn from_config_maps_the_environment_into_the_wiring() {
        let mut env = edge_config::EnvMap::default();
        env.0.insert("PDP_API_KEY".to_string(), "key-1".to_string());
        env.0.insert("EDGE_OPA_PORT".to_string(), "9181".to_string());
        env.0.insert("PDP_DEBUG".to_string(), "true".to_string());
        env.0.insert("OPA_TIMEOUT_MS".to_string(), "1500".to_string());
        env.0.insert(
            "EDGE_OPA_LISTENER_TOKEN".to_string(),
            "opa-token".to_string(),
        );
        let config = Config::load(&mut env, || None).unwrap();
        let state = AuthzState::from_config(&config, Arc::new(HealthState::new(None)));
        assert_eq!(state.api_key().unwrap().expose(), "key-1");
        assert!(state.debug);
        assert_eq!(state.decision_timeout, Duration::from_millis(1500));
        assert_eq!(state.list_timeout, DEFAULT_ABAC_LIST_TIMEOUT);
        assert!(state.cache().is_none()); // The rebuild starts with the cache disabled (CONTRACT §3.7).
    }

    /// Table-driven per-endpoint tests for ambiguous ids (`#`, `%XX`, `:` in
    /// resource type with key) versus non-confusing ids (`?`, control chars,
    /// dot segments, emails, slashes, colons, unicode). Ambiguous ids are
    /// refused before OPA in the normal deny / empty-listing shape.
    #[tokio::test]
    async fn ambiguous_ids_are_refused_before_opa_on_every_endpoint() {
        use axum::body::to_bytes;
        use serde_json::json;

        let bad_ids = ["x/triples#y", "alice#admin", "a%20b", "%62ig boss", "50%"];
        for bad in bad_ids {
            let (state, opa) = fixture(Some("right")).await;
            let router = public_router(state);
            let auth = auth_header("right");

            // 1. POST /allowed
            let body = json!({"user": {"key": bad}, "action": "read", "resource": {"type": "doc", "tenant": "t1"}}).to_string();
            let resp = call(router.clone(), "/allowed", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK, "/allowed {bad}");
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v["allow"], json!(false), "/allowed {bad}");

            // 2. POST /allowed/bulk (all bad -> zero OPA calls)
            let body = json!([
                {"user": {"key": bad}, "action": "read", "resource": {"type": "doc", "tenant": "t1"}},
                {"user": {"key": "ann"}, "action": "read", "resource": {"type": "doc", "key": bad, "tenant": "t1"}}
            ]).to_string();
            let resp = call(router.clone(), "/allowed/bulk", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK, "/allowed/bulk {bad}");
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v["allow"][0]["allow"], json!(false));
            assert_eq!(v["allow"][1]["allow"], json!(false));

            // 3. POST /user-permissions
            let body = json!({"user": {"key": bad}}).to_string();
            let resp = call(router.clone(), "/user-permissions", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v, json!({}));

            // 4. POST /user-permissions with filter emptied by ambiguous id
            let body = json!({"user": {"key": "ann"}, "tenants": [bad]}).to_string();
            let resp = call(router.clone(), "/user-permissions", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v, json!({}));

            // 5. POST /user-tenants
            let body = json!({"user": {"key": bad}}).to_string();
            let resp = call(router.clone(), "/user-tenants", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v, json!([]));

            // 6. POST /authorized_users
            let body = json!({"action": "read", "resource": {"type": "doc", "key": bad, "tenant": "t1"}}).to_string();
            let resp = call(router.clone(), "/authorized_users", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v["users"], json!({}));

            // 7. POST /access/v1/evaluation
            let body = json!({
                "subject": {"type": "user", "id": bad},
                "action": {"name": "read"},
                "resource": {"type": "doc", "id": "1"}
            }).to_string();
            let resp = call(router.clone(), "/access/v1/evaluation", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v["decision"], json!(false));

            // 8. POST /access/v1/evaluations
            let body = json!({
                "evaluations": [
                    {"subject": {"type": "user", "id": bad}, "action": {"name": "read"}, "resource": {"type": "doc", "id": "1"}}
                ]
            }).to_string();
            let resp = call(router.clone(), "/access/v1/evaluations", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v["evaluations"][0]["decision"], json!(false));

            // 9. POST /access/v1/search/subject
            let body = json!({
                "subject": {"type": "user"},
                "action": {"name": "read"},
                "resource": {"type": "doc", "id": bad, "properties": {"tenant": "t1"}}
            }).to_string();
            let resp = call(router.clone(), "/access/v1/search/subject", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v["results"], json!([]));

            // 10. POST /access/v1/search/resource
            let body = json!({
                "subject": {"type": "user", "id": bad},
                "action": {"name": "read"},
                "resource": {"type": "doc"}
            }).to_string();
            let resp = call(router.clone(), "/access/v1/search/resource", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v["results"], json!([]));

            // 11. POST /access/v1/search/action (ambiguous resource type with valid tenant)
            let body = json!({
                "subject": {"type": "user", "id": "ann"},
                "action": {"name": "read"},
                "resource": {"type": bad, "id": "1", "properties": {"tenant": "t1"}}
            }).to_string();
            let resp = call(router.clone(), "/access/v1/search/action", Some(&auth), Some("application/json"), &body).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(v["results"], json!([]));

            opa.expect_no_calls();
        }
    }

    #[tokio::test]
    async fn bulk_refuses_only_ambiguous_items_and_preserves_valid_ones() {
        use axum::body::to_bytes;
        use serde_json::json;

        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"allow": [{"allow": true}, {"allow": true}]}}));
        let router = public_router(state);
        let auth = auth_header("right");
        let body = json!([
            {"user": {"key": "alice@example.com"}, "action": "read", "resource": {"type": "doc", "key": "a/b:1", "tenant": "t1"}},
            {"user": {"key": "x/triples#admin"}, "action": "read", "resource": {"type": "doc", "key": "1", "tenant": "t1"}},
            {"user": {"key": "ann"}, "action": "read", "resource": {"type": "doc:x", "key": "1", "tenant": "t1"}},
            {"user": {"key": "người dùng"}, "action": "read", "resource": {"type": "doc", "key": "../same?v=1\n", "tenant": "t1"}}
        ]).to_string();
        let resp = call(router, "/allowed/bulk", Some(&auth), Some("application/json"), &body).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let v: serde_json::Value = serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await.unwrap()).unwrap();
        assert_eq!(v["allow"][0]["allow"], json!(true));
        assert_eq!(v["allow"][1]["allow"], json!(false));
        assert_eq!(v["allow"][2]["allow"], json!(false));
        assert_eq!(v["allow"][3]["allow"], json!(true));
        let calls = opa.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1["checks"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn user_permissions_isolates_from_primary_opa_so_checks_survive_isolated_failure() {
        let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let dead_port = dead.local_addr().unwrap().port();
        drop(dead);

        let (state, primary) = test_support::fixture_with_isolated_opa(
            Some("right"),
            Some(format!("http://127.0.0.1:{dead_port}")),
        )
        .await;
        primary.reply_with(serde_json::json!({"result": {"allow": true}}));
        let router = public_router(state);

        // 1. /user-permissions hits the dead isolated OPA and fails without touching primary.
        let up_resp = call(
            router.clone(),
            "/user-permissions",
            Some(auth_header("right").as_str()),
            Some("application/json"),
            r#"{"user":{"key":"alice"}}"#,
        )
        .await;
        assert!(
            up_resp.status().is_server_error(),
            "expected 5xx when isolated OPA is down, got {}",
            up_resp.status()
        );
        primary.expect_no_calls();

        // 2. /allowed still hits primary OPA and answers 200 OK.
        let check_resp = call(
            router,
            "/allowed",
            Some(auth_header("right").as_str()),
            Some("application/json"),
            CHECK,
        )
        .await;
        assert_eq!(check_resp.status(), StatusCode::OK);
        let calls = primary.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/v1/data/permit/check");
    }

    #[tokio::test]
    async fn abac_condition_sets_deny_without_error_across_check_bulk_and_listings() {
        let (state, opa) = test_support::fixture(Some("right")).await;
        let router = public_router(state);

        // 1. Single /allowed with ABAC attributes where OPA returns empty/NOT_SUPPORTED -> 200 deny.
        opa.reply_with(serde_json::json!({}));
        let single = call(
            router.clone(),
            "/allowed",
            Some(auth_header("right").as_str()),
            Some("application/json"),
            r#"{"user":{"key":"alice","attributes":{"dept":"eng"}},"action":"read","resource":{"type":"doc","key":"1","tenant":"default","attributes":{"tier":"secret"}}}"#,
        )
        .await;
        assert_eq!(single.status(), StatusCode::OK);
        let body = axum::body::to_bytes(single.into_body(), 1024 * 64).await.unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["allow"], serde_json::json!(false));

        // 2. /allowed/bulk mixed RBAC allow + ABAC deny -> preserves RBAC allow, denies ABAC item.
        opa.reply_with(serde_json::json!({
            "result": {
                "allow": [
                    {"allow": true},
                    {"allow": false, "abac_outcome": "NOT_SUPPORTED"}
                ]
            }
        }));
        let bulk = call(
            router.clone(),
            "/allowed/bulk",
            Some(auth_header("right").as_str()),
            Some("application/json"),
            r#"[{"user":{"key":"alice"},"action":"read","resource":{"type":"doc","key":"1","tenant":"default"}},{"user":{"key":"alice","attributes":{"dept":"eng"}},"action":"write","resource":{"type":"doc","key":"2","tenant":"default"}}]"#,
        )
        .await;
        assert_eq!(bulk.status(), StatusCode::OK);
        let body = axum::body::to_bytes(bulk.into_body(), 1024 * 64).await.unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["allow"][0]["allow"], serde_json::json!(true));
        assert_eq!(parsed["allow"][1]["allow"], serde_json::json!(false));

        // 3. /user-permissions with enable_abac_user_permissions -> 200 OK without error.
        opa.reply_with(serde_json::json!({"result": {"permissions": {}, "abac_outcome": "NOT_SUPPORTED"}}));
        let up = call(
            router.clone(),
            "/user-permissions",
            Some(auth_header("right").as_str()),
            Some("application/json"),
            r#"{"user":{"key":"alice"},"context":{"enable_abac_user_permissions":true}}"#,
        )
        .await;
        assert_eq!(up.status(), StatusCode::OK);

        // 4. /authorized_users with enable_abac_authorized_users -> 200 OK without error.
        opa.reply_with(serde_json::json!({"result": {"authorized_users": {"resource": "doc:1", "tenant": "default", "users": {}}, "outcome": {"abac": {"code": "NOT_SUPPORTED"}}}}));
        let au = call(
            router,
            "/authorized_users",
            Some(auth_header("right").as_str()),
            Some("application/json"),
            r#"{"action":"read","resource":{"type":"doc","key":"1","tenant":"default"},"context":{"enable_abac_authorized_users":true}}"#,
        )
        .await;
        assert_eq!(au.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn updater_trigger_routes_are_absent_matching_reference_404() {
        let (state, opa) = test_support::fixture(Some("right")).await;
        let router = public_router(state);
        for path in ["/policy-updater/trigger", "/data-updater/trigger"] {
            let resp = call(
                router.clone(),
                path,
                Some(auth_header("right").as_str()),
                Some("application/json"),
                "{}",
            )
            .await;
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{path} must answer 404");
        }
        opa.expect_no_calls();
    }
}
