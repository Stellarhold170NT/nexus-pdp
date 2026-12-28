//! The product binary: `edge-pdp run [--dev-fake-data-plane]`.
//!
//! The binary carries wiring only — configuration, the supervised children,
//! the health surfaces, and the fixed startup and shutdown order (ADR-008).
//! Every behavior lives in the library crates.

// The wiring tests assert exact outcomes and panic on any other, so `unwrap`
// is the honest expression there; the workspace deny on `unwrap_used`
// targets the production paths above, not test assertions.
#![cfg_attr(test, allow(clippy::unwrap_used))]

use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use edge_config::{Config, ConfigError};
use edge_health::{Component, ComponentStatus, HealthState};
use edge_health::health_router;
use edge_supervisor::{ChildSpec, Supervisor, SupervisorOptions};
use edge_sync::GateSet;
use tokio::net::TcpListener;
use tokio::sync::watch;

mod forward_plane {
    //! The forwarding plane of port 7000 (CONTRACT §4): the `/cloud/{path}`,
    //! `/facts/{path}`, and `/v2/facts/{project}/{environment}/{path}` hop
    //! families toward the Permit API. The route map, the outbound reshaping,
    //! and the response shaping are the `edge-forward` logic; this module
    //! mounts them as bearer-guarded routes and executes the hop.
    //!
    //! The plane adds no cold-start gate component (CONTRACT §6): it runs
    //! inside this binary with no supervised child behind it, so the ten
    //! gating components (`nats_leaf` … `bundle_server`) are unchanged and
    //! port 7000 opens for the whole surface at once.

    use std::sync::Arc;
    use std::time::Duration;

    use axum::body::Body;
    use axum::extract::{DefaultBodyLimit, Request, State};
    use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
    use axum::http::{Method, StatusCode};
    use axum::middleware::{self, Next};
    use axum::response::{IntoResponse, Response};
    use axum::routing::any;
    use axum::Router;
    use edge_config::Config;
    use edge_forward::forward::{
        plan_forward, shape_response_headers, ForwardError, ForwardPlan, OutboundRequest,
        API_TIMEOUT_SECS, MAX_BODY_BYTES, MAX_INFLIGHT_REQUESTS,
    };
    use edge_health::BearerVerifier;
    use tokio::sync::Semaphore;

    /// The plane's shared state: the outbound client, the bearer verifier
    /// over the Nexus PDP API key, the forward target with the served
    /// identity, and the in-flight cap.
    pub(crate) struct ForwardState {
        http: reqwest::Client,
        verifier: Arc<dyn BearerVerifier>,
        api_url: Option<String>,
        project: String,
        environment: String,
        inflight: Arc<Semaphore>,
    }

    impl ForwardState {
        /// Builds the plane from the configuration: the forward target is
        /// `PDP_BACKEND_URL` (CONTRACT §5.1), the served identity is the
        /// active credential scope (`PDP_ACTIVE_PROJECT`, `PDP_ACTIVE_ENV`)
        /// the store markers carry, and the verifier is the constant-time
        /// check over the Nexus PDP API key (CONTRACT §2, R5).
        ///
        /// # Errors
        /// Returns the outbound client build failure (a TLS stack that
        /// cannot start) — the caller refuses the boot.
        pub(crate) fn from_config(config: &Config) -> Result<Self, String> {
            // A proxy does not follow redirects: the Permit API's answer,
            // redirects included, belongs to the client (CONTRACT §4).
            let http = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|err| err.to_string())?;
            Ok(Self {
                http,
                verifier: crate::wiring::bearer_verifier(config),
                api_url: Some(config.credentials.backend_url.clone()),
                project: config.credentials.active_project.clone().unwrap_or_default(),
                environment: config.credentials.active_env.clone().unwrap_or_default(),
                inflight: Arc::new(Semaphore::new(MAX_INFLIGHT_REQUESTS)),
            })
        }
    }

    /// The forwarding routes, merged beside the health and decision
    /// endpoints (ARCH-BLUEPRINT §3). All patterns of the three route
    /// families land in one handler that reads the raw request path, so the
    /// route map's escape checks see the encoded form.
    pub(crate) fn forward_router(state: Arc<ForwardState>) -> Router {
        Router::new()
            .route("/cloud", any(forward_hop))
            .route("/cloud/{*path}", any(forward_hop))
            .route("/facts", any(forward_hop))
            .route("/facts/{*path}", any(forward_hop))
            .route("/v2/facts", any(forward_hop))
            .route("/v2/facts/{project}", any(forward_hop))
            .route("/v2/facts/{project}/{environment}", any(forward_hop))
            .route(
                "/v2/facts/{project}/{environment}/{*path}",
                any(forward_hop),
            )
            .layer(middleware::from_fn_with_state(
                Arc::clone(&state),
                require_forward_bearer,
            ))
            .layer(DefaultBodyLimit::disable())
            .with_state(state)
    }

    /// The bearer gate of the forwarded routes (R6): without the expected
    /// Nexus PDP API key the answer is 401 with no body and nothing is
    /// forwarded — the check runs before the body is read.
    async fn require_forward_bearer(
        State(state): State<Arc<ForwardState>>,
        request: Request,
        next: Next,
    ) -> Response {
        let presented = request
            .headers()
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(bearer_token);
        if presented.is_some_and(|token| state.verifier.verify(token)) {
            next.run(request).await
        } else {
            StatusCode::UNAUTHORIZED.into_response()
        }
    }

    /// Splits `Bearer <token>` / `bearer <token>`; any other scheme or
    /// capitalization carries no token (CONTRACT §2, [A9]).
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

    /// Whether the request path belongs to a family whose target embeds the
    /// served identity, and the identity is not known: `/facts` before the
    /// project is read answers `503 PROJECT_UNAVAILABLE` and forwards
    /// nothing (CONTRACT §4). `/cloud` needs no identity.
    fn facts_scope_unknown(path: &str, project: &str, environment: &str) -> bool {
        let needs_identity = path == "/facts"
            || path.starts_with("/facts/")
            || path == "/v2/facts"
            || path.starts_with("/v2/facts/");
        needs_identity && (project.is_empty() || environment.is_empty())
    }

    /// One hop: resolve the route, cap the in-flight count, read the body
    /// under its 10 MiB limit, and answer with the Permit API's own response
    /// minus its hop-by-hop headers (CONTRACT §4).
    async fn forward_hop(State(state): State<Arc<ForwardState>>, request: Request) -> Response {
        let method = request.method().as_str().to_string();
        let path = request.uri().path().to_string();
        let query = request.uri().query().map(str::to_string);
        let headers: Vec<(String, String)> = request
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                let value = value.to_str().ok()?;
                Some((name.as_str().to_string(), value.to_string()))
            })
            .collect();

        let outbound = match plan_forward(
            &method,
            &path,
            query.as_deref(),
            &headers,
            state.api_url.as_deref(),
            &state.project,
            &state.environment,
        ) {
            Ok(ForwardPlan::Outbound(outbound)) => outbound,
            // Only `/sdk` plans local and no `/sdk` route is mounted here;
            // a local plan inside the forward router is unreachable.
            Ok(ForwardPlan::Local) => return StatusCode::NOT_FOUND.into_response(),
            Err(error) => return forward_error_answer(error),
        };

        // The `/facts` families substitute the served identity; before the
        // PDP knows it, they answer PROJECT_UNAVAILABLE and forward nothing
        // (CONTRACT §4). `/cloud` needs no identity. The route-map errors
        // above are about the request itself and win over the readiness of
        // the identity.
        if facts_scope_unknown(&path, &state.project, &state.environment) {
            return forward_error_answer(ForwardError::ProjectUnavailable);
        }

        // The in-flight cap: over 64 concurrent forwards the answer is
        // `503 PROXY_BUSY` and nothing is sent (CONTRACT §4). The permit
        // lives until the hop ends.
        let Ok(_permit) = state.inflight.clone().try_acquire_owned() else {
            return forward_error_answer(ForwardError::ProxyBusy);
        };

        let request_id = outbound
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("x-request-id"))
            .map_or_else(String::new, |(_, value)| value.clone());

        // The forwarded body is capped at 10 MiB: a larger body answers
        // `413 BODY_TOO_LARGE` and is not forwarded (CONTRACT §4).
        let Ok(body) = axum::body::to_bytes(request.into_body(), MAX_BODY_BYTES).await else {
            return forward_error_answer(ForwardError::BodyTooLarge);
        };

        forward_outbound(&state, &outbound, body, &request_id).await
    }

    /// Executes the reshaped request and shapes the answer. The 75-second
    /// deadline covers the time until the Permit API starts its answer
    /// (`send` resolves once the answer's headers exist); the body then
    /// streams without the deadline, like the reference's passthrough.
    async fn forward_outbound(
        state: &ForwardState,
        outbound: &OutboundRequest,
        body: axum::body::Bytes,
        request_id: &str,
    ) -> Response {
        let Ok(method) = Method::from_bytes(outbound.method.as_bytes()) else {
            return forward_error_answer(ForwardError::MethodNotAllowed);
        };
        let mut request = state.http.request(method, &outbound.url);
        for (name, value) in &outbound.headers {
            request = request.header(name, value);
        }
        request = request.body(body);

        let sent =
            tokio::time::timeout(Duration::from_secs(API_TIMEOUT_SECS), request.send()).await;
        let response = match sent {
            Ok(Ok(response)) => response,
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "the Permit API is unreachable");
                return forward_error_answer(ForwardError::ApiUnreachable);
            }
            Err(_) => return forward_error_answer(ForwardError::ApiTimeout),
        };

        let headers: Vec<(String, String)> = response
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                let value = value.to_str().ok()?;
                Some((name.as_str().to_string(), value.to_string()))
            })
            .collect();
        let shaped = shape_response_headers(&headers, request_id);
        let mut answer = Response::builder().status(response.status());
        for (name, value) in shaped {
            answer = answer.header(name, value);
        }
        match answer.body(Body::from_stream(response.bytes_stream())) {
            Ok(answer) => answer,
            Err(err) => {
                tracing::error!("the forwarded answer could not be shaped: {err}");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    }

    /// The self-answered forward error (CONTRACT §4): the mapped status
    /// with the JSON `error_code`/`message` body, except the method answer
    /// which has no body.
    fn forward_error_answer(error: ForwardError) -> Response {
        let status =
            StatusCode::from_u16(error.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        match error.json_body() {
            Some(body) => (status, [(CONTENT_TYPE, "application/json")], body).into_response(),
            None => status.into_response(),
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::Arc as StdArc;

        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::sync::Mutex;
        use tower::ServiceExt;

        use super::*;

        fn config(vars: &[(&str, &str)]) -> Config {
            let mut env = edge_config::EnvMap::default();
            env.0.insert("PDP_API_KEY".to_string(), "nexus-key".to_string());
            for (name, value) in vars {
                env.0.insert((*name).to_string(), (*value).to_string());
            }
            edge_config::Config::load(&mut env, || Some(8 * 1024 * 1024 * 1024)).unwrap()
        }

        fn plane(config: &Config) -> Router {
            forward_router(Arc::new(ForwardState::from_config(config).unwrap()))
        }

        async fn answer(
            router: Router,
            method: &str,
            path: &str,
            bearer: Option<&str>,
        ) -> axum::http::Response<Body> {
            let mut builder = axum::http::Request::builder()
                .method(method)
                .uri(path);
            if let Some(token) = bearer {
                builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
            }
            router
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn forwarded_routes_answer_401_with_no_body_without_a_bearer() {
            let router = plane(&config(&[]));
            for (method, path) in [
                ("POST", "/facts/users"),
                ("PUT", "/facts/users/u1"),
                ("GET", "/v2/facts/p/e/role_assignments"),
                ("GET", "/cloud/services"),
            ] {
                let response = answer(router.clone(), method, path, None).await;
                assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{method} {path}");
                let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
                assert!(bytes.is_empty(), "{method} {path} must answer 401 with no body");
            }
        }

        #[tokio::test]
        async fn forwarded_routes_reject_other_schemes_and_wrong_keys() {
            let router = plane(&config(&[]));
            for header in ["Basic nexus-key", "BEARER nexus-key", "Bearer wrong"] {
                let response = router
                    .clone()
                    .oneshot(
                        axum::http::Request::builder()
                            .method("GET")
                            .uri("/facts/users")
                            .header(AUTHORIZATION, header)
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{header}");
            }
        }

        #[tokio::test]
        async fn unsupported_methods_answer_405_with_no_body_after_the_bearer() {
            let router = plane(&config(&[]));
            let response = answer(router, "TRACE", "/facts/users", Some("nexus-key")).await;
            assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
            let bytes = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
            assert!(bytes.is_empty(), "the 405 answer has no body");
        }

        #[tokio::test]
        async fn paths_that_escape_the_route_answer_400_path_outside_route() {
            let router = plane(&config(&[]));
            for path in ["/cloud/../secret", "/facts/a%2Fb", "/v2/facts/p/../x"] {
                let response = answer(router.clone(), "GET", path, Some("nexus-key")).await;
                assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
                let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                    serde_json::json!({
                        "error_code": "PATH_OUTSIDE_ROUTE",
                        "message": "request path escapes its route"
                    })
                );
            }
        }

        #[tokio::test]
        async fn facts_before_the_identity_answers_503_project_unavailable() {
            // No `PDP_ACTIVE_PROJECT` / `PDP_ACTIVE_ENV`: the served
            // identity is not known, so the `/facts` families answer
            // PROJECT_UNAVAILABLE and forward nothing (CONTRACT §4).
            let router = plane(&config(&[]));
            for path in ["/facts/users", "/v2/facts/other/env2/users"] {
                let response = answer(router.clone(), "POST", path, Some("nexus-key")).await;
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
                let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                    serde_json::json!({
                        "error_code": "PROJECT_UNAVAILABLE",
                        "message": "the project is not available yet"
                    })
                );
            }
        }

        #[tokio::test]
        async fn cloud_routes_do_not_need_the_identity() {
            // `/cloud` plans and executes an outbound request even without
            // the served identity: against a dead loopback target the
            // answer is API_UNREACHABLE, which proves the plane attempted
            // the hop instead of refusing it for the missing identity.
            let router = plane(&config(&[("PDP_BACKEND_URL", "http://127.0.0.1:9")]));
            let response = answer(router, "GET", "/cloud/services", Some("nexus-key")).await;
            assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
            let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                serde_json::json!({
                    "error_code": "API_UNREACHABLE",
                    "message": "the Permit API is unreachable"
                })
            );
        }

        #[tokio::test]
        async fn without_a_forward_target_the_answer_is_503_api_url_unknown() {
            // The 0.8.5+ situation: no target named until the control plane
            // names one; the PDP answers 503 and sends nothing (CONTRACT §4).
            let config = config(&[
                ("PDP_ACTIVE_PROJECT", "acme"),
                ("PDP_ACTIVE_ENV", "prod"),
            ]);
            let state = ForwardState {
                http: reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .unwrap(),
                verifier: crate::wiring::bearer_verifier(&config),
                api_url: None,
                project: "acme".to_string(),
                environment: "prod".to_string(),
                inflight: Arc::new(Semaphore::new(MAX_INFLIGHT_REQUESTS)),
            };
            let response = answer(
                forward_router(Arc::new(state)),
                "GET",
                "/facts/users",
                Some("nexus-key"),
            )
            .await;
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                serde_json::json!({
                    "error_code": "API_URL_UNKNOWN",
                    "message": "no forward target is named"
                })
            );
        }

        #[tokio::test]
        async fn over_the_body_limit_answers_413_body_too_large() {
            let router = plane(&config(&[
                ("PDP_ACTIVE_PROJECT", "acme"),
                ("PDP_ACTIVE_ENV", "prod"),
                ("PDP_BACKEND_URL", "http://127.0.0.1:9"),
            ]));
            let body = vec![b'x'; MAX_BODY_BYTES + 1];
            let response = router
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/facts/users")
                        .header(AUTHORIZATION, "Bearer nexus-key")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
            let bytes = axum::body::to_bytes(response.into_body(), 4096).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                serde_json::json!({
                    "error_code": "BODY_TOO_LARGE",
                    "message": "request body exceeds 10 MiB"
                })
            );
        }

        /// One captured upstream hop: the raw request head and body.
        struct CapturedHop {
            request_line: String,
            raw: String,
        }

        /// Reads one HTTP/1.1 request from the mock upstream: the head up
        /// to the blank line, then the `content-length` body.
        async fn read_hop(socket: &mut tokio::net::TcpStream) -> CapturedHop {
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 2048];
            let head_end = loop {
                let read = socket.read(&mut chunk).await.unwrap();
                assert!(read > 0, "the client closed before the request head");
                buffer.extend_from_slice(&chunk[..read]);
                if let Some(position) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                    break position;
                }
            };
            let head = String::from_utf8_lossy(&buffer[..head_end]).to_string();
            let content_length = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.trim()
                        .eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            let body_start = head_end + 4;
            while buffer.len() < body_start + content_length {
                let read = socket.read(&mut chunk).await.unwrap();
                assert!(read > 0, "the client closed before the request body");
                buffer.extend_from_slice(&chunk[..read]);
            }
            CapturedHop {
                request_line: head.lines().next().unwrap_or_default().to_string(),
                raw: String::from_utf8_lossy(&buffer).to_string(),
            }
        }

        /// Answers one upstream hop like a Permit API stub: 200 with a
        /// JSON body, a passthrough header, and no `X-Request-ID` (the PDP
        /// adds its own).
        async fn answer_hop(socket: &mut tokio::net::TcpStream) {
            const BODY: &str = "{\"faceted\":1}";
            let answer = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                 x-backend-id: up1\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{BODY}",
                BODY.len(),
            );
            socket.write_all(answer.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        }

        /// The integration surface: the real router served on a loopback
        /// port, with the forward target pointing at the mock plane above.
        struct LivePlane {
            pdp_addr: std::net::SocketAddr,
            captures: StdArc<Mutex<Vec<CapturedHop>>>,
            server: tokio::task::JoinHandle<()>,
            mock: tokio::task::JoinHandle<()>,
        }

        async fn boot_live_plane(hops: usize) -> LivePlane {
            let upstream = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let upstream_addr = upstream.local_addr().unwrap();
            let captures: StdArc<Mutex<Vec<CapturedHop>>> = StdArc::default();
            let mock = tokio::spawn({
                let captures = StdArc::clone(&captures);
                async move {
                    for _ in 0..hops {
                        let (mut socket, _) = upstream.accept().await.unwrap();
                        captures.lock().await.push(read_hop(&mut socket).await);
                        answer_hop(&mut socket).await;
                    }
                }
            });

            let mut env = edge_config::EnvMap::default();
            env.0.insert("PDP_API_KEY".to_string(), "nexus-key".to_string());
            env.0.insert(
                "PDP_BACKEND_URL".to_string(),
                format!("http://{upstream_addr}"),
            );
            env.0.insert("PDP_ACTIVE_PROJECT".to_string(), "acme".to_string());
            env.0.insert("PDP_ACTIVE_ENV".to_string(), "prod".to_string());
            let config =
                edge_config::Config::load(&mut env, || Some(8 * 1024 * 1024 * 1024)).unwrap();
            let state = Arc::new(edge_health::HealthState::new(None));
            let forward = ForwardState::from_config(&config).unwrap();
            let router = crate::wiring::public_router(Arc::clone(&state), &config, None, None)
                .merge(forward_router(Arc::new(forward)));
            let pdp = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let pdp_addr = pdp.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let _ = axum::serve(pdp, router).await;
            });
            LivePlane {
                pdp_addr,
                captures,
                server,
                mock,
            }
        }

        fn client() -> reqwest::Client {
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap()
        }

        #[tokio::test]
        async fn the_loopback_api_serves_a_real_facts_upsert_through_the_plane() {
            let plane = boot_live_plane(3).await;
            let http = client();
            let base = format!("http://{}", plane.pdp_addr);

            // A real fact upsert with the bearer: the PDP forwards to the
            // substituted facts target and answers with the backend's own
            // response, shaped (2xx passthrough; `X-Request-ID` added when
            // the backend carried none).
            let response = http
                .post(format!("{base}/facts/users"))
                .header(AUTHORIZATION, "Bearer nexus-key")
                .header(CONTENT_TYPE, "application/json")
                .header("cookie", "steal=me")
                .body(r#"{"email":"u@example.io","roles":["admin"]}"#)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            let headers = response.headers().clone();
            assert_eq!(response.text().await.unwrap(), "{\"faceted\":1}");
            assert_eq!(headers.get("x-backend-id").unwrap(), "up1");
            let request_id = headers.get("x-request-id").unwrap().to_str().unwrap();
            assert_eq!(request_id.len(), 32);

            // The hop the backend saw: only `Authorization` and
            // `Content-Type` ride along besides the generated request id,
            // toward the substituted `/v2/facts/{project}/{environment}`
            // target; the cookie never leaves the PDP.
            let hops = plane.captures.lock().await;
            let upsert = &hops[0];
            assert_eq!(
                upsert.request_line,
                "POST /v2/facts/acme/prod/users HTTP/1.1"
            );
            assert!(upsert.raw.contains("authorization: Bearer nexus-key"));
            assert!(upsert.raw.contains("content-type: application/json"));
            assert!(upsert.raw.contains("email"));
            assert!(!upsert.raw.contains("cookie"), "cookies are not forwarded");
            drop(hops);

            // The `/v2/facts/{proj}/{env}` form substitutes the PDP's own
            // project and environment for whatever the URL carries.
            let response = http
                .get(format!("{base}/v2/facts/other/env2/role_assignments"))
                .header(AUTHORIZATION, "Bearer nexus-key")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            // The `/cloud/{path}` passthrough maps onto the `/v1` family.
            let response = http
                .get(format!("{base}/cloud/services?page=2"))
                .header(AUTHORIZATION, "Bearer nexus-key")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            let hops = plane.captures.lock().await;
            assert_eq!(hops.len(), 3);
            assert_eq!(
                hops[1].request_line,
                "GET /v2/facts/acme/prod/role_assignments HTTP/1.1"
            );
            assert_eq!(
                hops[2].request_line,
                "GET /v1/services?page=2 HTTP/1.1"
            );
            drop(hops);

            plane.server.abort();
            plane.mock.abort();
        }

        #[tokio::test]
        async fn the_loopback_api_answers_401_with_no_body_without_a_bearer() {
            // The mock never accepts a connection: a bearer-less upsert
            // must be refused before anything is forwarded.
            let plane = boot_live_plane(0).await;
            let http = client();
            let base = format!("http://{}", plane.pdp_addr);

            let response = http
                .post(format!("{base}/facts/users"))
                .header(CONTENT_TYPE, "application/json")
                .body(r#"{"email":"u@example.io"}"#)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 401);
            assert!(
                response.text().await.unwrap().is_empty(),
                "forwarded routes answer 401 with no body (R6)"
            );
            assert!(plane.captures.lock().await.is_empty());

            let response = http
                .get(format!("{base}/cloud/services"))
                .header(AUTHORIZATION, "Bearer wrong")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 401);

            plane.server.abort();
            plane.mock.abort();
        }
    }
}

mod engine;
mod loopback;
mod policy;
mod rebuild;
mod storage;
mod wiring;

fn main() -> ExitCode {
    init_logging();

    let options = match parse_args(std::env::args().skip(1)) {
        Ok(options) => options,
        Err(msg) => {
            eprintln!("edge-pdp: {msg}");
            eprintln!("usage: edge-pdp run [--dev-fake-data-plane]");
            return ExitCode::from(2);
        }
    };

    let config = match Config::from_env() {
        Ok(config) => config,
        Err(ConfigError::MemoryFloor {
            available_bytes,
            floor_bytes,
        }) => {
            // CONTRACT §5.7: below the floor the process exits with 78.
            eprintln!(
                "edge-pdp refuses to start: embedded database memory floor is not met \
                 ({available_bytes} bytes available, {floor_bytes} bytes required)"
            );
            return ExitCode::from(78);
        }
        Err(err) => {
            eprintln!("edge-pdp refuses to start: {err}");
            return ExitCode::from(1);
        }
    };

    for warning in &config.warnings {
        tracing::warn!("{warning}");
    }
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "edge-pdp starting");

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("edge-pdp failed to build the async runtime: {err}");
            return ExitCode::from(1);
        }
    };
    runtime.block_on(run(config, options))
}

/// The development-only flag is argv-only by design (ADR-005,
/// IMAGE-FOOTPRINT §6.7): it cannot be set through the environment, so
/// enabling it is a deployment change, not a value a config map can flip.
struct RunOptions {
    dev_fake_data_plane: bool,
}

fn parse_args<I: Iterator<Item = String>>(mut args: I) -> Result<RunOptions, String> {
    let mut options = RunOptions {
        dev_fake_data_plane: false,
    };
    let Some(command) = args.next() else {
        return Err("a subcommand is required".to_string());
    };
    if command != "run" {
        return Err(format!("unknown subcommand {command:?}"));
    }
    for arg in args {
        match arg.as_str() {
            "--dev-fake-data-plane" => options.dev_fake_data_plane = true,
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    Ok(options)
}

fn init_logging() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    // The image bakes EDGE_LOG_FORMAT=json (CONTRACT §5.6); the parser
    // accepts json only, so the json emitter is the one format.
    tracing_subscriber::fmt().json().with_env_filter(filter).init();
}

fn supervisor_options(config: &Config) -> SupervisorOptions {
    let inventory = &config.inventory;
    SupervisorOptions {
        health_interval: inventory
            .child_health_interval
            .unwrap_or(Duration::from_secs(10)),
        failure_threshold: 3,
        initial_startup_delay: inventory
            .child_initial_startup_delay
            .unwrap_or(Duration::from_secs(5)),
        restart_interval: inventory
            .child_restart_interval
            .unwrap_or(Duration::from_secs(1)),
        termination_budget: config.behavior.child_termination_timeout,
        health_probe_timeout: inventory
            .child_healthy_timeout
            .unwrap_or(Duration::from_secs(3)),
    }
}

async fn run(mut config: Config, options: RunOptions) -> ExitCode {
    engine::ensure_credentials(&mut config);
    let started = std::time::Instant::now();
    let state = Arc::new(HealthState::new(config.offline.max_stale));

    let (signal_tx, signal_rx) = watch::channel(false);
    tokio::spawn(async move {
        wait_for_termination().await;
        let _ = signal_tx.send(true);
    });

    // Port 7001 opens first and answers /health from process start (R1),
    // including during cold start. /health/detail is guarded by the
    // edge-auth bearer verifier over the configured Nexus PDP API key
    // (R5); /health and /health/ready need no authentication (CONTRACT §6).
    let (health_close_tx, mut health_task) = match spawn_health_server(&state, &config).await {
        Ok((close_tx, task)) => (close_tx, task),
        Err(err) => {
            tracing::error!(
                health_port = config.storage.health_port,
                "failed to bind the health port: {err}"
            );
            return ExitCode::from(1);
        }
    };

    // The embedded database opens before the supervised children: it is
    // the persisted layer every other component stands on, and a failed
    // open is fatal — the store refuses to serve a partial data set
    // (CONTRACT §8), so the process shuts the health port back down and
    // exits with code 1 instead of serving without its database.
    let (store, heartbeat) = match storage::boot_store(&config, &state, signal_rx.clone()).await
    {
        Ok((store, heartbeat)) => (Arc::new(store), heartbeat),
        Err(err) => {
            tracing::error!(
                db_path = %config.storage.db_path.display(),
                "the embedded database failed to open: {err}"
            );
            state.set_shutting_down();
            shutdown_health(&health_close_tx, &mut health_task).await;
            return ExitCode::from(1);
        }
    };

    // The loopback servers behind OPA: the query loopback reads the
    // embedded database that just opened, and the bundle loopback serves
    // OPA its bundle (ARCH-BLUEPRINT §3). Both bind loopback only
    // (CONTRACT §1); a failed bind is fatal — OPA can reach neither its
    // data plane nor its bundle plane — so the close path runs and the
    // process exits with code 1 instead of serving without them.
    let loopbacks = match loopback::boot(&config, &state, Arc::clone(&store)).await {
        Ok(loopbacks) => {
            tracing::info!(
                query = %loopbacks.query_addr,
                bundle = %loopbacks.bundle_addr,
                "the loopback servers behind OPA are serving"
            );
            loopbacks
        }
        Err(err) => {
            tracing::error!("failed to bind the loopback servers: {err}");
            state.set_shutting_down();
            shutdown_storage(Arc::clone(&store), heartbeat).await;
            shutdown_health(&health_close_tx, &mut health_task).await;
            return ExitCode::from(1);
        }
    };

    // The supervised children. The development flag skips the spawn and
    // stands in the hub-dependent pipeline components so the wiring runs
    // without a control plane (IMAGE-FOOTPRINT §6.7); the embedded-db,
    // query-loopback, and bundle-server components are never faked — the
    // embedded database and the two loopback servers above run for real
    // in both modes.
    //
    // The real mode establishes the identity first (CONTRACT §7.3): the
    // bootstrap bundle inside `PDP_API_KEY` decides the leaf credentials
    // and the signup. A bundle that fails validation is a configuration
    // error — the reference refuses the boot with exit code 1. The leaf
    // credentials and the leafnodes config ride the runtime directory
    // (CONTRACT §5.2) and reach the nats child through `--config`
    // appended at this wiring site: the sync path owns the leaf
    // credentials (edge-supervisor spec.rs).
    let hub = match boot_hub_side(
        &config,
        &state,
        Arc::clone(&store),
        loopbacks.holders(),
        options.dev_fake_data_plane,
    )
    .await
    {
        Ok(hub) => hub,
        Err(err) => {
            tracing::error!("configuration error: establish identity: {err}");
            state.set_shutting_down();
            shutdown_storage(Arc::clone(&store), heartbeat).await;
            shutdown_health(&health_close_tx, &mut health_task).await;
            return ExitCode::from(1);
        }
    };
    let (gate_rx, stop_rx) = (hub.gate_rx.clone(), hub.stop_rx.clone());

    // The close-path handles: everything the ADR-008 shutdown order
    // drives once the cold start ends. Bundled as one unit so the close
    // path is a single parameter instead of a loose handle list.
    let handles = ClosePathHandles {
        store,
        heartbeat,
        loopbacks,
        hub,
        health_close_tx,
        health_task,
    };

    // Port 7000 opens only once every gating component this binary wires —
    // the supervised children, the hub-dependent sync-path components, the
    // embedded database, and the two loopback servers behind OPA — reports
    // up; before that, connections are refused. An offline serve (the hub
    // unreachable, the volume qualified, CONTRACT §7.3) drops the
    // hub-dependent components from the gate. A termination signal during
    // cold start follows the same shutdown order without ever opening the
    // port, a hub stop (the serve cap, CONTRACT §7.4) and a start whose
    // gate never opens exit with code 1 at the startup readiness deadline
    // (CONTRACT §7.3).
    let readiness_deadline = boot_readiness_deadline(&config);
    match wait_for_cold_start(
        &state,
        signal_rx.clone(),
        stop_rx.clone(),
        gate_rx,
        readiness_deadline,
        started,
    )
    .await
    {
        ColdStart::Terminated => {
            return cold_start_shutdown(&state, handles, ExitCode::SUCCESS).await;
        }
        // Both stop conditions log their cause at the decision site (the
        // hub stop through the reporter, the deadline in the wait) and
        // exit with code 1 (CONTRACT §7.3, §7.4).
        ColdStart::HubStopped | ColdStart::DeadlineElapsed => {
            return cold_start_shutdown(&state, handles, ExitCode::from(1)).await;
        }
        ColdStart::Ready => {}
    }

    serve_public(state, &config, signal_rx, stop_rx, handles).await
}

/// The hub-dependent side of the edge: the supervised children, the tasks
/// that carry changes and policy from the hub to them, and the watch
/// surfaces the cold-start gate and the serve loop consume.
struct HubSide {
    /// `None` when the development flag stands the children in.
    supervisor: Option<Supervisor>,
    /// Every task ends by itself once `closing` turns true, except the
    /// pipeline, which is dropped.
    tasks: Vec<tokio::task::JoinHandle<()>>,
    pipeline: Option<tokio::task::JoinHandle<()>>,
    closing: watch::Sender<bool>,
    gate_rx: watch::Receiver<GateSet>,
    stop_rx: watch::Receiver<bool>,
    /// The environment and account served, as the bundle names them.
    identity: Option<edge_store::Identity>,
    isolated_opa_port: Option<u16>,
}

/// How long the tasks of the hub side get to end on the close path.
const HUB_CLOSE_BUDGET: Duration = Duration::from_secs(5);

impl HubSide {
    /// Stops the sync path: the feed, both ingest legs and the policy
    /// plane. What was received and not acknowledged is delivered again.
    async fn stop_sync(&mut self) {
        let _ = self.closing.send(true);
        if let Some(pipeline) = self.pipeline.take() {
            pipeline.abort();
            let _ = pipeline.await;
        }
        let ended = async {
            for task in &mut self.tasks {
                let _ = task.await;
            }
        };
        if tokio::time::timeout(HUB_CLOSE_BUDGET, ended).await.is_err() {
            tracing::warn!("the sync path did not end within its close budget");
            for task in &self.tasks {
                task.abort();
            }
        }
        self.tasks.clear();
    }

    async fn terminate_children(&mut self) {
        if let Some(supervisor) = self.supervisor.as_mut() {
            supervisor.terminate().await;
        }
    }
}

/// The NATS leaf child. The leaf credentials and the leafnodes config
/// ride the runtime directory; the config names the creds path only, so no
/// credential material lands in the child's arguments (CONTRACT §5.2). The
/// CLI flags of the spec keep precedence over the config file for the
/// ports.
fn leaf_child(
    config: &Config,
    bundle: &edge_sync::BootstrapCredsBundle,
) -> Result<ChildSpec, String> {
    let runtime_dir = &config.storage.runtime_dir;
    let creds = edge_sync::write_leaf_creds(runtime_dir, bundle).map_err(|e| e.to_string())?;
    let leaf = edge_sync::write_leaf_config(runtime_dir, bundle, &creds)
        .map_err(|e| e.to_string())?;
    let mut spec = ChildSpec::nats(config);
    spec.args.push("--config".to_string());
    spec.args.push(leaf.display().to_string());
    Ok(spec)
}

/// The served-generation state the offline verdict compares the ACTIVE
/// marker against (CONTRACT §7.3): the store just opened, so this is what
/// the volume actually serves.
async fn served_state(
    config: &Config,
    store: &edge_store::EdgeStore,
) -> Option<edge_sync::ServedState> {
    let active = edge_store::markers::read_active(&config.storage.db_path).ok()??;
    Some(edge_sync::ServedState {
        generation: store.generation().await?,
        marker_position: active.position,
        covered_through: store.covered_through().await.unwrap_or(0),
    })
}

/// The time of the `FRESH` marker. One of another environment or account
/// proves nothing about this one's data (CONTRACT §7.3).
fn fresh_millis(config: &Config, identity: &edge_store::Identity) -> Result<Option<i64>, String> {
    let marker = edge_store::markers::read_fresh(&config.storage.db_path);
    Ok(marker
        .map_err(|e| e.to_string())?
        .filter(|fresh| {
            fresh.environment == identity.environment && fresh.account == identity.account
        })
        .map(|fresh| fresh.at_millis))
}

/// Boots the hub-dependent path in real mode: the identity bundle, the
/// supervised children, the hub pipeline, the data feed with its two
/// ingest legs, and the policy plane (CONTRACT §7.3). Errors here are
/// configuration errors: the boot is refused before any child runs.
///
/// The feed runs before the cold-start gate opens. The gate waits for the
/// loaded policy, which only the feed or the volume can bring.
fn build_pipeline_config(
    config: &Config,
    bundle: edge_sync::BootstrapCredsBundle,
    environment: &str,
    kv_store: &edge_sync::kv_snapshot::KvSnapshotStore,
    served: Option<edge_sync::ServedState>,
    fresh_at_millis: Option<i64>,
    feed_grant_tx: tokio::sync::watch::Sender<Option<Arc<edge_sync::FeedGrant>>>,
) -> edge_sync::HubPipelineConfig {
    let policy_schema_complete = kv_store.policy_bundle().is_some()
        && policy::has_complete_schema(&kv_store.policy_data(), environment);
    let volume_is_original = config
        .storage
        .data_dir
        .join("identity")
        .join("user.seed")
        .is_file();
    edge_sync::HubPipelineConfig {
        bundle,
        backend_url: config.credentials.backend_url.clone(),
        monitor_port: config.storage.nats_monitor_port,
        leafz_poll: config
            .inventory
            .leafz_poll
            .filter(|poll| !poll.is_zero())
            .unwrap_or(edge_sync::DEFAULT_LEAFZ_POLL),
        data_dir: config.storage.data_dir.clone(),
        signup_max_age: config.offline.signup_record_max_age,
        max_stale: config.offline.max_stale,
        served,
        fresh_at_millis,
        policy_schema_complete,
        volume_is_original,
        feed_grant_slot: Some(feed_grant_tx),
    }
}

async fn boot_hub(
    config: &Config,
    state: &Arc<HealthState>,
    store: Arc<edge_store::EdgeStore>,
    holders: policy::BundleHolders,
) -> Result<HubSide, String> {
    let api_key = config.credentials.api_key.as_ref().ok_or_else(|| {
        "the real data plane requires the PDP_API_KEY bootstrap bundle".to_string()
    })?;
    let bundle = edge_sync::BootstrapCredsBundle::decode(api_key.expose())
        .map_err(|e| e.to_string())?;
    let environment = bundle.env_hex().map_err(|e| e.to_string())?;
    tracing::info!(
        environment = %environment,
        hub = %bundle.nats_url,
        "the bootstrap bundle establishes the served identity"
    );
    let offline_allowed = config.offline.allow_unprotected_volume;
    if !offline_allowed {
        refuse_unreachable_hub(&bundle).await?;
    }

    let served = served_state(config, &store).await;
    let identity = edge_store::Identity::new(environment.clone(), bundle.account_pub.clone());
    let fresh_at_millis = fresh_millis(config, &identity)?;
    let kv_store = Arc::new(
        edge_sync::kv_snapshot::KvSnapshotStore::open(&config.storage.data_dir)
            .map_err(|e| e.to_string())?,
    );

    // The data-feed grant the signup hands out (the issued credentials
    // and the provisioned consumers) flows to the feed through this watch.
    let (feed_grant_tx, feed_grant_rx) =
        tokio::sync::watch::channel::<Option<std::sync::Arc<edge_sync::FeedGrant>>>(None);

    let pipeline_config = build_pipeline_config(
        config,
        bundle,
        &environment,
        &kv_store,
        served,
        fresh_at_millis,
        feed_grant_tx,
    );

    let nats_spec = leaf_child(config, &pipeline_config.bundle)?;
    let engine_spec = engine::child_spec(config).map_err(|e| format!("the policy engine: {e}"))?;
    let isolated_opa_port = engine::pick_loopback_port().map_err(|e| format!("isolated OPA port: {e}"))?;
    let isolated_spec = engine::isolated_child_spec(config, isolated_opa_port)
        .map_err(|e| format!("isolated policy engine: {e}"))?;

    // The feed waits for the signup's grant and keeps itself alive from
    // then on. It fails only on a hub address no retry can mend, so it is
    // built before any child runs.
    let (closing, closing_rx) = watch::channel(false);
    let feed = edge_sync::HubChangeSource::supervise(edge_sync::hub_source::HubFeedConfig {
        bundle: pipeline_config.bundle.clone(),
        data_dir: config.storage.data_dir.clone(),
        grants: feed_grant_rx,
        shutdown: closing_rx.clone(),
    })
    .map_err(|e| e.to_string())?;

    let (gate_tx, gate_rx) = watch::channel(GateSet::Online);
    let (stop_tx, stop_rx) = watch::channel(false);
    let staleness = Arc::new(policy::Staleness::new(Arc::clone(state)));
    let plane = policy::PolicyPlane::new(
        config,
        &environment,
        Arc::clone(&kv_store),
        holders,
        Arc::clone(&staleness),
        policy::Upstream {
            gate: gate_rx.clone(),
            kv_caught_up: feed.source.kv_caught_up(),
        },
    )?;

    let specs = vec![engine_spec, nats_spec];
    let supervisor = Supervisor::start(Arc::clone(state), specs, supervisor_options(config));

    // The pipeline: signup once, then the leafz poll loop (CONTRACT
    // §7.3). The reporter maps onto the health state, the gate watch, and
    // the stop signal (the serve cap, CONTRACT §7.4).
    let reporter = HubHealthReporter {
        state: Arc::clone(state),
        staleness: Arc::clone(&staleness),
        gate_tx,
        stop_tx,
        fresh_anchor: fresh_at_millis,
        offline_allowed,
    };
    let feed_state = feed.state;
    let pipeline = tokio::spawn(async move {
        if let Err(err) =
            edge_sync::hub::run_pipeline_with_feed(&pipeline_config, &reporter, feed_state).await
        {
            tracing::error!("the hub pipeline stopped: {err}");
        }
    });

    let mut tasks = spawn_sync_tasks(config, store, kv_store, &feed.source, Arc::clone(state), staleness, &closing_rx);
    tasks.push(tokio::spawn(engine::supervise_isolated_opa(isolated_spec, closing_rx.clone())));
    tasks.push(tokio::spawn(plane.run(closing_rx)));
    tasks.push(feed.task);

    Ok(HubSide {
        supervisor: Some(supervisor),
        tasks,
        pipeline: Some(pipeline),
        closing,
        gate_rx,
        stop_rx,
        identity: Some(identity),
        isolated_opa_port: Some(isolated_opa_port),
    })
}


/// Default gap-detector cadence when `EDGE_GAP_POLL_SECS` is unset.
const DEFAULT_GAP_POLL: Duration = Duration::from_secs(30);

/// Spawns the ingest legs and CONTRACT §8 maintenance tasks (gap detector,
/// rebuild coordinator, and WAL retention).
fn spawn_sync_tasks(
    config: &Config,
    store: Arc<edge_store::EdgeStore>,
    kv_store: Arc<edge_sync::kv_snapshot::KvSnapshotStore>,
    source: &Arc<edge_sync::hub_source::HubChangeSource>,
    state: Arc<HealthState>,
    staleness: Arc<policy::Staleness>,
    closing_rx: &watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let parallelism = config.behavior.parallelism;
    let kv_source = Arc::new(edge_sync::hub_source::KvSourceView::new(Arc::clone(source)));
    let policy_leg = edge_sync::Ingestor::new(kv_store, kv_source, parallelism, INGEST_POLL)
        .with_on_pass({
            let staleness = Arc::clone(&staleness);
            Arc::new(move |ok| staleness.kv_write_failed(!ok))
        });
    let change_leg = edge_sync::Ingestor::new(Arc::clone(&store), Arc::clone(source), parallelism, INGEST_POLL)
        .with_on_pass({
            let staleness = Arc::clone(&staleness);
            Arc::new(move |ok| staleness.db_write_failed(!ok))
        });
    let gap_poll = config.inventory.gap_poll.unwrap_or(DEFAULT_GAP_POLL);
    let (gap_tx, gap_rx) = watch::channel(None);
    let detector = edge_sync::GapDetector::new(Arc::clone(&store), Arc::clone(source), gap_poll);
    let retention = edge_sync::Retention::new(
        Arc::clone(&store),
        Arc::clone(source),
        Arc::clone(source) as Arc<dyn edge_sync::ChangeSource>,
        config.behavior.wal_retention_interval,
        config.behavior.wal_retention_min_age,
    );
    let coordinator = Arc::new(rebuild::RebuildCoordinator::new(store, state, staleness, false));
    let (_snap_tx, snap_rx) = tokio::sync::mpsc::channel(1);
    vec![
        tokio::spawn(Arc::new(policy_leg).run(closing_rx.clone())),
        tokio::spawn(Arc::new(change_leg).run(closing_rx.clone())),
        tokio::spawn(detector.run(gap_tx, closing_rx.clone())),
        tokio::spawn(retention.run(closing_rx.clone())),
        tokio::spawn(coordinator.run(gap_rx, source.unapplicable(), snap_rx, closing_rx.clone())),
    ]
}

/// The WARN line of a start the unreachable hub fails (CONTRACT §7.3).
const OFFLINE_SERVING_OFF: &str = "the hub is unreachable, and offline serving is off";

/// Fails the start on an unreachable hub, before any child runs or any
/// data of the volume is served (CONTRACT §7.3).
///
/// # Errors
/// Returns `the hub is unreachable`, or the parse error of the hub address.
async fn refuse_unreachable_hub(bundle: &edge_sync::BootstrapCredsBundle) -> Result<(), String> {
    let address = edge_sync::HubAddress::of(bundle).map_err(|e| e.to_string())?;
    match edge_sync::probe_hub(&address).await {
        edge_sync::HubReachability::Reachable => Ok(()),
        edge_sync::HubReachability::Unreachable { reason } => {
            tracing::warn!(hub = %address.host, %reason, "{OFFLINE_SERVING_OFF}");
            Err("the hub is unreachable".to_string())
        }
    }
}

/// The cadence of the ingest leg's pull passes over the buffered feed.
const INGEST_POLL: Duration = Duration::from_millis(500);

/// The supervised children: the development flag skips the spawn and
/// stands in the hub-dependent pipeline components so the wiring runs
/// without a control plane (IMAGE-FOOTPRINT §6.7); the embedded-db,
/// query-loopback, and bundle-server components are never faked — the
/// embedded database and the two loopback servers run for real in both
/// modes.
///
/// The real mode establishes the identity first (CONTRACT §7.3): the
/// bootstrap bundle inside `PDP_API_KEY` decides the leaf credentials
/// and the signup. A bundle that fails validation is a configuration
/// error — the reference refuses the boot with exit code 1. The leaf
/// credentials and the leafnodes config ride the runtime directory
/// (CONTRACT §5.2) and reach the nats child through `--config`
/// appended at the wiring site: the sync path owns the leaf
/// credentials (edge-supervisor spec.rs).
///
/// # Errors
/// Returns the identity-establishment error of [`boot_hub`] for the
/// caller's fatal close path.
async fn boot_hub_side(
    config: &Config,
    state: &Arc<HealthState>,
    store: Arc<edge_store::EdgeStore>,
    holders: policy::BundleHolders,
    dev_fake_data_plane: bool,
) -> Result<HubSide, String> {
    if dev_fake_data_plane {
        Supervisor::fake_healthy(state);
        for component in edge_sync::HUB_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        Ok(HubSide {
            supervisor: None,
            tasks: Vec::new(),
            pipeline: None,
            closing: watch::channel(false).0,
            gate_rx: watch::channel(GateSet::Offline).1,
            stop_rx: watch::channel(false).1,
            identity: None,
            isolated_opa_port: None,
        })
    } else {
        boot_hub(config, state, store, holders).await
    }
}

/// The pipeline reporter: component statuses onto the health state, the
/// gate set onto the cold-start gate, and a stop reason onto the ADR-008
/// shutdown signal (CONTRACT §7.3, §7.4). The two policy components are
/// left out: a connected feed does not mean a loaded policy, so the policy
/// plane alone reports them.
struct HubHealthReporter {
    state: Arc<HealthState>,
    staleness: Arc<policy::Staleness>,
    gate_tx: watch::Sender<GateSet>,
    stop_tx: watch::Sender<bool>,
    /// The `FRESH` time of the served data (CONTRACT §7.3): an offline
    /// start's stale episode begins there, not at the boot moment.
    fresh_anchor: Option<i64>,
    /// `PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME`: without it no offline
    /// gate opens (CONTRACT §7.3).
    offline_allowed: bool,
}

/// The wall-clock moment `millis` since the Unix epoch names.
fn unix_millis_to_system_time(millis: i64) -> std::time::SystemTime {
    let Ok(millis) = u64::try_from(millis.max(0)) else {
        return std::time::UNIX_EPOCH;
    };
    std::time::UNIX_EPOCH + Duration::from_millis(millis)
}

impl edge_sync::HubReporter for HubHealthReporter {
    fn report(&self, component: Component, status: ComponentStatus) {
        if !matches!(
            component,
            Component::PolicyFilesSource | Component::PolicyDataSource
        ) {
            self.state.set_component(component, status);
        }
    }

    fn gate(&self, gate: GateSet) {
        // The hub can drop between the start's own probe and the signup:
        // the offline gate stays shut and the process stops.
        if gate == GateSet::Offline && !self.offline_allowed {
            tracing::warn!("{OFFLINE_SERVING_OFF}");
            let _ = self.stop_tx.send(true);
            return;
        }
        match gate {
            GateSet::Offline => {
                // The offline serve is stale from the `FRESH` time of the
                // served data (CONTRACT §7.1: an offline start's episode
                // begins there), and the hub link reads down with
                // `"local_only": true` in `/health/detail` (CONTRACT
                // §7.3).
                let since = self
                    .fresh_anchor
                    .map_or_else(std::time::SystemTime::now, unix_millis_to_system_time);
                self.staleness.offline_since(since);
                self.state.set_hub_local_only(true);
            }
            GateSet::Online => {
                // Back online: the stale episode ends (CONTRACT §7.5: INFO
                // "no longer serving stale" territory); a later link loss
                // reopens it through the component transition. A policy
                // the edge cannot load keeps it open.
                self.staleness.online();
                self.state.set_hub_local_only(false);
            }
        }
        let _ = self.gate_tx.send(gate);
    }

    fn stop(&self, reason: &str) {
        tracing::error!("{reason}");
        let _ = self.stop_tx.send(true);
    }
}

/// Binds the health port 7001 and serves it until the close signal fires.
/// The port answers from process start (R1); a bind failure is fatal and
/// exits with code 1 before any child runs.
async fn spawn_health_server(
    state: &Arc<HealthState>,
    config: &Config,
) -> Result<(watch::Sender<bool>, tokio::task::JoinHandle<()>), std::io::Error> {
    let (health_close_tx, mut health_close_rx) = watch::channel(false);
    let detail_verifier = wiring::bearer_verifier(config);
    let health_addr = SocketAddr::from(([0, 0, 0, 0], config.storage.health_port));
    let listener = TcpListener::bind(health_addr).await?;
    let health_state = Arc::clone(state);
    let task = tokio::spawn(async move {
        if let Err(err) =
            axum::serve(listener, health_router(health_state, Some(detail_verifier)))
                .with_graceful_shutdown(async move {
                    let _ = health_close_rx.changed().await;
                })
                .await
        {
            tracing::error!("health server exited with error: {err}");
        }
    });
    Ok((health_close_tx, task))
}

/// The close-path handles the binary drives through the ADR-008 shutdown
/// order: the embedded database and its heartbeat task, the loopback
/// servers behind OPA, the hub side with its children, and the health port close
/// signal and server task. Passing them as one unit keeps every close
/// site in the fixed order.
struct ClosePathHandles {
    store: Arc<edge_store::EdgeStore>,
    heartbeat: tokio::task::JoinHandle<()>,
    loopbacks: loopback::LoopbackHandles,
    /// The sync path stops with the serving surface (ADR-008).
    hub: HubSide,
    health_close_tx: watch::Sender<bool>,
    health_task: tokio::task::JoinHandle<()>,
}

/// Serves the decision surface on port 7000 until the termination signal,
/// then runs the ADR-008 shutdown order: stop accepting on 7000, drain,
/// close 7000, terminate the children within the budget, close the
/// loopback servers behind OPA, stop the store heartbeat and close the
/// embedded database, close 7001 last.
async fn serve_public(
    state: Arc<HealthState>,
    config: &Config,
    signal_rx: watch::Receiver<bool>,
    stop_rx: watch::Receiver<bool>,
    mut handles: ClosePathHandles,
) -> ExitCode {
    let public_addr = SocketAddr::from(([0, 0, 0, 0], config.storage.public_port));
    let public_listener = match TcpListener::bind(public_addr).await {
        Ok(listener) => listener,
        Err(err) => {
            tracing::error!("failed to bind the public port {public_addr}: {err}");
            return cold_start_shutdown(&state, handles, ExitCode::from(1)).await;
        }
    };
    // From here on a lost control plane is a stale episode and not a
    // failed start (CONTRACT §7.1).
    state.mark_served();
    let (public_close_tx, mut public_close_rx) = watch::channel(false);
    // The forwarding plane (CONTRACT §4) merges beside the health and
    // decision endpoints, bearer-guarded over the same Nexus PDP API key
    // (R5, R6). It adds no cold-start gate component (CONTRACT §6): the
    // plane runs inside this binary with no supervised child behind it, so
    // the ten gating components are unchanged and port 7000 opens for the
    // whole surface at once.
    let forward = forward_plane::ForwardState::from_config(config);
    let environment = handles.hub.identity.as_ref().map(|id| id.environment.clone());
    let public_router = match forward {
        Ok(forward) => wiring::public_router(
            Arc::clone(&state),
            config,
            environment,
            handles.hub.isolated_opa_port,
        )
            .merge(forward_plane::forward_router(Arc::new(forward))),
        Err(err) => {
            tracing::error!("failed to build the forwarding plane: {err}");
            return cold_start_shutdown(&state, handles, ExitCode::from(1)).await;
        }
    };
    let mut public_task = tokio::spawn(async move {
        if let Err(err) = axum::serve(public_listener, public_router)
            .with_graceful_shutdown(async move {
                let _ = public_close_rx.changed().await;
            })
            .await
        {
            tracing::error!("public server exited with error: {err}");
        }
    });
    if let Some(identity) = handles.hub.identity.clone() {
        // An offline start needs the marker (CONTRACT §7.3).
        let state = Arc::clone(&state);
        handles.hub.tasks.push(tokio::spawn(edge_store::run_fresh_ticker(
            config.storage.db_path.clone(),
            identity,
            Arc::new(move || state.readiness().state == edge_health::HealthStateValue::Ready),
            handles.hub.closing.subscribe(),
        )));
    }
    tracing::info!(
        public_port = config.storage.public_port,
        "the public port is open after the supervised children report up"
    );

    // Served decisions report into the health state for the serving-stale
    // tolerance; the forwarding plane above shares the same serve loop and
    // drain budget.

    // The serve loop ends on the termination signal or on a hub stop (the
    // offline serve cap, CONTRACT §7.4): the hub stop runs the same
    // ADR-008 order and exits with code 1.
    let exit = tokio::select! {
        () = signal_wait(signal_rx) => ExitCode::SUCCESS,
        () = stop_wait(stop_rx) => ExitCode::from(1),
    };

    state.set_shutting_down();
    let _ = public_close_tx.send(true);
    if tokio::time::timeout(config.behavior.drain_timeout, &mut public_task)
        .await
        .is_err()
    {
        tracing::warn!(
            budget_secs = config.behavior.drain_timeout.as_secs(),
            "in-flight requests exceeded the drain budget"
        );
        public_task.abort();
    }
    handles.hub.stop_sync().await;
    handles.hub.terminate_children().await;
    handles.loopbacks.close().await;
    shutdown_storage(handles.store, handles.heartbeat).await;
    shutdown_health(&handles.health_close_tx, &mut handles.health_task).await;

    exit
}

/// Closes the storage layer inside the ADR-008 shutdown order: the
/// heartbeat task stops first so no write races the engine close, then
/// the store drops — which closes the engine once the loopback servers
/// that read it have already released their shares — and its engine
/// flushes and closes.
async fn shutdown_storage(store: Arc<edge_store::EdgeStore>, heartbeat: tokio::task::JoinHandle<()>) {
    heartbeat.abort();
    let _ = heartbeat.await;
    drop(store);
}

/// Closes port 7001, the last step of the ADR-008 shutdown order: the
/// close signal goes out and the health server gets the close budget to
/// finish before a straggler is dropped.
async fn shutdown_health(close_tx: &watch::Sender<bool>, task: &mut tokio::task::JoinHandle<()>) {
    let _ = close_tx.send(true);
    if tokio::time::timeout(Duration::from_secs(5), &mut *task)
        .await
        .is_err()
    {
        task.abort();
    }
}

async fn cold_start_shutdown(
    state: &HealthState,
    mut handles: ClosePathHandles,
    exit: ExitCode,
) -> ExitCode {
    state.set_shutting_down();
    handles.hub.stop_sync().await;
    handles.hub.terminate_children().await;
    handles.loopbacks.close().await;
    shutdown_storage(handles.store, handles.heartbeat).await;
    shutdown_health(&handles.health_close_tx, &mut handles.health_task).await;
    exit
}

/// The startup readiness deadline (CONTRACT §7.3):
/// `EDGE_BOOT_READINESS_DEADLINE_SECS`, 120 seconds by default. A start
/// whose supervised children never come up shuts down in the ADR-008 order
/// and exits with code 1 instead of waiting forever.
fn boot_readiness_deadline(config: &Config) -> Duration {
    config
        .inventory
        .boot_readiness_deadline
        .unwrap_or(Duration::from_secs(
            edge_config::DEFAULT_BOOT_READINESS_DEADLINE_SECS,
        ))
}

/// How the cold start ended.
///
/// The gating components the cold-start gate waits for follow the hub
/// pipeline's gate set (CONTRACT §7.3): all ten in an online start, the
/// five local components in an offline serve (edge-sync
/// `GATING_COMPONENTS`/`LOCAL_COMPONENTS`).
enum ColdStart {
    /// Every gated component reports up: port 7000 may open.
    Ready,
    /// A termination signal arrived before the gate opened.
    Terminated,
    /// The hub pipeline requested the stop (the offline serve cap,
    /// CONTRACT §7.4): exit with code 1.
    HubStopped,
    /// The startup readiness deadline elapsed without the gate opening
    /// (CONTRACT §7.3): exit with code 1.
    DeadlineElapsed,
}

/// Waits for the cold-start gate to open, a termination signal, a hub
/// stop, or the startup readiness deadline, whichever comes first. A
/// gate that opens reports the readiness evidence once — the elapsed
/// boot time — and a deadline that elapses logs its error here, at the
/// decision site.
async fn wait_for_cold_start(
    state: &HealthState,
    signal_rx: watch::Receiver<bool>,
    stop_rx: watch::Receiver<bool>,
    gate_rx: watch::Receiver<GateSet>,
    deadline: Duration,
    started: std::time::Instant,
) -> ColdStart {
    tokio::select! {
        () = signal_wait(signal_rx) => ColdStart::Terminated,
        () = stop_wait(stop_rx) => ColdStart::HubStopped,
        up = wait_for_gate(state, gate_rx, deadline) => {
            if up {
                tracing::info!(
                    elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "the cold-start gate opened: every gating component reports up"
                );
                ColdStart::Ready
            } else {
                tracing::error!(
                    deadline_secs = deadline.as_secs(),
                    "the startup readiness deadline elapsed without the cold-start gate opening"
                );
                ColdStart::DeadlineElapsed
            }
        }
    }
}

async fn stop_wait(mut rx: watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            // The sender went away without a stop: never stop on that.
            std::future::pending::<()>().await;
        }
    }
}

/// Whether every component of the current gate set reports up.
fn cold_start_gate_open(state: &HealthState, gate: GateSet) -> bool {
    let report = state.health_report();
    gate.components().iter().all(|component| {
        report
            .components
            .iter()
            .any(|c| c.name == component.name() && c.status == ComponentStatus::Up)
    })
}

/// Waits for the cold-start gate to open, answering `false` at the
/// deadline. The gate set follows the pipeline: an offline serve drops
/// the hub-dependent components from the gate (CONTRACT §7.3).
async fn wait_for_gate(
    state: &HealthState,
    mut gate_rx: watch::Receiver<GateSet>,
    deadline: Duration,
) -> bool {
    let expires = tokio::time::sleep(deadline);
    tokio::pin!(expires);
    loop {
        if cold_start_gate_open(state, gate_rx.borrow().clone()) {
            return true;
        }
        tokio::select! {
            () = &mut expires => return false,
            _ = gate_rx.changed() => {}
            () = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }
}

async fn signal_wait(mut rx: watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn wait_for_termination() {
    #[cfg(unix)]
    {
        let Ok(mut term) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        else {
            let _ = tokio::signal::ctrl_c().await;
            return;
        };
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use edge_sync::HubReporter as _;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().copied().map(str::to_string).collect()
    }

    fn config(vars: &[(&str, &str)]) -> Config {
        let mut env = edge_config::EnvMap::default();
        env.0.insert("PDP_API_KEY".to_string(), "k".to_string());
        for (name, value) in vars {
            env.0.insert((*name).to_string(), (*value).to_string());
        }
        Config::load(&mut env, || Some(8 * 1024 * 1024 * 1024)).unwrap()
    }

    #[test]
    fn the_binary_accepts_run_with_the_development_flag() {
        let options = parse_args(args(&["run"]).into_iter()).unwrap();
        assert!(!options.dev_fake_data_plane);
        let options = parse_args(args(&["run", "--dev-fake-data-plane"]).into_iter()).unwrap();
        assert!(options.dev_fake_data_plane);
    }

    #[test]
    fn the_binary_rejects_unknown_subcommands_and_arguments() {
        assert!(parse_args(args(&[]).into_iter()).is_err());
        assert!(parse_args(args(&["serve"]).into_iter()).is_err());
        assert!(parse_args(args(&["run", "--fake-data-plane"]).into_iter()).is_err());
        assert!(parse_args(args(&["run", "extra"]).into_iter()).is_err());
    }

    #[test]
    fn the_readiness_deadline_defaults_to_the_documented_120_seconds() {
        let deadline = boot_readiness_deadline(&config(&[]));
        assert_eq!(deadline, Duration::from_mins(2));
    }

    #[test]
    fn the_readiness_deadline_follows_the_environment_variable() {
        let deadline = boot_readiness_deadline(&config(&[("EDGE_BOOT_READINESS_DEADLINE_SECS", "7")]));
        assert_eq!(deadline, Duration::from_secs(7));
    }

    #[test]
    fn the_wiring_ports_follow_the_image_baked_defaults() {
        let config = config(&[]);
        assert_eq!(config.storage.public_port, 7000);
        assert_eq!(config.storage.health_port, 7001);
        assert_eq!(config.storage.query_port, 7002);
        assert_eq!(config.storage.bundle_port, 7003);
        assert_eq!(config.storage.opa_port, 8181);
        assert_eq!(config.storage.nats_client_port, 4222);
        assert_eq!(config.storage.nats_monitor_port, 8222);
    }

    #[test]
    fn the_supervised_children_are_opa_and_the_nats_leaf_on_loopback() {
        let config = config(&[]);
        let specs = [ChildSpec::opa(&config), ChildSpec::nats(&config)];
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].component, Component::Opa);
        assert!(specs[0].args.contains(&"--server".to_string()));
        assert!(specs[0]
            .args
            .windows(2)
            .any(|pair| pair[0] == "--addr" && pair[1] == "127.0.0.1:8181"));
        assert_eq!(specs[1].component, Component::NatsLeaf);
        assert!(specs[1]
            .args
            .windows(2)
            .any(|pair| pair[0] == "--addr" && pair[1] == "127.0.0.1"));
        assert!(specs[1]
            .args
            .windows(2)
            .any(|pair| pair[0] == "--port" && pair[1] == "4222"));
        assert!(specs[1]
            .args
            .windows(2)
            .any(|pair| pair[0] == "--http_port" && pair[1] == "8222"));
    }

    #[test]
    fn the_nats_leaf_carries_the_configured_creds_file() {
        let config = config(&[("EDGE_NATS_CREDS_FILE", "/run/secrets/nats-permit.json")]);
        let spec = ChildSpec::nats(&config);
        assert!(spec
            .args
            .windows(2)
            .any(|pair| pair[0] == "--creds" && pair[1] == "/run/secrets/nats-permit.json"));
    }

    #[test]
    fn the_supervisor_options_follow_the_documented_defaults() {
        let options = supervisor_options(&config(&[]));
        assert_eq!(options.health_interval, Duration::from_secs(10));
        assert_eq!(options.initial_startup_delay, Duration::from_secs(5));
        assert_eq!(options.restart_interval, Duration::from_secs(1));
        assert_eq!(options.health_probe_timeout, Duration::from_secs(3));
        assert_eq!(options.termination_budget, Duration::from_secs(30));
        assert_eq!(options.failure_threshold, 3);
    }

    #[test]
    fn the_supervisor_options_follow_the_child_environment_variables() {
        let options = supervisor_options(&config(&[
            ("EDGE_CHILD_HEALTH_INTERVAL_SECS", "13"),
            ("EDGE_CHILD_INITIAL_STARTUP_DELAY_SECS", "2"),
            ("EDGE_CHILD_RESTART_INTERVAL_SECS", "4"),
            ("EDGE_CHILD_HEALTHY_TIMEOUT_SECS", "9"),
            ("EDGE_CHILD_TERMINATION_TIMEOUT_SECS", "21"),
        ]));
        assert_eq!(options.health_interval, Duration::from_secs(13));
        assert_eq!(options.initial_startup_delay, Duration::from_secs(2));
        assert_eq!(options.restart_interval, Duration::from_secs(4));
        assert_eq!(options.health_probe_timeout, Duration::from_secs(9));
        assert_eq!(options.termination_budget, Duration::from_secs(21));
    }

    #[tokio::test]
    async fn the_cold_start_wait_reports_terminated_when_the_signal_arrives() {
        let state = HealthState::new(None);
        let (signal_tx, signal_rx) = watch::channel(false);
        let _ = signal_tx.send(true);
        assert!(matches!(
            wait_for_cold_start(
                &state,
                signal_rx,
                watch::channel(false).1,
                watch::channel(GateSet::Online).1,
                Duration::from_secs(5),
                std::time::Instant::now()
            )
            .await,
            ColdStart::Terminated
        ));
    }

    #[tokio::test]
    async fn the_cold_start_wait_reports_the_deadline_when_never_ready() {
        let state = HealthState::new(None);
        assert!(matches!(
            wait_for_cold_start(
                &state,
                watch::channel(false).1,
                watch::channel(false).1,
                watch::channel(GateSet::Online).1,
                Duration::from_millis(50),
                std::time::Instant::now()
            )
            .await,
            ColdStart::DeadlineElapsed
        ));
    }

    #[tokio::test]
    async fn the_cold_start_wait_reports_a_hub_stop_with_code_one_semantics() {
        let state = HealthState::new(None);
        let (stop_tx, stop_rx) = watch::channel(false);
        let _ = stop_tx.send(true);
        assert!(matches!(
            wait_for_cold_start(
                &state,
                watch::channel(false).1,
                stop_rx,
                watch::channel(GateSet::Online).1,
                Duration::from_secs(5),
                std::time::Instant::now()
            )
            .await,
            ColdStart::HubStopped
        ));
    }

    #[tokio::test]
    async fn the_online_gate_opens_only_when_all_ten_components_report_up() {
        let state = HealthState::new(None);
        // The five local components alone do not open the online gate.
        for component in edge_sync::LOCAL_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Online).1,
            Duration::from_millis(80)
        )
        .await);
        // The five hub-dependent components complete it.
        for component in edge_sync::HUB_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        assert!(wait_for_gate(
            &state,
            watch::channel(GateSet::Online).1,
            Duration::from_secs(5)
        )
        .await);
    }

    #[tokio::test]
    async fn the_offline_gate_opens_on_the_local_components_and_follows_the_pipeline_gate_set() {
        let state = HealthState::new(None);
        for component in edge_sync::LOCAL_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        let (gate_tx, gate_rx) = watch::channel(GateSet::Online);
        // The online gate stays closed while the hub components are down.
        assert!(!wait_for_gate(
            &state,
            gate_rx.clone(),
            Duration::from_millis(80)
        )
        .await);
        // The pipeline drops to the offline gate set: the same local five
        // now open the gate (CONTRACT §7.3).
        let _ = gate_tx.send(GateSet::Offline);
        assert!(wait_for_gate(
            &state,
            gate_rx,
            Duration::from_secs(5)
        )
        .await);
    }

    #[tokio::test]
    async fn the_cold_start_gate_stays_closed_until_every_supervised_child_is_up() {
        let state = HealthState::new(None);
        state.set_component(Component::Opa, ComponentStatus::Up);
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Offline).1,
            Duration::from_millis(50)
        )
        .await);
    }

    #[tokio::test]
    async fn the_cold_start_gate_stays_closed_while_the_store_is_down() {
        let state = HealthState::new(None);
        state.set_component(Component::Opa, ComponentStatus::Up);
        state.set_component(Component::NatsLeaf, ComponentStatus::Up);
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Offline).1,
            Duration::from_millis(50)
        )
        .await);
    }

    #[tokio::test]
    async fn the_cold_start_gate_stays_closed_while_a_loopback_server_is_missing() {
        let state = HealthState::new(None);
        for component in [
            Component::Opa,
            Component::NatsLeaf,
            Component::EmbeddedDb,
            Component::QueryLoopback,
        ] {
            state.set_component(component, ComponentStatus::Up);
        }
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Offline).1,
            Duration::from_millis(50)
        )
        .await);
    }

    #[tokio::test]
    async fn the_cold_start_gate_answers_false_at_the_deadline() {
        let state = HealthState::new(None);
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Online).1,
            Duration::from_millis(50)
        )
        .await);
    }

    #[tokio::test]
    async fn the_hub_reporter_maps_onto_the_health_state_the_gate_and_the_stop_signal() {
        let state = Arc::new(HealthState::new(None));
        let (gate_tx, mut gate_rx) = watch::channel(GateSet::Online);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        // The served data went FRESH 90 seconds before this boot.
        let fresh = std::time::SystemTime::now() - Duration::from_secs(90);
        let fresh_millis = fresh
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        let reporter = HubHealthReporter {
            offline_allowed: true,
            state: Arc::clone(&state),
            staleness: Arc::new(policy::Staleness::new(Arc::clone(&state))),
            gate_tx,
            stop_tx,
            fresh_anchor: Some(fresh_millis),
        };
        reporter.report(Component::HubLink, ComponentStatus::Up);
        assert_eq!(
            state
                .health_report()
                .components
                .iter()
                .find(|c| c.name == Component::HubLink.name())
                .map(|c| c.status),
            Some(ComponentStatus::Up)
        );
        reporter.report(Component::HubLink, ComponentStatus::Down);
        reporter.gate(GateSet::Offline);
        assert!(matches!(
            gate_rx.borrow_and_update().clone(),
            GateSet::Offline
        ));
        // The offline gate set anchors the stale episode at the FRESH
        // time (CONTRACT §7.1) and marks the down hub link local-only in
        // the detail (CONTRACT §7.3).
        let detail = state.detail_report();
        assert_eq!(detail.stale_seconds, Some(90));
        let hub = detail
            .components
            .iter()
            .find(|c| c.name == Component::HubLink.name())
            .unwrap();
        assert_eq!(hub.local_only, Some(true));
        // Back online: the episode ends and the marker clears.
        reporter.gate(GateSet::Online);
        let detail = state.detail_report();
        assert!(detail.stale_on.is_none());
        let hub = detail
            .components
            .iter()
            .find(|c| c.name == Component::HubLink.name())
            .unwrap();
        assert_eq!(hub.local_only, None);
        reporter.stop("this edge booted offline and has not caught up with the hub since");
        assert!(*stop_rx.borrow_and_update());
    }

    // The real-mode hub-side wiring below boots against local wire stubs:
    // the hub's NATS signup exchange and the local monitor's `/leafz`
    // answer, the two surfaces the pipeline consumes.

    /// The STANDARD base64 of `data` (the bundle envelope's alphabet).
    fn base64_standard(data: &[u8]) -> String {
        base64_alphabet(
            data,
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/",
            true,
        )
    }

    /// The URL-safe, unpadded base64 of `data` (the JWT segments).
    fn base64_url_nopad(data: &[u8]) -> String {
        base64_alphabet(
            data,
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_",
            false,
        )
    }

    fn base64_alphabet(data: &[u8], alphabet: &[u8; 64], padded: bool) -> String {
        let mut out = String::new();
        for chunk in data.chunks(3) {
            let word = (usize::from(chunk[0]) << 16)
                | (usize::from(*chunk.get(1).unwrap_or(&0)) << 8)
                | usize::from(*chunk.get(2).unwrap_or(&0));
            out.push(alphabet[(word >> 18) & 63] as char);
            out.push(alphabet[(word >> 12) & 63] as char);
            if chunk.len() > 1 {
                out.push(alphabet[(word >> 6) & 63] as char);
            } else if padded {
                out.push('=');
            }
            if chunk.len() > 2 {
                out.push(alphabet[word & 63] as char);
            } else if padded {
                out.push('=');
            }
        }
        out
    }

    /// The bootstrap bundle under test, in the `permit_` key namespace the
    /// decode expects, with the hub NATS URL pointed at the local stub.
    fn bundle_api_key(nats_url: &str) -> String {
        const SEED: &str = "SUACBDFERG1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890AB";
        let header = base64_url_nopad(br#"{"alg":"EdDSA"}"#);
        let payload = base64_url_nopad(
            br#"{"name":"bootstrap-deadbeef","sub":"UBEAQOALUSERPUB1234567890ABCDEFGHIJKLMNOPQR"}"#,
        );
        let raw = format!(
            r#"{{"account_pub":"acc-pub-1","bootstrap_user_jwt":"{header}.{payload}.c2ln","bootstrap_user_seed":"{SEED}","nats_url":"{nats_url}"}}"#
        );
        format!("permit_dev_{}", base64_standard(raw.as_bytes()))
    }

    /// A config from owned pairs: the dynamic stub addresses and the
    /// encoded bundle ride as values.
    fn config_owned(vars: Vec<(String, String)>) -> Config {
        let mut env = edge_config::EnvMap::default();
        env.0.insert("PDP_API_KEY".to_string(), "k".to_string());
        for (name, value) in vars {
            env.0.insert(name, value);
        }
        let mut config = Config::load(&mut env, || Some(8 * 1024 * 1024 * 1024)).unwrap();
        engine::ensure_credentials(&mut config);
        config
    }

    fn holders() -> policy::BundleHolders {
        policy::BundleHolders { policy: Arc::default(), data: Arc::default() }
    }

    /// The hub-dependent components that follow the link and the feed.
    const LINK_COMPONENTS: [Component; 3] =
        [Component::HubLink, Component::WalMirror, Component::KvSource];

    /// The hub-dependent components that take a loaded policy.
    const POLICY_COMPONENTS: [Component; 2] =
        [Component::PolicyFilesSource, Component::PolicyDataSource];

    /// The wiring tests hold live stub listeners for their whole run;
    /// serializing them keeps the dynamic-port pressure on the sibling
    /// loopback tests at one extra listener pair at a time.
    static WIRING_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Serves the `/leafz` answer the pipeline polls: one connected spoke
    /// on every probe.
    async fn serve_leafz_monitor(listener: tokio::net::TcpListener) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 512];
                let _ = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await;
                let body = r#"{"leafnodes":1,"leafs":[{"is_spoke":true}]}"#;
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                             content-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            });
        }
    }

    /// The real-mode wiring under live stubs: the boot decodes the
    /// identity from `PDP_API_KEY`, arms the leaf link, runs the signup
    /// pipeline, and the link components come up off the live hub link; the
    /// online gate stays closed while a component of the gate set is down,
    /// the policy included, and opens once every one is up (CONTRACT §7.3).
    #[tokio::test]
    async fn real_mode_boots_the_hub_pipeline_and_the_hub_components_come_up_with_a_live_hub_link()
    {
        // One live-stub boot at a time: the stub listeners hold their
        // ports for the whole run, and serializing the wiring tests
        // keeps the dynamic-port pressure on the sibling loopback tests
        // at one extra listener pair at a time.
        let _serialized = WIRING_TESTS.lock().await;
        let signup = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let signup_port = signup.local_addr().unwrap().port();
        let hub = tokio::spawn(serve_data_hub(signup, seed_frames()));
        let monitor = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let monitor_port = monitor.local_addr().unwrap().port();
        let monitor_task = tokio::spawn(serve_leafz_monitor(monitor));

        let root = std::env::temp_dir().join(format!("wire-hub-real-{}", std::process::id()));
        let config = config_owned(vec![
            (
                "PDP_API_KEY".to_string(),
                bundle_api_key(&format!("nats://127.0.0.1:{signup_port}")),
            ),
            (
                "EDGE_NATS_MONITOR_PORT".to_string(),
                monitor_port.to_string(),
            ),
            // No real child runs here: the spawn fails into a `down`
            // report, which is the gate-closed posture under test.
            ("EDGE_OPA_BIN".to_string(), "/nonexistent-edge-test/opa".to_string()),
            (
                "EDGE_NATS_BIN".to_string(),
                "/nonexistent-edge-test/nats-server".to_string(),
            ),
            ("EDGE_CHILD_RESTART_INTERVAL_SECS".to_string(), "3600".to_string()),
            ("EDGE_LEAFZ_POLL_SECS".to_string(), "3".to_string()),
            ("EDGE_DATA_DIR".to_string(), root.join("data").display().to_string()),
            (
                "PDP_RUNTIME_DIR".to_string(),
                root.join("runtime").display().to_string(),
            ),
            ("EDGE_DB_PATH".to_string(), root.join("db").display().to_string()),
        ]);
        let state = Arc::new(HealthState::new(None));
        let store = Arc::new(edge_store::EdgeStore::open_in_memory().await.unwrap());

        let mut hub_side = boot_hub_side(&config, &state, Arc::clone(&store), holders(), false)
            .await
            .unwrap();
        let (gate_rx, stop_rx) = (hub_side.gate_rx.clone(), hub_side.stop_rx.clone());
        assert!(hub_side.supervisor.is_some(), "real mode runs the supervised children");
        assert!(hub_side.pipeline.is_some(), "real mode runs the hub pipeline task");

        // The link components come up off the live hub link: the stub hub
        // signs the PDP up and the stub monitor answers a connected spoke.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let report = state.health_report();
            let hub_up = LINK_COMPONENTS.iter().all(|component| {
                report
                    .components
                    .iter()
                    .any(|c| c.name == component.name() && c.status == ComponentStatus::Up)
            });
            if hub_up {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the hub-dependent components never came up: {report:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        // The wiring arms the online gate: it stays closed while the
        // local components are down (the stub child binaries never run
        // and the loopbacks are not booted here) and opens exactly when
        // the whole gate set is up.
        assert!(matches!(gate_rx.borrow().clone(), GateSet::Online));
        assert!(
            !cold_start_gate_open(&state, GateSet::Online),
            "the online gate must stay closed while a local component is down"
        );
        for component in edge_sync::LOCAL_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        // The stub hub delivers no policy. Everything else is up, and the
        // gate waits for the policy alone, well past the time after which
        // a connected feed counts as quiet.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(!cold_start_gate_open(&state, GateSet::Online));
        for component in POLICY_COMPONENTS {
            let report = state.health_report();
            let status = report.components.iter().find(|c| c.name == component.name());
            assert_eq!(status.map(|c| c.status), Some(ComponentStatus::Down), "{component:?}");
            state.set_component(component, ComponentStatus::Up);
        }
        assert!(cold_start_gate_open(&state, GateSet::Online));
        assert!(!*stop_rx.borrow(), "a live hub never requests the stop");

        hub_side.stop_sync().await;
        hub_side.terminate_children().await;
        monitor_task.abort();
        hub.abort();
        std::fs::remove_dir_all(&root).ok();
    }

    /// Serves both hub exchanges on one listener: the signup request/reply
    /// the pipeline consumes, the WAL consumer bind the feed asks the
    /// hub's `JetStream` API for, and the data feed the ingest leg
    /// subscribes — every `SUB` of the delivery subject pulls the seeded
    /// cloud change set out of the stub, the way the hub's consumer
    /// redelivers the account's WAL onto a fresh bind.
    async fn serve_data_hub(listener: tokio::net::TcpListener, _seed: &'static [u8]) {
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut reader = tokio::io::BufReader::new(stream);
                let _ = reader
                    .get_mut()
                    .write_all(b"INFO {\"server_id\":\"NSTUB\"}\r\n")
                    .await;
                loop {
                    let mut line = Vec::new();
                    if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let line = String::from_utf8_lossy(&line).trim_end().to_string();
                    if line == "PING" {
                        let _ = reader.get_mut().write_all(b"PONG\r\n").await;
                    } else if let Some(rest) = line.strip_prefix("PUB ") {
                        let fields = rest.split_whitespace().collect::<Vec<_>>();
                        let size = fields
                            .last()
                            .and_then(|field| field.parse::<usize>().ok())
                            .unwrap_or(0);
                        let mut payload = vec![0u8; size + 2];
                        if reader.read_exact(&mut payload).await.is_err() {
                            return;
                        }
                        // The signup request: the hub answers the status
                        // document on the reply subject.
                        let answer: &[u8] = br#"{"status":200}"#;
                        let _ = reader
                            .get_mut()
                            .write_all(format!("MSG _INBOX.hub 1 {}\r\n", answer.len()).as_bytes())
                            .await;
                        let _ = reader.get_mut().write_all(answer).await;
                        let _ = reader.get_mut().write_all(b"\r\n").await;
                    } else if let Some(rest) = line.strip_prefix("SUB ") {
                        // The data feed subscribes the WAL subject the
                        // credentials name; the stub replays the seeded
                        // cloud change set on that exact subject, the way
                        // the hub publishes the account's WAL.
                        let subject = rest.split_whitespace().next().unwrap_or_default();
                        if subject.starts_with("opal.wal.") {
                            let frames = seed_frames_for(subject);
                            let _ = reader.get_mut().write_all(frames).await;
                        }
                    }
                    // CONNECT and anything else: no answer needed.
                }
            });
        }
    }

    /// The cloud change set of the parity run: the grants, the relations
    /// and the attributes the hub distributed for the account, in stream
    /// order — an actor fact, two instance facts, an `admin` assignment
    /// of Alice, a `parent` relation, a Bob assignment and its revoke.
    fn seed_transactions() -> Vec<edge_sync::types::ChangeTransaction> {
        use edge_sync::types::{ChangeOperation, OperationAction, TransactionId};
        let op = |position: u64, record: &str, action: OperationAction, value| ChangeOperation {
            record: record.into(),
            action,
            value,
            version: 1_700_000_000_000 + position,
        };
        vec![
            (1, vec![op(1, "actor:alice", OperationAction::Set, Some(serde_json::json!({"email": "alice@x.io", "department": "eng"})))]),
            (2, vec![op(2, "instance:[document,123]", OperationAction::Set, Some(serde_json::json!({"title": "spec", "env": "prod"})))]),
            (3, vec![op(3, "assigned:[alice,document,123,admin]", OperationAction::Set, Some(serde_json::json!({})))]),
            (4, vec![op(4, "related:[document,123,document,9,parent]", OperationAction::Set, Some(serde_json::json!({})))]),
            (5, vec![op(5, "instance:[document,9]", OperationAction::Set, Some(serde_json::json!({"title": "parent doc"})))]),
            (6, vec![op(6, "assigned:[bob,document,123,admin]", OperationAction::Set, Some(serde_json::json!({})))]),
            (7, vec![op(7, "assigned:[bob,document,123,admin]", OperationAction::Delete, None)]),
        ]
        .into_iter()
        .map(|(position, operations)| edge_sync::types::ChangeTransaction {
            transaction_id: TransactionId(format!("01ARZ3NDEKTSV4RRFFQ69G5F{position:03}")),
            position,
            timestamp_millis: 1_700_000_000_000,
            operations,
        })
        .collect()
    }

    /// The decision parity of row 31 over the real pipeline path: the
    /// live stub hub signs the PDP up, the online cold-start gate opens
    /// only once every gating component is up, the ingest leg pulls the
    /// cloud change set off the hub data feed, and the reads of the
    /// decision path (the query loopback's facts-graph reads) return
    /// exactly what the cloud granted — with the revoked and the never
    /// granted principals reading empty, the deny posture of an empty
    /// store preserved for them.
    /// The data-feed frames of the seeded change set, serialized the way
    /// the sync path writes the transactions on the wire.
    fn seed_frames() -> &'static [u8] {
        seed_frames_for("opal.wal.stub-env")
    }

    /// The seeded change set framed on `subject`, memoized per subject.
    fn seed_frames_for(subject: &str) -> &'static [u8] {
        use std::collections::HashMap;
        use std::sync::{Mutex, OnceLock};
        static CACHE: OnceLock<Mutex<HashMap<String, &'static [u8]>>> = OnceLock::new();
        let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
        let mut guard = cache.lock().unwrap();
        if let Some(frames) = guard.get(subject) {
            return frames;
        }
        let mut frames = Vec::new();
        for transaction in seed_transactions() {
            let payload = serde_json::to_vec(&transaction).unwrap();
            frames.extend_from_slice(
                format!("MSG {subject} 1 {}\r\n", payload.len()).as_bytes(),
            );
            frames.extend_from_slice(&payload);
            frames.extend_from_slice(b"\r\n");
        }
        let frames: &'static [u8] = Box::leak(frames.into_boxed_slice());
        guard.insert(subject.to_string(), frames);
        frames
    }

    /// The real-mode configuration of the parity run: the bundle key
    /// names the live stub hub, the monitor port the stub monitor, and no
    /// child binary exists (the wiring tests run the pipeline task, not
    /// the children).
    fn parity_config(root: &std::path::Path, hub_port: u16, monitor_port: u16) -> Config {
        config_owned(vec![
            (
                "PDP_API_KEY".to_string(),
                bundle_api_key(&format!("nats://127.0.0.1:{hub_port}")),
            ),
            ("EDGE_NATS_MONITOR_PORT".to_string(), monitor_port.to_string()),
            ("EDGE_OPA_BIN".to_string(), "/nonexistent-edge-test/opa".to_string()),
            (
                "EDGE_NATS_BIN".to_string(),
                "/nonexistent-edge-test/nats-server".to_string(),
            ),
            ("EDGE_CHILD_RESTART_INTERVAL_SECS".to_string(), "3600".to_string()),
            ("EDGE_LEAFZ_POLL_SECS".to_string(), "1".to_string()),
            ("EDGE_DATA_DIR".to_string(), root.join("data").display().to_string()),
            (
                "PDP_RUNTIME_DIR".to_string(),
                root.join("runtime").display().to_string(),
            ),
            ("EDGE_DB_PATH".to_string(), root.join("db").display().to_string()),
        ])
    }

    /// Waits until every link component reads up on `state`.
    async fn wait_for_hub_components(state: &HealthState, deadline: tokio::time::Instant) {
        loop {
            let report = state.health_report();
            let hub_up = LINK_COMPONENTS.iter().all(|component| {
                report
                    .components
                    .iter()
                    .any(|c| c.name == component.name() && c.status == ComponentStatus::Up)
            });
            if hub_up {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the hub-dependent components never came up: {report:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Waits until the store has settled through `position`.
    async fn wait_for_applied(
        store: &Arc<edge_store::EdgeStore>,
        position: u64,
        deadline: tokio::time::Instant,
    ) {
        use edge_sync::ChangeApplier as _;
        loop {
            if store.applied_position().await.unwrap() == Some(position) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the seeded change set never settled: applied = {:?}",
                store.applied_position().await
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    #[tokio::test]
    async fn the_real_pipeline_ingests_the_cloud_data_and_the_decision_path_reads_it() {
        use edge_store::{FactKind, RelationEndpoint};
        let _serialized = WIRING_TESTS.lock().await;

        let hub = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let hub_port = hub.local_addr().unwrap().port();
        let hub_task = tokio::spawn(serve_data_hub(hub, seed_frames()));
        let monitor = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let monitor_port = monitor.local_addr().unwrap().port();
        let monitor_task = tokio::spawn(serve_leafz_monitor(monitor));

        let root = std::env::temp_dir().join(format!("i063-parity-{}", std::process::id()));
        let config = parity_config(&root, hub_port, monitor_port);
        let state = Arc::new(HealthState::new(None));
        let store = Arc::new(edge_store::EdgeStore::open_in_memory().await.unwrap());

        let mut hub_side = boot_hub_side(&config, &state, Arc::clone(&store), holders(), false)
            .await
            .unwrap();
        assert!(hub_side.supervisor.is_some() && hub_side.pipeline.is_some());

        // The gate stays closed throughout: no policy is delivered here.
        // The changes settle all the same, so that the first decision
        // after the gate opens already reads them.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        wait_for_hub_components(&state, deadline).await;
        assert!(!cold_start_gate_open(&state, GateSet::Online));

        // The ingest leg drains the seeded cloud change set: every
        // position of the stream settles onto the store.
        wait_for_applied(&store, 7, deadline).await;

        // The decision-path reads — the same facts-graph reads the query
        // loopback serves OPA — carry exactly the cloud state.
        let alice_grants = store
            .assigned_from(&RelationEndpoint::new("actor", &["alice"]))
            .await
            .unwrap();
        assert_eq!(alice_grants.len(), 1, "{alice_grants:?}");
        assert_eq!(alice_grants[0].key, "admin");
        assert_eq!(alice_grants[0].target, vec!["document".to_string(), "123".to_string()]);
        let relations = store
            .related_touching(&RelationEndpoint::new("instance", &["document", "123"]))
            .await
            .unwrap();
        assert_eq!(relations.len(), 1, "{relations:?}");
        assert_eq!(relations[0].key, "parent");
        assert_eq!(relations[0].target, vec!["document".to_string(), "9".to_string()]);
        let instances = store.live_facts(FactKind::Instance).await.unwrap();
        assert_eq!(instances.len(), 2, "{instances:?}");
        let alice = store
            .fact(FactKind::Actor, &["alice".to_string()])
            .await
            .unwrap()
            .expect("the actor fact the cloud granted");
        assert_eq!(
            alice.attributes.as_ref().unwrap()["email"],
            "alice@x.io"
        );
        // The verbatim record rows settle beside the serving rows.
        assert!(
            store.get("actor:alice").await.unwrap().is_some(),
            "the verbatim record row of the cloud change"
        );

        // Deny without data: the revoked assignment reads as no grant and
        // a principal the cloud never granted reads as no grant — the
        // decision inputs are empty, so the evaluation denies.
        for principal in ["bob", "mallory"] {
            assert!(
                store
                    .assigned_from(&RelationEndpoint::new("actor", &[principal]))
                    .await
                    .unwrap()
                    .is_empty(),
                "{principal} must read without any grant"
            );
        }

        hub_side.stop_sync().await;
        hub_side.terminate_children().await;
        monitor_task.abort();
        hub_task.abort();
        std::fs::remove_dir_all(&root).ok();
    }

    /// The mode split at the wiring: real mode demands a decodable
    /// bootstrap bundle and refuses the boot without one — nothing is
    /// stood in — while the development flag stands every hub-dependent
    /// component in and arms the offline gate (IMAGE-FOOTPRINT §6.7).
    #[tokio::test]
    async fn the_development_flag_stands_the_hub_components_in_and_real_mode_demands_the_bundle() {
        let state = Arc::new(HealthState::new(None));
        let store = Arc::new(edge_store::EdgeStore::open_in_memory().await.unwrap());
        // The helper's `k` is not a decodable bundle: the real-mode
        // identity establishment is a configuration error and the boot is
        // refused before any child runs (CONTRACT §7.3).
        let Err(error) = boot_hub_side(&config(&[]), &state, Arc::clone(&store), holders(), false).await
        else {
            panic!("the real-mode boot must be refused without a decodable bundle");
        };
        assert!(error.contains("PDP_API_KEY"), "{error}");
        for component in edge_sync::HUB_COMPONENTS {
            let status = state
                .health_report()
                .components
                .iter()
                .find(|c| c.name == component.name())
                .map(|c| c.status);
            assert_eq!(
                status,
                Some(ComponentStatus::Down),
                "{component:?} must stay down on a refused real-mode boot"
            );
        }
        // The development flag stands the pipeline in with no bundle.
        let hub_side = boot_hub_side(&config(&[]), &state, Arc::clone(&store), holders(), true)
            .await
            .unwrap();
        assert!(hub_side.supervisor.is_none() && hub_side.pipeline.is_none());
        for component in edge_sync::HUB_COMPONENTS {
            let status = state
                .health_report()
                .components
                .iter()
                .find(|c| c.name == component.name())
                .map(|c| c.status);
            assert_eq!(
                status,
                Some(ComponentStatus::Up),
                "{component:?} must be stood in by the development flag"
            );
        }
        assert!(matches!(hub_side.gate_rx.borrow().clone(), GateSet::Offline));
    }

    /// The fail-closed offline refusal in the real wiring: an unreachable
    /// hub with no signup record refuses the offline start, the five
    /// hub-dependent components never lift (the local monitor is gone
    /// too), and the armed online gate stays closed — the boot ends at
    /// the startup readiness deadline (CONTRACT §7.3).
    #[tokio::test]
    async fn real_mode_with_an_unreachable_hub_keeps_the_hub_components_down_and_the_gate_closed()
    {
        let _serialized = WIRING_TESTS.lock().await;
        // Bind and drop: connect answers with a refusal, the unreachable
        // shape of both the hub and the local monitor.
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let dead_port = listener.local_addr().unwrap().port();
        drop(listener);
        let root = std::env::temp_dir().join(format!("wire-hub-dead-{}", std::process::id()));
        let config = config_owned(vec![
            (
                "PDP_API_KEY".to_string(),
                bundle_api_key(&format!("nats://127.0.0.1:{dead_port}")),
            ),
            ("EDGE_NATS_MONITOR_PORT".to_string(), dead_port.to_string()),
            ("EDGE_OPA_BIN".to_string(), "/nonexistent-edge-test/opa".to_string()),
            (
                "EDGE_NATS_BIN".to_string(),
                "/nonexistent-edge-test/nats-server".to_string(),
            ),
            ("EDGE_CHILD_RESTART_INTERVAL_SECS".to_string(), "3600".to_string()),
            ("EDGE_LEAFZ_POLL_SECS".to_string(), "3".to_string()),
            ("EDGE_DATA_DIR".to_string(), root.join("data").display().to_string()),
            (
                "PDP_RUNTIME_DIR".to_string(),
                root.join("runtime").display().to_string(),
            ),
            ("EDGE_DB_PATH".to_string(), root.join("db").display().to_string()),
            // Without the opt-in the start fails at once (CONTRACT §7.3).
            (
                "PDP_OFFLINE_ALLOW_UNPROTECTED_VOLUME".to_string(),
                "true".to_string(),
            ),
        ]);
        let state = Arc::new(HealthState::new(None));
        let store = Arc::new(edge_store::EdgeStore::open_in_memory().await.unwrap());

        let mut hub_side = boot_hub_side(&config, &state, Arc::clone(&store), holders(), false)
            .await
            .unwrap();
        let (gate_rx, stop_rx) = (hub_side.gate_rx.clone(), hub_side.stop_rx.clone());

        // Wait past the first pipeline tick: the unreachable hub refuses
        // the offline start (no signup record on the volume), and neither
        // the leafz poll nor a gate report lifts anything.
        tokio::time::sleep(Duration::from_millis(2500)).await;

        let report = state.health_report();
        for component in edge_sync::HUB_COMPONENTS {
            let status = report
                .components
                .iter()
                .find(|c| c.name == component.name())
                .map(|c| c.status);
            assert_ne!(
                status,
                Some(ComponentStatus::Up),
                "{component:?} lifted while the hub is unreachable and the volume does not qualify"
            );
        }
        // The refusal never feeds the gate: the armed online set stays,
        // and with a component down the gate stays closed (fail-closed).
        assert!(matches!(gate_rx.borrow().clone(), GateSet::Online));
        assert!(!cold_start_gate_open(&state, GateSet::Online));
        assert!(
            *stop_rx.borrow(),
            "a refused offline start must exit via the stop signal instead of retrying (CONTRACT 7.3)"
        );

        hub_side.stop_sync().await;
        hub_side.terminate_children().await;
        std::fs::remove_dir_all(&root).ok();
    }
}
