//! The test fixture: a fake OPA on the loopback that records every call and
//! answers with a configurable body, plus an [`AuthzState`] wired to it.

use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt, Collected, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Request as HttpRequest, Response as HttpResponse};
use serde_json::{json, Value};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

use crate::{AuthzConfig, AuthzState, CacheSettings};
use edge_health::HealthState;

/// What the fake OPA recorded: the request path and the unwrapped
/// `{"input": ...}` payload.
pub(crate) type RecordedCall = (String, Value);

#[derive(Default)]
struct FixtureInner {
    reply: Mutex<Value>,
    calls: Mutex<Vec<RecordedCall>>,
}

/// The fake OPA handle of a fixture.
pub(crate) struct FixtureOpa {
    inner: Arc<FixtureInner>,
}

impl FixtureOpa {
    /// Sets the JSON body every subsequent OPA call receives (default: an
    /// allow decision).
    pub(crate) fn reply_with(&self, body: Value) {
        *self.inner.reply.lock().unwrap() = body;
    }

    /// The calls OPA received so far.
    pub(crate) fn calls(&self) -> Vec<RecordedCall> {
        self.inner.calls.lock().unwrap().clone()
    }

    /// Asserts OPA received no calls at all — the assertion behind "the
    /// request never reached OPA".
    pub(crate) fn expect_no_calls(&self) {
        let calls = self.calls();
        assert!(calls.is_empty(), "OPA received {calls:?}");
    }
}

/// Builds an [`AuthzState`] pointed at a fake OPA on a free loopback port,
/// with the given bearer as the Nexus PDP API key, the environment `env`,
/// and the cache enabled.
pub(crate) async fn fixture(api_key: Option<&str>) -> (Arc<AuthzState>, FixtureOpa) {
    fixture_with_isolated_opa(api_key, None).await
}

pub(crate) async fn fixture_with_isolated_opa(
    api_key: Option<&str>,
    user_permissions_opa_base_url: Option<String>,
) -> (Arc<AuthzState>, FixtureOpa) {
    let inner = Arc::new(FixtureInner {
        reply: Mutex::new(json!({"result": {"allow": true, "result": true}})),
        calls: Mutex::new(Vec::new()),
    });

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::clone(&inner);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request: HttpRequest<Incoming>| {
                            let state = Arc::clone(&state);
                            async move { answer(request, state).await }
                        }),
                    )
                    .await;
            });
        }
    });

    let state = AuthzState::new(
        AuthzConfig {
            user_permissions_opa_base_url,
                opa_base_url: format!("http://{addr}"),
            opa_bearer: None,
            api_key: api_key.map(|key| key.to_string().into()),
            debug: false,
            decision_timeout: std::time::Duration::from_secs(2),
            list_timeout: std::time::Duration::from_secs(2),
            cache: Some(CacheSettings::default()),
        },
        Arc::new(HealthState::new(None)),
    );
    state.set_env_id(Some("env".to_string()));
    (state, FixtureOpa { inner })
}

async fn answer(
    request: HttpRequest<Incoming>,
    state: Arc<FixtureInner>,
) -> Result<HttpResponse<Full<Bytes>>, std::convert::Infallible> {
    let path = request.uri().path().to_string();
    let bytes = request
        .into_body()
        .collect()
        .await
        .map_or_else(|_| Bytes::new(), Collected::to_bytes);
    let input = serde_json::from_slice::<Value>(&bytes)
        .ok()
        .and_then(|body| body.get("input").cloned())
        .unwrap_or(Value::Null);
    state.calls.lock().unwrap().push((path, input));
    let reply = state.reply.lock().unwrap().clone();
    let body = serde_json::to_vec(&reply).unwrap();
    Ok(HttpResponse::builder()
        .status(200)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body)))
        .unwrap())
}
