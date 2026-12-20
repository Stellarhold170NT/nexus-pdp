//! The OPA hop of every decision: `POST http://127.0.0.1:{EDGE_OPA_PORT}/v1/data/...`
//! with the body wrapped as `{"input": ...}` (CONTRACT §1; the replaced
//! code base's `send_request_to_opa`).
//!
//! The client is a plain HTTP/1.1 client over hyper, because the OPA
//! process is a supervised child on the loopback: no TLS, no redirects, one
//! connection pool. The whole exchange — connect, send, receive — runs
//! under the caller's deadline (`OPA_TIMEOUT_MS` for decisions,
//! `PDP_ABAC_LIST_TIMEOUT_MS` for lists, CONTRACT §5.3).

use std::time::Duration;

use axum::http::StatusCode;
use edge_config::Secret;
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE};
use hyper::{Method, Request as HttpRequest};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;

use serde_json::{json, Value};

/// Why the OPA hop failed.
#[derive(Debug, Clone)]
pub enum OpaError {
    /// The request could not be built or sent.
    Request(String),
    /// The whole-decision deadline elapsed.
    Timeout,
    /// OPA answered with a non-2xx status.
    Status(StatusCode),
    /// OPA answered 2xx with a body that is not JSON.
    Parse(String),
}

impl std::fmt::Display for OpaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OpaError::Request(message) => write!(f, "Failed to send request to OPA: {message}"),
            OpaError::Timeout => write!(f, "OPA request timed out"),
            OpaError::Status(status) => {
                write!(f, "OPA request failed with status: {status}")
            }
            OpaError::Parse(message) => {
                write!(f, "Failed to parse OPA response: {message}")
            }
        }
    }
}

impl std::error::Error for OpaError {}

/// The loopback OPA client shared by every endpoint handler.
pub struct OpaClient {
    base_url: String,
    bearer: Option<Secret>,
    http: Client<HttpConnector, Full<Bytes>>,
}

impl OpaClient {
    pub fn new(base_url: impl Into<String>, bearer: Option<Secret>) -> Self {
        let base_url = base_url.into();
        OpaClient {
            base_url: base_url.trim_end_matches('/').to_string(),
            bearer,
            http: Client::builder(TokioExecutor::new()).build_http(),
        }
    }

    /// Sends one named-data decision request and returns the parsed answer
    /// body. The deadline bounds the whole exchange.
    pub async fn send(
        &self,
        endpoint: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, OpaError> {
        let url = format!(
            "{}/{}",
            self.base_url,
            endpoint.trim_start_matches('/')
        );
        let body = serde_json::to_vec(&json!({ "input": input }))
            .map_err(|err| OpaError::Request(err.to_string()))?;

        let mut builder = HttpRequest::builder()
            .method(Method::POST)
            .uri(&url)
            .header(CONTENT_TYPE, "application/json");
        if let Some(bearer) = &self.bearer {
            let value = format!("Bearer {}", bearer.expose());
            builder = builder.header(AUTHORIZATION, value);
        }
        let request = builder
            .body(Full::new(Bytes::from(body)))
            .map_err(|err| OpaError::Request(err.to_string()))?;

        let response = tokio::time::timeout(timeout, self.http.request(request))
            .await
            .map_err(|_| OpaError::Timeout)?
            .map_err(|err| OpaError::Request(err.to_string()))?;

        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|err| OpaError::Request(err.to_string()))?
            .to_bytes();

        if !status.is_success() {
            return Err(OpaError::Status(status));
        }
        serde_json::from_slice(&bytes).map_err(|err| OpaError::Parse(err.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_messages_carry_the_replaced_code_base_wording() {
        assert_eq!(
            OpaError::Request("connection refused".to_string()).to_string(),
            "Failed to send request to OPA: connection refused"
        );
        assert_eq!(
            OpaError::Status(StatusCode::INTERNAL_SERVER_ERROR).to_string(),
            "OPA request failed with status: 500 Internal Server Error"
        );
        assert_eq!(
            OpaError::Parse("expected value".to_string()).to_string(),
            "Failed to parse OPA response: expected value"
        );
        assert_eq!(OpaError::Timeout.to_string(), "OPA request timed out");
    }
}
