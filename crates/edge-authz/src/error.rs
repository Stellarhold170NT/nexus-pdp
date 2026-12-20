//! Error answers of the authorization endpoints. The 5xx body is
//! docs-silent for the reference (CONTRACT §3.1); the container PDP
//! baseline carried `{"detail": "<message>"}` on internal errors and
//! `401`/`403` plain text on credentials, so the rebuild answers 5xx with
//! `{"detail": ...}` (pdp-server/src/errors.rs:33-41) and 401 with the
//! Nexus JSON body of CONTRACT §2.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

use crate::opa::OpaError;

/// The Nexus 401 body (CONTRACT §2): JSON, not the container's plain text.
pub(crate) fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"message": "Unauthorized"})),
    )
        .into_response()
}

/// An internal answer: 502 when the OPA hop failed, 500 when its response
/// could not be used, both as `{"detail": "<message>"}`.
#[derive(Debug, Clone)]
pub(crate) struct ApiError {
    pub status: StatusCode,
    pub detail: String,
}

impl ApiError {
    pub(crate) fn bad_gateway(detail: impl Into<String>) -> Self {
        ApiError { status: StatusCode::BAD_GATEWAY, detail: detail.into() }
    }

    pub(crate) fn internal(detail: impl Into<String>) -> Self {
        ApiError { status: StatusCode::INTERNAL_SERVER_ERROR, detail: detail.into() }
    }

    /// The replaced code base's parse-failure answer: the OPA hop answered
    /// 2xx with a body that could not be used.
    pub(crate) fn parse_opa(message: impl Into<String>) -> Self {
        ApiError::internal(format!("Failed to parse OPA response: {}", message.into()))
    }

    /// A decision query that could not be serialized for OPA.
    pub(crate) fn serialization(err: &serde_json::Error) -> Self {
        ApiError::internal(format!("Failed to serialize the decision query: {err}"))
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.status, self.detail)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({"detail": self.detail}))).into_response()
    }
}

impl From<OpaError> for ApiError {
    fn from(err: OpaError) -> Self {
        match err {
            OpaError::Request(_) | OpaError::Timeout => {
                ApiError::bad_gateway("Failed to send request to OPA")
            }
            OpaError::Status(status) => {
                ApiError::bad_gateway(format!("OPA request failed with status: {status}"))
            }
            OpaError::Parse(message) => ApiError::internal(format!(
                "Failed to parse OPA response: {message}"
            )),
        }
    }
}
