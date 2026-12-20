//! The shared `AuthZen` shapes: pagination (accepted, never used — a search
//! returns all results in one response and `next_token` is always empty,
//! CONTRACT §3.6) and the error answers.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

/// Pagination request parameters. Accepted so SDK requests parse; the
/// rebuild implements no pagination.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct PageRequest {
    /// Token for retrieving the next page of results
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
    /// Maximum number of results to return per page
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<i32>,
}

/// Pagination response parameters: `next_token` is always empty on Nexus.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct PageResponse {
    /// Token for retrieving the next page of results, empty if no more results
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
}

/// An `AuthZen` error answer: an HTTP status and a plain-text description,
/// not a structured `AuthZen` error code (CONTRACT §3.6, [A9]).
#[derive(Debug, Clone)]
pub(crate) struct AuthZenError {
    status: StatusCode,
    message: String,
}

impl AuthZenError {
    /// `400 invalid_request`.
    pub(crate) fn invalid_request(message: impl Into<String>) -> Self {
        AuthZenError { status: StatusCode::BAD_REQUEST, message: message.into() }
    }

    /// `500 internal_error`: a generic message that leaks no internals.
    pub(crate) fn internal_error() -> Self {
        AuthZenError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "Internal server error".to_string(),
        }
    }
}

impl IntoResponse for AuthZenError {
    fn into_response(self) -> Response {
        (self.status, self.message).into_response()
    }
}

impl From<crate::error::ApiError> for AuthZenError {
    fn from(err: crate::error::ApiError) -> Self {
        // The OPA hop failed: 502 and parse failures both answer the
        // generic internal error, matching the replaced code base's
        // conversion that avoids leaking internal details.
        tracing::error!("AuthZen internal error: {err:?}");
        AuthZenError::internal_error()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_answer_plain_text_with_the_status() {
        let response = AuthZenError::invalid_request("Missing required field").into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
