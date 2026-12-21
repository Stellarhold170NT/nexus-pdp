//! The bearer comparison of CONTRACT §2 (R5): the scheme is accepted only
//! as `Bearer` or `bearer`, the token is compared to the Nexus PDP API key
//! in constant time with no network call, and failure answers 401 with the
//! JSON body `{"message": "Unauthorized"}`.

use std::future::Future;

use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::HeaderMap;
use axum::response::Response;

use crate::error::unauthorized;
use crate::AuthzState;

/// Answers whether the request carries the expected Nexus PDP API key.
pub(crate) fn require_bearer(
    state: &AuthzState,
    headers: &HeaderMap,
) -> Result<(), Response> {
    // Without a configured key nothing authenticates (fail closed): in
    // project or organization key mode the key arrives through the handoff.
    let Some(expected) = state.api_key() else {
        return Err(unauthorized());
    };
    let presented = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(bearer_token);
    match presented {
        Some(token) if constant_time_eq(token, expected.expose()) => Ok(()),
        _ => Err(unauthorized()),
    }
}

/// Extractor gate for the order the decision endpoints answer in: a request
/// with no bearer token at all is rejected with the 401 JSON body before the
/// body extractor runs, so nothing about the body is read or parsed first.
/// A presented token is verified later by [`require_bearer`] after the body
/// failures, keeping the body-error statuses for wrong-token requests.
pub(crate) struct BearerPresent;

impl<S: Send + Sync> FromRequestParts<S> for BearerPresent {
    type Rejection = Response;

    fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> impl Future<Output = Result<Self, Self::Rejection>> + Send {
        let presented = parts
            .headers
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(bearer_token);
        std::future::ready(if presented.is_some() {
            Ok(BearerPresent)
        } else {
            Err(unauthorized())
        })
    }
}

/// Splits `Bearer <token>` / `bearer <token>`; any other scheme or
/// capitalization is rejected (CONTRACT §2, [A9]).
pub(crate) fn bearer_token(value: &str) -> Option<&str> {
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
/// key learns at most its length.
pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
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

#[cfg(test)]
pub(crate) mod tests {
    use super::{bearer_token, require_bearer};
    use crate::test_support::fixture;
    use axum::http::header::AUTHORIZATION;
    use axum::http::HeaderMap;

    pub(crate) fn auth_header(key: &str) -> String {
        format!("Bearer {key}")
    }

    #[test]
    fn only_the_two_capitalizations_split_a_token() {
        assert_eq!(bearer_token("Bearer tok"), Some("tok"));
        assert_eq!(bearer_token("bearer tok"), Some("tok"));
        assert_eq!(bearer_token("BEARER tok"), None);
        assert_eq!(bearer_token("Basic tok"), None);
        assert_eq!(bearer_token("Bearer   "), None);
        assert_eq!(bearer_token("Bearer"), None);
    }

    #[tokio::test]
    async fn without_a_configured_key_nothing_authenticates() {
        let (state, _opa) = fixture(None).await;
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, "Bearer anything".parse().unwrap());
        assert!(require_bearer(&state, &headers).is_err());
        state.set_api_key(Some("key".to_string().into()));
        assert!(require_bearer(&state, &headers).is_err());
        let mut right = HeaderMap::new();
        right.insert(AUTHORIZATION, "Bearer key".parse().unwrap());
        assert!(require_bearer(&state, &right).is_ok());
    }
}
