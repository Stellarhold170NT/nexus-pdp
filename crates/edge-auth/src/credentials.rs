//! Bearer verification of the Nexus PDP API key (CONTRACT §2).
//!
//! The `Authorization` header must carry the scheme as exactly `Bearer` or
//! `bearer`; any other capitalization is rejected even with the right key.
//! The token is compared to the configured Nexus PDP API key in constant
//! time, with no network call.

use subtle::ConstantTimeEq;

use crate::error::ApiError;

/// Environment variable holding the Nexus PDP API key (CONTRACT §5.1).
pub const NEXUS_PDP_API_KEY_ENV: &str = "PDP_API_KEY";

/// Constant-time byte equality over the two keys.
#[must_use]
pub fn constant_time_eq(left: &str, right: &str) -> bool {
    bool::from(left.as_bytes().ct_eq(right.as_bytes()))
}

/// Verifies the `Authorization` header against the expected Nexus PDP API key.
///
/// # Errors
/// Returns [`ApiError::Unauthorized`] when the header is missing, the scheme
/// is not exactly `Bearer` or `bearer`, the token is empty, or the token does
/// not equal `expected_key` under a constant-time comparison.
pub fn verify_bearer(authorization: Option<&str>, expected_key: &str) -> Result<(), ApiError> {
    let header = authorization.ok_or(ApiError::Unauthorized)?;
    let token = header
        .strip_prefix("Bearer ")
        .or_else(|| header.strip_prefix("bearer "))
        .ok_or(ApiError::Unauthorized)?;
    if token.is_empty() || !constant_time_eq(token, expected_key) {
        return Err(ApiError::Unauthorized);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{ApiError, NEXUS_PDP_API_KEY_ENV, constant_time_eq, verify_bearer};

    const KEY: &str = "nexus-pdp-api-key";

    #[test]
    fn env_variable_is_pdp_api_key() {
        assert_eq!(NEXUS_PDP_API_KEY_ENV, "PDP_API_KEY");
    }

    #[test]
    fn accepts_exact_bearer_scheme() {
        assert!(verify_bearer(Some("Bearer nexus-pdp-api-key"), KEY).is_ok());
    }

    #[test]
    fn accepts_lowercase_bearer_scheme() {
        assert!(verify_bearer(Some("bearer nexus-pdp-api-key"), KEY).is_ok());
    }

    #[test]
    fn rejects_uppercase_scheme_even_with_right_key() {
        assert_eq!(
            verify_bearer(Some("BEARER nexus-pdp-api-key"), KEY),
            Err(ApiError::Unauthorized)
        );
        assert_eq!(
            verify_bearer(Some("BeArEr nexus-pdp-api-key"), KEY),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_other_schemes_even_with_right_key() {
        assert_eq!(
            verify_bearer(Some("Basic nexus-pdp-api-key"), KEY),
            Err(ApiError::Unauthorized)
        );
        assert_eq!(
            verify_bearer(Some("Token nexus-pdp-api-key"), KEY),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_missing_header() {
        assert_eq!(verify_bearer(None, KEY), Err(ApiError::Unauthorized));
    }

    #[test]
    fn rejects_header_without_scheme() {
        assert_eq!(
            verify_bearer(Some("nexus-pdp-api-key"), KEY),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_empty_token() {
        assert_eq!(verify_bearer(Some("Bearer "), KEY), Err(ApiError::Unauthorized));
        assert_eq!(
            verify_bearer(Some("bearer "), KEY),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_wrong_key() {
        assert_eq!(
            verify_bearer(Some("Bearer environment-api-key"), KEY),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_prefix_extension_of_the_key() {
        assert_eq!(
            verify_bearer(Some("Bearer nexus-pdp-api-key-extra"), KEY),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_truncated_key() {
        assert_eq!(
            verify_bearer(Some("Bearer nexus-pdp-api-ke"), KEY),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_token_with_leading_space() {
        assert_eq!(
            verify_bearer(Some("Bearer  nexus-pdp-api-key"), KEY),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn empty_expected_key_authorizes_nothing() {
        assert!(verify_bearer(Some("Bearer "), "").is_err());
        assert!(verify_bearer(Some("Bearer anything"), "").is_err());
    }

    #[test]
    fn constant_time_eq_matches_only_equal_strings() {
        assert!(constant_time_eq(KEY, KEY));
        assert!(constant_time_eq("", ""));
        assert!(!constant_time_eq(KEY, "nexus-pdp-api-keY"));
        assert!(!constant_time_eq(KEY, "nexus-pdp-api-key-extra"));
        assert!(!constant_time_eq(KEY, ""));
    }
}
