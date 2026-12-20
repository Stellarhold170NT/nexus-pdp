//! Extraction of the bearer token from the `Authorization` header
//! (CONTRACT §2).
//!
//! The scheme must be exactly `Bearer` or `bearer`; any other capitalization
//! or scheme is rejected with 401 even when the key itself would be right.

use crate::error::ApiError;

/// Extracts the token carried by the `Authorization` header.
///
/// # Errors
/// Returns [`ApiError::Unauthorized`] when the header is missing, the scheme
/// is not exactly `Bearer` or `bearer`, or the token is empty.
pub fn extract_token(authorization: Option<&str>) -> Result<&str, ApiError> {
    let header = authorization.ok_or(ApiError::Unauthorized)?;
    let token = header
        .strip_prefix("Bearer ")
        .or_else(|| header.strip_prefix("bearer "))
        .ok_or(ApiError::Unauthorized)?;
    if token.is_empty() {
        return Err(ApiError::Unauthorized);
    }
    Ok(token)
}

#[cfg(test)]
mod tests {
    use super::{ApiError, extract_token};

    #[test]
    fn extracts_token_after_exact_scheme() {
        assert_eq!(extract_token(Some("Bearer nexus-key")), Ok("nexus-key"));
        assert_eq!(extract_token(Some("bearer nexus-key")), Ok("nexus-key"));
    }

    #[test]
    fn rejects_other_capitalization_even_with_a_token() {
        assert_eq!(
            extract_token(Some("BEARER nexus-key")),
            Err(ApiError::Unauthorized)
        );
        assert_eq!(
            extract_token(Some("BeArEr nexus-key")),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_other_schemes() {
        assert_eq!(
            extract_token(Some("Basic nexus-key")),
            Err(ApiError::Unauthorized)
        );
        assert_eq!(
            extract_token(Some("Token nexus-key")),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_missing_header() {
        assert_eq!(extract_token(None), Err(ApiError::Unauthorized));
    }

    #[test]
    fn rejects_header_without_scheme() {
        assert_eq!(
            extract_token(Some("nexus-key")),
            Err(ApiError::Unauthorized)
        );
    }

    #[test]
    fn rejects_empty_token() {
        assert_eq!(extract_token(Some("Bearer ")), Err(ApiError::Unauthorized));
        assert_eq!(extract_token(Some("bearer ")), Err(ApiError::Unauthorized));
    }

    #[test]
    fn keeps_token_intact_including_inner_spaces() {
        assert_eq!(
            extract_token(Some("Bearer nexus key with spaces")),
            Ok("nexus key with spaces")
        );
    }
}
