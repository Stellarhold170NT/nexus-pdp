//! Nexus API error envelope for the endpoints of CONTRACT §2 and §3.
//!
//! 401 is the JSON body `{"message":"Unauthorized"}`; 400, 422, 415, and 413
//! answer plain text. Body errors are resolved before token errors
//! (body-before-token), so a malformed request answers with its plain-text
//! status even when the bearer token is also missing or wrong.

/// The API error statuses with their Nexus response semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiError {
    /// 401, JSON body, token missing or wrong.
    Unauthorized,
    /// 400, plain text, body is not valid JSON.
    BadRequest,
    /// 422, plain text, required field missing or wrong-typed.
    UnprocessableEntity,
    /// 415, plain text, `Content-Type: application/json` missing.
    UnsupportedMediaType,
    /// 413, plain text, body over 2 MB.
    PayloadTooLarge,
}

impl ApiError {
    /// Builds the 401 envelope from a failed token check.
    #[must_use]
    pub fn unauthorized() -> Self {
        Self::Unauthorized
    }

    #[must_use]
    pub fn status_code(self) -> u16 {
        match self {
            Self::Unauthorized => 401,
            Self::BadRequest => 400,
            Self::UnprocessableEntity => 422,
            Self::UnsupportedMediaType => 415,
            Self::PayloadTooLarge => 413,
        }
    }

    #[must_use]
    pub fn content_type(self) -> &'static str {
        match self {
            Self::Unauthorized => "application/json",
            Self::BadRequest
            | Self::UnprocessableEntity
            | Self::UnsupportedMediaType
            | Self::PayloadTooLarge => "text/plain; charset=utf-8",
        }
    }

    #[must_use]
    pub fn body(self) -> String {
        match self {
            Self::Unauthorized => serde_json::json!({ "message": "Unauthorized" }).to_string(),
            Self::BadRequest => "Bad Request".to_string(),
            Self::UnprocessableEntity => "Unprocessable Entity".to_string(),
            Self::UnsupportedMediaType => "Unsupported Media Type".to_string(),
            Self::PayloadTooLarge => "Payload Too Large".to_string(),
        }
    }

    /// Resolves the response error under the body-before-token rule.
    ///
    /// A body validation error wins over any token error; with a valid body
    /// the token error (if any) is returned; with both valid there is no
    /// error.
    #[must_use]
    pub fn body_before_token(body: Option<Self>, token: Option<Self>) -> Option<Self> {
        body.or(token)
    }
}

#[cfg(test)]
mod tests {
    use super::ApiError;
    use super::ApiError::{
        BadRequest, PayloadTooLarge, Unauthorized, UnprocessableEntity, UnsupportedMediaType,
    };

    #[test]
    fn unauthorized_status_and_json_body() {
        assert_eq!(Unauthorized.status_code(), 401);
        assert_eq!(Unauthorized.content_type(), "application/json");
        assert_eq!(Unauthorized.body(), "{\"message\":\"Unauthorized\"}");
    }

    #[test]
    fn unauthorized_helper_matches_variant() {
        assert_eq!(ApiError::unauthorized(), Unauthorized);
    }

    #[test]
    fn bad_request_is_plain_text_400() {
        assert_eq!(BadRequest.status_code(), 400);
        assert_eq!(BadRequest.content_type(), "text/plain; charset=utf-8");
        assert_eq!(BadRequest.body(), "Bad Request");
    }

    #[test]
    fn unprocessable_entity_is_plain_text_422() {
        assert_eq!(UnprocessableEntity.status_code(), 422);
        assert_eq!(UnprocessableEntity.content_type(), "text/plain; charset=utf-8");
        assert_eq!(UnprocessableEntity.body(), "Unprocessable Entity");
    }

    #[test]
    fn unsupported_media_type_is_plain_text_415() {
        assert_eq!(UnsupportedMediaType.status_code(), 415);
        assert_eq!(
            UnsupportedMediaType.content_type(),
            "text/plain; charset=utf-8"
        );
        assert_eq!(UnsupportedMediaType.body(), "Unsupported Media Type");
    }

    #[test]
    fn payload_too_large_is_plain_text_413() {
        assert_eq!(PayloadTooLarge.status_code(), 413);
        assert_eq!(PayloadTooLarge.content_type(), "text/plain; charset=utf-8");
        assert_eq!(PayloadTooLarge.body(), "Payload Too Large");
    }

    #[test]
    fn body_error_wins_over_token_error() {
        assert_eq!(
            ApiError::body_before_token(Some(BadRequest), Some(Unauthorized)),
            Some(BadRequest)
        );
        assert_eq!(
            ApiError::body_before_token(Some(PayloadTooLarge), Some(Unauthorized)),
            Some(PayloadTooLarge)
        );
        assert_eq!(
            ApiError::body_before_token(Some(UnprocessableEntity), Some(Unauthorized)),
            Some(UnprocessableEntity)
        );
        assert_eq!(
            ApiError::body_before_token(Some(UnsupportedMediaType), Some(Unauthorized)),
            Some(UnsupportedMediaType)
        );
    }

    #[test]
    fn token_error_applies_only_when_body_is_valid() {
        assert_eq!(
            ApiError::body_before_token(None, Some(Unauthorized)),
            Some(Unauthorized)
        );
    }

    #[test]
    fn no_error_when_body_and_token_are_valid() {
        assert_eq!(ApiError::body_before_token(None, None), None);
    }

    #[test]
    fn body_error_stands_alone_with_valid_token() {
        assert_eq!(
            ApiError::body_before_token(Some(BadRequest), None),
            Some(BadRequest)
        );
    }
}
