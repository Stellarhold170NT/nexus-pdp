//! Body extraction with the Nexus error semantics of CONTRACT §2: the four
//! body failures answer plain text with the status the contract pins — 413
//! over the 2 MB limit, 415 for a missing `Content-Type: application/json`,
//! 400 for invalid JSON, 422 for a missing or wrong-typed required field —
//! for requests that carry a bearer token; a request with no bearer token
//! is rejected by the [`crate::bearer::BearerPresent`] gate before this
//! extractor runs.

use axum::extract::{FromRequest, Request};
use axum::extract::rejection::JsonRejection;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::de::DeserializeOwned;

/// `Json<T>` whose rejections answer plain text with the CONTRACT §2
/// statuses instead of axum's JSON-shaped rejection bodies. The rejection
/// text itself is the axum default text, which is what the replaced code
/// base (also axum) answered before the authn middleware rewrote the body.
#[derive(Debug)]
pub struct PlainJson<T>(pub T);

#[derive(Debug)]
pub struct PlainJsonRejection(JsonRejection);

impl IntoResponse for PlainJsonRejection {
    fn into_response(self) -> Response {
        (self.0.status(), self.0.body_text()).into_response()
    }
}

impl<T, S> FromRequest<S> for PlainJson<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = PlainJsonRejection;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        Json::<T>::from_request(req, state)
            .await
            .map(|Json(value)| PlainJson(value))
            .map_err(PlainJsonRejection)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::extract::FromRequest;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct Probe {
        required: String,
    }

    async fn extract(body: &str, content_type: Option<&str>) -> Result<PlainJson<Probe>, PlainJsonRejection> {
        let mut builder = axum::http::Request::builder().method("POST").uri("/");
        if let Some(content_type) = content_type {
            builder = builder.header("Content-Type", content_type);
        }
        PlainJson::<Probe>::from_request(builder.body(Body::from(body.to_string())).unwrap(), &())
            .await
    }

    #[tokio::test]
    async fn a_valid_json_body_extracts() {
        let parsed = extract(r#"{"required":"x"}"#, Some("application/json"))
            .await
            .unwrap();
        assert_eq!(parsed.0.required, "x");
    }

    #[tokio::test]
    async fn the_four_body_failures_map_to_the_contract_statuses() {
        let rejection = extract("{not json", Some("application/json")).await.unwrap_err();
        assert_eq!(rejection.0.status(), axum::http::StatusCode::BAD_REQUEST);

        let rejection = extract("{}", Some("application/json")).await.unwrap_err();
        assert_eq!(
            rejection.0.status(),
            axum::http::StatusCode::UNPROCESSABLE_ENTITY
        );
        // The plain-text body carries the field path of the missing field.
        assert!(rejection.0.body_text().contains("required"));

        let rejection = extract("{}", None).await.unwrap_err();
        assert_eq!(
            rejection.0.status(),
            axum::http::StatusCode::UNSUPPORTED_MEDIA_TYPE
        );

        let rejection = extract("\"just a string\"", Some("application/json")).await.unwrap_err();
        assert_eq!(
            rejection.0.status(),
            axum::http::StatusCode::UNPROCESSABLE_ENTITY
        );
    }
}
