//! Forward proxy pipeline (CONTRACT section 4): reshapes a hop request toward the Permit API, shapes the backend answer for the client, and maps upstream failures to the self-answered error table.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::routes::{RouteError, resolve_forward};

/// Seconds the Permit API has to start its answer before `504 API_TIMEOUT` (CONTRACT section 4).
pub const API_TIMEOUT_SECS: u64 = 75;

/// Largest request body the PDP forwards: 10 MiB (CONTRACT section 4).
pub const MAX_BODY_BYTES: usize = 10 * 1024 * 1024;

/// Concurrent forwards after which the PDP answers `503 PROXY_BUSY` (CONTRACT section 4).
pub const MAX_INFLIGHT_REQUESTS: usize = 64;

/// Seconds a `/facts` project read may take before `503 PROJECT_UNAVAILABLE` (CONTRACT section 4).
pub const PROJECT_READ_TIMEOUT_SECS: u64 = 10;

/// Request headers the PDP forwards to the Permit API (CONTRACT section 4: only these two).
const FORWARDED_REQUEST_HEADERS: [&str; 2] = ["authorization", "content-type"];

/// Hop-by-hop headers removed from the backend answer before it reaches the client (CONTRACT section 4: connection (hop-by-hop) headers are removed).
const HOP_BY_HOP_RESPONSE_HEADERS: [&str; 9] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// End-to-end headers the PDP removes from the backend answer (CONTRACT section 4).
const DROPPED_RESPONSE_HEADERS: [&str; 2] = ["set-cookie", "strict-transport-security"];

/// What becomes of a hop request after the route map has spoken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForwardPlan {
    /// The route is answered locally (for example `/sdk`); nothing is sent upstream.
    Local,
    /// The request is forwarded to the Permit API in this shape.
    Outbound(OutboundRequest),
}

/// A hop request reshaped for the Permit API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundRequest {
    /// HTTP method, unchanged.
    pub method: String,
    /// Absolute target URL, query string included.
    pub url: String,
    /// Headers to send: `Authorization` and `Content-Type` when present, plus a generated `X-Request-ID`.
    pub headers: Vec<(String, String)>,
}

/// Self-answered forwarding errors (CONTRACT section 4): JSON body with `error_code` and `message`, except the method answer which has no body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardError {
    /// Method outside GET, HEAD, OPTIONS, POST, PUT, PATCH, DELETE.
    MethodNotAllowed,
    /// Path escapes its route via `.` or `..` segments, or contains `%2F`, `%5C`, `%2E`.
    PathOutsideRoute,
    /// No forward target is named (0.8.5+ until the control plane names one); nothing is sent.
    ApiUrlUnknown,
    /// Request body over 10 MiB.
    BodyTooLarge,
    /// 64 requests are already being forwarded.
    ProxyBusy,
    /// The Permit API has not started its answer within 75 seconds; if an answer started, the caller closes the connection instead.
    ApiTimeout,
    /// The Permit API is unreachable.
    ApiUnreachable,
    /// `/facts` before the project is read, or the read fails or exceeds 10 seconds.
    ProjectUnavailable,
}

impl ForwardError {
    pub fn status(self) -> u16 {
        match self {
            Self::MethodNotAllowed => 405,
            Self::PathOutsideRoute => 400,
            Self::ApiUrlUnknown | Self::ProxyBusy | Self::ProjectUnavailable => 503,
            Self::BodyTooLarge => 413,
            Self::ApiTimeout => 504,
            Self::ApiUnreachable => 502,
        }
    }

    pub fn error_code(self) -> Option<&'static str> {
        match self {
            Self::MethodNotAllowed => None,
            Self::PathOutsideRoute => Some("PATH_OUTSIDE_ROUTE"),
            Self::ApiUrlUnknown => Some("API_URL_UNKNOWN"),
            Self::BodyTooLarge => Some("BODY_TOO_LARGE"),
            Self::ProxyBusy => Some("PROXY_BUSY"),
            Self::ApiTimeout => Some("API_TIMEOUT"),
            Self::ApiUnreachable => Some("API_UNREACHABLE"),
            Self::ProjectUnavailable => Some("PROJECT_UNAVAILABLE"),
        }
    }

    pub fn message(self) -> &'static str {
        match self {
            Self::MethodNotAllowed => "",
            Self::PathOutsideRoute => "request path escapes its route",
            Self::ApiUrlUnknown => "no forward target is named",
            Self::BodyTooLarge => "request body exceeds 10 MiB",
            Self::ProxyBusy => "too many requests are already being forwarded",
            Self::ApiTimeout => "the Permit API did not start its answer within 75 seconds",
            Self::ApiUnreachable => "the Permit API is unreachable",
            Self::ProjectUnavailable => "the project is not available yet",
        }
    }

    /// The self-answered JSON body, or `None` where the answer has no body (405).
    pub fn json_body(self) -> Option<String> {
        let code = self.error_code()?;
        Some(format!(
            "{{\"error_code\":\"{code}\",\"message\":\"{}\"}}",
            json_escape(self.message())
        ))
    }
}

/// Resolves a hop request against the route map and shapes the outbound request.
///
/// `api_url` is the forward target named for the deployment (`PDP_BACKEND_URL` in 0.8.3 and 0.8.4); the same target serves both the `v1` (`/cloud`) and `v2` (`/facts`) route families. Request headers are limited to `Authorization` and `Content-Type` (CONTRACT section 4), and a generated `X-Request-ID` is added.
pub fn plan_forward(
    method: &str,
    path: &str,
    query: Option<&str>,
    headers: &[(String, String)],
    api_url: Option<&str>,
    project: &str,
    environment: &str,
) -> Result<ForwardPlan, ForwardError> {
    let target = match resolve_forward(method, path, api_url, project, environment) {
        Ok(url) => url,
        Err(RouteError::NotForwarded) => return Ok(ForwardPlan::Local),
        Err(RouteError::MethodNotAllowed) => return Err(ForwardError::MethodNotAllowed),
        Err(RouteError::PathOutsideRoute) => return Err(ForwardError::PathOutsideRoute),
        Err(RouteError::ApiUrlUnknown) => return Err(ForwardError::ApiUrlUnknown),
    };
    let url = match query {
        Some(q) if !q.is_empty() => format!("{target}?{q}"),
        _ => target,
    };
    let mut outbound_headers: Vec<(String, String)> = headers
        .iter()
        .filter(|(name, _)| is_forwarded_request_header(name))
        .cloned()
        .collect();
    outbound_headers.push(("X-Request-ID".to_string(), generate_request_id()));
    Ok(ForwardPlan::Outbound(OutboundRequest {
        method: method.to_string(),
        url,
        headers: outbound_headers,
    }))
}

/// Removes hop-by-hop headers from a backend answer: the connection-management headers themselves, plus every header the `Connection` header names (CONTRACT section 4).
pub fn strip_hop_by_hop(headers: &[(String, String)]) -> Vec<(String, String)> {
    let connection_named = connection_named_headers(headers);
    let mut kept = Vec::new();
    for (name, value) in headers {
        let lower = name.to_ascii_lowercase();
        if HOP_BY_HOP_RESPONSE_HEADERS.contains(&lower.as_str()) {
            continue;
        }
        if connection_named.contains(&lower) {
            continue;
        }
        kept.push((name.clone(), value.clone()));
    }
    kept
}

/// Shapes the backend answer's headers for the client (CONTRACT section 4): hop-by-hop headers, `Set-Cookie`, and `Strict-Transport-Security` are removed, everything else passes through, and `X-Request-ID` is the backend's own or the generated one.
pub fn shape_response_headers(
    headers: &[(String, String)],
    generated_request_id: &str,
) -> Vec<(String, String)> {
    let mut kept: Vec<(String, String)> = strip_hop_by_hop(headers)
        .into_iter()
        .filter(|(name, _)| !is_dropped_response_header(name))
        .collect();
    if !kept
        .iter()
        .any(|(name, _)| header_name_matches(name, "x-request-id"))
    {
        kept.push(("X-Request-ID".to_string(), generated_request_id.to_string()));
    }
    kept
}

/// Generates an `X-Request-ID` value: 32 lowercase hex digits, unique within this process.
pub fn generate_request_id() -> String {
    static REQUEST_ID_COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_nanos())
        .unwrap_or(0);
    let counter = REQUEST_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mixed = nanos ^ (u128::from(counter) << 64);
    format!("{mixed:032x}")
}

fn is_forwarded_request_header(name: &str) -> bool {
    FORWARDED_REQUEST_HEADERS
        .iter()
        .any(|known| header_name_matches(name, known))
}

fn is_dropped_response_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    DROPPED_RESPONSE_HEADERS.contains(&lower.as_str())
}

fn header_name_matches(name: &str, expected: &str) -> bool {
    name.eq_ignore_ascii_case(expected)
}

fn connection_named_headers(headers: &[(String, String)]) -> Vec<String> {
    headers
        .iter()
        .filter(|(name, _)| header_name_matches(name, "connection"))
        .flat_map(|(_, value)| value.split(','))
        .map(|token| token.trim().to_ascii_lowercase())
        .filter(|token| !token.is_empty())
        .collect()
}

fn json_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            control if (control as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", control as u32));
            }
            printable => out.push(printable),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{API_TIMEOUT_SECS, DROPPED_RESPONSE_HEADERS, ForwardError, ForwardPlan, HOP_BY_HOP_RESPONSE_HEADERS, MAX_BODY_BYTES, MAX_INFLIGHT_REQUESTS, PROJECT_READ_TIMEOUT_SECS, generate_request_id, json_escape, plan_forward, shape_response_headers, strip_hop_by_hop};

    const API: &str = "https://api.permit.io";
    const PROJECT: &str = "acme";
    const ENVIRONMENT: &str = "prod";

    fn plan(
        method: &str,
        path: &str,
        query: Option<&str>,
        headers: &[(String, String)],
    ) -> Result<ForwardPlan, ForwardError> {
        plan_forward(method, path, query, headers, Some(API), PROJECT, ENVIRONMENT)
    }

    fn outbound(
        method: &str,
        path: &str,
        query: Option<&str>,
        headers: &[(String, String)],
    ) -> super::OutboundRequest {
        match plan(method, path, query, headers) {
            Ok(ForwardPlan::Outbound(out)) => out,
            other => panic!("expected an outbound plan, got {other:?}"),
        }
    }

    fn err(method: &str, path: &str) -> ForwardError {
        plan(method, path, None, &[]).expect_err("expected a forward error")
    }

    fn pairs<const N: usize>(items: [(&str, &str); N]) -> Vec<(String, String)> {
        items
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect()
    }

    #[test]
    fn cloud_route_plans_v1_url() {
        let out = outbound("GET", "/cloud/services/foo", None, &[]);
        assert_eq!(out.method, "GET");
        assert_eq!(out.url, "https://api.permit.io/v1/services/foo");
    }

    #[test]
    fn facts_route_plans_v2_facts_url() {
        let out = outbound("PUT", "/facts/users/u1", None, &[]);
        assert_eq!(
            out.url,
            "https://api.permit.io/v2/facts/acme/prod/users/u1"
        );
    }

    #[test]
    fn v2_facts_route_substitutes_project_and_environment() {
        let out = outbound("POST", "/v2/facts/other/env2/role_assignments", None, &[]);
        assert_eq!(
            out.url,
            "https://api.permit.io/v2/facts/acme/prod/role_assignments"
        );
    }

    #[test]
    fn v1_and_v2_use_the_same_backend() {
        let cloud = outbound("GET", "/cloud/x", None, &[]);
        let facts = outbound("GET", "/facts/x", None, &[]);
        let cloud_base = cloud.url.split("/v1/").next().expect("v1 url");
        let facts_base = facts.url.split("/v2/").next().expect("v2 url");
        assert_eq!(cloud_base, facts_base);
        assert_eq!(cloud_base, API);
    }

    #[test]
    fn query_string_is_preserved() {
        let out = outbound("GET", "/cloud/services", Some("page=2&q=a%20b"), &[]);
        assert_eq!(out.url, "https://api.permit.io/v1/services?page=2&q=a%20b");
        let facts = outbound("GET", "/facts/users", Some("page=1"), &[]);
        assert_eq!(
            facts.url,
            "https://api.permit.io/v2/facts/acme/prod/users?page=1"
        );
    }

    #[test]
    fn empty_query_adds_no_question_mark() {
        let out = outbound("GET", "/cloud/x", Some(""), &[]);
        assert_eq!(out.url, "https://api.permit.io/v1/x");
    }

    #[test]
    fn sdk_routes_stay_local() {
        assert_eq!(plan("GET", "/sdk/v1/facts", None, &[]), Ok(ForwardPlan::Local));
        assert_eq!(plan("POST", "/sdk", None, &[]), Ok(ForwardPlan::Local));
    }

    #[test]
    fn unsupported_method_maps_to_405() {
        assert_eq!(err("TRACE", "/cloud/x"), ForwardError::MethodNotAllowed);
        assert_eq!(ForwardError::MethodNotAllowed.status(), 405);
    }

    #[test]
    fn path_escape_maps_to_400() {
        assert_eq!(err("GET", "/cloud/../secret"), ForwardError::PathOutsideRoute);
        assert_eq!(
            err("GET", "/facts/a%2Fb"),
            ForwardError::PathOutsideRoute
        );
        assert_eq!(ForwardError::PathOutsideRoute.status(), 400);
    }

    #[test]
    fn unknown_api_url_maps_to_503() {
        assert_eq!(
            plan_forward("GET", "/cloud/x", None, &[], None, PROJECT, ENVIRONMENT),
            Err(ForwardError::ApiUrlUnknown)
        );
        assert_eq!(ForwardError::ApiUrlUnknown.status(), 503);
    }

    #[test]
    fn outbound_keeps_only_authorization_and_content_type() {
        let headers = pairs([
            ("Authorization", "Bearer key"),
            ("Content-Type", "application/json"),
            ("Cookie", "steal=me"),
            ("X-Custom", "nope"),
            ("Connection", "keep-alive"),
            ("Transfer-Encoding", "chunked"),
            ("X-Request-ID", "hop-generated"),
            ("Host", "pdp.internal"),
        ]);
        let out = outbound("POST", "/cloud/x", None, &headers);
        let names: Vec<&str> = out.headers.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            names,
            vec!["Authorization", "Content-Type", "X-Request-ID"]
        );
    }

    #[test]
    fn outbound_header_match_ignores_case() {
        let headers = pairs([
            ("AUTHORIZATION", "Bearer key"),
            ("content-type", "application/json"),
        ]);
        let out = outbound("POST", "/cloud/x", None, &headers);
        assert_eq!(out.headers.len(), 3);
        assert!(out.headers.contains(&("AUTHORIZATION".to_string(), "Bearer key".to_string())));
        assert!(out.headers.contains(&("content-type".to_string(), "application/json".to_string())));
    }

    #[test]
    fn outbound_adds_fresh_request_id() {
        let headers = pairs([("Authorization", "Bearer key")]);
        let out = outbound("PUT", "/facts/users/u1", None, &headers);
        let sent = out
            .headers
            .iter()
            .find(|(name, _)| name == "X-Request-ID")
            .map(|(_, value)| value.clone())
            .expect("X-Request-ID on the outbound request");
        assert_eq!(sent.len(), 32);
    }

    #[test]
    fn response_strips_hop_by_hop_headers() {
        let headers = pairs([
            ("Content-Type", "application/json"),
            ("Connection", "keep-alive"),
            ("Keep-Alive", "timeout=5"),
            ("Proxy-Connection", "close"),
            ("Proxy-Authenticate", "Basic"),
            ("Proxy-Authorization", "Basic xyz"),
            ("TE", "trailers"),
            ("Trailer", "X-Checksum"),
            ("Transfer-Encoding", "chunked"),
            ("Upgrade", "h2c"),
        ]);
        let kept = strip_hop_by_hop(&headers);
        let names: Vec<&str> = kept.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, vec!["Content-Type"]);
        for dropped in HOP_BY_HOP_RESPONSE_HEADERS {
            assert!(
                !kept.iter().any(|(n, _)| n.eq_ignore_ascii_case(dropped)),
                "{dropped} must be stripped"
            );
        }
    }

    #[test]
    fn response_strips_connection_named_headers() {
        let headers = pairs([
            ("Content-Type", "application/json"),
            ("Connection", "X-Private, x-private-too, close"),
            ("X-Private", "leak"),
            ("x-private-too", "leak"),
        ]);
        let kept = strip_hop_by_hop(&headers);
        let names: Vec<&str> = kept.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, vec!["Content-Type"]);
    }

    #[test]
    fn response_drops_set_cookie_and_strict_transport_security() {
        let headers = pairs([
            ("Content-Type", "application/json"),
            ("Set-Cookie", "session=1; HttpOnly"),
            ("Strict-Transport-Security", "max-age=31536000"),
            ("set-cookie", "second=2"),
        ]);
        let shaped = shape_response_headers(&headers, "generated");
        let names: Vec<&str> = shaped.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, vec!["Content-Type", "X-Request-ID"]);
        for dropped in DROPPED_RESPONSE_HEADERS {
            assert!(
                !shaped.iter().any(|(n, _)| n.eq_ignore_ascii_case(dropped)),
                "{dropped} must be dropped"
            );
        }
    }

    #[test]
    fn response_passes_end_to_end_headers_unchanged() {
        let headers = pairs([
            ("Content-Type", "application/json"),
            ("Access-Control-Allow-Origin", "*"),
            ("Access-Control-Allow-Headers", "Authorization"),
            ("X-RateLimit-Remaining", "41"),
        ]);
        let shaped = shape_response_headers(&headers, "generated");
        assert_eq!(shaped, pairs([
            ("Content-Type", "application/json"),
            ("Access-Control-Allow-Origin", "*"),
            ("Access-Control-Allow-Headers", "Authorization"),
            ("X-RateLimit-Remaining", "41"),
            ("X-Request-ID", "generated"),
        ]));
    }

    #[test]
    fn response_keeps_backend_request_id() {
        let headers = pairs([("Content-Type", "application/json"), ("X-Request-ID", "backend-1")]);
        let shaped = shape_response_headers(&headers, "generated");
        assert_eq!(
            shaped,
            pairs([
                ("Content-Type", "application/json"),
                ("X-Request-ID", "backend-1")
            ])
        );
    }

    #[test]
    fn response_adds_request_id_when_backend_has_none() {
        let headers = pairs([("Content-Type", "application/json")]);
        let shaped = shape_response_headers(&headers, "edge-generated");
        assert!(shaped.contains(&("X-Request-ID".to_string(), "edge-generated".to_string())));
        assert_eq!(
            shape_response_headers(&[], "edge-generated"),
            vec![("X-Request-ID".to_string(), "edge-generated".to_string())]
        );
    }

    #[test]
    fn generated_request_id_is_32_hex_digits_and_unique() {
        let first = generate_request_id();
        let second = generate_request_id();
        assert_eq!(first.len(), 32);
        assert_eq!(second.len(), 32);
        assert!(first.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        assert!(second.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        assert_ne!(first, second);
    }

    #[test]
    fn error_table_matches_contract() {
        let expected: [(ForwardError, u16, Option<&str>); 8] = [
            (ForwardError::MethodNotAllowed, 405, None),
            (ForwardError::PathOutsideRoute, 400, Some("PATH_OUTSIDE_ROUTE")),
            (ForwardError::ApiUrlUnknown, 503, Some("API_URL_UNKNOWN")),
            (ForwardError::BodyTooLarge, 413, Some("BODY_TOO_LARGE")),
            (ForwardError::ProxyBusy, 503, Some("PROXY_BUSY")),
            (ForwardError::ApiTimeout, 504, Some("API_TIMEOUT")),
            (ForwardError::ApiUnreachable, 502, Some("API_UNREACHABLE")),
            (ForwardError::ProjectUnavailable, 503, Some("PROJECT_UNAVAILABLE")),
        ];
        for (error, status, code) in expected {
            assert_eq!(error.status(), status, "{error:?}");
            assert_eq!(error.error_code(), code, "{error:?}");
        }
    }

    #[test]
    fn method_not_allowed_has_no_body() {
        assert_eq!(ForwardError::MethodNotAllowed.json_body(), None);
    }

    #[test]
    fn error_bodies_are_exact_json() {
        assert_eq!(
            ForwardError::ApiUrlUnknown.json_body(),
            Some("{\"error_code\":\"API_URL_UNKNOWN\",\"message\":\"no forward target is named\"}".to_string())
        );
        assert_eq!(
            ForwardError::BodyTooLarge.json_body(),
            Some("{\"error_code\":\"BODY_TOO_LARGE\",\"message\":\"request body exceeds 10 MiB\"}".to_string())
        );
        assert_eq!(
            ForwardError::ProxyBusy.json_body(),
            Some("{\"error_code\":\"PROXY_BUSY\",\"message\":\"too many requests are already being forwarded\"}".to_string())
        );
        assert_eq!(
            ForwardError::ApiTimeout.json_body(),
            Some("{\"error_code\":\"API_TIMEOUT\",\"message\":\"the Permit API did not start its answer within 75 seconds\"}".to_string())
        );
        assert_eq!(
            ForwardError::ApiUnreachable.json_body(),
            Some("{\"error_code\":\"API_UNREACHABLE\",\"message\":\"the Permit API is unreachable\"}".to_string())
        );
        assert_eq!(
            ForwardError::ProjectUnavailable.json_body(),
            Some("{\"error_code\":\"PROJECT_UNAVAILABLE\",\"message\":\"the project is not available yet\"}".to_string())
        );
        assert_eq!(
            ForwardError::PathOutsideRoute.json_body(),
            Some("{\"error_code\":\"PATH_OUTSIDE_ROUTE\",\"message\":\"request path escapes its route\"}".to_string())
        );
    }

    #[test]
    fn json_escape_escapes_specials() {
        assert_eq!(json_escape("plain"), "plain");
        assert_eq!(json_escape("a\"b\\c\nd\re\tf"), "a\\\"b\\\\c\\nd\\re\\tf");
        assert_eq!(json_escape("ctl:\u{1}"), "ctl:\\u0001");
    }

    #[test]
    fn timeout_and_limit_constants_match_contract() {
        assert_eq!(API_TIMEOUT_SECS, 75);
        assert_eq!(MAX_BODY_BYTES, 10 * 1024 * 1024);
        assert_eq!(MAX_INFLIGHT_REQUESTS, 64);
        assert_eq!(PROJECT_READ_TIMEOUT_SECS, 10);
    }
}
