//! Forward route map (CONTRACT section 4): decides whether a PDP request is forwarded to the Permit API and builds the target URL.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteError {
    MethodNotAllowed,
    PathOutsideRoute,
    NotForwarded,
    ApiUrlUnknown,
}

impl RouteError {
    pub fn status(self) -> Option<u16> {
        match self {
            RouteError::MethodNotAllowed => Some(405),
            RouteError::PathOutsideRoute => Some(400),
            RouteError::ApiUrlUnknown => Some(503),
            RouteError::NotForwarded => None,
        }
    }

    pub fn error_code(self) -> Option<&'static str> {
        match self {
            RouteError::MethodNotAllowed => None,
            RouteError::PathOutsideRoute => Some("PATH_OUTSIDE_ROUTE"),
            RouteError::ApiUrlUnknown => Some("API_URL_UNKNOWN"),
            RouteError::NotForwarded => None,
        }
    }
}

const FORWARD_METHODS: [&str; 7] = ["GET", "HEAD", "OPTIONS", "POST", "PUT", "PATCH", "DELETE"];

pub fn resolve_forward(
    method: &str,
    path: &str,
    api_url: Option<&str>,
    project: &str,
    environment: &str,
) -> Result<String, RouteError> {
    if !FORWARD_METHODS.contains(&method) {
        return Err(RouteError::MethodNotAllowed);
    }
    if path_escapes_route(path) {
        return Err(RouteError::PathOutsideRoute);
    }
    let tail = path.strip_prefix('/').unwrap_or(path);
    let (head, rest) = match tail.split_once('/') {
        Some((h, r)) => (h, r),
        None => (tail, ""),
    };
    let target_path = match (head, rest) {
        ("sdk", _) => return Err(RouteError::NotForwarded),
        ("cloud", r) => format!("v1/{r}"),
        ("facts", r) => format!("v2/facts/{project}/{environment}/{r}"),
        ("v2", r) => match r.strip_prefix("facts/") {
            Some(inner) => {
                let after_project = inner.split_once('/').map(|(_, rest)| rest).unwrap_or("");
                let path = after_project.split_once('/').map(|(_, rest)| rest).unwrap_or("");
                format!("v2/facts/{project}/{environment}/{path}")
            }
            None if r == "facts" => format!("v2/facts/{project}/{environment}/"),
            None => return Err(RouteError::NotForwarded),
        },
        _ => return Err(RouteError::NotForwarded),
    };
    let base = match api_url {
        Some(url) => url.trim_end_matches('/'),
        None => return Err(RouteError::ApiUrlUnknown),
    };
    Ok(format!("{base}/{target_path}"))
}

fn path_escapes_route(path: &str) -> bool {
    if path.contains('\\')
        || path.contains('?')
        || path.contains('#')
        || path.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return true;
    }
    let lower = path.to_ascii_lowercase();
    if lower.contains("%2f") || lower.contains("%5c") || lower.contains("%2e") {
        return true;
    }
    path.split('/').any(|segment| segment == "." || segment == "..")
}

#[cfg(test)]
mod tests {
    use super::{RouteError, resolve_forward};

    const API: &str = "https://api.permit.io";
    const PROJECT: &str = "acme";
    const ENVIRONMENT: &str = "prod";

    fn resolve(method: &str, path: &str) -> Result<String, RouteError> {
        resolve_forward(method, path, Some(API), PROJECT, ENVIRONMENT)
    }

    fn err(method: &str, path: &str) -> RouteError {
        resolve(method, path).expect_err("expected a route error")
    }

    #[test]
    fn cloud_forwards_to_v1() {
        assert_eq!(
            resolve("GET", "/cloud/services/foo"),
            Ok("https://api.permit.io/v1/services/foo".to_string())
        );
    }

    #[test]
    fn cloud_without_rest_forwards_to_v1_root() {
        assert_eq!(
            resolve("POST", "/cloud"),
            Ok("https://api.permit.io/v1/".to_string())
        );
    }

    #[test]
    fn facts_uses_own_project_and_environment() {
        assert_eq!(
            resolve("PUT", "/facts/users/u1"),
            Ok("https://api.permit.io/v2/facts/acme/prod/users/u1".to_string())
        );
    }

    #[test]
    fn facts_without_rest_forwards_to_facts_root() {
        assert_eq!(
            resolve("GET", "/facts"),
            Ok("https://api.permit.io/v2/facts/acme/prod/".to_string())
        );
    }

    #[test]
    fn v2_facts_substitutes_own_project_and_environment() {
        assert_eq!(
            resolve(
                "DELETE",
                "/v2/facts/other/env2/role_assignments/r1"
            ),
            Ok(
                "https://api.permit.io/v2/facts/acme/prod/role_assignments/r1".to_string()
            )
        );
    }

    #[test]
    fn v2_facts_exact_forwards_to_facts_root() {
        assert_eq!(
            resolve("GET", "/v2/facts"),
            Ok("https://api.permit.io/v2/facts/acme/prod/".to_string())
        );
    }

    #[test]
    fn v2_facts_trailing_slash_forwards_to_facts_root() {
        assert_eq!(
            resolve("GET", "/v2/facts/"),
            Ok("https://api.permit.io/v2/facts/acme/prod/".to_string())
        );
    }

    #[test]
    fn v2_facts_project_only_substitutes_to_facts_root() {
        assert_eq!(
            resolve("GET", "/v2/facts/other"),
            Ok("https://api.permit.io/v2/facts/acme/prod/".to_string())
        );
    }

    #[test]
    fn v2_facts_project_and_environment_without_path_forwards_to_facts_root() {
        assert_eq!(
            resolve("GET", "/v2/facts/other/env2"),
            Ok("https://api.permit.io/v2/facts/acme/prod/".to_string())
        );
    }

    #[test]
    fn v2_non_facts_is_not_forwarded() {
        assert_eq!(err("GET", "/v2/other/x"), RouteError::NotForwarded);
    }

    #[test]
    fn unknown_api_url_answers_api_url_unknown() {
        assert_eq!(
            resolve_forward("GET", "/cloud/x", None, PROJECT, ENVIRONMENT),
            Err(RouteError::ApiUrlUnknown)
        );
    }

    #[test]
    fn api_url_unknown_only_for_forwarded_routes() {
        assert_eq!(err("GET", "/allowed"), RouteError::NotForwarded);
    }

    #[test]
    fn trailing_slash_in_api_url_is_normalized() {
        assert_eq!(
            resolve_forward("GET", "/cloud/x", Some("https://api.permit.io/"), PROJECT, ENVIRONMENT),
            Ok("https://api.permit.io/v1/x".to_string())
        );
    }

    #[test]
    fn all_forward_methods_are_accepted() {
        for method in ["GET", "HEAD", "OPTIONS", "POST", "PUT", "PATCH", "DELETE"] {
            assert!(resolve(method, "/cloud/x").is_ok(), "{method} must forward");
        }
    }

    #[test]
    fn unsupported_method_answers_405() {
        assert_eq!(err("TRACE", "/cloud/x"), RouteError::MethodNotAllowed);
        assert_eq!(RouteError::MethodNotAllowed.status(), Some(405));
        assert_eq!(RouteError::MethodNotAllowed.error_code(), None);
    }

    #[test]
    fn method_is_case_sensitive() {
        assert_eq!(err("get", "/cloud/x"), RouteError::MethodNotAllowed);
    }

    #[test]
    fn sdk_routes_are_not_forwarded() {
        assert_eq!(err("GET", "/sdk"), RouteError::NotForwarded);
        assert_eq!(err("POST", "/sdk/v1/facts"), RouteError::NotForwarded);
    }

    #[test]
    fn parent_segments_escape_the_route() {
        assert_eq!(err("GET", "/cloud/../secret"), RouteError::PathOutsideRoute);
        assert_eq!(err("GET", "/facts/./users"), RouteError::PathOutsideRoute);
        assert_eq!(err("GET", "/v2/facts/a/../b"), RouteError::PathOutsideRoute);
    }

    #[test]
    fn encoded_traversal_escapes_the_route() {
        assert_eq!(err("GET", "/cloud/a%2Fb"), RouteError::PathOutsideRoute);
        assert_eq!(err("GET", "/facts/a%5Cb"), RouteError::PathOutsideRoute);
        assert_eq!(err("GET", "/facts/%2e%2e/x"), RouteError::PathOutsideRoute);
        assert_eq!(err("GET", "/cloud/%2f"), RouteError::PathOutsideRoute);
        assert_eq!(
            RouteError::PathOutsideRoute.status(),
            Some(400)
        );
        assert_eq!(
            RouteError::PathOutsideRoute.error_code(),
            Some("PATH_OUTSIDE_ROUTE")
        );
    }

    #[test]
    fn method_check_precedes_path_check() {
        assert_eq!(err("TRACE", "/cloud/.."), RouteError::MethodNotAllowed);
    }

    #[test]
    fn api_url_unknown_carries_503() {
        assert_eq!(RouteError::ApiUrlUnknown.status(), Some(503));
        assert_eq!(
            RouteError::ApiUrlUnknown.error_code(),
            Some("API_URL_UNKNOWN")
        );
    }

    #[test]
    fn not_forwarded_carries_no_self_answer() {
        assert_eq!(RouteError::NotForwarded.status(), None);
        assert_eq!(RouteError::NotForwarded.error_code(), None);
    }

    #[test]
    fn raw_backslash_query_fragment_and_control_chars_are_rejected() {
        for bad in [
            "/cloud/a\\b",
            "/facts/users?inject=1",
            "/facts/users#frag",
            "/cloud/a\r\nb",
            "/facts/a\0b",
        ] {
            assert_eq!(
                resolve_forward("GET", bad, Some(API), "acme", "prod"),
                Err(RouteError::PathOutsideRoute),
                "path must be rejected: {bad:?}"
            );
        }
    }
}
