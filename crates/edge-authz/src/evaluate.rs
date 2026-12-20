//! The shared decision flow behind every endpoint: build the OPA input
//! (stale seconds outside `input.context`, `use_debugger` under `PDP_DEBUG`),
//! consult the decision cache, call OPA, and map the answer.
//!
//! Two contract rules shape the mapping of a failed or empty OPA answer:
//!
//! - R10 (CONTRACT §9): an ABAC-shaped check returns a deny, never an
//!   error. An OPA answer without a usable `result` is that shape, so the
//!   decision endpoints answer the normal deny and the list endpoints the
//!   empty listing.
//! - R15 (CONTRACT §3.1): a query past `QUERY_DEFAULT_TIMEOUT_MS` returns
//!   the normal deny, distinguishable only in logs. The per-query deadline
//!   lives inside the OPA pipeline; from here its failure surfaces exactly
//!   as the no-result shape above, and the log line is the distinguishing
//!   signal.

use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::HashMap;

use crate::cache::cache_key;
use crate::error::ApiError;
use crate::opa::OpaError;
use crate::queries::{
    AllowedResult, AuthorizedUsersResult, TenantDetails, UserPermissionsResult,
};
use crate::{AuthzState, StaleSnapshot};

/// Builds the OPA input for one decision: the query plus the request-scoped
/// fields. `stale_seconds` sits outside `input.context` and cannot be set by
/// the caller (CONTRACT §7.1): an episode in flight overwrites any
/// caller-provided value (and scrubs any smuggled into `context`), and
/// without one the field is removed.
pub(crate) fn build_opa_input(
    mut input: Value,
    stale: StaleSnapshot,
    debug: bool,
) -> Value {
    if let Some(object) = input.as_object_mut() {
        match stale.0 {
            Some(seconds) => {
                object.insert("stale_seconds".to_string(), seconds.into());
            }
            None => {
                object.remove("stale_seconds");
            }
        }
        if let Some(context) = object.get_mut("context").and_then(|c| c.as_object_mut()) {
            context.remove("stale_seconds");
        }
        // `PDP_DEBUG` adds debug information to policy evaluation requests
        // (CONTRACT §5.3); the replaced code base injected the flag only
        // into object inputs and only when absent.
        if debug && !object.contains_key("use_debugger") {
            object.insert("use_debugger".to_string(), Value::Bool(true));
        }
    }
    input
}

/// The decision flow of `POST /allowed` and `POST /access/v1/evaluation`
/// (both run the root check; only the response shaping differs).
pub(crate) async fn run_allowed(
    state: &Arc<AuthzState>,
    input: Value,
) -> Result<AllowedResult, ApiError> {
    let key = cache_key("allowed", &input);
    if let Some(hit) = cached_hit(state, &key) {
        return hit;
    }

    let body = state
        .opa()
        .send("v1/data/permit/root", input.clone(), state.decision_timeout)
        .await;
    match body {
        Ok(body) => match body.get("result") {
            // The policy answered; the replaced code base deserialized the
            // result into the decision shape.
            Some(result) => {
                let decision: AllowedResult = serde_json::from_value(result.clone())
                    .map_err(|err| ApiError::parse_opa(err.to_string()))?;
                cache_store(state, &key, &decision);
                Ok(decision)
            }
            // No `result`: the ABAC shape (R10) or a data query that failed
            // its deadline (R15) — the normal deny, distinguished in logs.
            None => {
                tracing::warn!("Failed to query OPA: no result in the answer; returning the normal deny");
                Ok(AllowedResult::deny())
            }
        },
        Err(OpaError::Parse(message)) => Err(ApiError::parse_opa(message)),
        Err(err) => Err(ApiError::from(err)),
    }
}

/// The decision flow of `POST /allowed/bulk` and `POST
/// /access/v1/evaluations`: one OPA call with all checks, one decision per
/// item in request order (CONTRACT §3.2). An answer without a usable
/// `allow` list denies every check (R10, R15).
pub(crate) async fn run_bulk(
    state: &Arc<AuthzState>,
    checks: Vec<Value>,
    input: Value,
) -> Result<Vec<AllowedResult>, ApiError> {
    let key = cache_key("bulk", &input);
    if let Some(hit) = cached_hit(state, &key) {
        return hit;
    }

    let body = state
        .opa()
        .send("v1/data/permit/bulk", input.clone(), state.decision_timeout)
        .await;
    match body {
        Ok(body) => match body.get("result").and_then(|result| result.get("allow")) {
            Some(allow) => {
                let decisions: Vec<AllowedResult> = serde_json::from_value(allow.clone())
                    .map_err(|err| ApiError::parse_opa(err.to_string()))?;
                cache_store(state, &key, &decisions);
                Ok(decisions)
            }
            None => {
                tracing::warn!(
                    "Failed to query OPA: no bulk result in the answer; denying {} checks",
                    checks.len()
                );
                Ok(vec![AllowedResult::deny(); checks.len()])
            }
        },
        Err(OpaError::Parse(message)) => Err(ApiError::parse_opa(message)),
        Err(err) => Err(ApiError::from(err)),
    }
}

/// The OPA flow behind `POST /user-permissions` and the resource and action
/// searches: `/v1/data/permit/user_permissions`, whose `result.permissions`
/// maps to the answer (the replaced code base's `query_user_permissions`).
/// No `permissions` in the answer is the empty listing, never an error
/// (CONTRACT §3.3, R10).
pub(crate) async fn run_user_permissions(
    state: &Arc<AuthzState>,
    input: Value,
) -> Result<HashMap<String, UserPermissionsResult>, ApiError> {
    let key = cache_key("user_permissions", &input);
    if let Some(hit) = cached_hit(state, &key) {
        return hit;
    }

    let body = state
        .opa()
        .send("v1/data/permit/user_permissions", input.clone(), state.list_timeout)
        .await;
    match body {
        Ok(body) => {
            let empty = HashMap::new();
            match body.get("result").and_then(|result| result.get("permissions")) {
                Some(permissions) => {
                    let map: HashMap<String, UserPermissionsResult> =
                        serde_json::from_value(permissions.clone())
                            .map_err(|err| ApiError::parse_opa(err.to_string()))?;
                    cache_store(state, &key, &map);
                    Ok(map)
                }
                None => {
                    tracing::debug!("No 'permissions' field found in the OPA result");
                    Ok(empty)
                }
            }
        }
        Err(OpaError::Parse(message)) => Err(ApiError::parse_opa(message)),
        Err(err) => Err(ApiError::from(err)),
    }
}

/// The OPA flow behind `POST /authorized_users` and the subject search:
/// `/v1/data/permit/authorized_users/authorized_users`, whose nested
/// `result.result` maps to the answer (the replaced code base's
/// `query_authorized_users`). No nested result is the empty listing (R10).
pub(crate) async fn run_authorized_users(
    state: &Arc<AuthzState>,
    query_resource: &crate::queries::Resource,
    input: Value,
) -> Result<AuthorizedUsersResult, ApiError> {
    let key = cache_key("authorized_users", &input);
    if let Some(hit) = cached_hit(state, &key) {
        return hit;
    }

    let body = state
        .opa()
        .send(
            "v1/data/permit/authorized_users/authorized_users",
            input.clone(),
            state.list_timeout,
        )
        .await;
    match body {
        Ok(body) => {
            let nested = body
                .get("result")
                .and_then(|result| result.get("result"))
                .cloned();
            match nested {
                Some(nested) => {
                    let result: AuthorizedUsersResult = serde_json::from_value(nested)
                        .map_err(|err| ApiError::parse_opa(err.to_string()))?;
                    cache_store(state, &key, &result);
                    Ok(result)
                }
                None => {
                    // The replaced code base's empty-result fallback names
                    // the queried resource and tenant.
                    tracing::debug!("No 'result' field found in the OPA result");
                    Ok(AuthorizedUsersResult {
                        resource: format!(
                            "{}:{}",
                            query_resource.r#type,
                            query_resource.instance_key()
                        ),
                        tenant: query_resource.tenant_or_default().to_string(),
                        users: HashMap::new(),
                    })
                }
            }
        }
        Err(OpaError::Parse(message)) => Err(ApiError::parse_opa(message)),
        Err(err) => Err(ApiError::from(err)),
    }
}

/// The OPA flow behind `POST /user-tenants`:
/// `/v1/data/permit/user_permissions/tenants`, the package the horizon
/// implementation queried (`permit.user_permissions` + `.tenants`). The raw
/// result is a `tenants` object or a bare list; anything else is the empty
/// listing (the horizon fallback, CONTRACT §3.5, R10).
pub(crate) async fn run_user_tenants(
    state: &Arc<AuthzState>,
    input: Value,
) -> Result<Vec<TenantDetails>, ApiError> {
    let key = cache_key("user_tenants", &input);
    if let Some(hit) = cached_hit(state, &key) {
        return hit;
    }

    let body = state
        .opa()
        .send(
            "v1/data/permit/user_permissions/tenants",
            input.clone(),
            state.list_timeout,
        )
        .await;
    match body {
        Ok(body) => {
            let raw = body.get("result").cloned().unwrap_or(Value::Null);
            let tenants = match raw {
                Value::Object(map) => map.get("tenants").cloned().unwrap_or(Value::Null),
                list @ Value::Array(_) => list,
                _ => Value::Null,
            };
            match tenants {
                Value::Null => Ok(Vec::new()),
                list => {
                    let entries: Vec<TenantDetails> = serde_json::from_value(list)
                        .map_err(|err| ApiError::parse_opa(err.to_string()))?;
                    cache_store(state, &key, &entries);
                    Ok(entries)
                }
            }
        }
        Err(OpaError::Parse(message)) => Err(ApiError::parse_opa(message)),
        Err(err) => Err(ApiError::from(err)),
    }
}

/// A cache hit deserializes into the flow's answer; a corrupt entry is
/// treated as a miss, never as an error.
fn cached_hit<T: DeserializeOwned>(state: &Arc<AuthzState>, key: &str) -> Option<Result<T, ApiError>> {
    let cache = state.cache()?;
    let hit = cache.get(key)?;
    match serde_json::from_str(&hit) {
        Ok(value) => Some(Ok(value)),
        Err(err) => {
            tracing::warn!("Discarding a corrupt cache entry: {err}");
            None
        }
    }
}

fn cache_store<T: serde::Serialize>(state: &Arc<AuthzState>, key: &str, value: &T) {
    if let Some(cache) = state.cache() {
        match serde_json::to_string(value) {
            Ok(serialized) => cache.insert(key.to_string(), serialized),
            Err(err) => tracing::warn!("Failed to serialize a decision for the cache: {err}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fixture;
    use serde_json::json;

    #[tokio::test]
    async fn stale_seconds_overrides_the_caller_and_sits_outside_the_context() {
        let stale = StaleSnapshot(Some(45));
        let input = build_opa_input(
            json!({"user": {"key": "u"}, "context": {"stale_seconds": 1}}),
            stale,
            false,
        );
        assert_eq!(input["stale_seconds"], 45);
        assert!(input["context"].get("stale_seconds").is_none());

        let input = build_opa_input(json!({"stale_seconds": 1}), StaleSnapshot(None), false);
        assert!(input.get("stale_seconds").is_none());
    }

    #[tokio::test]
    async fn use_debugger_is_injected_only_under_debug_and_only_when_absent() {
        let input = build_opa_input(json!({"use_debugger": false}), StaleSnapshot(None), true);
        assert_eq!(input["use_debugger"], false);

        let input = build_opa_input(json!({}), StaleSnapshot(None), true);
        assert_eq!(input["use_debugger"], true);

        let input = build_opa_input(json!({}), StaleSnapshot(None), false);
        assert!(input.get("use_debugger").is_none());
    }

    #[tokio::test]
    async fn a_resultless_opa_answer_is_the_normal_deny() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({})).await; // the ABAC / failed-query shape
        let decision = run_allowed(
            &state,
            json!({"user": {"key": "u"}, "action": "read", "resource": {"type": "d"}}),
        )
        .await
        .unwrap();
        assert_eq!(decision, AllowedResult::deny());
        let calls = opa.calls().await;
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/v1/data/permit/root");
    }

    #[tokio::test]
    async fn a_resultless_bulk_answer_denies_every_check() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({})).await;
        let checks = vec![json!({"user": {"key": "u"}}), json!({"user": {"key": "v"}})];
        let decisions = run_bulk(
            &state,
            checks,
            json!({"checks": []}),
        )
        .await
        .unwrap();
        assert_eq!(decisions, vec![AllowedResult::deny(), AllowedResult::deny()]);
        let calls = opa.calls().await;
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/v1/data/permit/bulk");
    }

    #[tokio::test]
    async fn a_permissionsless_answer_is_the_empty_listing() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {}})).await;
        let map = run_user_permissions(&state, json!({"user": {"key": "u"}}))
            .await
            .unwrap();
        assert!(map.is_empty());
        let calls = opa.calls().await;
        assert_eq!(calls[0].0, "/v1/data/permit/user_permissions");
    }

    #[tokio::test]
    async fn the_authorized_users_fallback_names_the_queried_resource() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {}})).await;
        let resource = serde_json::from_value(json!({"type": "document", "tenant": "acme"})).unwrap();
        let result = run_authorized_users(
            &state,
            &resource,
            json!({"action": "read", "resource": {"type": "document"}}),
        )
        .await
        .unwrap();
        assert_eq!(result.resource, "document:*");
        assert_eq!(result.tenant, "acme");
        assert!(result.users.is_empty());
        let calls = opa.calls().await;
        assert_eq!(
            calls[0].0,
            "/v1/data/permit/authorized_users/authorized_users"
        );
    }

    #[tokio::test]
    async fn the_user_tenants_result_accepts_a_wrapped_or_bare_list() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"tenants": [{"key": "acme", "attributes": {}}]}})).await;
        let tenants = run_user_tenants(&state, json!({"user": {"key": "u"}}))
            .await
            .unwrap();
        assert_eq!(tenants.len(), 1);
        assert_eq!(tenants[0].key, "acme");
        assert_eq!(opa.calls().await[0].0, "/v1/data/permit/user_permissions/tenants");

        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": [{"key": "other"}]})).await;
        let tenants = run_user_tenants(&state, json!({"user": {"key": "u"}}))
            .await
            .unwrap();
        assert_eq!(tenants.len(), 1);
        assert_eq!(tenants[0].key, "other");
        assert_eq!(opa.calls().await[0].0, "/v1/data/permit/user_permissions/tenants");
    }
}
