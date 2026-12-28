//! The shared decision flow behind every endpoint: build the OPA input
//! (stale seconds outside `input.context`, `use_debugger` under `PDP_DEBUG`),
//! consult the decision cache, call OPA, and map the answer.
//!
//! Two contract rules shape the mapping of a failed or empty OPA answer:
//!
//! - R10 (CONTRACT §9): an ABAC-shaped check returns a deny, never an
//!   error. The policy decides those itself. An OPA answer without a
//!   `result` means that OPA has no policy: the decision endpoints answer
//!   the normal deny and the list endpoints the empty listing, and the log
//!   names the missing document.
//! - R15 (CONTRACT §3.1): a query past `QUERY_DEFAULT_TIMEOUT_MS` returns
//!   the normal deny, distinguishable only in logs. The per-query deadline
//!   lives inside the OPA pipeline, and the policy answers such a check
//!   with its own deny.

use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

use crate::cache::cache_key;
use crate::error::ApiError;
use crate::ids;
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

/// The documents of the policy bundle the endpoints read. Each is defined
/// as a whole as soon as a policy is loaded: a denied check is a document
/// with `allow: false`, never a missing one.
const CHECK: &str = "permit/check";
const BULK_CHECK: &str = "permit/bulk_check";
const USER_PERMISSIONS: &str = "permit/user_permissions";
const AUTHORIZED_USERS: &str = "permit/authorized_users";

/// The type of the tenant instances.
pub(crate) const TENANT_TYPE: &str = "__tenant";

/// Completes the input for the policy; false when the environment id is not
/// known yet. The policy cannot look anything up without it, so OPA is not
/// asked and the caller answers the deny or the empty listing.
fn complete(state: &AuthzState, input: &mut Value) -> bool {
    let Some(env_id) = state.env_id() else {
        tracing::error!(
            "Failed to query: the environment id is not known yet; answering without a decision"
        );
        return false;
    };
    if let Some(checks) = input.get_mut("checks").and_then(Value::as_array_mut) {
        for check in checks {
            complete_query(check, &env_id);
        }
    } else {
        complete_query(input, &env_id);
    }
    true
}

/// Writes `context.env_id`, over anything the caller put there, and moves
/// the tenant of a check to where the policy reads it: without a tenant on
/// the resource the policy decides for the tenant `default`.
fn complete_query(query: &mut Value, env_id: &str) {
    let Some(query) = query.as_object_mut() else {
        return;
    };
    let tenant = query.get("tenant").cloned();
    if let (Some(tenant), Some(resource)) = (
        tenant,
        query.get_mut("resource").and_then(Value::as_object_mut),
    ) {
        resource.entry("tenant").or_insert(tenant);
    }
    let context = query
        .entry("context")
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if let Some(context) = context.as_object_mut() {
        context.insert("env_id".to_string(), env_id.into());
    }
}

/// Reads one document of the policy. `None` when OPA does not have it,
/// which means that no policy is loaded: the callers answer the normal
/// deny or the empty listing (R10), and the log and
/// [`AuthzState::policy_missing`] tell it apart from a decision.
async fn read_document(
    state: &AuthzState,
    document: &str,
    input: Value,
    timeout: Duration,
) -> Result<Option<Value>, ApiError> {
    let mut body = state
        .opa_for(document)
        .send(&format!("v1/data/{document}"), input, timeout)
        .await?;
    let result = body.get_mut("result").map(Value::take);
    state.set_policy_missing(result.is_none());
    if result.is_none() {
        tracing::error!(
            "Failed to query: OPA has no document {document}, no policy is loaded; answering without a decision"
        );
    }
    Ok(result)
}

fn parsed<T: DeserializeOwned>(value: Value) -> Result<T, ApiError> {
    serde_json::from_value(value).map_err(|err| ApiError::parse_opa(err.to_string()))
}

/// One decision of the policy: an object with a boolean `allow`, anything
/// else is an error. The policy does not write the legacy `result` field,
/// which repeats `allow`.
fn decision(document: Value) -> Result<AllowedResult, ApiError> {
    // A list would be read as the fields in their order.
    if !document.is_object() {
        return Err(ApiError::parse_opa("the decision is not an object"));
    }
    let mut decision: AllowedResult = parsed(document)?;
    decision.result = decision.allow;
    Ok(decision)
}

/// Says in the log that a listing lacks what the ABAC engine would have
/// added. The listing itself stays an answer (R10).
fn report_abac(document: &str, code: Option<&Value>) {
    let code = code.and_then(Value::as_str);
    if !matches!(
        code,
        None | Some("NO_PERMISSION" | "NOT_SUPPORTED" | "ABAC_KEYLESS")
    ) {
        tracing::warn!(
            "Failed to query: {document} answers without its ABAC part ({})",
            code.unwrap_or_default()
        );
    }
}

/// The decision flow of `POST /allowed` and `POST /access/v1/evaluation`
/// (both read the same document; only the response shaping differs).
pub(crate) async fn run_allowed(
    state: &Arc<AuthzState>,
    mut input: Value,
) -> Result<AllowedResult, ApiError> {
    if !ids::names_own_records(&input) {
        return Ok(AllowedResult::deny());
    }
    if !complete(state, &mut input) {
        return Ok(AllowedResult::deny());
    }
    let key = cache_key("allowed", &input);
    if let Some(hit) = cached_hit(state, &key) {
        return hit;
    }

    let Some(document) = read_document(state, CHECK, input, state.decision_timeout).await? else {
        return Ok(AllowedResult::deny());
    };
    let decision = decision(document)?;
    cache_store(state, &key, &decision);
    Ok(decision)
}

/// The decision flow of `POST /allowed/bulk` and `POST
/// /access/v1/evaluations`: one OPA call with all checks, one decision per
/// item in request order (CONTRACT §3.2). Nothing but its position ties a
/// decision to its check, so an answer of another length denies every
/// check, like an answer without a list (R10, R15).
pub(crate) async fn run_bulk(
    state: &Arc<AuthzState>,
    checks: Vec<Value>,
    mut input: Value,
) -> Result<Vec<AllowedResult>, ApiError> {
    let total = checks.len();
    let denied = || vec![AllowedResult::deny(); total];
    let kept_indices: Vec<usize> = checks
        .iter()
        .enumerate()
        .filter_map(|(idx, check)| ids::names_own_records(check).then_some(idx))
        .collect();
    if kept_indices.is_empty() {
        return Ok(denied());
    }
    if kept_indices.len() < total {
        if let Some(arr) = input.get_mut("checks").and_then(Value::as_array_mut) {
            let mut filtered = Vec::with_capacity(kept_indices.len());
            for &idx in &kept_indices {
                if let Some(item) = arr.get(idx) {
                    filtered.push(item.clone());
                }
            }
            *arr = filtered;
        }
    }
    if !complete(state, &mut input) {
        return Ok(denied());
    }
    let key = cache_key("bulk", &input);
    let kept_decisions = if let Some(hit) = cached_hit::<Vec<AllowedResult>>(state, &key) {
        hit?
    } else {
        let document = read_document(state, BULK_CHECK, input, state.decision_timeout).await?;
        let Some(mut document) = document else {
            return Ok(denied());
        };
        let raw = match document.get_mut("allow").map(Value::take) {
            Some(Value::Array(decisions)) if decisions.len() == kept_indices.len() => decisions,
            _ => {
                tracing::warn!(
                    "Failed to query: {BULK_CHECK} has no decision per check; denying {} checks",
                    kept_indices.len()
                );
                return Ok(denied());
            }
        };
        let parsed_decisions: Vec<AllowedResult> = raw
            .into_iter()
            .map(decision)
            .collect::<Result<_, _>>()?;
        cache_store(state, &key, &parsed_decisions);
        parsed_decisions
    };
    if kept_indices.len() == total {
        return Ok(kept_decisions);
    }
    let mut results = denied();
    for (idx, item) in kept_indices.into_iter().zip(kept_decisions) {
        results[idx] = item;
    }
    Ok(results)
}

/// The OPA flow behind `POST /user-permissions`, `POST /user-tenants` and
/// the resource and action searches. No `permissions` in the answer is the
/// empty listing, never an error (CONTRACT §3.3, R10).
pub(crate) async fn run_user_permissions(
    state: &Arc<AuthzState>,
    mut input: Value,
) -> Result<HashMap<String, UserPermissionsResult>, ApiError> {
    if !ids::names_own_records(&input) || !ids::keep_own_filters(&mut input) {
        return Ok(HashMap::new());
    }
    if !complete(state, &mut input) {
        return Ok(HashMap::new());
    }
    let key = cache_key("user_permissions", &input);
    if let Some(hit) = cached_hit(state, &key) {
        return hit;
    }

    let document = read_document(state, USER_PERMISSIONS, input, state.list_timeout).await?;
    let Some(mut document) = document else {
        return Ok(HashMap::new());
    };
    report_abac(USER_PERMISSIONS, document.get("abac_outcome"));
    let Some(permissions) = document.get_mut("permissions").map(Value::take) else {
        tracing::warn!("Failed to query: {USER_PERMISSIONS} has no permissions");
        return Ok(HashMap::new());
    };
    let map = own_entries(parsed(permissions)?);
    cache_store(state, &key, &map);
    Ok(map)
}

/// Undoes how the policy names an entry whose key it cannot split. It reads
/// `TYPE:KEY@TENANT` only when there is one `:` and one `@`, and files every
/// other text as a tenant of that name, with the permissions of the tenant
/// roles. For a tenant key with a `:` only the name is wrong. For an
/// instance key with a `:` or an `@`, the permissions are those of other
/// roles, so the entry is left out.
fn own_entries(
    entries: HashMap<String, UserPermissionsResult>,
) -> HashMap<String, UserPermissionsResult> {
    let mut own = HashMap::with_capacity(entries.len());
    for (name, mut entry) in entries {
        let unsplit = name
            .strip_prefix(TENANT_TYPE)
            .and_then(|name| name.strip_prefix(':'))
            .filter(|name| name.contains(':'));
        let Some(unsplit) = unsplit else {
            own.insert(name, entry);
            continue;
        };
        let tenant = unsplit
            .strip_prefix(TENANT_TYPE)
            .and_then(|name| name.strip_prefix(':'));
        if let Some(tenant) = tenant {
            if let Some(details) = &mut entry.tenant {
                details.key = tenant.to_string();
            }
            own.insert(unsplit.to_string(), entry);
        } else {
            tracing::warn!(
                "{USER_PERMISSIONS} cannot list a resource whose key contains ':' or '@'; leaving it out"
            );
        }
    }
    own
}

/// The OPA flow behind `POST /authorized_users` and the subject search. The
/// policy lists the users of one tenant: for a query without one it has no
/// listing, and the answer is the empty one (R10).
pub(crate) async fn run_authorized_users(
    state: &Arc<AuthzState>,
    query_resource: &crate::queries::Resource,
    mut input: Value,
) -> Result<AuthorizedUsersResult, ApiError> {
    // The replaced code base's empty-result fallback names the queried
    // resource and tenant.
    let empty = || AuthorizedUsersResult {
        resource: format!(
            "{}:{}",
            query_resource.r#type,
            query_resource.instance_key()
        ),
        tenant: query_resource.tenant_or_default().to_string(),
        users: HashMap::new(),
    };
    if !ids::names_own_records(&input) {
        return Ok(empty());
    }
    if !complete(state, &mut input) {
        return Ok(empty());
    }
    let key = cache_key("authorized_users", &input);
    if let Some(hit) = cached_hit(state, &key) {
        return hit;
    }

    let document = read_document(state, AUTHORIZED_USERS, input, state.list_timeout).await?;
    let Some(mut document) = document else {
        return Ok(empty());
    };
    report_abac(AUTHORIZED_USERS, document.pointer("/outcome/abac/code"));
    let Some(listing) = document.get_mut("authorized_users").map(Value::take) else {
        tracing::warn!(
            "Failed to query: {AUTHORIZED_USERS} has no listing; the query names {} tenant",
            if query_resource.tenant.is_some() { "a" } else { "no" }
        );
        return Ok(empty());
    };
    let result: AuthorizedUsersResult = parsed(listing)?;
    cache_store(state, &key, &result);
    Ok(result)
}

/// The flow behind `POST /user-tenants`. The policy has no document of its
/// own for it: the tenants are those of the entries of the user permissions,
/// where the user holds a role in the tenant or on one of its instances
/// (CONTRACT §3.5).
pub(crate) async fn run_user_tenants(
    state: &Arc<AuthzState>,
    input: Value,
) -> Result<Vec<TenantDetails>, ApiError> {
    let tenants: BTreeMap<String, TenantDetails> = run_user_permissions(state, input)
        .await?
        .into_values()
        .filter_map(|entry| entry.tenant)
        .map(|tenant| (tenant.key.clone(), tenant))
        .collect();
    Ok(tenants.into_values().collect())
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
        opa.reply_with(json!({})); // the ABAC / failed-query shape
        let decision = run_allowed(
            &state,
            json!({"user": {"key": "u"}, "action": "read", "resource": {"type": "d"}}),
        )
        .await
        .unwrap();
        assert_eq!(decision, AllowedResult::deny());
        let calls = opa.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/v1/data/permit/check");
    }

    #[tokio::test]
    async fn a_resultless_bulk_answer_denies_every_check() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({}));
        let checks = vec![json!({"user": {"key": "u"}}), json!({"user": {"key": "v"}})];
        let decisions = run_bulk(
            &state,
            checks,
            json!({"checks": []}),
        )
        .await
        .unwrap();
        assert_eq!(decisions, vec![AllowedResult::deny(), AllowedResult::deny()]);
        let calls = opa.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/v1/data/permit/bulk_check");
    }

    #[tokio::test]
    async fn a_permissionsless_answer_is_the_empty_listing() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {}}));
        let map = run_user_permissions(&state, json!({"user": {"key": "u"}}))
            .await
            .unwrap();
        assert!(map.is_empty());
        let calls = opa.calls();
        assert_eq!(calls[0].0, "/v1/data/permit/user_permissions");
    }

    #[tokio::test]
    async fn the_authorized_users_fallback_names_the_queried_resource() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {}}));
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
        let calls = opa.calls();
        assert_eq!(calls[0].0, "/v1/data/permit/authorized_users");
    }

    #[tokio::test]
    async fn an_entry_the_policy_cannot_split_is_renamed_or_left_out() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"permissions": {
            "document:1": {"tenant": {"key": "t1"}, "permissions": ["document:read"]},
            "__tenant:__tenant:a:b": {"tenant": {"key": "__tenant:a:b"}, "permissions": ["document:read"]},
            "__tenant:document:ann@example.com@t2": {
                "tenant": {"key": "document:ann@example.com@t2"}, "permissions": ["document:write"]}
        }}}));
        let map = run_user_permissions(&state, json!({"user": {"key": "u"}}))
            .await
            .unwrap();
        let mut names: Vec<&str> = map.keys().map(String::as_str).collect();
        names.sort_unstable();
        assert_eq!(names, ["__tenant:a:b", "document:1"]);
        let tenants = run_user_tenants(&state, json!({"user": {"key": "u"}}))
            .await
            .unwrap();
        let keys: Vec<&str> = tenants.iter().map(|tenant| tenant.key.as_str()).collect();
        assert_eq!(keys, ["a:b", "t1"]);
    }

    #[tokio::test]
    async fn the_caller_never_names_the_environment() {
        let (state, opa) = fixture(Some("right")).await;
        let check = json!({"user": {"key": "u"}, "context": {"env_id": "other", "ip": "x"}});
        run_allowed(&state, check.clone()).await.unwrap();
        run_bulk(&state, vec![check.clone()], json!({"checks": [check]}))
            .await
            .unwrap();
        let calls = opa.calls();
        assert_eq!(calls[0].1["context"], json!({"env_id": "env", "ip": "x"}));
        assert_eq!(
            calls[1].1["checks"][0]["context"],
            json!({"env_id": "env", "ip": "x"})
        );
    }

    #[tokio::test]
    async fn without_the_environment_opa_is_not_asked() {
        let (state, opa) = fixture(Some("right")).await;
        state.set_env_id(None);
        let query = json!({"user": {"key": "u"}});
        let resource = serde_json::from_value(json!("document:1")).unwrap();
        assert_eq!(
            run_allowed(&state, query.clone()).await.unwrap(),
            AllowedResult::deny()
        );
        assert_eq!(
            run_bulk(&state, vec![query.clone()], json!({"checks": [query.clone()]}))
                .await
                .unwrap(),
            [AllowedResult::deny()]
        );
        assert!(run_user_permissions(&state, query.clone()).await.unwrap().is_empty());
        assert_eq!(run_user_tenants(&state, query.clone()).await.unwrap(), []);
        let users = run_authorized_users(&state, &resource, query).await.unwrap();
        assert!(users.users.is_empty());
        opa.expect_no_calls();
    }

    #[tokio::test]
    async fn a_bulk_answer_of_another_length_denies_every_check() {
        let (state, opa) = fixture(Some("right")).await;
        let checks = vec![json!({"user": {"key": "u"}}), json!({"user": {"key": "v"}})];
        for allow in [json!([]), json!([{"allow": true}]), json!({"0": {"allow": true}})] {
            opa.reply_with(json!({"result": {"allow": allow}}));
            let input = json!({"checks": checks});
            let decisions = run_bulk(&state, checks.clone(), input).await.unwrap();
            assert_eq!(decisions, vec![AllowedResult::deny(); 2]);
        }
    }

    #[tokio::test]
    async fn the_legacy_result_repeats_the_decision() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"allow": true, "abac_outcome": "ABAC_EARLY_EXIT"}}));
        let decision = run_allowed(&state, json!({"user": {"key": "u"}})).await.unwrap();
        assert!(decision.allow && decision.result);
    }

    #[tokio::test]
    async fn an_answer_without_a_boolean_allow_is_never_an_allow() {
        let (state, opa) = fixture(Some("right")).await;
        let query = json!({"user": {"key": "u"}});
        for answer in [
            json!(null),
            json!(true),
            json!([true]),
            json!({}),
            json!({"allow": null}),
            json!({"allow": "true"}),
            json!({"allow": 1}),
            json!({"allow": [true]}),
            json!({"result": true}),
        ] {
            opa.reply_with(json!({"result": answer}));
            assert!(run_allowed(&state, query.clone()).await.is_err(), "{answer}");
            opa.reply_with(json!({"result": {"allow": [{"allow": true}, answer]}}));
            let checks = vec![query.clone(), query.clone()];
            let input = json!({"checks": checks});
            assert!(run_bulk(&state, checks, input).await.is_err(), "{answer}");
        }
    }

    #[tokio::test]
    async fn a_missing_policy_is_told_apart_from_a_deny() {
        let (state, opa) = fixture(Some("right")).await;
        opa.reply_with(json!({"result": {"allow": false}}));
        let deny = run_allowed(&state, json!({"user": {"key": "u"}})).await.unwrap();
        assert!(!state.policy_missing());
        opa.reply_with(json!({}));
        let missing = run_allowed(&state, json!({"user": {"key": "v"}})).await.unwrap();
        assert_eq!(deny, missing);
        assert!(state.policy_missing());
    }
}
