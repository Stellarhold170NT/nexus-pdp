//! Every decision endpoint against the real OPA binary, with a small policy
//! that has the documents, the input and the answer shapes of the policy
//! bundle the control plane delivers.

#![allow(clippy::unwrap_used)]

mod harness;

use harness::{opa_binary, Facts, Pdp};
use serde_json::{json, Value};

const CHECK: &str = r#"package permit.check
import rego.v1

default allow := false

default tenant := "default"
tenant := input.resource.tenant

roles(object) := permitio.query_engine.user_roles(
    input.context.env_id, concat("", ["__user:", input.user.key]), object, data.schema.types, {},
).roles

grants(type, role) if input.action in data.schema.roles[type][role][input.resource.type]

allow if {
    some role in roles(concat("", ["__tenant:", tenant]))
    grants("__tenant", role)
}

allow if {
    some role in roles(concat("", [input.resource.type, ":", input.resource.key]))
    grants(input.resource.type, role)
}

debug := {"env_id": input.context.env_id}
abac_outcome := "NOT_SUPPORTED"
"#;

const BULK_CHECK: &str = r"package permit.bulk_check
import rego.v1

default allow := []

allow := [result | some check in input.checks; result := data.permit.check with input as check]
";

const USER_PERMISSIONS: &str = r#"package permit.user_permissions
import rego.v1

found := permitio.query_engine.all_user_roles(
    input.context.env_id, concat("", ["__user:", input.user.key]),
    object.get(input, "tenants", []), object.get(input, "resource_types", []),
    object.get(input, "resource_instances", []), data.schema.types, {},
)

granted(type, roles) := {concat(":", [on, action]) |
    some role in roles
    some on, actions in data.schema.roles[type][role]
    some action in actions
}

permissions[name] := entry if {
    some name, roles in found
    ["__tenant", tenant] = split(name, ":")
    entry := {
        "tenant": {"key": tenant, "type": "__tenant", "attributes": {}},
        "permissions": granted("__tenant", roles), "roles": roles,
    }
}

permissions[name] := entry if {
    some ident, roles in found
    [name, tenant] = split(ident, "@")
    [type, key] = split(name, ":")
    entry := {
        "resource": {"key": key, "type": type, "attributes": {}},
        "tenant": {"key": tenant, "attributes": {}},
        "permissions": granted(type, roles), "roles": roles,
    }
}

abac_outcome := "NOT_SUPPORTED"
"#;

const AUTHORIZED_USERS: &str = r#"package permit.authorized_users
import rego.v1

allowing(type) := {role |
    some role, grants in data.schema.roles[type]
    input.action in grants[input.resource.type]
}

linked(type, key) := permitio.query_engine.linked_users(
    input.context.env_id, type, key, data.schema.types, allowing(type), {},
)

listed contains [user, assignment] if {
    some pair in {["__tenant", input.resource.tenant], [input.resource.type, input.resource.key]}
    [type, key] = pair
    some ident, found in linked(type, key)
    some role in allowing(type)
    some grant in found.roles[role]
    user := trim_prefix(ident, "__user:")
    assignment := {
        "user": user, "role": role, "resource": grant.resource, "tenant": input.resource.tenant,
    }
}

# The set above needs both parts of the resource; without a key only the
# roles in the tenant count.
listed contains [user, assignment] if {
    not input.resource.key
    some ident, found in linked("__tenant", input.resource.tenant)
    some role in allowing("__tenant")
    some grant in found.roles[role]
    user := trim_prefix(ident, "__user:")
    assignment := {
        "user": user, "role": role, "resource": grant.resource, "tenant": input.resource.tenant,
    }
}

authorized_users := {
    "resource": concat(":", [input.resource.type, object.get(input.resource, "key", "*")]),
    "tenant": input.resource.tenant,
    "users": {user: {a | some [user, a] in listed} | some [user, _] in listed},
}

outcome := {"abac": {"code": "NOT_SUPPORTED"}}
"#;

/// A tenant reader reads documents and folders, a document viewer reads the
/// document it is assigned to.
const DATA: &str = r#"{"schema": {
    "types": {"doc": {"derived_roles": {}}, "folder": {"derived_roles": {}}, "__tenant": {"derived_roles": {}}},
    "roles": {"__tenant": {"reader": {"doc": ["read"], "folder": ["open"]}}, "doc": {"viewer": {"doc": ["read", "print"]}}}
}}"#;

const FILES: &[(&str, &str)] = &[
    ("check.rego", CHECK),
    ("bulk.rego", BULK_CHECK),
    ("user_permissions.rego", USER_PERMISSIONS),
    ("authorized_users.rego", AUTHORIZED_USERS),
    ("data.json", DATA),
];

/// `ann` reads in the tenant t1, `bob` views the document 2 of t2, `eve`
/// has no role.
async fn seeded() -> Facts {
    let facts = Facts::open().await;
    for user in ["ann", "bob", "eve"] {
        facts.user(user).await;
    }
    for tenant in ["default", "t1", "t2"] {
        facts.tenant(tenant).await;
    }
    facts.instance("doc", "1", "t1").await;
    facts.instance("doc", "2", "t2").await;
    grant(&facts).await;
    facts
}

async fn grant(facts: &Facts) {
    facts.assign("ann", "reader", &["__tenant", "t1"]).await;
    facts.assign("bob", "viewer", &["doc", "2"]).await;
}

async fn revoke(facts: &Facts) {
    facts.revoke("ann", "reader", &["__tenant", "t1"]).await;
    facts.revoke("bob", "viewer", &["doc", "2"]).await;
}

fn check(user: &str, action: &str, key: &str, tenant: &str) -> Value {
    json!({"user": {"key": user}, "action": action,
           "resource": {"type": "doc", "key": key, "tenant": tenant}})
}

fn evaluation(user: &str, action: &str, key: &str, tenant: &str) -> Value {
    json!({"subject": {"type": "user", "id": user}, "action": {"name": action},
           "resource": {"type": "doc", "id": key, "properties": {"tenant": tenant}}})
}

/// The checks and whether the seeded roles allow them.
const CHECKS: [(&str, &str, &str, &str, bool); 6] = [
    ("ann", "read", "1", "t1", true),
    ("ann", "print", "1", "t1", false),
    ("ann", "read", "2", "t2", false),
    ("bob", "read", "2", "t2", true),
    ("bob", "read", "1", "t1", false),
    ("eve", "read", "1", "t1", false),
];

/// Every endpoint that decides checks answers them as told.
async fn decides(pdp: &Pdp, granted: bool) {
    let want: Vec<bool> = CHECKS.iter().map(|c| c.4 && granted).collect();
    for (&(user, action, key, tenant, _), &want) in CHECKS.iter().zip(&want) {
        let answer = pdp.ask("/allowed", &check(user, action, key, tenant)).await;
        assert_eq!(answer["allow"], want, "{user} {action} {key} {tenant}");
        assert_eq!(answer["result"], want);
        assert_eq!(answer["debug"]["env_id"], "env");
        let answer = pdp
            .ask(
                "/access/v1/evaluation",
                &evaluation(user, action, key, tenant),
            )
            .await;
        assert_eq!(answer["decision"], want);
    }
    let checks: Value = CHECKS.iter().map(|c| check(c.0, c.1, c.2, c.3)).collect();
    let answer = pdp.ask("/allowed/bulk", &checks).await;
    let allow: Vec<Value> = answer["allow"]
        .as_array()
        .unwrap()
        .iter()
        .map(|decision| decision["allow"].clone())
        .collect();
    assert_eq!(allow, want);
    let evaluations: Value = CHECKS
        .iter()
        .map(|c| evaluation(c.0, c.1, c.2, c.3))
        .collect();
    let answer = pdp
        .ask(
            "/access/v1/evaluations",
            &json!({"evaluations": evaluations}),
        )
        .await;
    let decisions: Vec<Value> = answer["evaluations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|decision| decision["decision"].clone())
        .collect();
    assert_eq!(decisions, want);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_role_allows_and_its_removal_denies_on_every_check_endpoint() {
    let Some(binary) = opa_binary() else { return };
    let facts = seeded().await;
    let pdp = Pdp::start(&binary, &facts, FILES).await;
    decides(&pdp, true).await;
    revoke(&facts).await;
    decides(&pdp, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_tenant_of_a_check_is_the_one_that_was_named() {
    let Some(binary) = opa_binary() else { return };
    let facts = seeded().await;
    facts
        .assign("eve", "reader", &["__tenant", "default"])
        .await;
    let pdp = Pdp::start(&binary, &facts, FILES).await;
    let allow = |user: &str, tenant: Value| {
        let body = json!({"user": user, "action": "read", "tenant": tenant, "resource": "doc"});
        let pdp = &pdp;
        async move { pdp.ask("/allowed", &body).await["allow"].clone() }
    };
    // The tenant beside the resource counts like one on the resource, and
    // `default` is only what a check without any tenant is about.
    assert_eq!(allow("ann", json!("t1")).await, true);
    assert_eq!(allow("eve", json!("t1")).await, false);
    assert_eq!(allow("eve", Value::Null).await, true);
    let evaluate = |tenant: Value| {
        let body = json!({"subject": {"type": "user", "id": "eve"}, "action": {"name": "read"},
                          "resource": {"type": "doc", "properties": {"tenant": tenant}}});
        let pdp = &pdp;
        async move { pdp.ask("/access/v1/evaluation", &body).await["decision"].clone() }
    };
    assert_eq!(evaluate(Value::Null).await, true);
    assert_eq!(evaluate(json!(7)).await, false);
}

async fn users(pdp: &Pdp, action: &str, resource: Value) -> Value {
    let body = json!({"action": action, "resource": resource});
    pdp.ask("/authorized_users", &body).await
}

async fn search(pdp: &Pdp, what: &str, user: &str, resource: Value) -> Value {
    let body = json!({"subject": {"type": "user", "id": user}, "action": {"name": "read"},
                      "resource": resource});
    let path = format!("/access/v1/search/{what}");
    pdp.ask(&path, &body).await["results"].clone()
}

fn doc(id: &str, tenant: &str) -> Value {
    json!({"type": "doc", "id": id, "properties": {"tenant": tenant}})
}

#[tokio::test(flavor = "multi_thread")]
async fn a_role_is_listed_with_its_permissions_and_tenant() {
    let Some(binary) = opa_binary() else { return };
    let facts = seeded().await;
    let pdp = Pdp::start(&binary, &facts, FILES).await;

    let user = |key: &str| json!({"user": {"key": key}});
    assert_eq!(
        pdp.ask("/user-permissions", &user("ann")).await,
        json!({"__tenant:t1": {
            "tenant": {"key": "t1"}, "permissions": ["doc:read", "folder:open"], "roles": ["reader"]}})
    );
    let bob = json!({"doc:2": {
        "tenant": {"key": "t2"}, "resource": {"key": "2", "type": "doc", "attributes": {}},
        "permissions": ["doc:print", "doc:read"], "roles": ["viewer"]}});
    assert_eq!(pdp.ask("/user-permissions", &user("bob")).await, bob);
    // Every filter lets the entry through or not.
    for (filter, value, passes) in [
        ("tenants", "t2", true),
        ("tenants", "t1", false),
        ("resources", "doc:2", true),
        ("resources", "doc:1", false),
        ("resource_types", "doc", true),
        ("resource_types", "folder", false),
    ] {
        let mut body = user("bob");
        body[filter] = json!([value]);
        let want = if passes { bob.clone() } else { json!({}) };
        assert_eq!(
            pdp.ask("/user-permissions", &body).await,
            want,
            "{filter} {value}"
        );
    }
    assert_eq!(
        pdp.ask("/user-tenants", &user("ann")).await,
        json!([{"key": "t1"}])
    );
    assert_eq!(
        pdp.ask("/user-tenants", &user("bob")).await,
        json!([{"key": "t2"}])
    );
    assert_eq!(pdp.ask("/user-tenants", &user("eve")).await, json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_users_of_a_resource_are_listed() {
    let Some(binary) = opa_binary() else { return };
    let facts = seeded().await;
    let pdp = Pdp::start(&binary, &facts, FILES).await;
    assert_eq!(
        users(
            &pdp,
            "read",
            json!({"type": "doc", "key": "2", "tenant": "t2"})
        )
        .await,
        json!({"resource": "doc:2", "tenant": "t2", "users": {"bob": [
            {"user": "bob", "tenant": "t2", "resource": "doc:2", "role": "viewer"}]}})
    );
    assert_eq!(
        users(&pdp, "read", json!({"type": "doc", "tenant": "t1"})).await,
        json!({"resource": "doc:*", "tenant": "t1", "users": {"ann": [
            {"user": "ann", "tenant": "t1", "resource": "__tenant:t1", "role": "reader"}]}})
    );
    assert_eq!(
        users(
            &pdp,
            "write",
            json!({"type": "doc", "key": "2", "tenant": "t2"})
        )
        .await["users"],
        json!({})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_searches_answer_from_the_roles() {
    let Some(binary) = opa_binary() else { return };
    let facts = seeded().await;
    let pdp = Pdp::start(&binary, &facts, FILES).await;
    assert_eq!(
        search(&pdp, "subject", "", doc("2", "t2")).await,
        json!([{"type": "user", "id": "bob"}])
    );
    assert_eq!(
        search(
            &pdp,
            "resource",
            "bob",
            json!({"type": "doc", "properties": {"tenant": "t2"}})
        )
        .await,
        json!([{"type": "doc", "id": "2"}])
    );
    assert_eq!(
        search(
            &pdp,
            "resource",
            "bob",
            json!({"type": "doc", "properties": {"tenant": "t1"}})
        )
        .await,
        json!([])
    );
    // The roles on the resource, and those in its tenant without what they
    // grant on other types.
    assert_eq!(
        search(&pdp, "action", "bob", json!({"type": "doc", "id": "2"})).await,
        json!([{"name": "doc:print"}, {"name": "doc:read"}])
    );
    assert_eq!(
        search(&pdp, "action", "ann", doc("1", "t1")).await,
        json!([{"name": "doc:read"}])
    );
    assert_eq!(
        search(&pdp, "action", "ann", doc("2", "t2")).await,
        json!([])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removed_role_empties_every_listing() {
    let Some(binary) = opa_binary() else { return };
    let facts = seeded().await;
    let pdp = Pdp::start(&binary, &facts, FILES).await;
    let user = |key: &str| json!({"user": {"key": key}});
    revoke(&facts).await;
    for (path, body, empty) in [
        ("/user-permissions", user("bob"), json!({})),
        ("/user-tenants", user("ann"), json!([])),
    ] {
        assert_eq!(pdp.ask(path, &body).await, empty, "{path}");
    }
    let listed = users(
        &pdp,
        "read",
        json!({"type": "doc", "key": "2", "tenant": "t2"}),
    )
    .await;
    assert_eq!(listed["users"], json!({}));
    assert_eq!(search(&pdp, "subject", "", doc("2", "t2")).await, json!([]));
    assert_eq!(
        search(&pdp, "resource", "bob", json!({"type": "doc"})).await,
        json!([])
    );
    assert_eq!(
        search(&pdp, "action", "ann", doc("1", "t1")).await,
        json!([])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_policy_or_an_environment_nothing_is_allowed_and_the_state_says_so() {
    let Some(binary) = opa_binary() else { return };
    let facts = seeded().await;
    let empty = Pdp::start(&binary, &facts, &[("data.json", DATA)]).await;
    assert!(!empty.state.policy_missing());
    let ann = check("ann", "read", "1", "t1");
    let denied = json!({"allow": false, "result": false});
    assert_eq!(empty.ask("/allowed", &ann).await, denied);
    assert!(empty.state.policy_missing());

    let pdp = Pdp::start(&binary, &facts, FILES).await;
    pdp.state.set_env_id(Some(String::new()));
    assert_eq!(pdp.ask("/allowed", &ann).await, denied);
    pdp.state.set_env_id(Some("env".to_string()));
    assert_eq!(pdp.ask("/allowed", &ann).await["allow"], true);
    assert!(!pdp.state.policy_missing());
}
