//! The request and result shapes of the authorization endpoints, carried
//! verbatim from the replaced code base (docs/OLD-PDP-MAP.md §3:
//! `pdp-server/src/opa_client`) so OPA sees the same JSON as before.
//!
//! One deliberate widening: the docs accept a user as a key string or an
//! object (CONTRACT §3.1, [B1]) and a resource as a type string, an
//! instance string `type:key`, or an object (CONTRACT §3.1, §3.4, [B1]
//! [B4]). The replaced code base's Rust schema required objects only; the
//! rebuild accepts both, normalizing to the object shape before the query
//! reaches OPA. Whether 0.8.4 kept the string forms is `docs-silent`
//! (CONTRACT §3.1 "Verify"); the differential run settles it.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// The user of a check.
#[derive(Debug, Clone, PartialEq)]
pub struct User {
    /// Unique identifier for the user
    pub key: String,
    /// User's first name
    pub first_name: Option<String>,
    /// User's last name
    pub last_name: Option<String>,
    /// User's email address
    pub email: Option<String>,
    /// Additional user attributes
    pub attributes: HashMap<String, serde_json::Value>,
}

impl Serialize for User {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(serde::Serialize)]
        struct Wire<'a> {
            key: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            first_name: &'a Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            last_name: &'a Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            email: &'a Option<String>,
            #[serde(skip_serializing_if = "HashMap::is_empty")]
            attributes: &'a HashMap<String, serde_json::Value>,
        }
        Wire {
            key: &self.key,
            first_name: &self.first_name,
            last_name: &self.last_name,
            email: &self.email,
            attributes: &self.attributes,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for User {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        match value {
            // A bare user key ([B1] curl example).
            serde_json::Value::String(key) => Ok(User {
                key,
                first_name: None,
                last_name: None,
                email: None,
                attributes: HashMap::new(),
            }),
            value @ serde_json::Value::Object(_) => {
                #[derive(serde::Deserialize)]
                struct Shape {
                    key: String,
                    #[serde(default)]
                    first_name: Option<String>,
                    #[serde(default)]
                    last_name: Option<String>,
                    #[serde(default)]
                    email: Option<String>,
                    #[serde(default)]
                    attributes: HashMap<String, serde_json::Value>,
                }
                let shape = Shape::deserialize(value).map_err(serde::de::Error::custom)?;
                Ok(User {
                    key: shape.key,
                    first_name: shape.first_name,
                    last_name: shape.last_name,
                    email: shape.email,
                    attributes: shape.attributes,
                })
            }
            other => Err(serde::de::Error::custom(format!(
                "expected a user key string or a user object, got {other}"
            ))),
        }
    }
}

/// The resource of a check.
#[derive(Debug, Clone, PartialEq)]
pub struct Resource {
    /// Type of the resource
    pub r#type: String,
    /// Unique identifier for the resource (optional)
    pub key: Option<String>,
    /// Tenant for this resource (optional)
    pub tenant: Option<String>,
    /// Additional resource attributes
    pub attributes: HashMap<String, serde_json::Value>,
    /// Resource context
    pub context: HashMap<String, serde_json::Value>,
}

impl Serialize for Resource {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(serde::Serialize)]
        struct Wire<'a> {
            r#type: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            key: &'a Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            tenant: &'a Option<String>,
            #[serde(skip_serializing_if = "HashMap::is_empty")]
            attributes: &'a HashMap<String, serde_json::Value>,
            #[serde(skip_serializing_if = "HashMap::is_empty")]
            context: &'a HashMap<String, serde_json::Value>,
        }
        Wire {
            r#type: &self.r#type,
            key: &self.key,
            tenant: &self.tenant,
            attributes: &self.attributes,
            context: &self.context,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Resource {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        match value {
            // A bare type (`document`) or instance (`document:123`) key
            // ([B1], [B4]).
            serde_json::Value::String(spec) => {
                let (r#type, key) = match spec.split_once(':') {
                    Some((r#type, key)) => (r#type.to_string(), Some(key.to_string())),
                    None => (spec, None),
                };
                Ok(Resource {
                    r#type,
                    key,
                    tenant: None,
                    attributes: HashMap::new(),
                    context: HashMap::new(),
                })
            }
            value @ serde_json::Value::Object(_) => {
                #[derive(serde::Deserialize)]
                struct Shape {
                    r#type: String,
                    #[serde(default)]
                    key: Option<String>,
                    #[serde(default)]
                    tenant: Option<String>,
                    #[serde(default)]
                    attributes: HashMap<String, serde_json::Value>,
                    #[serde(default)]
                    context: HashMap<String, serde_json::Value>,
                }
                let shape = Shape::deserialize(value).map_err(serde::de::Error::custom)?;
                Ok(Resource {
                    r#type: shape.r#type,
                    key: shape.key,
                    tenant: shape.tenant,
                    attributes: shape.attributes,
                    context: shape.context,
                })
            }
            other => Err(serde::de::Error::custom(format!(
                "expected a resource string or a resource object, got {other}"
            ))),
        }
    }
}

impl Resource {
    /// The instance key of the resource: the explicit key, else `*` for a
    /// type-level query (the replaced code base's empty-result fallback).
    pub(crate) fn instance_key(&self) -> &str {
        self.key.as_deref().unwrap_or("*")
    }

    /// The tenant of the resource, `default` when unset (the replaced code
    /// base's empty-result fallback).
    pub(crate) fn tenant_or_default(&self) -> &str {
        self.tenant.as_deref().unwrap_or("default")
    }
}

/// The body of `POST /allowed` (CONTRACT §3.1). The field set and order
/// follow the captured request shape: the user object, the action, the
/// optional tenant, and the resource object.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AllowedQuery {
    /// User making the request
    pub user: User,
    /// The action the user wants to perform
    pub action: String,
    /// The tenant the check runs against
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// The resource the user wants to access
    pub resource: Resource,
    /// Additional context for permission evaluation
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub context: HashMap<String, serde_json::Value>,
    /// SDK identifier
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sdk: Option<String>,
}

/// The decision answer of `POST /allowed` (CONTRACT §3.1): `allow` plus the
/// legacy `result` field and the optional debug blocks the replaced code
/// base answered.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AllowedResult {
    /// Whether the action is allowed
    pub allow: bool,
    /// Query details for debugging
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<HashMap<String, serde_json::Value>>,
    /// Debug information
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debug: Option<HashMap<String, serde_json::Value>>,
    /// Result (deprecated field for backward compatibility)
    #[serde(default)]
    pub result: bool,
}

impl AllowedResult {
    /// The normal deny (CONTRACT §3.1 timeout semantics, §9 ABAC, R15).
    pub(crate) fn deny() -> Self {
        AllowedResult { allow: false, query: None, debug: None, result: false }
    }
}

/// The body of `POST /allowed/bulk` (CONTRACT §3.2): one decision per check.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct BulkAuthorizationResult {
    /// List of authorization results, one for each check
    pub allow: Vec<AllowedResult>,
}

/// The body of `POST /user-permissions` (CONTRACT §3.3).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct UserPermissionsQuery {
    /// User details
    pub user: User,
    /// List of tenant identifiers to check
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenants: Option<Vec<String>>,
    /// List of resource identifiers to check; the policy reads them as
    /// `resource_instances`
    #[serde(
        default,
        rename(serialize = "resource_instances"),
        skip_serializing_if = "Option::is_none"
    )]
    pub resources: Option<Vec<String>>,
    /// List of resource types to check
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_types: Option<Vec<String>>,
    /// Additional context for permission evaluation
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<HashMap<String, serde_json::Value>>,
}

/// Tenant details inside a user-permissions entry.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct TenantDetails {
    /// Unique identifier for the tenant
    pub key: String,
    /// Additional tenant attributes
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub attributes: HashMap<String, serde_json::Value>,
}

/// Resource details inside a user-permissions entry.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct ResourceDetails {
    /// Unique identifier for the resource
    pub key: String,
    /// Type of the resource
    pub r#type: String,
    /// Additional resource attributes
    #[serde(default)]
    pub attributes: HashMap<String, serde_json::Value>,
}

/// One entry of the `POST /user-permissions` answer (CONTRACT §3.3).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct UserPermissionsResult {
    /// Tenant details
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<TenantDetails>,
    /// Resource details
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<ResourceDetails>,
    /// List of permissions in format "action:resource"
    pub permissions: Vec<String>,
    /// List of roles assigned to the user
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roles: Option<Vec<String>>,
}

/// The body of `POST /authorized_users` (CONTRACT §3.4).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AuthorizedUsersQuery {
    /// The action to check
    pub action: String,
    /// The resource to check access for
    pub resource: Resource,
    /// Additional context for permission evaluation
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub context: HashMap<String, serde_json::Value>,
    /// SDK identifier
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sdk: Option<String>,
}

/// One role assignment in the authorized users answer.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AuthorizedUserAssignment {
    /// User key
    pub user: String,
    /// Tenant key
    pub tenant: String,
    /// Resource identifier
    pub resource: String,
    /// Role assigned to the user
    pub role: String,
}

/// The answer of `POST /authorized_users` (CONTRACT §3.4).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AuthorizedUsersResult {
    /// Resource identifier
    pub resource: String,
    /// Tenant identifier
    pub tenant: String,
    /// Map of user keys to their assignments
    pub users: HashMap<String, Vec<AuthorizedUserAssignment>>,
}

/// The body of `POST /user-tenants` (CONTRACT §3.5).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct UserTenantsQuery {
    /// User details
    pub user: User,
    /// Additional context for permission evaluation
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub context: HashMap<String, serde_json::Value>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn query() -> AllowedQuery {
        AllowedQuery {
            user: User { key: "u".to_string(), first_name: None, last_name: None, email: None, attributes: HashMap::new() },
            action: "read".to_string(),
            tenant: None,
            resource: Resource {
                r#type: "document".to_string(),
                key: Some("123".to_string()),
                tenant: None,
                attributes: HashMap::new(),
                context: HashMap::new(),
            },
            context: HashMap::new(),
            sdk: None,
        }
    }

    #[test]
    fn the_wire_shape_matches_the_replaced_code_base() {
        // Optional and empty fields stay off the wire, exactly as the
        // replaced code base serialized them.
        assert_eq!(
            serde_json::to_value(query()).unwrap(),
            json!({
                "user": {"key": "u"},
                "action": "read",
                "resource": {"type": "document", "key": "123"},
            })
        );
    }

    #[test]
    fn the_round_trip_keeps_every_field() {
        let query = query();
        let bytes = serde_json::to_vec(&query).unwrap();
        assert_eq!(serde_json::from_slice::<AllowedQuery>(&bytes).unwrap(), query);
    }

    #[test]
    fn the_optional_tenant_rides_the_wire_only_when_set() {
        // The captured request shape carries an optional top-level tenant
        // between the action and the resource.
        let with_tenant: AllowedQuery = serde_json::from_value(json!({
            "user": {"key": "u"},
            "action": "read",
            "tenant": "t-1",
            "resource": {"type": "document", "key": "123"}
        }))
        .unwrap();
        assert_eq!(with_tenant.tenant.as_deref(), Some("t-1"));
        assert_eq!(
            serde_json::to_value(&with_tenant).unwrap(),
            json!({
                "user": {"key": "u"},
                "action": "read",
                "tenant": "t-1",
                "resource": {"type": "document", "key": "123"},
            })
        );

        let without_tenant = query();
        assert!(without_tenant.tenant.is_none());
        assert!(serde_json::to_value(&without_tenant)
            .unwrap()
            .get("tenant")
            .is_none());
    }

    #[test]
    fn instance_and_tenant_fallbacks_match_the_replaced_code_base() {
        let mut resource = query().resource;
        assert_eq!(resource.instance_key(), "123");
        assert_eq!(resource.tenant_or_default(), "default");
        resource.key = None;
        assert_eq!(resource.instance_key(), "*");
    }

    #[test]
    fn a_bare_user_key_and_bare_resource_strings_are_accepted() {
        // [B1]: `user` as a key string, `resource` as a type or instance
        // string.
        let query: AllowedQuery = serde_json::from_value(json!({
            "user": "alice",
            "action": "read",
            "resource": "document:123"
        }))
        .unwrap();
        assert_eq!(query.user.key, "alice");
        assert_eq!(query.user.attributes, HashMap::new());
        assert_eq!(query.resource.r#type, "document");
        assert_eq!(query.resource.key.as_deref(), Some("123"));

        let type_only: AllowedQuery = serde_json::from_value(json!({
            "user": "alice",
            "action": "read",
            "resource": "document"
        }))
        .unwrap();
        assert_eq!(type_only.resource.r#type, "document");
        assert_eq!(type_only.resource.key, None);

        // A wrong-typed field still answers 422 through the plain rejection.
        let parsed = serde_json::from_value::<AllowedQuery>(json!({
            "user": 42,
            "action": "read",
            "resource": "document"
        }));
        assert!(parsed.is_err());
    }
}
