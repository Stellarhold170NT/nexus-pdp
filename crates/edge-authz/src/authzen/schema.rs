//! The `AuthZen` protocol shapes and their conversions into the OPA query
//! types (the replaced code base's `api/authzen/schema.rs`).

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::queries::{Resource, User};

/// The subject of an evaluation. `id` is required: a request without it is
/// rejected, never evaluated as the user `""`.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AuthZenSubject {
    /// Type of the subject
    pub r#type: String,
    /// Unique identifier of the subject
    pub id: String,
    /// Optional properties of the subject
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub properties: Option<HashMap<String, serde_json::Value>>,
}

/// The subject of a subject search. Unlike [`AuthZenSubject`], its `id` is
/// optional: the search asks which subjects of `type` have access, so it
/// names none.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct SubjectSearchSubject {
    /// Type of the subjects being searched for
    pub r#type: String,
    /// Optional identifier of the subject
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Optional properties of the subject
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub properties: Option<HashMap<String, serde_json::Value>>,
}

/// The resource of an `AuthZen` request.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AuthZenResource {
    /// Type of the resource
    pub r#type: String,
    /// Unique identifier of the resource (optional on the searches)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Optional properties of the resource
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub properties: Option<HashMap<String, serde_json::Value>>,
}

/// The action of an `AuthZen` request.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct AuthZenAction {
    /// Name of the action
    pub name: String,
    /// Optional properties of the action
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub properties: Option<HashMap<String, serde_json::Value>>,
}

impl From<AuthZenSubject> for User {
    fn from(value: AuthZenSubject) -> Self {
        let mut properties = value.properties.unwrap_or_default();
        let first_name = take_string(&mut properties, "first_name");
        let last_name = take_string(&mut properties, "last_name");
        let email = take_string(&mut properties, "email");
        User {
            key: value.id,
            first_name,
            last_name,
            email,
            attributes: properties,
        }
    }
}

impl From<AuthZenResource> for Resource {
    fn from(value: AuthZenResource) -> Self {
        let mut properties = value.properties.unwrap_or_default();
        let tenant = take_tenant(&mut properties);
        Resource {
            r#type: value.r#type,
            key: value.id,
            tenant,
            attributes: properties,
            context: HashMap::new(),
        }
    }
}

/// Removes the `tenant` property and names the tenant it means. A value
/// that is no string names the tenant of its JSON text: dropping it would
/// answer for the tenant `default`.
pub(crate) fn take_tenant(
    properties: &mut HashMap<String, serde_json::Value>,
) -> Option<String> {
    match properties.remove("tenant")? {
        serde_json::Value::Null => None,
        serde_json::Value::String(tenant) => Some(tenant),
        other => Some(other.to_string()),
    }
}

/// Removes one string-valued property, leaving the rest as attributes.
fn take_string(
    properties: &mut HashMap<String, serde_json::Value>,
    name: &str,
) -> Option<String> {
    properties.remove(name).and_then(|value| match value {
        serde_json::Value::String(text) => Some(text),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn subject_properties_split_into_user_fields_and_attributes() {
        let subject: AuthZenSubject = serde_json::from_value(json!({
            "type": "user",
            "id": "alice",
            "properties": {
                "first_name": "Alice",
                "email": "alice@example.com",
                "department": "sales",
                "level": 3
            }
        }))
        .unwrap();
        let user: User = subject.into();
        assert_eq!(user.key, "alice");
        assert_eq!(user.first_name.as_deref(), Some("Alice"));
        assert_eq!(user.email.as_deref(), Some("alice@example.com"));
        assert_eq!(user.attributes["department"], "sales");
        assert_eq!(user.attributes["level"], 3);
    }

    #[test]
    fn resource_properties_split_out_the_tenant() {
        let resource: AuthZenResource = serde_json::from_value(json!({
            "type": "document",
            "id": "123",
            "properties": {"tenant": "acme", "classification": "confidential"}
        }))
        .unwrap();
        let resource: Resource = resource.into();
        assert_eq!(resource.tenant.as_deref(), Some("acme"));
        assert_eq!(resource.attributes["classification"], "confidential");
        assert!(resource.context.is_empty());
    }
}
