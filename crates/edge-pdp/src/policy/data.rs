//! The policy data of one environment as the engine mounts it.

use edge_sync::kv_snapshot::PolicyDataEntry;
use serde_json::{Map, Value};

use super::archive;

/// The schema documents every environment has, below `data.schema` in its
/// key space. Without either the policy grants nothing, so an edge that
/// misses one is still loading.
const REQUIRED: [&str; 2] = ["resource_types", "role_permissions"];

/// The document tree the engine mounts at its data root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyDocument {
    root: Map<String, Value>,
}

impl PolicyDocument {
    /// Builds the tree from the entries of `environment`. A key is
    /// `<environment>.data.<path>`; the environment is stripped and every
    /// further token is one level.
    ///
    /// One unreadable key (non-JSON bytes or a key below a scalar value) is
    /// skipped with a warning naming only the key so it never freezes later
    /// policy data updates or revokes. A JSON `null` value removes the leaf
    /// instead of keeping an explicit `null`.
    #[must_use]
    pub fn of(entries: &[PolicyDataEntry], environment: &str) -> Self {
        let mut root = Map::new();
        for entry in entries {
            let path = entry
                .key
                .split_once('.')
                .filter(|(owner, _)| *owner == environment)
                .map(|(_, path)| path);
            let Some(path) = path.filter(|path| path.starts_with("data.")) else {
                tracing::warn!(key = %entry.key, "a policy-data key outside this environment's data was left out");
                continue;
            };
            let Ok(value) = serde_json::from_slice::<Value>(&entry.value) else {
                tracing::warn!(key = %entry.key, "skipping non-JSON policy-data entry");
                continue;
            };
            if value.is_null() {
                remove(&mut root, path);
                continue;
            }
            if insert(&mut root, path, value).is_none() {
                tracing::warn!(key = %entry.key, "skipping policy-data entry below a non-object value");
            }
        }
        Self { root }
    }

    /// Whether every required schema document is there.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        let schema = self.root.get("data").and_then(|data| data.get("schema"));
        REQUIRED
            .iter()
            .all(|name| schema.is_some_and(|schema| schema[*name].is_object()))
    }

    /// The bundle of this document. It owns `data.data` and nothing else.
    ///
    /// # Errors
    /// Returns the error of the archive writer.
    pub fn bundle(&self) -> std::io::Result<Vec<u8>> {
        let data = serde_json::to_vec(&self.root)?;
        archive::pack(&[
            (".manifest", br#"{"revision":"","roots":["data"]}"#),
            ("data.json", &data),
        ])
    }
}

/// Puts `value` at the dotted `path`; `None` when a level above it holds
/// something else than an object. An object that is already there is
/// replaced by a later write only at its own leaf, so the entries must come
/// in key order: a parent before its children.
fn insert(root: &mut Map<String, Value>, path: &str, value: Value) -> Option<()> {
    let (above, leaf) = path.rsplit_once('.').unwrap_or(("", path));
    let mut level = root;
    for token in above.split('.').filter(|token| !token.is_empty()) {
        level = level
            .entry(token)
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()?;
    }
    level.insert(leaf.to_string(), value);
    Some(())
}

/// Removes the leaf at the dotted `path` if every ancestor exists as an
/// object. Leaves the tree unchanged when any ancestor is absent or non-object.
fn remove(root: &mut Map<String, Value>, path: &str) {
    let (above, leaf) = path.rsplit_once('.').unwrap_or(("", path));
    let mut level = root;
    for token in above.split('.').filter(|token| !token.is_empty()) {
        let Some(next) = level.get_mut(token).and_then(Value::as_object_mut) else {
            return;
        };
        level = next;
    }
    level.remove(leaf);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn entries(list: &[(&str, &str)]) -> Vec<PolicyDataEntry> {
        list.iter()
            .map(|(key, value)| PolicyDataEntry {
                key: (*key).to_string(),
                value: value.as_bytes().into(),
                hub_seq: 1,
            })
            .collect()
    }

    #[test]
    fn the_environment_token_is_stripped_and_the_rest_nests() {
        let document = PolicyDocument::of(
            &entries(&[
                ("e1.data.schema.resource_types", r#"{"doc":{}}"#),
                ("e1.data.schema.role_permissions", "{}"),
                ("e2.data.schema.role_permissions", r#"{"other":1}"#),
                ("e1.permit.x", "1"),
            ]),
            "e1",
        );
        assert!(document.is_complete());
        assert_eq!(
            Value::Object(document.root),
            json!({"data": {"schema": {"resource_types": {"doc": {}}, "role_permissions": {}}}})
        );
    }

    #[test]
    fn a_missing_or_empty_schema_document_is_incomplete() {
        for list in [
            &[][..],
            &[("e1.data.schema.role_permissions", "{}")],
            &[
                ("e1.data.schema.resource_types", "null"),
                ("e1.data.schema.role_permissions", "{}"),
            ],
        ] {
            assert!(!PolicyDocument::of(&entries(list), "e1").is_complete());
        }
    }

    #[test]
    fn bad_keys_are_skipped_without_freezing_later_updates_or_revokes() {
        let document = PolicyDocument::of(
            &entries(&[
                ("e1.data.a", "7"),
                ("e1.data.a.b", "8"),
                ("e1.data.broken", "{not-json"),
                ("e1.data.schema.resource_types", r#"{"doc":{}}"#),
                ("e1.data.schema.role_permissions", r#"{"viewer":["read"]}"#),
            ]),
            "e1",
        );
        assert!(document.is_complete());
        assert_eq!(
            Value::Object(document.root),
            json!({
                "data": {
                    "a": 7,
                    "schema": {
                        "resource_types": {"doc": {}},
                        "role_permissions": {"viewer": ["read"]}
                    }
                }
            })
        );
    }

    #[test]
    fn json_null_removes_the_key_instead_of_keeping_null() {
        let document = PolicyDocument::of(
            &entries(&[
                ("e1.data.schema.resource_types", r#"{"doc":{}}"#),
                ("e1.data.schema.role_permissions", r#"{"admin":["write"]}"#),
                ("e1.data.users.alice", r#"{"role":"admin"}"#),
                ("e1.data.users.alice", "null"),
                ("e1.data.users.ghost", "null"),
            ]),
            "e1",
        );
        assert!(document.is_complete());
        assert_eq!(
            Value::Object(document.root),
            json!({
                "data": {
                    "schema": {
                        "resource_types": {"doc": {}},
                        "role_permissions": {"admin": ["write"]}
                    },
                    "users": {}
                }
            })
        );
    }
}
