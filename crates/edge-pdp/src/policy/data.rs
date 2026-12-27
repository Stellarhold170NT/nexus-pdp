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
    /// # Errors
    /// Returns why the entries are no usable document. The message names
    /// the key and never the value.
    pub fn of(entries: &[PolicyDataEntry], environment: &str) -> Result<Self, String> {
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
            let value = serde_json::from_slice(&entry.value)
                .map_err(|_| format!("the policy-data entry {} is not JSON", entry.key))?;
            insert(&mut root, path, value)
                .ok_or_else(|| format!("the policy-data entry {} has a value above it", entry.key))?;
        }
        Ok(Self { root })
    }

    /// Whether every required schema document is there.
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
        )
        .unwrap();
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
            assert!(!PolicyDocument::of(&entries(list), "e1").unwrap().is_complete());
        }
    }

    #[test]
    fn an_unusable_entry_is_an_error_that_does_not_show_the_value() {
        for list in [
            &[("e1.data.schema.x", "{hidden")][..],
            &[("e1.data.a", "7"), ("e1.data.a.b", "8")],
        ] {
            let error = PolicyDocument::of(&entries(list), "e1").unwrap_err();
            assert!(error.contains("e1.data.") && !error.contains("hidden"), "{error}");
        }
    }
}
