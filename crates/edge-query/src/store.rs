//! The store-backed query source (CONTRACT §1, ARCH-BLUEPRINT §3): the
//! `QuerySource` the query loopback serves OPA with, evaluating actor,
//! relation and attribute facts straight from the embedded database
//! through `edge-store`. No fact is answered from anything but the store:
//! a fact the store does not hold alive reads as absent.

use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Bytes;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;

use edge_store::relations::RelationEndpoint;
use edge_store::{EdgeStore, FactKind};

use crate::QuerySource;

/// The table prefix of the tenant instance rows: tenants are instances
/// whose record id starts with this part, the shape the reference's
/// traversal queries resolve tenant membership against.
const TENANT_TYPE: &str = "__tenant";

/// The depth the related-instance walk reaches before it stops: the
/// bound the reference's graph queries declare for the same walk.
const RELATED_WALK_DEPTH: usize = 256;

/// The query source that reads the embedded database. Clone-cheap: the
/// store sits behind one `Arc`.
#[derive(Clone)]
pub struct StoreSource {
    store: Arc<EdgeStore>,
}

impl StoreSource {
    /// One source over one store.
    #[must_use]
    pub fn new(store: Arc<EdgeStore>) -> Self {
        Self { store }
    }

    /// The ABAC evaluation: attribute facts read straight from the store.
    /// Each request names live instance rows by resource type, by
    /// attribute equality, or both; the rows carry their id and their
    /// stored attribute bag. The wire shape is the loopback-internal pair
    /// of this source and the Rego data functions, the way the bundle
    /// loopback settles its path with the differential run; the
    /// manifest-driven statements of the reference join when the bundle
    /// plane lands.
    async fn evaluate(&self, body: Bytes) -> Response {
        let Ok(request) = serde_json::from_slice::<serde_json::Value>(&body) else {
            return bad_request("the request body is not valid JSON");
        };
        let Some(requests) = request
            .get("requests")
            .and_then(serde_json::Value::as_array)
        else {
            return bad_request("the request carries no requests array");
        };
        let mut answers: Vec<serde_json::Value> = Vec::new();
        for request in requests {
            let Some(request_id) = request
                .get("request_id")
                .and_then(serde_json::Value::as_str)
            else {
                return bad_request("a request carries no request_id string");
            };
            let resource_type = request.get("type").and_then(serde_json::Value::as_str);
            let filter = request.get("attributes");
            if filter.is_some_and(|filter| !filter.is_object()) {
                return bad_request("the attribute filter is not an object");
            }
            if resource_type.is_none() && filter.is_none() {
                return bad_request("a request carries no type and no attribute filter");
            }
            let rows = match self.store.live_facts(FactKind::Instance).await {
                Ok(rows) => rows,
                Err(e) => return store_failed(&e.to_string()),
            };
            let selected: Vec<serde_json::Value> = rows
                .into_iter()
                .filter(|row| {
                    resource_type.is_none_or(|resource_type| {
                        row.id.first().map(String::as_str) == Some(resource_type)
                    })
                })
                .filter(|row| matches_filter(row.attributes.as_ref(), filter))
                .map(|row| {
                    serde_json::json!({
                        "id": colon_joined(&row.id),
                        "attributes": row.attributes.unwrap_or_else(|| serde_json::json!({})),
                    })
                })
                .collect();
            answers.push(serde_json::json!({
                "request_id": request_id,
                "rows": selected,
            }));
        }
        Json(serde_json::json!({ "answers": answers })).into_response()
    }

    /// The related-instance walk from one instance endpoint: the live
    /// instances reachable through outgoing related edges, the start
    /// included, breadth-first with a sorted expansion. Errors surface
    /// as their text; the caller answers them as store failures.
    async fn walk_related(&self, start: &[String]) -> Result<Vec<String>, String> {
        let mut path = vec![colon_joined(start)];
        let mut seen: Vec<Vec<String>> = vec![start.to_vec()];
        let mut frontier: Vec<Vec<String>> = vec![start.to_vec()];
        for _ in 0..RELATED_WALK_DEPTH {
            let mut next: Vec<Vec<String>> = Vec::new();
            for parts in &frontier {
                let endpoint = RelationEndpoint {
                    kind: "instance".to_string(),
                    id: parts.clone(),
                };
                let edges = self
                    .store
                    .related_touching(&endpoint)
                    .await
                    .map_err(|e| e.to_string())?;
                for triple in edges {
                    if triple.source != *parts {
                        continue;
                    }
                    if !seen.contains(&triple.target) {
                        seen.push(triple.target.clone());
                        next.push(triple.target);
                    }
                }
            }
            next.sort();
            path.extend(next.iter().map(|parts| colon_joined(parts)));
            if next.is_empty() {
                break;
            }
            frontier = next;
        }
        Ok(path)
    }
}

#[async_trait]
impl QuerySource for StoreSource {
    async fn abac_evaluate(&self, body: Bytes) -> Response {
        self.evaluate(body).await
    }

    async fn abac_evaluate_bulk(&self, body: Bytes) -> Response {
        self.evaluate(body).await
    }

    async fn actor_triples(&self, actor_id: String) -> Response {
        let actor_id = actor_id.trim().to_string();
        if actor_id.is_empty() {
            return bad_request("actor id cannot be empty");
        }
        let actor_alive = match self
            .store
            .fact(FactKind::Actor, std::slice::from_ref(&actor_id))
            .await
        {
            Ok(Some(row)) => !row.is_deleted,
            Ok(None) => false,
            Err(e) => return store_failed(&e.to_string()),
        };
        if !actor_alive {
            return not_found("actor not found");
        }
        let assigned = match self.store.assigned_from(&actor_endpoint(&actor_id)).await {
            Ok(assigned) => assigned,
            Err(e) => return store_failed(&e.to_string()),
        };
        let mut assigned_ids: Vec<String> = Vec::new();
        let mut instance_paths: Vec<Vec<String>> = Vec::new();
        for triple in &assigned {
            let target = colon_joined(&triple.target);
            if assigned_ids.contains(&target) {
                continue;
            }
            assigned_ids.push(target);
            // The tenant assignments ride the same assigned table, but a
            // tenant instance starts no related walk: the shape the
            // reference's actor query declares.
            if triple.target.first().map(String::as_str) == Some(TENANT_TYPE) {
                continue;
            }
            match self.walk_related(&triple.target).await {
                Ok(path) => instance_paths.push(path),
                Err(e) => return store_failed(&e),
            }
        }
        assigned_ids.sort();
        instance_paths.sort();
        Json(serde_json::json!({
            "user_key": actor_id,
            "assigned": assigned_ids,
            "instances": instance_paths,
        }))
        .into_response()
    }

    async fn instance_triples(&self, instance_id: String) -> Response {
        let Some(parts) = instance_parts(&instance_id) else {
            return bad_request("instance id cannot be parsed");
        };
        let endpoint = RelationEndpoint {
            kind: "instance".to_string(),
            id: parts,
        };
        let instance_alive = match self.store.fact(FactKind::Instance, &endpoint.id).await {
            Ok(Some(row)) => !row.is_deleted,
            Ok(None) => false,
            Err(e) => return store_failed(&e.to_string()),
        };
        if !instance_alive {
            return not_found("instance not found");
        }
        let assignments = match self.store.assigned_to(&endpoint).await {
            Ok(assignments) => assignments,
            Err(e) => return store_failed(&e.to_string()),
        };
        let related = match self.store.related_touching(&endpoint).await {
            Ok(related) => related,
            Err(e) => return store_failed(&e.to_string()),
        };
        let mut actor_ids: Vec<String> = Vec::new();
        for triple in &assignments {
            match self.store.fact(FactKind::Actor, &triple.source).await {
                Ok(Some(row)) if !row.is_deleted => {
                    actor_ids.push(colon_joined(&triple.source));
                }
                Ok(_) => {}
                Err(e) => return store_failed(&e.to_string()),
            }
        }
        actor_ids.sort();
        actor_ids.dedup();
        let mut relationships: Vec<serde_json::Value> = related
            .iter()
            .map(|triple| {
                serde_json::json!({
                    "key": triple.key,
                    "source": colon_joined(&triple.source),
                    "target": colon_joined(&triple.target),
                })
            })
            .collect();
        relationships.sort_by_key(serde_json::Value::to_string);
        let path = match self.walk_related(&endpoint.id).await {
            Ok(path) => path,
            Err(e) => return store_failed(&e),
        };
        Json(serde_json::json!({
            "instance_key": instance_id,
            "paths": [path],
            "assignments": actor_ids,
            "relationships": relationships,
        }))
        .into_response()
    }

    async fn tenant_attributes(&self, body: Bytes) -> Response {
        let Ok(request) = serde_json::from_slice::<serde_json::Value>(&body) else {
            return bad_request("the request body is not valid JSON");
        };
        let Some(tenants) = request.get("tenants").and_then(serde_json::Value::as_array) else {
            return bad_request("the request carries no tenants array");
        };
        let mut keys: Vec<String> = Vec::new();
        for tenant in tenants {
            let Some(key) = tenant.as_str() else {
                return bad_request("a tenant entry is not a string");
            };
            if !keys.iter().any(|seen| seen == key) {
                keys.push(key.to_string());
            }
        }
        let mut pairs: Vec<serde_json::Value> = Vec::new();
        for key in &keys {
            match self
                .store
                .fact(FactKind::Instance, &[TENANT_TYPE.to_string(), key.clone()])
                .await
            {
                Ok(Some(row)) if !row.is_deleted => {
                    let bag = row.attributes.unwrap_or_else(|| serde_json::json!({}));
                    pairs.push(serde_json::Value::Array(vec![
                        serde_json::Value::String(key.clone()),
                        bag,
                    ]));
                }
                Ok(_) => {}
                Err(e) => return store_failed(&e.to_string()),
            }
        }
        Json(serde_json::Value::Array(pairs)).into_response()
    }
}

/// The endpoint of one actor fact: the path id is the one id part of the
/// actor record, the identity the fact settlements carry.
fn actor_endpoint(actor_id: &str) -> RelationEndpoint {
    RelationEndpoint {
        kind: "actor".to_string(),
        id: vec![actor_id.to_string()],
    }
}

/// The id parts of one instance path id: colon-separated, every part
/// non-empty. `None` when the id carries an empty part.
fn instance_parts(instance_id: &str) -> Option<Vec<String>> {
    let parts: Vec<String> = instance_id.split(':').map(str::to_string).collect();
    if parts.iter().any(String::is_empty) {
        return None;
    }
    Some(parts)
}

/// The id parts joined by colons, the path spelling the loopback routes
/// carry.
fn colon_joined(parts: &[String]) -> String {
    parts.join(":")
}

/// Whether one attribute bag matches one filter: every filter entry
/// exists in the bag with an equal value, and a request without a filter
/// matches every row.
fn matches_filter(
    attributes: Option<&serde_json::Value>,
    filter: Option<&serde_json::Value>,
) -> bool {
    let Some(filter) = filter else {
        return true;
    };
    let Some(bag) = attributes else {
        return false;
    };
    filter.as_object().is_some_and(|entries| {
        entries
            .iter()
            .all(|(key, value)| bag.get(key) == Some(value))
    })
}

fn bad_request(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "message": message })),
    )
        .into_response()
}

fn not_found(message: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({ "message": message })),
    )
        .into_response()
}

fn store_failed(error: &str) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(serde_json::json!({
            "message": format!("the store read failed: {error}"),
        })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_instance_id_splits_into_non_empty_parts() {
        assert_eq!(
            instance_parts("document:123"),
            Some(vec!["document".to_string(), "123".to_string()])
        );
        assert_eq!(
            instance_parts("document"),
            Some(vec!["document".to_string()])
        );
        assert_eq!(instance_parts("document:"), None);
        assert_eq!(instance_parts(":123"), None);
        assert_eq!(instance_parts(":"), None);
    }

    #[test]
    fn the_id_parts_join_by_colon() {
        assert_eq!(
            colon_joined(&["document".to_string(), "123".to_string()]),
            "document:123"
        );
        assert_eq!(colon_joined(&["42".to_string()]), "42");
    }

    #[test]
    fn the_attribute_filter_matches_every_row_only_without_a_filter() {
        let bag = Some(json!({"project": "p1"}));
        assert!(matches_filter(bag.as_ref(), None));
        assert!(matches_filter(
            bag.as_ref(),
            Some(&json!({"project": "p1"}))
        ));
        assert!(!matches_filter(
            bag.as_ref(),
            Some(&json!({"project": "p2"}))
        ));
        assert!(!matches_filter(
            bag.as_ref(),
            Some(&json!({"project": "p1", "region": "eu"}))
        ));
        assert!(!matches_filter(None, Some(&json!({"project": "p1"}))));
    }
}
