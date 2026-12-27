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

use edge_store::{EdgeStore, FactKind};
use serde_json::Value;

use crate::triples::{self, GraphReads, ReadError, TENANT_TYPE, USER_TYPE};
use crate::wire::{PathId, TriplesQuery};
use crate::{ambiguous, timed_out, too_large, Limits, QuerySource, ABAC_TIMEOUT};

const TWO_RECORDS: &str = "the id matches two records once it is in a URL";

/// The query source that reads the embedded database. Clone-cheap: the
/// store sits behind one `Arc`.
#[derive(Clone)]
pub struct StoreSource {
    store: Arc<EdgeStore>,
    /// The same store as the triples read it.
    graph: Arc<dyn GraphReads>,
}

impl StoreSource {
    /// One source over one store.
    #[must_use]
    pub fn new(store: Arc<EdgeStore>) -> Self {
        let graph = Arc::clone(&store) as Arc<dyn GraphReads>;
        Self { store, graph }
    }

    /// A source whose triples come from another graph than the store.
    #[cfg(test)]
    pub(crate) fn over(store: Arc<EdgeStore>, graph: Arc<dyn GraphReads>) -> Self {
        Self { store, graph }
    }

    /// The ABAC evaluation: attribute facts read straight from the store.
    /// Each request names live instance rows by resource type, by
    /// attribute equality, or both; the rows carry their id and their
    /// stored attribute bag. The wire shape is the loopback-internal pair
    /// of this source and the Rego data functions, the way the bundle
    /// loopback settles its path with the differential run; the
    /// manifest-driven statements of the reference join when the bundle
    /// plane lands.
    async fn evaluate(&self, body: Bytes, limits: Limits) -> Response {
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
            if limits.check().is_err() {
                return timed_out(ABAC_TIMEOUT);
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

    /// Whether the request line may mean a stored record other than the
    /// one it decodes to: the plug-in writes an id that contains a percent
    /// sequence and the id with the character itself the same way. With a
    /// record under the first, live or deleted, the request is refused.
    /// The ids that contain only a part of the sequences are not looked
    /// for, see [`crate::wire`].
    async fn ambiguous(
        &self,
        kind: FactKind,
        literal: Option<Vec<String>>,
    ) -> Result<bool, ReadError> {
        match literal {
            Some(id) => self
                .graph
                .alive(kind, &id)
                .await
                .map(|row| row.is_some())
                .map_err(ReadError::Store),
            None => Ok(false),
        }
    }
}

#[async_trait]
impl QuerySource for StoreSource {
    async fn abac_evaluate(&self, body: Bytes, limits: Limits) -> Response {
        self.evaluate(body, limits).await
    }

    async fn abac_evaluate_bulk(&self, body: Bytes, limits: Limits) -> Response {
        self.evaluate(body, limits).await
    }

    async fn actor_triples(&self, id: PathId, query: TriplesQuery, limits: Limits) -> Response {
        let Some(actor) = actor_key(&id.id) else {
            return bad_request("the actor id is not of the form __user:KEY");
        };
        let literal = id.literal.as_deref().and_then(actor_key);
        let literal = literal.map(|key| vec![key.to_string()]);
        match self.ambiguous(FactKind::Actor, literal).await {
            Ok(false) => {}
            Ok(true) => return ambiguous(TWO_RECORDS),
            Err(e) => return read_failed(e, limits),
        }
        answer(
            triples::actor_triples(self.graph.as_ref(), actor, &query, limits).await,
            limits,
        )
    }

    async fn instance_triples(&self, id: PathId, query: TriplesQuery, limits: Limits) -> Response {
        let Some(parts) = instance_parts(&id.id) else {
            return bad_request("instance id cannot be parsed");
        };
        let literal = id.literal.as_deref().and_then(instance_parts);
        match self.ambiguous(FactKind::Instance, literal).await {
            Ok(false) => {}
            Ok(true) => return ambiguous(TWO_RECORDS),
            Err(e) => return read_failed(e, limits),
        }
        answer(
            triples::instance_triples(self.graph.as_ref(), &parts, &query, limits).await,
            limits,
        )
    }

    async fn tenant_attributes(&self, body: Bytes, limits: Limits) -> Response {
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
            if limits.check().is_err() {
                return timed_out(crate::TIMEOUT);
            }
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

/// The actor key of a typed actor id, `__user:KEY`.
fn actor_key(id: &str) -> Option<&str> {
    let (kind, key) = id.split_once(':')?;
    (kind == USER_TYPE && !key.is_empty()).then_some(key)
}

/// The record id of one instance path id, `TYPE:KEY`. A type carries no
/// colon, a key may. `None` when a part is empty.
fn instance_parts(instance_id: &str) -> Option<Vec<String>> {
    let parts: Vec<String> = instance_id.splitn(2, ':').map(str::to_string).collect();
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

fn answer(triples: Result<Value, ReadError>, limits: Limits) -> Response {
    match triples {
        Ok(body) => Json(body).into_response(),
        Err(e) => read_failed(e, limits),
    }
}

fn read_failed(error: ReadError, limits: Limits) -> Response {
    match error {
        ReadError::Store(error) => store_failed(&error),
        ReadError::Deadline => timed_out(crate::TIMEOUT),
        ReadError::TooLarge => too_large(crate::TOO_LARGE, limits),
    }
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
        assert_eq!(
            instance_parts("document:a:b"),
            Some(vec!["document".to_string(), "a:b".to_string()])
        );
    }

    #[test]
    fn only_a_typed_actor_id_names_an_actor() {
        assert_eq!(actor_key("__user:u1"), Some("u1"));
        assert_eq!(actor_key("__user:user:u1"), Some("user:u1"));
        assert_eq!(actor_key("u1"), None);
        assert_eq!(actor_key("doc:u1"), None);
        assert_eq!(actor_key("__user:"), None);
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
