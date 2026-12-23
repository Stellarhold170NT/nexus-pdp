//! The triples reads of the facts graph (CONTRACT §1: the query loopback
//! serves OPA the relationship data of the embedded database). Every read
//! here is a `SELECT` over the facts and relation tables: the loopback
//! never writes and never declares schema, so a read cannot move a row.

use edge_sync::types::SyncError;
use surrealdb::types::Value;

use super::facts::FactKind;
use super::relations::RelationEndpoint;

/// One live relation edge as the triples reads return it: the relation
/// key plus the two endpoints as their id parts. Tombstoned edges never
/// come back; the loopback serves live facts only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationTriple {
    /// The relation key the edge carries.
    pub key: String,
    /// The id parts of the source endpoint (the edge points from here).
    pub source: Vec<String>,
    /// The id parts of the target endpoint (the edge points there).
    pub target: Vec<String>,
}

/// One live fact as the triples reads return it: the id parts of the
/// composite record id and the stored attribute bag.
#[derive(Debug, Clone, PartialEq)]
pub struct FactSnapshot {
    /// The id parts of the composite record id.
    pub id: Vec<String>,
    /// The stored attribute bag, or `None` when the row carries none.
    pub attributes: Option<serde_json::Value>,
}

impl super::records::RecordCache {
    /// The live assigned edges that point from one actor endpoint.
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub async fn assigned_from(
        &self,
        source: &RelationEndpoint,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        self.triples("in", source).await
    }

    /// The live assigned edges that point at one instance endpoint.
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub async fn assigned_to(
        &self,
        target: &RelationEndpoint,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        self.triples("out", target).await
    }

    /// The live related edges that touch one instance endpoint on either
    /// side.
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub async fn related_touching(
        &self,
        endpoint: &RelationEndpoint,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        let mut response =
            super::records::poll_on_deep_stack("the related-edge read failed", || {
                Box::pin(async {
                    self.engine
                        .query(
                            "SELECT VALUE [key, record::id(in), record::id(out)] FROM related \
                             WHERE (in = type::record($kind, $parts) \
                                 OR out = type::record($kind, $parts)) AND is_deleted = false;",
                        )
                        .bind(("kind", endpoint.kind.as_str()))
                        .bind(("parts", endpoint.id.clone()))
                        .await
                        .map_err(engine_error("the related-edge read failed"))
                })
            })?;
        let rows: Vec<Value> = response
            .take(0)
            .map_err(engine_error("the related-edge read failed"))?;
        rows.into_iter().map(triple_of).collect()
    }

    /// The live facts of one table with their attribute bags, in record
    /// id order: the rows the attribute-fact evaluation reads.
    ///
    /// # Errors
    /// Returns the error of the fact read.
    pub async fn live_facts(&self, kind: FactKind) -> Result<Vec<FactSnapshot>, SyncError> {
        let mut response = super::records::poll_on_deep_stack("the live-fact read failed", || {
            Box::pin(async {
                self.engine
                    .query(
                        "SELECT VALUE [record::id(id), attributes] FROM type::table($table) \
                         WHERE is_deleted = false ORDER BY id;",
                    )
                    .bind(("table", kind.table()))
                    .await
                    .map_err(engine_error("the live-fact read failed"))
            })
        })?;
        let rows: Vec<Value> = response
            .take(0)
            .map_err(engine_error("the live-fact read failed"))?;
        rows.into_iter().map(snapshot_of).collect()
    }

    /// The live edges of one relation table on one side of one endpoint:
    /// the shared shape of the assigned reads.
    async fn triples(
        &self,
        side: &str,
        endpoint: &RelationEndpoint,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        let script = format!(
            "SELECT VALUE [key, record::id(in), record::id(out)] FROM assigned \
             WHERE {side} = type::record($kind, $parts) AND is_deleted = false;"
        );
        let mut response = super::records::poll_on_deep_stack("the assigned-edge read failed", || {
            Box::pin(async {
                self.engine
                    .query(script)
                    .bind(("kind", endpoint.kind.as_str()))
                    .bind(("parts", endpoint.id.clone()))
                    .await
                    .map_err(engine_error("the assigned-edge read failed"))
            })
        })?;
        let rows: Vec<Value> = response
            .take(0)
            .map_err(engine_error("the assigned-edge read failed"))?;
        rows.into_iter().map(triple_of).collect()
    }
}

/// One triple from one `[key, in, out]` row.
fn triple_of(row: Value) -> Result<RelationTriple, SyncError> {
    let json = row.into_json_value();
    let fields = json
        .as_array()
        .filter(|fields| fields.len() == 3)
        .ok_or_else(|| SyncError::Apply("the edge row is malformed".into()))?;
    Ok(RelationTriple {
        key: fields[0]
            .as_str()
            .ok_or_else(|| SyncError::Apply("the edge key is missing".into()))?
            .to_string(),
        source: id_parts(&fields[1])?,
        target: id_parts(&fields[2])?,
    })
}

/// One snapshot from one `[id, attributes]` row.
fn snapshot_of(row: Value) -> Result<FactSnapshot, SyncError> {
    let json = row.into_json_value();
    let fields = json
        .as_array()
        .filter(|fields| fields.len() == 2)
        .ok_or_else(|| SyncError::Apply("the fact row is malformed".into()))?;
    Ok(FactSnapshot {
        id: id_parts(&fields[0])?,
        attributes: if fields[1].is_null() {
            None
        } else {
            Some(fields[1].clone())
        },
    })
}

/// The id parts of one record id as the read returns it: an array of
/// parts, a bare string, or a bare number.
fn id_parts(value: &serde_json::Value) -> Result<Vec<String>, SyncError> {
    match value {
        serde_json::Value::Array(parts) => parts
            .iter()
            .map(|part| {
                part.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| SyncError::Apply("the record id part is not a string".into()))
            })
            .collect(),
        serde_json::Value::String(text) => Ok(vec![text.clone()]),
        serde_json::Value::Number(number) => Ok(vec![number.to_string()]),
        _ => Err(SyncError::Apply("the record id is missing".into())),
    }
}

fn engine_error(what: &str) -> impl Fn(surrealdb::Error) -> SyncError + '_ {
    move |e| SyncError::Apply(format!("{what}: {e}"))
}
