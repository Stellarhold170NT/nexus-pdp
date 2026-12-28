//! The triples reads of the facts graph (CONTRACT §1: the query loopback
//! serves OPA the relationship data of the embedded database). Every read
//! here is a `SELECT` over the facts and relation tables: the loopback
//! never writes and never declares schema, so a read cannot move a row.
//!
//! A walk over the graph reads through a [`GraphSnapshot`]: many records
//! at a time, all of one state, and without holding the store. The edges
//! of a record are found through the graph pointers that `RELATE` stores
//! with every edge beside the record on either end. They are part of
//! every existing store, so the reads need no index, and cost what the
//! edges of the asked records cost, whatever else the tables hold.

use edge_sync::types::SyncError;
use surrealdb::engine::local::Db;
use surrealdb::method::Transaction;
use surrealdb::types::{Array, RecordId, Value};
use surrealdb::IndexedResults;

use super::facts::FactKind;
use super::records::{ACTOR_TABLE, INSTANCE_TABLE};
use super::relations::{RelationEndpoint, RelationKind};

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

/// One end of a relation edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeEnd {
    /// The end the edge points from.
    Source,
    /// The end the edge points at.
    Target,
}

/// The facts graph as it was at one moment. Every read answers from that
/// moment, whatever is written meanwhile; a snapshot whose database closes
/// fails its reads. Dropping it ends the read transaction behind it.
pub struct GraphSnapshot {
    /// `None` once the drop has taken it.
    transaction: Option<Transaction<Db>>,
}

impl super::EdgeStore {
    /// Takes a snapshot of the facts graph.
    ///
    /// The store is held only while the snapshot is taken. A change of
    /// several operations settles under the same hold, so a snapshot has
    /// all of it or nothing (CONTRACT §8).
    ///
    /// # Errors
    /// Returns the error of the transaction begin.
    pub async fn graph_snapshot(&self) -> Result<GraphSnapshot, SyncError> {
        let active = self.active.lock().await;
        let engine = active.cache.engine.clone();
        let transaction = super::records::poll_on_deep_stack("the snapshot failed", || {
            Box::pin(async {
                engine
                    .begin()
                    .read_only()
                    .await
                    .map_err(engine_error("the snapshot failed"))
            })
        })?;
        Ok(GraphSnapshot {
            transaction: Some(transaction),
        })
    }
}

impl Drop for GraphSnapshot {
    fn drop(&mut self) {
        let Some(transaction) = self.transaction.take() else {
            return;
        };
        let ended = super::records::poll_on_deep_stack("the snapshot did not end", || {
            Box::pin(async {
                transaction
                    .cancel()
                    .await
                    .map(drop)
                    .map_err(engine_error("the snapshot did not end"))
            })
        });
        if let Err(error) = ended {
            tracing::debug!(%error, "a snapshot ended with its database");
        }
    }
}

impl GraphSnapshot {
    /// The facts of one table that have a row, each with whether it is
    /// live. An id without a row, not even a deleted one, is left out.
    ///
    /// # Errors
    /// Returns the error of the fact read.
    pub fn liveness(
        &self,
        kind: FactKind,
        ids: &[Vec<String>],
    ) -> Result<Vec<(Vec<String>, bool)>, SyncError> {
        const WHAT: &str = "the liveness read failed";
        let rows = self.rows(
            WHAT,
            "SELECT VALUE [record::id(id), is_deleted] FROM $ids;",
            record_ids(kind.table(), ids),
            None,
        )?;
        rows.into_iter()
            .map(|row| {
                let json = row.into_json_value();
                match json.as_array().map(Vec::as_slice) {
                    Some([id, serde_json::Value::Bool(deleted)]) => Ok((id_parts(id)?, !deleted)),
                    _ => Err(SyncError::Apply(format!("{WHAT}: the row is malformed"))),
                }
            })
            .collect()
    }

    /// The live edges of one kind that have one of the endpoints on the
    /// given end. With `far_type`, only those whose other end is an
    /// instance of that type.
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub fn edges(
        &self,
        kind: RelationKind,
        end: EdgeEnd,
        ids: &[Vec<String>],
        far_type: Option<&str>,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        let table = match (kind, end) {
            (RelationKind::Assigned, EdgeEnd::Source) => ACTOR_TABLE,
            _ => INSTANCE_TABLE,
        };
        let (arrow, far) = match end {
            EdgeEnd::Source => ("->", "out"),
            EdgeEnd::Target => ("<-", "in"),
        };
        let only = far_type.map_or(String::new(), |_| {
            format!(" AND record::id({far})[0] = $far_type")
        });
        let query = format!(
            "SELECT VALUE [key, record::id(in), record::id(out)] FROM $ids{arrow}{} \
             WHERE is_deleted = false{only};",
            kind.table()
        );
        let rows = self.rows(
            "the edge read failed",
            &query,
            record_ids(table, ids),
            far_type,
        )?;
        rows.into_iter().map(triple_of).collect()
    }

    /// The rows of one read over the records in `$ids`.
    fn rows(
        &self,
        what: &str,
        query: &str,
        ids: Vec<RecordId>,
        far_type: Option<&str>,
    ) -> Result<Vec<Value>, SyncError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let transaction = self
            .transaction
            .as_ref()
            .ok_or_else(|| SyncError::Apply(format!("{what}: the snapshot has ended")))?;
        let mut response: IndexedResults = super::records::poll_on_deep_stack(what, || {
            Box::pin(async {
                transaction
                    .query(query)
                    .bind(("ids", ids))
                    .bind(("far_type", far_type))
                    .await
                    .map_err(engine_error(what))
            })
        })?;
        response.take(0).map_err(engine_error(what))
    }
}

/// The record ids of one table for id parts, the ids the settlements
/// write their rows at.
fn record_ids(table: &str, ids: &[Vec<String>]) -> Vec<RecordId> {
    ids.iter()
        .map(|parts| {
            let key: Array = parts
                .iter()
                .map(|part| Value::String(part.clone()))
                .collect();
            RecordId::new(table, key)
        })
        .collect()
}

impl super::records::RecordCache {
    /// The live assigned edges that point from one actor endpoint.
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub fn assigned_from(
        &self,
        source: &RelationEndpoint,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        self.triples("in", source)
    }

    /// The live assigned edges that point at one instance endpoint.
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub fn assigned_to(&self, target: &RelationEndpoint) -> Result<Vec<RelationTriple>, SyncError> {
        self.triples("out", target)
    }

    /// The live related edges that touch one instance endpoint on either
    /// side.
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub fn related_touching(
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
    pub fn live_facts(&self, kind: FactKind) -> Result<Vec<FactSnapshot>, SyncError> {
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
    fn triples(
        &self,
        side: &str,
        endpoint: &RelationEndpoint,
    ) -> Result<Vec<RelationTriple>, SyncError> {
        let script = format!(
            "SELECT VALUE [key, record::id(in), record::id(out)] FROM assigned \
             WHERE {side} = type::record($kind, $parts) AND is_deleted = false;"
        );
        let mut response =
            super::records::poll_on_deep_stack("the assigned-edge read failed", || {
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

#[cfg(test)]
#[path = "triples_tests.rs"]
mod triples_tests;
