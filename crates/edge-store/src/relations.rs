//! The relation edges of the facts graph (ADR-006, CONTRACT §1, §8): the
//! `assigned` edges from an actor to an instance and the `related` edges
//! between two instances, stored at composite edge ids beside the facts
//! tables. The table shapes and the write semantics follow the embedded
//! migrations of the reference binary: a SCHEMAFULL relation table per
//! kind with the relation key, the deletion flag and the convergence
//! columns, and no unique index — the edge id is the identity, so a
//! recreated edge lands on the row it deleted and two edges that differ
//! only in their relation key stay distinct rows.
//!
//! Every write carries its own (`last_changed_ns`, transaction ULID)
//! guard: the nanosecond version decides first, the transaction ULID
//! breaks equal-version ties. A delete marks the tombstone flag in
//! place; the row stays, so an older write still loses to it. A newer
//! write of a deleted edge recreates it on the same id with the flag
//! cleared, and a delete of an edge that was never seen creates the
//! tombstone row, so a late recreation cannot resurrect what the delete
//! settled.

use edge_sync::types::SyncError;
use surrealdb::engine::local::Db;
use surrealdb::types::Value;
use surrealdb::Surreal;

/// The table holding the assigned edges, one per actor-to-instance
/// assignment.
pub const ASSIGNED_TABLE: &str = "assigned";
/// The table holding the related edges, one per instance-to-instance
/// relation.
pub const RELATED_TABLE: &str = "related";

/// Which relation table a write or read addresses: the assignment
/// relation from an actor to an instance, or the relation between two
/// instances. The table declaration fixes the direction, so a write
/// whose endpoints do not match the kind fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationKind {
    /// An `assigned` edge: from an actor to an instance.
    Assigned,
    /// A `related` edge: from an instance to an instance.
    Related,
}

impl RelationKind {
    /// The table this kind stores its edges in.
    #[must_use]
    pub const fn table(self) -> &'static str {
        match self {
            Self::Assigned => ASSIGNED_TABLE,
            Self::Related => RELATED_TABLE,
        }
    }
}

/// One endpoint of a relation edge: the table the endpoint fact lives in
/// plus the id parts its record id carries. The same shape the embedded
/// relation functions take for the source and the target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationEndpoint {
    /// The table of the endpoint fact (`actor` or `instance`).
    pub kind: String,
    /// The id parts of the endpoint fact's record id.
    pub id: Vec<String>,
}

impl RelationEndpoint {
    /// One endpoint from its table and id parts.
    #[must_use]
    pub fn new(kind: &str, id: &[&str]) -> Self {
        Self {
            kind: kind.to_string(),
            id: id.iter().map(|part| (*part).to_string()).collect(),
        }
    }
}

/// One settlement of one relation edge: the edge identity, the relation
/// key, the two endpoints and the convergence columns the write settles
/// under. The set and the delete of an edge carry the same shape, the
/// way the embedded relation functions do; the verb decides whether the
/// tombstone flag writes or clears.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationSettlement {
    /// Which relation table the edge lands in.
    pub kind: RelationKind,
    /// The id parts of the composite edge id the row sits at.
    pub edge_id: Vec<String>,
    /// The relation key the edge carries.
    pub key: String,
    /// The source endpoint (the edge points from here).
    pub source: RelationEndpoint,
    /// The target endpoint (the edge points there).
    pub target: RelationEndpoint,
    /// The nanosecond change version of this settlement.
    pub last_changed_ns: i64,
    /// The transaction ULID of this settlement.
    pub last_tx_ulid: String,
}

/// One stored relation edge as the reads see it: the relation key, the
/// two endpoints as the record ids they carry, the deletion state and
/// the convergence columns. A tombstoned edge reads back with
/// `is_deleted` set; serving live-only views is the reader's decision.
#[derive(Debug, Clone, PartialEq)]
pub struct RelationEdge {
    /// The relation key the edge carries.
    pub key: String,
    /// The source endpoint (the edge points from here).
    pub source: String,
    /// The target endpoint (the edge points there).
    pub target: String,
    /// Whether the edge is tombstoned.
    pub is_deleted: bool,
    /// The nanosecond change version of the last settled write.
    pub last_changed_ns: i64,
    /// The transaction ULID of the last settled write.
    pub last_tx_ulid: String,
}

/// The SCHEMAFULL relation tables the boot adds beside the facts tables:
/// every statement is `IF NOT EXISTS` and defines only new tables, so an
/// existing database keeps its tables, its fields and its rows. No
/// unique index is declared: the forward state of the reference
/// migrations removes the redundant `uniq_assigned` and `uniq_related`
/// indexes and leaves the edge id as the identity.
const RELATION_GRAPH_DDL: &str = "DEFINE TABLE IF NOT EXISTS assigned TYPE RELATION FROM actor TO instance SCHEMAFULL; \
    DEFINE FIELD IF NOT EXISTS key ON TABLE assigned TYPE string; \
    DEFINE FIELD IF NOT EXISTS is_deleted ON TABLE assigned TYPE bool DEFAULT false; \
    DEFINE FIELD IF NOT EXISTS last_changed_ns ON TABLE assigned TYPE int; \
    DEFINE FIELD IF NOT EXISTS last_tx_ulid ON TABLE assigned TYPE string; \
    DEFINE TABLE IF NOT EXISTS related TYPE RELATION FROM instance TO instance SCHEMAFULL; \
    DEFINE FIELD IF NOT EXISTS key ON TABLE related TYPE string; \
    DEFINE FIELD IF NOT EXISTS is_deleted ON TABLE related TYPE bool DEFAULT false; \
    DEFINE FIELD IF NOT EXISTS last_changed_ns ON TABLE related TYPE int; \
    DEFINE FIELD IF NOT EXISTS last_tx_ulid ON TABLE related TYPE string;";

/// Boots the relation tables additively beside the facts tables: only
/// new definitions, nothing dropped or altered, safe to re-run on every
/// open.
///
/// # Errors
/// Returns the error of the relation-table definitions.
pub(crate) async fn boot(engine: &Surreal<Db>) -> Result<(), SyncError> {
    engine
        .query(RELATION_GRAPH_DDL)
        .await
        .map_err(engine_error("the relation tables did not initialize"))?;
    Ok(())
}

/// The write script of one edge settlement, the shape of the embedded
/// relation functions: when the edge id is unseen, the edge is created
/// with the endpoints it carries; when it exists, only a strictly newer
/// (`last_changed_ns`, transaction ULID) settlement moves the row, and
/// the endpoints of an existing edge never move. `is_deleted` carries
/// the tombstone flag, so the delete of an unseen edge creates the
/// tombstone and the recreation of a deleted edge clears it.
const WRITE_RELATION: &str = "BEGIN TRANSACTION; \
    LET $rid = type::record($kind, $parts); \
    LET $source = type::record($source_kind, $source_parts); \
    LET $target = type::record($target_kind, $target_parts); \
    LET $edge_table = type::table($kind); \
    LET $cur = (SELECT last_changed_ns, last_tx_ulid FROM ONLY $rid); \
    IF $cur IS NONE { \
        RELATE ONLY $source -> $edge_table -> $target CONTENT { \
            id: $rid, in: $source, out: $target, key: $key, is_deleted: $alive, \
            last_changed_ns: $ts, last_tx_ulid: $txid \
        }; \
    } ELSE { \
        UPDATE ONLY $rid SET \
            is_deleted = $alive, last_changed_ns = $ts, \
            last_tx_ulid = $txid, key = $key \
            WHERE last_changed_ns < $ts \
               OR (last_changed_ns = $ts AND last_tx_ulid < $txid); \
    }; \
    COMMIT;";

impl super::records::RecordCache {
    /// Writes one edge as alive: creates it at the composite edge id when
    /// unseen, or clears the tombstone when this settlement is newer than
    /// the stored one. A stale settlement has no effect.
    ///
    /// # Errors
    /// Returns the error of the write transaction, including the
    /// direction mismatch the table declaration rejects.
    pub async fn set_relation(
        &self,
        settlement: &RelationSettlement,
    ) -> Result<(), SyncError> {
        self.write_relation(settlement, false).await
    }

    /// Marks one edge deleted: the tombstone flag moves in place on the
    /// composite edge id, so the row stays and keeps blocking older
    /// settlements. The delete of an unseen edge id creates the tombstone
    /// row. A stale delete has no effect.
    ///
    /// # Errors
    /// Returns the error of the write transaction, including the
    /// direction mismatch the table declaration rejects.
    pub async fn delete_relation(
        &self,
        settlement: &RelationSettlement,
    ) -> Result<(), SyncError> {
        self.write_relation(settlement, true).await
    }

    /// The stored state of one edge, tombstones included, or `None` when
    /// no row sits at the composite edge id.
    ///
    /// # Errors
    /// Returns the error of the edge read.
    pub async fn relation(
        &self,
        kind: RelationKind,
        edge_id: &[String],
    ) -> Result<Option<RelationEdge>, SyncError> {
        let mut response = super::records::poll_on_deep_stack("the relation read failed", || {
            Box::pin(async {
                self.engine
                    .query(
                        "SELECT key, is_deleted, last_changed_ns, last_tx_ulid, in, out \
                         FROM ONLY type::record($kind, $parts);",
                    )
                    .bind(("kind", kind.table()))
                    .bind(("parts", edge_id.to_vec()))
                    .await
                    .map_err(engine_error("the relation read failed"))
            })
        })?;
        let row: Option<Value> = response
            .take(0)
            .map_err(engine_error("the relation read failed"))?;
        row.map(RelationEdge::from_row)
            .transpose()
            .map_err(|missing| SyncError::Apply(format!("the relation read failed: {missing}")))
    }

    /// One settlement of one edge: the create and update branches of the
    /// embedded relation functions, with `alive` deciding whether the
    /// settlement writes or clears the tombstone flag.
    async fn write_relation(
        &self,
        settlement: &RelationSettlement,
        alive: bool,
    ) -> Result<(), SyncError> {
        let kind = settlement.kind;
        let mut response = super::records::poll_on_deep_stack("the relation write failed", || {
            Box::pin(async {
                self.engine
                    .query(WRITE_RELATION)
                    .bind(("kind", kind.table()))
                    .bind(("parts", settlement.edge_id.clone()))
                    .bind(("source_kind", settlement.source.kind.as_str()))
                    .bind(("source_parts", settlement.source.id.clone()))
                    .bind(("target_kind", settlement.target.kind.as_str()))
                    .bind(("target_parts", settlement.target.id.clone()))
                    .bind(("key", settlement.key.as_str()))
                    .bind(("alive", alive))
                    .bind(("ts", settlement.last_changed_ns))
                    .bind(("txid", settlement.last_tx_ulid.as_str()))
                    .await
                    .map_err(engine_error("the relation write failed"))
            })
        })?;
        raise_first(&mut response, "the relation write failed")
    }
}

impl RelationEdge {
    /// One stored edge row as the read returns it: the record ids of the
    /// endpoints carry the identity text of the row.
    fn from_row(row: Value) -> Result<Self, String> {
        let json = row.into_json_value();
        Ok(Self {
            key: field(&json, "key")?,
            source: field(&json, "in")?,
            target: field(&json, "out")?,
            is_deleted: json
                .get("is_deleted")
                .and_then(serde_json::Value::as_bool)
                .ok_or_else(|| "the is_deleted flag is missing".to_string())?,
            last_changed_ns: json
                .get("last_changed_ns")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| "the last_changed_ns column is missing".to_string())?,
            last_tx_ulid: field(&json, "last_tx_ulid")?,
        })
    }
}

/// One string field of a stored edge row.
fn field(json: &serde_json::Value, name: &str) -> Result<String, String> {
    json.get(name)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| format!("the {name} field is missing"))
}

/// Turns the first error of a store response into a [`SyncError::Apply`];
/// an empty error map means every statement of the script succeeded.
fn raise_first(response: &mut surrealdb::IndexedResults, what: &str) -> Result<(), SyncError> {
    let errors = response.take_errors();
    match errors.values().next() {
        Some(e) => Err(SyncError::Apply(format!("{what}: {e}"))),
        None => Ok(()),
    }
}

fn engine_error(what: &str) -> impl Fn(surrealdb::Error) -> SyncError + '_ {
    move |e| SyncError::Apply(format!("{what}: {e}"))
}

#[cfg(test)]
#[path = "relation_tests.rs"]
mod relation_tests;
