//! The facts writes of the actor and instance tables (ADR-006, CONTRACT
//! §8): the fact functions of the reference binary's embedded migrations,
//! ported at behavior level. Every settlement carries its own
//! (`last_changed_ns`, transaction ULID) guard — the nanosecond version
//! decides first, the transaction ULID breaks equal-version ties — and a
//! stale settlement never moves the row.
//!
//! The attribute bag follows the three wire states the reference's
//! `fn::set_fact` defines: an absent input leaves the stored bag alone,
//! an empty object empties it, and a supplied object replaces it. A
//! delete carries no bag and clears the stored one, so the bag never
//! outlives its fact and a recreation of the same key never inherits it.

use edge_sync::types::SyncError;
use std::future::IntoFuture;
use surrealdb::types::Value;

/// Which facts table a settlement addresses: the authorization actors or
/// the resource instances. The two tables declare the facts shape, so a
/// settlement only lands on them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactKind {
    /// An authorization actor.
    Actor,
    /// A resource instance.
    Instance,
}

impl FactKind {
    /// The table this kind stores its rows in.
    #[must_use]
    pub const fn table(self) -> &'static str {
        match self {
            Self::Actor => super::records::ACTOR_TABLE,
            Self::Instance => super::records::INSTANCE_TABLE,
        }
    }
}

/// One settlement of one fact: the fact identity, the convergence
/// columns the write settles under, and the attribute bag the write
/// carries. The set and the delete of a fact carry the same shape; the
/// verb decides whether the tombstone flag writes or clears.
#[derive(Debug, Clone, PartialEq)]
pub struct FactSettlement {
    /// Which facts table the row lands in.
    pub kind: FactKind,
    /// The id parts of the composite record id the row sits at.
    pub id: Vec<String>,
    /// The nanosecond change version of this settlement.
    pub last_changed_ns: i64,
    /// The transaction ULID of this settlement.
    pub last_tx_ulid: String,
    /// The attribute bag the write carries: `None` is the absent input,
    /// so the stored bag survives the write; `Some(object)` supplies the
    /// bag, where an empty object empties the stored one and a populated
    /// object replaces it. A non-object value is rejected by the facts
    /// schema, the way the reference's `option<object>` argument is.
    pub attributes: Option<serde_json::Value>,
}

/// One stored fact as the reads see it: the deletion state, the stored
/// attribute bag and the convergence columns. A tombstoned fact reads
/// back with `is_deleted` set; serving live-only views is the reader's
/// decision.
#[derive(Debug, Clone, PartialEq)]
pub struct FactRow {
    /// Whether the fact is tombstoned.
    pub is_deleted: bool,
    /// The stored attribute bag, or `None` when the row carries none.
    pub attributes: Option<serde_json::Value>,
    /// The nanosecond change version of the last settled write.
    pub last_changed_ns: i64,
    /// The transaction ULID of the last settled write.
    pub last_tx_ulid: String,
}

impl super::records::RecordCache {
    /// Writes one fact as alive: creates the row at the composite record
    /// id when unseen, or moves it when this settlement is newer than the
    /// stored one. The attribute bag follows the three wire states: an
    /// absent input leaves the stored bag alone, an empty object empties
    /// it, and a supplied object replaces it. A stale settlement has no
    /// effect.
    ///
    /// # Errors
    /// Returns the error of the write transaction, including the schema
    /// rejection of a bag that is not an object.
    pub async fn set_fact(&self, settlement: &FactSettlement) -> Result<(), SyncError> {
        self.write_fact(settlement, false).await
    }

    /// Marks one fact deleted: the tombstone flag moves in place on the
    /// composite record id and the stored attribute bag clears, so a
    /// recreation of the same key never inherits it. The delete of an
    /// unseen fact id creates the tombstone row without a bag. A stale
    /// delete has no effect.
    ///
    /// # Errors
    /// Returns the error of the write transaction.
    pub async fn delete_fact(&self, settlement: &FactSettlement) -> Result<(), SyncError> {
        self.write_fact(settlement, true).await
    }

    /// The stored state of one fact, tombstones included, or `None` when
    /// no row sits at the composite record id.
    ///
    /// # Errors
    /// Returns the error of the fact read.
    pub async fn fact(&self, kind: FactKind, id: &[String]) -> Result<Option<FactRow>, SyncError> {
        let mut response = super::records::poll_on_deep_stack("the fact read failed", || {
            Box::pin(async {
                self.engine
                    .query(
                        "SELECT is_deleted, attributes, last_changed_ns, last_tx_ulid \
                         FROM ONLY type::record($kind, $parts);",
                    )
                    .bind(("kind", kind.table()))
                    .bind(("parts", id.to_vec()))
                    .await
                    .map_err(engine_error("the fact read failed"))
            })
        })?;
        let row: Option<Value> = response
            .take(0)
            .map_err(engine_error("the fact read failed"))?;
        row.map(FactRow::from_row)
            .transpose()
            .map_err(|missing| SyncError::Apply(format!("the fact read failed: {missing}")))
    }

    /// One settlement of one fact: the create and update branches of the
    /// reference's fact functions, with `deleted` deciding whether the
    /// settlement writes or clears the tombstone flag. The bag fragment
    /// of each branch carries the three wire states: a set of a supplied
    /// bag writes it into both branches, a set of an absent bag writes
    /// neither, and a delete always clears the stored bag on the update
    /// branch — its phantom create branch writes no bag.
    async fn write_fact(
        &self,
        settlement: &FactSettlement,
        deleted: bool,
    ) -> Result<(), SyncError> {
        let (create_attributes, update_attributes) = match (deleted, &settlement.attributes) {
            (false, Some(_)) => (", attributes: $attrs", ", attributes = $attrs"),
            (false, None) => ("", ""),
            (true, _) => ("", ", attributes = NONE"),
        };
        let script = format!(
            "BEGIN TRANSACTION; \
             LET $rid = type::record($kind, $parts); \
             LET $cur = (SELECT last_changed_ns, last_tx_ulid FROM ONLY $rid); \
             IF $cur IS NONE {{ \
                 CREATE ONLY $rid CONTENT {{ \
                     is_deleted: $deleted, last_changed_ns: $ts, \
                     last_tx_ulid: $txid{create_attributes} \
                 }}; \
             }} ELSE {{ \
                 UPDATE ONLY $rid SET \
                     is_deleted = $deleted, last_changed_ns = $ts, \
                     last_tx_ulid = $txid{update_attributes} \
                     WHERE last_changed_ns < $ts \
                        OR (last_changed_ns = $ts AND last_tx_ulid < $txid); \
             }}; \
             COMMIT;"
        );
        let mut response =
            super::records::poll_on_deep_stack("the fact write failed", || {
                Box::pin(async {
                    let mut query = self
                        .engine
                        .query(&script)
                        .bind(("kind", settlement.kind.table()))
                        .bind(("parts", settlement.id.clone()))
                        .bind(("deleted", deleted))
                        .bind(("ts", settlement.last_changed_ns))
                        .bind(("txid", settlement.last_tx_ulid.as_str()));
                    if let Some(bag) = &settlement.attributes {
                        query = query.bind(("attrs", bag.clone()));
                    }
                    query
                        .await
                        .map_err(engine_error("the fact write failed"))
                })
            })?;
        raise_first(&mut response, "the fact write failed")
    }
}

impl FactRow {
    /// One stored fact row as the read returns it: an absent bag and a
    /// JSON null both read as no bag, the way the optional field stores.
    fn from_row(row: Value) -> Result<Self, String> {
        let json = row.into_json_value();
        Ok(Self {
            is_deleted: json
                .get("is_deleted")
                .and_then(serde_json::Value::as_bool)
                .ok_or_else(|| "the is_deleted flag is missing".to_string())?,
            attributes: json.get("attributes").filter(|bag| !bag.is_null()).cloned(),
            last_changed_ns: json
                .get("last_changed_ns")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| "the last_changed_ns column is missing".to_string())?,
            last_tx_ulid: field(&json, "last_tx_ulid")?,
        })
    }
}

/// One string field of a stored fact row.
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
#[path = "facts_tests.rs"]
mod facts_tests;
