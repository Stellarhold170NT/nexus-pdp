//! The ingestion mapping (CONTRACT §1, §8): one settled change operation
//! of the stream lands on the serving rows the decision path reads — the
//! actor and instance facts and the `assigned`/`related` edges of the
//! facts graph — beside the verbatim record row the sync path already
//! writes. The mapping resolves every record key through the same
//! composite-identity normalization the reads and the applies use, so a
//! cloud record and its store row agree on one identity.
//!
//! The claimed serving shapes:
//!
//! - `actor:<id>` — an actor fact; a `Set` writes the row alive with the
//!   operation's value as the attribute bag (absent preserves the stored
//!   bag, an empty object clears it, a supplied object replaces it, a
//!   non-object is the schema rejection), a `Delete` tombstones it.
//! - `instance:[<type>,<key>]` — an instance fact, the same value rules.
//! - `assigned:[<actor>,<type>,<key>,<role>]` — an `assigned` edge from
//!   the actor to the instance, the relation key the role; `Set` writes
//!   it alive, `Delete` tombstones it. The endpoints and the key are the
//!   edge identity, so the value carries nothing the row needs.
//! - `related:[<type>,<key>,<type>,<key>,<relation>]` — a `related`
//!   edge between the two instances, the relation key the fifth part.
//!
//! A key outside these shapes stays a verbatim record row only: the sync
//! tables keep it, the serving tables never claim it, and the decision
//! path reads it as absent — fail-closed. The convergence columns of
//! every settlement carry the operation's version and the transaction
//! id, so a stale or replayed transaction moves no serving row either.

use crate::facts::{FactKind, FactSettlement};
use crate::record_key::{RecordId, RecordKey};
use crate::records::RecordCache;
use crate::relations::{RelationEndpoint, RelationKind, RelationSettlement};
use edge_sync::types::{ChangeOperation, ChangeTransaction, OperationAction, SyncError};

/// The claimed record-key tables of the serving shapes.
const ACTOR_TABLE: &str = "actor";
const INSTANCE_TABLE: &str = "instance";
const ASSIGNED_TABLE: &str = "assigned";
const RELATED_TABLE: &str = "related";

/// Settles the serving rows of one transaction: every operation lands on
/// the facts-graph row its record key claims, with the convergence
/// columns carrying the operation's version and the transaction id.
/// Runs before the verbatim record apply, so a rejected operation
/// settles nothing at all (CONTRACT §8: positions never advance past a
/// transaction that did not settle).
///
/// # Errors
/// Returns [`SyncError::Apply`] when a claimed fact value is not an
/// object (the attribute-bag schema rejection) or when a serving write
/// fails.
pub fn settle(cache: &RecordCache, transaction: &ChangeTransaction) -> Result<(), SyncError> {
    for op in &transaction.operations {
        settle_operation(cache, &transaction.transaction_id.0, op)?;
    }
    Ok(())
}

/// Settles the serving rows of one operation.
fn settle_operation(
    cache: &RecordCache,
    tx_id: &str,
    op: &ChangeOperation,
) -> Result<(), SyncError> {
    // A key outside the claimed shapes carries no serving row: the
    // verbatim record row is the whole settlement.
    let Some(claimed) = claim(&op.record) else {
        return Ok(());
    };
    // The serving rows follow the convergent merge the record apply
    // runs: an operation that would not move the record row (a stale or
    // replayed settlement) maps no serving row either. The two layers
    // hold their convergence state apart - a rebuilt generation's
    // record rows come from the snapshot import while its serving
    // tables start empty - so the serving create branch, which carries
    // no guard of its own, must never fire for a settlement the record
    // layer already supersedes (CONTRACT §8).
    if !wins_against_stored(cache, tx_id, op)? {
        return Ok(());
    }
    let deleted = matches!(op.action, OperationAction::Delete);
    let last_changed_ns = changed_ns(op.version);
    match claimed {
        Claim::Actor(parts) => settle_fact(cache, FactKind::Actor, parts, tx_id, op, deleted),
        Claim::Instance(parts) => settle_fact(cache, FactKind::Instance, parts, tx_id, op, deleted),
        Claim::Assigned(parts) => {
            let Some((source, target, key)) = assigned_endpoints(&parts, &op.record) else {
                return Ok(());
            };
            cache.write_relation(
                &RelationSettlement {
                    kind: RelationKind::Assigned,
                    edge_id: parts,
                    key,
                    source,
                    target,
                    last_changed_ns,
                    last_tx_ulid: tx_id.to_string(),
                },
                deleted,
            )
        }
        Claim::Related(parts) => {
            let Some((source, target, key)) = related_endpoints(&parts, &op.record) else {
                return Ok(());
            };
            cache.write_relation(
                &RelationSettlement {
                    kind: RelationKind::Related,
                    edge_id: parts,
                    key,
                    source,
                    target,
                    last_changed_ns,
                    last_tx_ulid: tx_id.to_string(),
                },
                deleted,
            )
        }
    }
}

/// Settles one claimed fact: the attribute bag follows the operation's
/// value, the verb decides the tombstone.
fn settle_fact(
    cache: &RecordCache,
    kind: FactKind,
    parts: Vec<String>,
    tx_id: &str,
    op: &ChangeOperation,
    deleted: bool,
) -> Result<(), SyncError> {
    let settlement = FactSettlement {
        kind,
        id: parts,
        last_changed_ns: changed_ns(op.version),
        last_tx_ulid: tx_id.to_string(),
        attributes: fact_attributes(op)?,
    };
    if deleted {
        cache.delete_fact(&settlement)
    } else {
        cache.set_fact(&settlement)
    }
}

/// The serving claim of a record key: the kind of serving row the key
/// claims plus its id parts, or `None` when the key claims none. The id
/// halves arrive as they were written; the fact writes resolve the
/// identity the reads resolve.
#[derive(Debug)]
enum Claim {
    Actor(Vec<String>),
    Instance(Vec<String>),
    Assigned(Vec<String>),
    Related(Vec<String>),
}

impl Claim {
    /// The claim of a key whose pre-colon text names one of the four
    /// serving tables, or `None` for a table the serving shapes never
    /// claim.
    fn for_parts(table: &str, parts: Vec<String>) -> Option<Claim> {
        match table {
            ACTOR_TABLE => Some(Claim::Actor(parts)),
            INSTANCE_TABLE => Some(Claim::Instance(parts)),
            ASSIGNED_TABLE => Some(Claim::Assigned(parts)),
            RELATED_TABLE => Some(Claim::Related(parts)),
            _ => None,
        }
    }
}

fn claim(record: &str) -> Option<Claim> {
    match RecordKey::parse(record) {
        RecordKey::Shaped { table, id } => match id {
            RecordId::Scalar(id) => Claim::for_parts(&table, vec![id]),
            RecordId::Composite(parts)
                if !parts.is_empty() && parts.iter().all(|part| !part.is_empty()) =>
            {
                Claim::for_parts(&table, parts)
            }
            RecordId::Composite(_) => None,
        },
        RecordKey::Verbatim(_) => None,
    }
}

/// Whether the operation would move the record row under the
/// convergent merge of CONTRACT §8 (the nanosecond version decides
/// first, the transaction ULID breaks equal-version ties): the one
/// classification the serving mapping follows, so the serving rows and
/// the record rows never disagree on which settlement won.
fn wins_against_stored(
    cache: &RecordCache,
    tx_id: &str,
    op: &ChangeOperation,
) -> Result<bool, SyncError> {
    let (stored_version, stored_writer) = cache.stored_state(&op.record)?;
    Ok(op.version
        .gt(&stored_version)
        || (op.version == stored_version
            && stored_writer
                .as_deref()
                .is_none_or(|writer| tx_id.gt(writer))))
}

/// The attribute bag a fact operation carries: the value itself, the way
/// the record row stores it. `None` is the absent input, a supplied
/// object replaces the stored bag, and a non-object is the schema
/// rejection.
fn fact_attributes(op: &ChangeOperation) -> Result<Option<serde_json::Value>, SyncError> {
    match &op.value {
        None => Ok(None),
        Some(value) if value.is_object() => Ok(Some(value.clone())),
        Some(value) => Err(SyncError::Apply(format!(
            "the fact record {} carries a value that is not an object: {value}",
            op.record
        ))),
    }
}

/// The endpoints and relation key of an `assigned` edge: the id parts
/// are the actor id, the target instance id parts, and the role key, so
/// the shape is `assigned:[<actor>,<type>,<key>,<role>]`. `None` when
/// the parts do not carry the shape — the record stays verbatim-only.
fn assigned_endpoints(
    parts: &[String],
    record: &str,
) -> Option<(RelationEndpoint, RelationEndpoint, String)> {
    if parts.len() != 4 {
        tracing::warn!(
            record,
            "the assigned record does not carry the assigned:[<actor>,<type>,<key>,<role>] \
             shape; it settles without a serving edge"
        );
        return None;
    }
    Some((
        RelationEndpoint {
            kind: ACTOR_TABLE.to_string(),
            id: vec![parts[0].clone()],
        },
        RelationEndpoint {
            kind: INSTANCE_TABLE.to_string(),
            id: parts[1..3].to_vec(),
        },
        parts[3].clone(),
    ))
}

/// The endpoints and relation key of a `related` edge: the id parts are
/// the two instance ids and the relation key, so the shape is
/// `related:[<type>,<key>,<type>,<key>,<relation>]`. `None` when the
/// parts do not carry the shape — the record stays verbatim-only.
fn related_endpoints(
    parts: &[String],
    record: &str,
) -> Option<(RelationEndpoint, RelationEndpoint, String)> {
    if parts.len() != 5 {
        tracing::warn!(
            record,
            "the related record does not carry the \
             related:[<type>,<key>,<type>,<key>,<relation>] shape; \
             it settles without a serving edge"
        );
        return None;
    }
    Some((
        RelationEndpoint {
            kind: INSTANCE_TABLE.to_string(),
            id: parts[0..2].to_vec(),
        },
        RelationEndpoint {
            kind: INSTANCE_TABLE.to_string(),
            id: parts[2..4].to_vec(),
        },
        parts[4].clone(),
    ))
}

/// The convergence version of an operation as the settlement timestamp:
/// the stream's monotone version, never wrapped.
fn changed_ns(version: u64) -> i64 {
    i64::try_from(version).unwrap_or(i64::MAX)
}
