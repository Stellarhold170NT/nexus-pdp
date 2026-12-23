//! The change-transaction model of CONTRACT §8. Every change arrives as one
//! transaction of ordered operations with a timestamp and a transaction id;
//! the message carries the data, so nothing is fetched afterwards.

use serde::{Deserialize, Serialize};

/// The transaction id the control plane assigns; replays of the same
/// transaction carry the same id and have no effect (CONTRACT §8).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TransactionId(pub String);

/// What one operation does to a record of the embedded database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationAction {
    /// Write the value of the record.
    Set,
    /// Remove the record.
    Delete,
}

/// One ordered operation inside a [`ChangeTransaction`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangeOperation {
    /// The record key inside the embedded database, for example
    /// `actor:42` or `instance:7` (CONTRACT §1: the relationship data the
    /// query loopback serves OPA).
    pub record: String,
    pub action: OperationAction,
    /// The value to write; `None` with [`OperationAction::Delete`].
    pub value: Option<serde_json::Value>,
    /// The record version as wall-clock milliseconds since the Unix epoch.
    /// The convergent merge of CONTRACT §8 applies a write only when it is
    /// strictly newer than the stored value, so two PDPs that applied the
    /// same set of changes hold the same state regardless of arrival order.
    pub version: u64,
}

/// One change of the stream (CONTRACT §8): ordered operations with a
/// timestamp and a transaction id.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangeTransaction {
    pub transaction_id: TransactionId,
    /// The position in the change stream; positions are contiguous from 1.
    pub position: u64,
    /// Wall-clock milliseconds since the Unix epoch.
    pub timestamp_millis: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operations: Vec<ChangeOperation>,
}

/// What applying one transaction settled on (CONTRACT §8, convergent
/// merge). All three outcomes settle the transaction: none of them is a
/// failure, so the stream position may advance past each of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// The transaction changed stored records.
    Applied,
    /// Every operation lost to a strictly newer stored value.
    Stale,
    /// The transaction was applied before; the replay had no effect.
    Replayed,
}

impl ApplyOutcome {
    #[must_use]
    pub fn settled(self) -> bool {
        true
    }
}

/// The errors of the sync path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncError {
    /// The change source failed.
    Source(String),
    /// The store failed to apply a transaction.
    Apply(String),
    /// The stream cannot close the gap: the first change still needed is
    /// older than the oldest retained change (CONTRACT §8).
    Gap {
        applied: Option<u64>,
        oldest_retained: u64,
    },
    /// A snapshot failed its completeness or integrity checks (CONTRACT
    /// §8: no serving from a partial data set).
    Snapshot(String),
    /// Retention could not reclaim changes.
    Retention(String),
    /// The hub-dependent pipeline failed: the bootstrap bundle, the signup
    /// round trip, or the leaf-link configuration (CONTRACT §7.3).
    Hub(String),
    /// Local I/O failed.
    Io(String),
}

impl core::fmt::Display for SyncError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            SyncError::Source(msg) => write!(f, "change source error: {msg}"),
            SyncError::Apply(msg) => write!(f, "change apply error: {msg}"),
            SyncError::Gap {
                applied,
                oldest_retained,
            } => write!(
                f,
                "stream gap: applied position {applied:?} is behind the oldest retained change {oldest_retained}"
            ),
            SyncError::Snapshot(msg) => write!(f, "snapshot error: {msg}"),
            SyncError::Retention(msg) => write!(f, "retention error: {msg}"),
            SyncError::Hub(msg) => write!(f, "hub error: {msg}"),
            SyncError::Io(msg) => write!(f, "i/o error: {msg}"),
        }
    }
}

impl std::error::Error for SyncError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn tx(position: u64) -> ChangeTransaction {
        ChangeTransaction {
            transaction_id: TransactionId(format!("t{position}")),
            position,
            timestamp_millis: 1_700_000_000_000,
            operations: vec![ChangeOperation {
                record: "actor:1".into(),
                action: OperationAction::Set,
                value: Some(serde_json::json!({"name": "a"})),
                version: 1_700_000_000_000_u64,
            }],
        }
    }

    #[test]
    fn transaction_round_trips_through_json() {
        let raw = serde_json::to_string(&tx(7)).unwrap();
        let back: ChangeTransaction = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, tx(7));
    }

    #[test]
    fn display_names_the_gap_parts() {
        let e = SyncError::Gap {
            applied: Some(9),
            oldest_retained: 20,
        };
        assert!(e.to_string().contains('9'));
        assert!(e.to_string().contains("20"));
    }
}
