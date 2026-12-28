//! The seam the NATS leaf client implements: pulling transactions from the
//! durable local change stream (`LOCAL_WAL`, CONTRACT §8) and reporting how
//! far the link is live. The ingest pipeline and the gap detector depend
//! only on this trait, so the transport stays testable and replaceable.

use std::sync::Mutex;
use std::time::Instant;

use async_trait::async_trait;

use crate::types::{ChangeTransaction, SyncError};

/// What became of one transaction the pipeline fetched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settlement {
    /// Durably applied to the generation that serves, or settled there
    /// without an effect (stale, replayed, covered by its snapshot). No
    /// crash from here on can lose it. For a KV entry the snapshot
    /// document that holds it is on the disk.
    Settled,
    /// Not applied, and the entry is not known to be the reason: the store
    /// is failing, or the serving generation changed. A retry may succeed.
    Failed(String),
    /// Not applied, and no retry can change that: a healthy store refuses
    /// this entry as well.
    Refused(String),
}

/// The settlement of one transaction of a fetched window.
#[derive(Debug, Clone)]
pub struct EntryReport<'a> {
    pub transaction: &'a ChangeTransaction,
    pub settlement: Settlement,
}

/// A pull-based view of the durable local change stream.
///
/// Positions are contiguous from 1. The implementor owns the durable
/// consumer state, so a reconnecting PDP resumes from its last position
/// without re-fetching (CONTRACT §8).
#[async_trait]
pub trait ChangeSource: Send + Sync {
    /// Returns up to `limit` transactions with positions in
    /// `[from, ..]`, oldest first; an empty result means the stream has
    /// nothing at or after `from` yet.
    async fn fetch(&self, from: u64, limit: u32) -> Result<Vec<ChangeTransaction>, SyncError>;

    /// The oldest position still retained by the stream. The gap detector
    /// compares it with the applied position (CONTRACT §8).
    async fn oldest_retained(&self) -> Result<u64, SyncError>;

    /// The newest position the stream holds, or `None` while it holds no
    /// change at all.
    async fn newest(&self) -> Result<Option<u64>, SyncError>;

    /// Reports what became of a window [`fetch`](Self::fetch) returned, one
    /// entry per transaction and never a position: an entry can fail while
    /// later ones settle. A source whose upstream forgets what is
    /// acknowledged keeps every entry until it reads
    /// [`Settlement::Settled`] here, and acknowledges it only then. A
    /// source that keeps its changes anyway needs none of this.
    fn report(&self, _entries: &[EntryReport<'_>]) {}

    /// Records that the link delivered data just now; the online heal
    /// trigger of CONTRACT §7.4 watches this clock.
    fn mark_live(&self);

    /// When the link last delivered data. `None` means never.
    fn last_live(&self) -> Option<Instant>;
}

/// An in-memory [`ChangeSource`]: the unit-test stand-in and the shape the
/// leaf client has to satisfy.
#[derive(Default)]
pub struct MemorySource {
    transactions: Mutex<Vec<ChangeTransaction>>,
    oldest_retained: Mutex<u64>,
    last_live: Mutex<Option<Instant>>,
}

impl MemorySource {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Publishes one transaction; positions must arrive in order.
    pub fn publish(&self, tx: ChangeTransaction) {
        let mut transactions = self.transactions.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(last) = transactions.last() {
            debug_assert!(tx.position > last.position, "positions must advance");
        }
        transactions.push(tx);
        *self.last_live.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Instant::now());
    }

    /// Drops everything below `through` and reports the new oldest
    /// retained position; used by the retention tests.
    pub fn purge_through(&self, through: u64) {
        let mut transactions = self.transactions.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        transactions.retain(|tx| tx.position > through);
        let oldest = transactions.first().map_or(through + 1, |tx| tx.position);
        *self.oldest_retained.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = oldest;
    }
}

#[async_trait]
impl ChangeSource for MemorySource {
    async fn fetch(&self, from: u64, limit: u32) -> Result<Vec<ChangeTransaction>, SyncError> {
        let transactions = self.transactions.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(transactions
            .iter()
            .filter(|tx| tx.position >= from)
            .take(limit as usize)
            .cloned()
            .collect())
    }

    async fn oldest_retained(&self) -> Result<u64, SyncError> {
        Ok(*self.oldest_retained.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    async fn newest(&self) -> Result<Option<u64>, SyncError> {
        Ok(self
            .transactions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .last()
            .map(|tx| tx.position))
    }

    fn mark_live(&self) {
        *self.last_live.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Instant::now());
    }

    fn last_live(&self) -> Option<Instant> {
        *self.last_live.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ChangeOperation, OperationAction, TransactionId};

    fn tx(position: u64) -> ChangeTransaction {
        ChangeTransaction {
            transaction_id: TransactionId(format!("t{position}")),
            position,
            timestamp_millis: 1_700_000_000_000,
            operations: vec![ChangeOperation {
                record: "actor:1".into(),
                action: OperationAction::Set,
                value: Some(serde_json::json!({"v": position})),
                version: 1_700_000_000_000_u64,
            }],
        }
    }

    #[tokio::test]
    async fn fetch_returns_the_requested_window() {
        let source = MemorySource::new();
        for p in 1..=5 {
            source.publish(tx(p));
        }
        let window = source.fetch(3, 2).await.unwrap();
        assert_eq!(window.len(), 2);
        assert_eq!(window[0].position, 3);
        assert_eq!(window[1].position, 4);
    }

    #[tokio::test]
    async fn fetch_past_the_end_is_empty() {
        let source = MemorySource::new();
        source.publish(tx(1));
        let window = source.fetch(2, 10).await.unwrap();
        assert!(window.is_empty(), "unexpected window: {window:?}");
        assert_eq!(source.newest().await.unwrap(), Some(1));
    }

    #[tokio::test]
    async fn purge_moves_the_oldest_retained() {
        let source = MemorySource::new();
        for p in 1..=5 {
            source.publish(tx(p));
        }
        source.purge_through(3);
        assert_eq!(source.oldest_retained().await.unwrap(), 4);
        // Nothing below the retained window ever comes back.
        let window = source.fetch(1, 10).await.unwrap();
        let positions: Vec<u64> = window.iter().map(|t| t.position).collect();
        assert_eq!(positions, vec![4, 5]);
        assert_eq!(source.fetch(4, 10).await.unwrap().len(), 2);
    }

    #[test]
    fn live_clock_follows_publications() {
        let source = MemorySource::new();
        assert!(source.last_live().is_none());
        source.publish(tx(1));
        assert!(source.last_live().is_some());
    }
}
