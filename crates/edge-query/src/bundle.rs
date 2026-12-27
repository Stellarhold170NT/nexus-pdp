//! The bundle the loopback serves and the holder a new one is published
//! into.

use async_trait::async_trait;
use axum::body::Bytes;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

/// One Rego bundle archive with the strong entity tag of its bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bundle {
    bytes: Bytes,
    etag: String,
}

impl Bundle {
    /// Tags one bundle archive.
    #[must_use]
    pub fn new(bytes: impl Into<Bytes>) -> Self {
        let bytes = bytes.into();
        let etag = content_etag(&bytes);
        Self { bytes, etag }
    }

    #[must_use]
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    /// The quoted entity tag, as the `ETag` header carries it.
    #[must_use]
    pub fn etag(&self) -> &str {
        &self.etag
    }
}

/// The strong tag of the content: its quoted SHA-256.
fn content_etag(bytes: &[u8]) -> String {
    format!("\"{:x}\"", Sha256::digest(bytes))
}

/// The bundle provider behind the bundle loopback.
#[async_trait]
pub trait BundleSource: Send + Sync {
    /// The current bundle, or `None` while nothing has been published.
    async fn current_bundle(&self) -> Option<Bundle>;

    /// Returns once the current bundle no longer carries `etag`, or once
    /// the source is closed. The caller bounds the wait. A source whose
    /// bundle never changes keeps the default, which never returns.
    async fn changed_from(&self, etag: &str) {
        let _ = etag;
        std::future::pending::<()>().await;
    }
}

#[derive(Default)]
struct Held {
    bundle: Option<Bundle>,
    closed: bool,
}

/// The bundle source of a running service. [`publish`](Self::publish)
/// swaps the bundle in one step and answers every waiting long poll with
/// it; publishing bytes that are already current changes nothing.
#[derive(Default)]
pub struct BundleHolder {
    held: watch::Sender<Held>,
}

impl BundleHolder {
    /// Makes `bytes` the current bundle and returns its entity tag, the
    /// one OPA reports for the bundle once it is active.
    pub fn publish(&self, bytes: impl Into<Bytes>) -> String {
        let bundle = Bundle::new(bytes);
        let etag = bundle.etag.clone();
        self.held.send_if_modified(|held| {
            let new = held.bundle.as_ref() != Some(&bundle);
            if new {
                held.bundle = Some(bundle);
            }
            new
        });
        etag
    }

    /// Ends every waiting long poll and lets later ones answer at once,
    /// so an open poll does not hold up a shutdown.
    pub fn close(&self) {
        self.held.send_modify(|held| held.closed = true);
    }
}

#[async_trait]
impl BundleSource for BundleHolder {
    async fn current_bundle(&self) -> Option<Bundle> {
        self.held.borrow().bundle.clone()
    }

    async fn changed_from(&self, etag: &str) {
        let mut held = self.held.subscribe();
        // An error means the holder is gone, which ends the wait as well.
        let _ = held
            .wait_for(|held| {
                held.closed
                    || held
                        .bundle
                        .as_ref()
                        .is_some_and(|bundle| bundle.etag != etag)
            })
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tag_follows_the_content() {
        let one = Bundle::new("one");
        assert_eq!(one.etag(), Bundle::new("one").etag());
        assert_ne!(one.etag(), Bundle::new("two").etag());
        assert_eq!(
            one.etag(),
            "\"7692c3ad3540bb803c020b3aee66cd8887123234ea0c6e7143c0add73ff431ed\""
        );
    }

    #[tokio::test]
    async fn a_publish_before_the_wait_is_not_missed() {
        let holder = BundleHolder::default();
        assert_eq!(holder.current_bundle().await, None);
        let first = holder.publish("one");
        holder.publish("two");
        holder.changed_from(&first).await;
        assert_eq!(holder.current_bundle().await, Some(Bundle::new("two")));
    }
}
