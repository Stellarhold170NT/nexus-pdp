//! One bundle on its way into the engine, with the last good one behind it.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use edge_query::{Bundle, BundleHolder};

use crate::engine::write_private;

/// What the engine reports about one bundle.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Seen {
    /// The entity tag of the active bundle.
    pub active: Option<String>,
    /// The time of the last load that failed for the content it got. A new
    /// value means a new attempt.
    pub failed: Option<String>,
}

/// The bundle the loopback serves now.
struct Offer {
    etag: String,
    bytes: Arc<[u8]>,
    /// It is the last good one, in place of a newer one that is unusable.
    substitute: bool,
    /// Whether it may become the last good one.
    keep: bool,
    confirmed: bool,
    /// The last failure known not to be this offer's own: first the one
    /// before the offer, then the first one after it, which may still have
    /// read the previous content.
    failure: Option<String>,
    failures: u8,
}

/// Offers one bundle to the engine and follows whether the engine takes
/// it. The engine itself keeps its policy when it refuses a new one, but it
/// forgets everything when it restarts. A refused bundle is therefore
/// replaced on the loopback by the last good one, and that one is on the
/// volume as well.
pub struct Lane {
    name: &'static str,
    holder: Arc<BundleHolder>,
    file: PathBuf,
    good: Option<Arc<[u8]>>,
    offer: Option<Offer>,
    refused: Option<String>,
    held: bool,
    behind: bool,
    persist_failed: bool,
}

impl Lane {
    /// A lane that keeps its last good bundle at `file`.
    pub fn open(name: &'static str, holder: Arc<BundleHolder>, file: &Path) -> Self {
        let good = match std::fs::read(file) {
            Ok(bytes) => Some(bytes.into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => {
                tracing::warn!(bundle = name, "the last good bundle cannot be read: {e}");
                None
            }
        };
        Self {
            name,
            holder,
            file: file.to_path_buf(),
            good,
            offer: None,
            refused: None,
            held: false,
            behind: false,
            persist_failed: false,
        }
    }

    /// Whether the engine has loaded a bundle of this lane.
    pub fn is_held(&self) -> bool {
        self.held
    }

    /// Whether what the engine holds is older than what the control plane
    /// published, because the newer one is unusable.
    pub fn is_behind(&self) -> bool {
        self.behind || self.persist_failed
    }

    /// Whether the engine still has to answer to the current offer.
    pub fn is_pending(&self) -> bool {
        self.offer.as_ref().is_some_and(|offer| !offer.confirmed)
    }

    pub fn was_offered(&self) -> bool {
        self.offer.is_some()
    }

    /// Offers the newest bundle. `keep` says whether it may serve as the
    /// last good one later. One the engine refused before is not offered
    /// again.
    pub fn propose(&mut self, bytes: Arc<[u8]>, keep: bool, seen: &Seen) {
        let etag = Bundle::new(bytes.to_vec()).etag().to_string();
        if self.refused.as_ref() == Some(&etag) {
            return;
        }
        self.refused = None;
        self.put(bytes, false, keep, seen);
    }

    /// Reports the newest bundle as unusable: the last good one takes its
    /// place, or nothing when there is none.
    pub fn substitute(&mut self, seen: &Seen) {
        self.behind = true;
        if let Some(good) = self.good.clone() {
            self.put(good, true, true, seen);
        }
    }

    fn put(&mut self, bytes: Arc<[u8]>, substitute: bool, keep: bool, seen: &Seen) {
        let etag = self.holder.publish(bytes.to_vec());
        if let Some(offer) = self.offer.as_mut().filter(|offer| offer.etag == etag) {
            offer.substitute = substitute;
            offer.keep = keep;
            self.behind = substitute || (self.behind && !offer.confirmed);
            return;
        }
        self.offer = Some(Offer {
            etag,
            bytes,
            substitute,
            keep,
            confirmed: false,
            failure: seen.failed.clone(),
            failures: 0,
        });
    }

    /// Takes in what the engine reports.
    pub fn observe(&mut self, seen: &Seen) {
        let Some(offer) = self.offer.as_mut().filter(|offer| !offer.confirmed) else {
            return;
        };
        if seen.active.as_ref() == Some(&offer.etag) {
            offer.confirmed = true;
            self.held = true;
            tracing::info!(bundle = self.name, etag = %offer.etag, "the engine loaded the bundle");
            if !offer.substitute {
                self.behind = false;
                if offer.keep {
                    self.save();
                }
            }
            return;
        }
        if seen.failed.is_none() || seen.failed == offer.failure {
            return;
        }
        offer.failure.clone_from(&seen.failed);
        offer.failures += 1;
        // The first failure after the offer may belong to a load that began
        // before it.
        if offer.failures < 2 {
            return;
        }
        tracing::error!(
            bundle = self.name,
            etag = %offer.etag,
            "the engine cannot load the bundle; the last good one stays in use"
        );
        if offer.substitute {
            self.good = None;
            self.offer = None;
        } else {
            self.refused = Some(offer.etag.clone());
            self.substitute(seen);
        }
    }

    /// Makes the confirmed bundle the last good one.
    fn save(&mut self) {
        let Some(offer) = &self.offer else { return };
        if self.good.as_ref() == Some(&offer.bytes) {
            return;
        }
        let written = self
            .file
            .parent()
            .map_or(Ok(()), std::fs::create_dir_all)
            .and_then(|()| write_private(&self.file, &offer.bytes));
        if let Err(e) = written {
            self.persist_failed = true;
            tracing::warn!(bundle = self.name, "the last good bundle was not stored: {e}");
            return;
        }
        self.persist_failed = false;
        self.good = Some(Arc::clone(&offer.bytes));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use edge_query::BundleSource as _;

    fn seen(active: Option<&str>, failed: Option<&str>) -> Seen {
        Seen {
            active: active.map(|bytes| Bundle::new(bytes.to_string()).etag().to_string()),
            failed: failed.map(str::to_string),
        }
    }

    fn bytes(text: &str) -> Arc<[u8]> {
        text.as_bytes().into()
    }

    async fn served(lane: &Lane) -> Option<Vec<u8>> {
        lane.holder.current_bundle().await.map(|bundle| bundle.bytes().to_vec())
    }

    fn lane(name: &str) -> (Lane, PathBuf) {
        let file = std::env::temp_dir().join(format!("edge-pdp-lane-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&file);
        (Lane::open("policy", Arc::default(), &file), file)
    }

    #[tokio::test]
    async fn a_refused_bundle_gives_way_to_the_last_good_one() {
        let (mut lane, file) = lane("refused");
        lane.propose(bytes("one"), true, &Seen::default());
        assert!(lane.is_pending() && !lane.is_held());
        lane.observe(&seen(Some("one"), None));
        assert!(!lane.is_pending() && lane.is_held() && !lane.is_behind());
        assert_eq!(std::fs::read(&file).unwrap(), b"one");

        lane.propose(bytes("bad"), true, &seen(Some("one"), Some("t0")));
        // The failure known before the offer, and the first one after it,
        // do not count against it.
        lane.observe(&seen(Some("one"), Some("t0")));
        lane.observe(&seen(Some("one"), Some("t1")));
        lane.observe(&seen(Some("one"), Some("t1")));
        assert_eq!(served(&lane).await.unwrap(), b"bad");
        lane.observe(&seen(Some("one"), Some("t2")));
        assert_eq!(served(&lane).await.unwrap(), b"one");
        lane.observe(&seen(Some("one"), Some("t2")));
        assert!(lane.is_held() && lane.is_behind() && !lane.is_pending());
        // The same bytes are not tried again.
        lane.propose(bytes("bad"), true, &Seen::default());
        assert_eq!(served(&lane).await.unwrap(), b"one");
        // A mended one is, and it ends the lag once it is loaded.
        lane.propose(bytes("two"), true, &seen(Some("one"), Some("t2")));
        assert!(lane.is_behind());
        lane.observe(&seen(Some("two"), Some("t2")));
        assert!(!lane.is_behind());
        assert_eq!(std::fs::read(&file).unwrap(), b"two");
        std::fs::remove_file(&file).unwrap();
    }

    #[tokio::test]
    async fn a_return_to_the_last_good_bundle_ends_the_lag() {
        let (mut lane, file) = lane("return");
        lane.propose(bytes("one"), true, &Seen::default());
        lane.observe(&seen(Some("one"), None));
        lane.substitute(&seen(Some("one"), None));
        assert!(lane.is_behind() && !lane.is_pending());
        lane.propose(bytes("one"), true, &seen(Some("one"), None));
        assert!(!lane.is_behind());
        std::fs::remove_file(&file).unwrap();
    }

    #[tokio::test]
    async fn without_a_good_bundle_a_refusal_leaves_nothing_held() {
        let (mut lane, _) = lane("nothing");
        lane.propose(bytes("bad"), true, &Seen::default());
        for time in ["t1", "t2", "t3"] {
            lane.observe(&seen(None, Some(time)));
        }
        assert!(!lane.is_held() && lane.is_behind());
    }

    #[tokio::test]
    async fn a_reopened_lane_starts_from_the_volume() {
        let (mut first, file) = lane("reopen");
        first.propose(bytes("one"), true, &Seen::default());
        first.observe(&seen(Some("one"), None));
        let mut second = Lane::open("policy", Arc::default(), &file);
        second.propose(bytes("bad"), true, &Seen::default());
        second.observe(&seen(None, Some("t1")));
        second.observe(&seen(None, Some("t2")));
        assert_eq!(served(&second).await.unwrap(), b"one");
        std::fs::remove_file(&file).unwrap();
    }

    #[tokio::test]
    async fn an_incomplete_bundle_is_served_but_not_kept() {
        let (mut lane, file) = lane("keep");
        lane.propose(bytes("one"), true, &Seen::default());
        lane.observe(&seen(Some("one"), None));
        lane.propose(bytes("part"), false, &seen(Some("one"), None));
        lane.observe(&seen(Some("part"), None));
        assert_eq!(std::fs::read(&file).unwrap(), b"one");
        std::fs::remove_file(&file).unwrap();
    }
}
