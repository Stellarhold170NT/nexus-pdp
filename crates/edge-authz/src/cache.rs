//! The internal decision cache.
//!
//! The replaced code base cached decisions with a TTL behind the
//! `PDP_CACHE_*` variables (default: off, 1 hour TTL, in-memory). The
//! reference image reads no cache variable (IMAGE-FOOTPRINT §4, CONTRACT
//! §3.7), so the rebuild hard-codes the settings and never lets a request
//! change them: `Cache-Control` is accepted and ignored (CONTRACT §3.7),
//! and `no-cache`/`no-store` do not bypass the cache as they did in the
//! replaced code.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The hard-coded cache settings of the rebuild.
#[derive(Debug, Clone, Copy)]
pub struct CacheSettings {
    /// How long a decision stays in the cache.
    pub ttl: Duration,
    /// The entry bound; inserting into a full cache drops the oldest entry.
    pub max_entries: usize,
}

impl Default for CacheSettings {
    fn default() -> Self {
        // The replaced code base's defaults: 1 hour TTL, 128 MiB capacity —
        // the rebuild bounds entries instead of bytes.
        CacheSettings {
            ttl: Duration::from_secs(3_600),
            max_entries: 1_024,
        }
    }
}

struct Entry {
    value: String,
    inserted_at: Instant,
}

/// A TTL cache of serialized decisions.
pub struct DecisionCache {
    settings: CacheSettings,
    entries: Mutex<HashMap<String, Entry>>,
}

impl DecisionCache {
    #[must_use]
    pub fn new(settings: CacheSettings) -> Self {
        DecisionCache {
            settings,
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Returns the cached value for `key`, or `None` when absent or expired.
    pub fn get(&self, key: &str) -> Option<String> {
        let mut entries = self.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Entry { value, inserted_at } = entries.get(key)?;
        if inserted_at.elapsed() > self.settings.ttl {
            entries.remove(key);
            return None;
        }
        Some(value.clone())
    }

    /// Stores a value, evicting expired entries first and then the oldest
    /// entry while the cache is over its bound.
    pub fn insert(&self, key: String, value: String) {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entries.retain(|_, entry| entry.inserted_at.elapsed() <= self.settings.ttl);
        while entries.len() >= self.settings.max_entries {
            let Some(oldest) = entries
                .iter()
                .min_by_key(|(_, entry)| entry.inserted_at)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            entries.remove(&oldest);
        }
        entries.insert(key, Entry { value, inserted_at: Instant::now() });
    }

    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The cache key of one decision: a kind tag plus a hash of the exact OPA
/// input (query, `stale_seconds`, `use_debugger`), so an entry computed
/// under one staleness condition never serves another. `std`'s `SipHash` with
/// fixed keys is deterministic across restarts; the entry bound keeps a
/// collision's blast radius at one stale decision.
pub(crate) fn cache_key(kind: &str, payload: &serde_json::Value) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    kind.hash(&mut hasher);
    payload.to_string().hash(&mut hasher);
    format!("opa:{kind}:{:016x}", hasher.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn value(n: u64) -> serde_json::Value {
        serde_json::json!({ "allow": n.is_multiple_of(2) })
    }

    #[test]
    fn a_hit_returns_the_stored_value_until_the_ttl_expires() {
        let cache = DecisionCache::new(CacheSettings { ttl: Duration::from_millis(20), max_entries: 8 });
        let key = cache_key("allowed", &value(1));
        assert!(cache.get(&key).is_none());
        cache.insert(key.clone(), value(1).to_string());
        assert_eq!(cache.get(&key).as_deref(), Some(value(1).to_string().as_str()));
        std::thread::sleep(Duration::from_millis(30));
        assert!(cache.get(&key).is_none());
    }

    #[test]
    fn the_entry_bound_evicts_the_oldest_entry() {
        let cache = DecisionCache::new(CacheSettings { ttl: Duration::from_secs(60), max_entries: 2 });
        // Distinct payloads: equal JSON would share one key.
        let first = cache_key("allowed", &json!({"n": 1}));
        let second = cache_key("allowed", &json!({"n": 2}));
        let third = cache_key("allowed", &json!({"n": 3}));
        cache.insert(first.clone(), value(1).to_string());
        std::thread::sleep(Duration::from_millis(5));
        cache.insert(second, value(2).to_string());
        cache.insert(third.clone(), value(3).to_string());
        assert!(cache.get(&first).is_none());
        assert_eq!(cache.len(), 2);
        assert!(cache.get(&third).is_some());
    }

    #[test]
    fn different_kinds_or_payloads_never_share_a_key() {
        let base = cache_key("allowed", &value(1));
        let other_kind = cache_key("user_permissions", &value(1));
        let other_payload = cache_key("allowed", &value(2));
        assert_ne!(base, other_kind);
        assert_ne!(base, other_payload);
    }
}
