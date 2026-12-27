//! The `ACTIVE` and `FRESH` markers of `EDGE_DB_PATH` (CONTRACT §7.3) and
//! the generation layout of the embedded database (ADR-006: only this
//! crate builds database directories).
//!
//! Both markers are written atomically: the JSON lands in a temporary file
//! in the same directory and is renamed over the target, so a reader never
//! observes a partial marker and a crash never leaves the directory
//! pointing at a half-written state.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use edge_sync::offline::{ActiveMarker, FreshMarker};
use edge_sync::types::SyncError;

/// The generation directories under `EDGE_DB_PATH`.
pub const GENERATIONS_DIR: &str = "gens";

/// The identity a marker names: the environment and account this PDP is
/// provisioned for (CONTRACT §7.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub environment: String,
    pub account: String,
}

impl Identity {
    pub fn new(environment: impl Into<String>, account: impl Into<String>) -> Self {
        Identity {
            environment: environment.into(),
            account: account.into(),
        }
    }
}

/// The path of one generation directory under the database root.
#[must_use]
pub fn generation_path(db_path: &Path, generation: &str) -> PathBuf {
    db_path.join(GENERATIONS_DIR).join(generation)
}

/// The `ACTIVE` marker path in the database root.
#[must_use]
pub fn active_path(db_path: &Path) -> PathBuf {
    db_path.join("ACTIVE")
}

/// The `FRESH` marker path in the database root.
#[must_use]
pub fn fresh_path(db_path: &Path) -> PathBuf {
    db_path.join("FRESH")
}

/// The lock file of the database root. Its content means nothing and the
/// file stays; only the lock a live process holds on it counts.
const VOLUME_LOCK: &str = "LOCK";
/// The pause between two attempts on a locked root.
const LOCK_RETRY_PAUSE: Duration = Duration::from_millis(25);

/// Locks the database root for one store and waits up to `wait` for a
/// predecessor that is still closing. Every generation has a lock of its
/// own, but a store changes generations while it lives; this lock is what
/// keeps a second store off the volume throughout. The operating system
/// releases it when the holder ends in any way.
///
/// # Errors
/// Returns [`SyncError::Io`] when the lock file does not open or lock,
/// and [`SyncError::Apply`] when the root stayed locked.
pub(crate) async fn lock_volume(
    db_path: &Path,
    wait: Duration,
) -> Result<std::fs::File, SyncError> {
    let path = db_path.join(VOLUME_LOCK);
    let failed = |e: std::io::Error| SyncError::Io(format!("the volume lock {}: {e}", path.display()));
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(failed)?;
    let started = Instant::now();
    let mut waiting = false;
    loop {
        match lock.try_lock() {
            Ok(()) => return Ok(lock),
            Err(std::fs::TryLockError::WouldBlock) => {}
            Err(std::fs::TryLockError::Error(e)) => return Err(failed(e)),
        }
        if started.elapsed() >= wait {
            let serves = read_active(db_path)
                .ok()
                .flatten()
                .map_or_else(String::new, |marker| {
                    format!(" and serves generation {}", marker.generation)
                });
            return Err(SyncError::Apply(format!(
                "the database root {} did not open: another live process holds it{serves}, and \
                 did not release it within {wait:?}; one process at a time may use a data \
                 directory",
                db_path.display()
            )));
        }
        if !waiting {
            waiting = true;
            tracing::warn!(
                path = %db_path.display(),
                wait_secs = wait.as_secs(),
                "the database root is in use; waiting for its release"
            );
        }
        tokio::time::sleep(LOCK_RETRY_PAUSE).await;
    }
}

/// Makes the entries of a directory survive a power loss: the files
/// created in it, renamed into it or removed from it.
///
/// # Errors
/// Returns the error of the directory open or of the sync.
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

/// Writes `payload` over `path` atomically: same-directory temporary file,
/// rename over the target.
fn write_atomic(path: &Path, payload: &[u8]) -> Result<(), SyncError> {
    let parent = path.parent().ok_or_else(|| {
        SyncError::Io(format!("marker path {} has no parent", path.display()))
    })?;
    std::fs::create_dir_all(parent).map_err(|e| {
        SyncError::Io(format!("marker directory {}: {e}", parent.display()))
    })?;
    let tmp = tempfile_name(parent);
    {
        let mut file = std::fs::File::create(&tmp)
            .map_err(|e| SyncError::Io(format!("temporary marker {}: {e}", tmp.display())))?;
        file.write_all(payload)
            .map_err(|e| SyncError::Io(format!("temporary marker {}: {e}", tmp.display())))?;
        file.sync_all()
            .map_err(|e| SyncError::Io(format!("temporary marker {}: {e}", tmp.display())))?;
    }
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        SyncError::Io(format!("marker rename onto {}: {e}", path.display()))
    })
}

/// A unique temporary name inside `parent`; the process id and a counter
/// keep concurrent writers apart.
fn tempfile_name(parent: &Path) -> PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    parent.join(format!(
        ".marker.tmp.{}.{n}",
        std::process::id()
    ))
}

/// Writes the `ACTIVE` marker atomically (CONTRACT §7.3).
///
/// # Errors
/// Returns [`SyncError::Io`] when the marker does not serialize or the
/// atomic write fails.
pub fn write_active(db_path: &Path, marker: &ActiveMarker) -> Result<(), SyncError> {
    let raw = serde_json::to_vec_pretty(marker)
        .map_err(|e| SyncError::Io(format!("active marker: {e}")))?;
    write_atomic(&active_path(db_path), &raw)
}

/// Reads the `ACTIVE` marker; `None` when the database root has none yet
/// (first boot), an error when one exists but is malformed (a malformed
/// marker must not silently authorize anything).
///
/// # Errors
/// Returns [`SyncError::Io`] when a marker exists but is malformed or
/// unreadable.
pub fn read_active(db_path: &Path) -> Result<Option<ActiveMarker>, SyncError> {
    match std::fs::read_to_string(active_path(db_path)) {
        Ok(raw) => serde_json::from_str(&raw)
            .map(Some)
            .map_err(|e| SyncError::Io(format!("active marker is malformed: {e}"))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(SyncError::Io(format!(
            "active marker at {}: {e}",
            active_path(db_path).display()
        ))),
    }
}

/// Writes the `FRESH` marker atomically; the ticker below drives it every
/// 30 seconds while the PDP serves and is current (CONTRACT §7.3).
///
/// # Errors
/// Returns [`SyncError::Io`] when the marker does not serialize or the
/// atomic write fails.
pub fn write_fresh(db_path: &Path, identity: &Identity, now_millis: i64) -> Result<(), SyncError> {
    let marker = FreshMarker {
        environment: identity.environment.clone(),
        account: identity.account.clone(),
        at_millis: now_millis,
    };
    let raw = serde_json::to_vec_pretty(&marker)
        .map_err(|e| SyncError::Io(format!("fresh marker: {e}")))?;
    write_atomic(&fresh_path(db_path), &raw)
}

/// Reads the `FRESH` marker; `None` when absent.
///
/// # Errors
/// Returns [`SyncError::Io`] when a marker exists but is malformed or
/// unreadable.
pub fn read_fresh(db_path: &Path) -> Result<Option<FreshMarker>, SyncError> {
    match std::fs::read_to_string(fresh_path(db_path)) {
        Ok(raw) => serde_json::from_str(&raw)
            .map(Some)
            .map_err(|e| SyncError::Io(format!("fresh marker is malformed: {e}"))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(SyncError::Io(format!(
            "fresh marker at {}: {e}",
            fresh_path(db_path).display()
        ))),
    }
}

/// Removes every generation directory except the active one. Best effort:
/// a leftover directory from a crashed swap only wastes volume, it never
/// misleads serving, because the `ACTIVE` marker alone names what serves.
///
/// # Errors
/// Returns [`SyncError::Io`] when the generation directory does not scan,
/// or when the marker that names `keep` cannot be made durable first: a
/// power loss could then bring back a marker whose directory is gone.
pub fn cleanup_generations(db_path: &Path, keep: &str) -> Result<u64, SyncError> {
    let gens = db_path.join(GENERATIONS_DIR);
    let mut removed = 0;
    let entries = match std::fs::read_dir(&gens) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => {
            return Err(SyncError::Io(format!(
                "generation directory {}: {e}",
                gens.display()
            )))
        }
    };
    sync_dir(db_path)
        .map_err(|e| SyncError::Io(format!("database root {}: {e}", db_path.display())))?;
    for entry in entries {
        let entry = entry
            .map_err(|e| SyncError::Io(format!("generation scan: {e}")))?;
        let name = entry.file_name();
        if name.to_string_lossy() == keep {
            continue;
        }
        if entry.file_type().map_err(|e| SyncError::Io(format!("generation scan: {e}")))?.is_dir()
        {
            if let Err(e) = std::fs::remove_dir_all(entry.path()) {
                tracing::debug!(
                    generation = %name.to_string_lossy(),
                    error = %e,
                    "a stale generation directory survived cleanup"
                );
                continue;
            }
            removed += 1;
        }
    }
    Ok(removed)
}

/// One tick of the freshness ticker: writes the `FRESH` marker while the
/// PDP is current, leaves it untouched inside a stale episode (a marker
/// timestamp of a stale PDP must not extend the offline budget of
/// CONTRACT §7.3).
///
/// # Errors
/// Returns the error of the [`write_fresh`] call when the marker write
/// fails.
pub fn tick_fresh(
    db_path: &Path,
    identity: &Identity,
    current: bool,
    now_millis: i64,
) -> Result<bool, SyncError> {
    if !current {
        return Ok(false);
    }
    write_fresh(db_path, identity, now_millis)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::temp_root;

    #[test]
    fn active_marker_round_trips_atomically() {
        let root = temp_root("active-round-trip");
        std::fs::create_dir_all(&root).unwrap();
        let marker = ActiveMarker {
            environment: "env-1".into(),
            account: "acc-1".into(),
            generation: "gen-1".into(),
            position: 41,
        };
        write_active(&root, &marker).unwrap();
        assert_eq!(read_active(&root).unwrap(), Some(marker));
    }

    #[test]
    fn missing_active_marker_is_none_not_an_error() {
        let root = temp_root("active-missing");
        std::fs::create_dir_all(&root).unwrap();
        assert!(read_active(&root).unwrap().is_none());
    }

    #[test]
    fn malformed_active_marker_is_an_error() {
        let root = temp_root("active-malformed");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(active_path(&root), b"{ not json").unwrap();
        assert!(read_active(&root).is_err());
    }

    #[test]
    fn fresh_marker_round_trips_and_tick_respects_the_stale_episode() {
        let root = temp_root("fresh-tick");
        std::fs::create_dir_all(&root).unwrap();
        let identity = Identity::new("env-1", "acc-1");
        assert!(tick_fresh(&root, &identity, true, 1_000).unwrap());
        let marker = read_fresh(&root).unwrap().unwrap();
        assert_eq!(marker.at_millis, 1_000);
        assert_eq!(marker.environment, "env-1");
        // Inside a stale episode the marker keeps its old timestamp.
        assert!(!tick_fresh(&root, &identity, false, 5_000).unwrap());
        assert_eq!(read_fresh(&root).unwrap().unwrap().at_millis, 1_000);
    }

    #[test]
    fn cleanup_keeps_only_the_active_generation() {
        let root = temp_root("cleanup");
        for gen in ["gen-1", "gen-2", "gen-3"] {
            std::fs::create_dir_all(generation_path(&root, gen)).unwrap();
        }
        let removed = cleanup_generations(&root, "gen-2").unwrap();
        assert_eq!(removed, 2);
        assert!(generation_path(&root, "gen-2").is_dir());
        assert!(!generation_path(&root, "gen-1").exists());
        assert!(!generation_path(&root, "gen-3").exists());
    }
}
