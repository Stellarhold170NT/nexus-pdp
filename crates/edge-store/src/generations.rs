//! The generation layout of the embedded database (ADR-006): every
//! snapshot materializes into its own directory under
//! `EDGE_DB_PATH/gens`, the `ACTIVE` marker alone names the generation
//! that serves, and the swap is one atomic marker write. The snapshot
//! payload itself is a JSON array of records with versions, applied with
//! the convergent merge of the live path.

use std::io::Write;
use std::path::Path;

use edge_sync::coldstart::SnapshotEnvelope;
use edge_sync::types::SyncError;

use crate::markers::{generation_path, sync_dir, Identity};
use crate::records::SnapshotRecord;

/// The position file of a generation: the stream position the imported
/// database covers.
pub const POSITION_FILE: &str = "position";
/// The bundle file of a generation (CONTRACT §8: the snapshot carries the
/// Rego bundle beside the data).
pub const BUNDLE_FILE: &str = "bundle";
/// The schema file of a generation (CONTRACT §8: the snapshot carries the
/// policy schema beside the data).
pub const SCHEMA_FILE: &str = "schema";

/// Parses the assembled snapshot database payload. Anything that is not a
/// JSON array of records refuses the snapshot: no serving from a partial
/// data set (CONTRACT §8).
///
/// # Errors
/// Returns [`SyncError::Snapshot`] when the payload is not a JSON array
/// of records.
pub fn parse_database_payload(payload: &[u8]) -> Result<Vec<SnapshotRecord>, SyncError> {
    serde_json::from_slice(payload)
        .map_err(|e| SyncError::Snapshot(format!("the snapshot database payload is malformed: {e}")))
}

/// Writes the files a generation carries beside its database: the stream
/// position, the Rego bundle, and the policy schema. The position goes
/// last, since a generation without it does not open, and everything is on
/// disk on return: the swap makes this the only copy.
///
/// # Errors
/// Returns [`SyncError::Snapshot`] when the schema does not serialize and
/// [`SyncError::Io`] when a sidecar file does not write.
pub fn write_sidecar_files(
    generation_dir: &Path,
    envelope: &SnapshotEnvelope,
) -> Result<(), SyncError> {
    write_durable(&generation_dir.join(BUNDLE_FILE), &envelope.bundle)
        .map_err(sidecar("the bundle file", generation_dir))?;
    let schema = serde_json::to_vec(&envelope.schema)
        .map_err(|e| SyncError::Snapshot(format!("the snapshot schema: {e}")))?;
    write_durable(&generation_dir.join(SCHEMA_FILE), &schema)
        .map_err(sidecar("the schema file", generation_dir))?;
    write_durable(
        &generation_dir.join(POSITION_FILE),
        envelope.position.to_string().as_bytes(),
    )
    .map_err(sidecar("the position file", generation_dir))?;
    sync_dir(generation_dir)
        .and_then(|()| generation_dir.parent().map_or(Ok(()), sync_dir))
        .map_err(sidecar("the directory entries", generation_dir))
}

fn write_durable(path: &Path, payload: &[u8]) -> std::io::Result<()> {
    let mut file = std::fs::File::create(path)?;
    file.write_all(payload)?;
    file.sync_all()
}

/// The stream position a generation directory covers.
///
/// # Errors
/// Returns [`SyncError::Io`] when the position file does not read and
/// [`SyncError::Snapshot`] when its contents do not parse.
pub fn read_position(generation_dir: &Path) -> Result<u64, SyncError> {
    let raw = std::fs::read_to_string(generation_dir.join(POSITION_FILE)).map_err(|e| {
        SyncError::Io(format!(
            "the position file at {}: {e}",
            generation_dir.join(POSITION_FILE).display()
        ))
    })?;
    raw.trim()
        .parse::<u64>()
        .map_err(|e| SyncError::Snapshot(format!("the position file is malformed: {e}")))
}

/// The volume headroom probe of the rebuild orchestrator (CONTRACT §8):
/// the bytes free on the volume holding the database directory.
///
/// # Errors
/// Returns [`SyncError::Io`] when no existing ancestor resolves or the
/// volume does not report its free space.
pub fn free_bytes(db_path: &Path) -> Result<u64, SyncError> {
    let probe = if db_path.is_dir() {
        db_path.to_path_buf()
    } else {
        // The root may not exist yet before the first generation lands;
        // statvfs answers for the nearest existing ancestor, which is the
        // volume the directory will be created on.
        let mut probe = db_path.to_path_buf();
        while !probe.is_dir() {
            match probe.parent() {
                Some(parent) => probe = parent.to_path_buf(),
                None => {
                    return Err(SyncError::Io(format!(
                        "no existing ancestor of {}",
                        db_path.display()
                    )))
                }
            }
        }
        probe
    };
    #[cfg(unix)]
    {
        let c_path = std::ffi::CString::new(probe.to_string_lossy().as_bytes())
            .map_err(|_| SyncError::Io(format!("the path {} is not a C string", probe.display())))?;
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: `statvfs` fills the caller-provided storage; `c_path` is a
        // valid NUL-terminated string for the duration of the call.
        let rc = unsafe { libc::statvfs(c_path.as_ptr(), &raw mut stat) };
        if rc != 0 {
            return Err(SyncError::Io(format!(
                "the volume of {} did not report its free space",
                probe.display()
            )));
        }
        Ok(stat.f_bavail * stat.f_frsize)
    }
    #[cfg(not(unix))]
    {
        Err(SyncError::Io(format!(
            "free space probe for {} is only supported on Unix volumes",
            probe.display()
        )))
    }
}

/// The fresh generation name: sortable, unique per process.
pub fn next_generation_name(counter: &std::sync::atomic::AtomicU64) -> String {
    let n = counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!(
        "gen-{}-{n}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis())
    )
}

/// Verifies the generation directory of a swap exists before the `ACTIVE`
/// marker names it.
///
/// # Errors
/// Returns [`SyncError::Apply`] when the generation directory is missing.
pub fn generation_ready(db_path: &Path, generation: &str) -> Result<(), SyncError> {
    let dir = generation_path(db_path, generation);
    if dir.is_dir() {
        Ok(())
    } else {
        Err(SyncError::Apply(format!(
            "generation {generation} was never built: {} is missing",
            dir.display()
        )))
    }
}

/// A marker identity for stores that serve one environment and account.
#[must_use]
pub fn marker_of(identity: &Identity, generation: &str, position: u64) -> edge_sync::offline::ActiveMarker {
    edge_sync::offline::ActiveMarker {
        environment: identity.environment.clone(),
        account: identity.account.clone(),
        generation: generation.to_string(),
        position,
    }
}

fn sidecar<'a>(what: &'a str, dir: &'a Path) -> impl Fn(std::io::Error) -> SyncError + 'a {
    move |e| SyncError::Io(format!("{what} in {}: {e}", dir.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::temp_root;

    fn envelope(position: u64, database: Vec<u8>) -> SnapshotEnvelope {
        SnapshotEnvelope {
            position,
            bundle: b"bundle".to_vec(),
            schema: serde_json::json!({"actor": {"name": "string"}}),
            database,
        }
    }

    #[test]
    fn parses_a_record_array_and_refuses_other_payloads() {
        let records = vec![SnapshotRecord {
            record: "actor:1".into(),
            version: 10,
            value: Some(serde_json::json!({"name": "a"})),
            deleted: false,
        }];
        let payload = serde_json::to_vec(&records).unwrap();
        let parsed = parse_database_payload(&payload).unwrap();
        assert_eq!(parsed, records);

        assert!(parse_database_payload(b"{}").is_err());
        assert!(parse_database_payload(b"not json").is_err());
        let non_records: Vec<serde_json::Value> = vec![serde_json::json!({"nope": 1})];
        let bad = serde_json::to_vec(&non_records).unwrap();
        assert!(parse_database_payload(&bad).is_err());
    }

    #[test]
    fn sidecar_files_round_trip_through_the_position_read() {
        let root = temp_root("sidecars");
        let dir = root.join("gen-1");
        std::fs::create_dir_all(&dir).unwrap();
        write_sidecar_files(&dir, &envelope(33, b"records".to_vec())).unwrap();
        assert_eq!(read_position(&dir).unwrap(), 33);
        assert_eq!(
            std::fs::read(dir.join(BUNDLE_FILE)).unwrap(),
            b"bundle".to_vec()
        );
        assert!(dir.join(SCHEMA_FILE).is_file());
    }

    #[cfg(unix)]
    #[test]
    fn free_bytes_answers_for_the_volume_of_an_existing_directory() {
        let root = temp_root("free-bytes");
        std::fs::create_dir_all(&root).unwrap();
        let free = free_bytes(&root).unwrap();
        // Any mounted volume on the test box holds more than 4 KiB.
        assert!(free > 4096, "free bytes {free}");
        // A missing path resolves to its nearest existing ancestor.
        let missing = root.join("never-created/deeper");
        assert!(free_bytes(&missing).is_ok());
    }

    #[test]
    fn generation_names_advance_within_a_process() {
        let counter = std::sync::atomic::AtomicU64::new(0);
        let first = next_generation_name(&counter);
        let second = next_generation_name(&counter);
        assert_ne!(first, second);
        assert!(first.starts_with("gen-"));
    }

    #[test]
    fn a_swap_refuses_a_directory_that_was_never_built() {
        let root = temp_root("swap-refusal");
        std::fs::create_dir_all(&root).unwrap();
        assert!(generation_ready(&root, "gen-missing").is_err());
        std::fs::create_dir_all(generation_path(&root, "gen-ok")).unwrap();
        assert!(generation_ready(&root, "gen-ok").is_ok());
    }
}
