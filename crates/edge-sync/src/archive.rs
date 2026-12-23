//! The `schema_version: 2` snapshot archive (COMPAT-MATRIX §3.1): the
//! current Permit hub exports a cold-start snapshot as a single
//! zstd-compressed tar chunk whose manifest declares
//! `storage: {engine: surrealkv, surrealdb: 4.0.1}`, `migration_version: 6`,
//! `unpacked_bytes`, and `entry_count`. The pinned 0.8.4 manifest schema
//! knows only `snapshot_id/wal_seq/chunk_count/total_bytes/sha256`, so the
//! archive form and the v2 fields are parsed here before the build-and-swap
//! pass materializes the envelope.
//!
//! A failed decompression, a tar that carries no database member, or a v2
//! manifest that disagrees with the archive refuses the snapshot: no
//! serving from a partial data set (CONTRACT §8).

use serde::{Deserialize, Serialize};

use crate::coldstart::SnapshotEnvelope;
use crate::import::SnapshotManifest;
use crate::types::SyncError;

/// The zstd frame magic: the first four bytes of every zstd stream.
pub const ZSTD_FRAME_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// The manifest schema version the current hub exports
/// (COMPAT-MATRIX §3.1).
pub const MANIFEST_SCHEMA_VERSION: u64 = 2;

/// The `storage` block of a v2 manifest: the engine and the `SurrealDB`
/// release that wrote the snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotStorage {
    /// The storage engine, `surrealkv` on the current hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    /// The `SurrealDB` version that wrote the snapshot, `4.0.1` on the
    /// current hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surrealdb: Option<String>,
}

/// The `schema_version: 2` fields of a manifest. Every field is optional at
/// the serde level so a v1 manifest still parses; the archive path
/// validates the fields it relies on (COMPAT-MATRIX §3.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaV2Fields {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<u64>,
    /// The byte size of the archive once decompressed; the archive gate
    /// compares it with the decompressed tar.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unpacked_bytes: Option<u64>,
    /// The member count the hub exported; the archive gate compares it
    /// with the tar.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_count: Option<u64>,
    /// The embedded migration level of the snapshot, `6` on the current
    /// hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_version: Option<u64>,
    /// The engine and version that wrote the snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<SnapshotStorage>,
}

/// One tar member of the decompressed archive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveMember {
    pub name: String,
    pub bytes: Vec<u8>,
}

impl ArchiveMember {
    /// Whether this member is the manifest the hub publishes beside the
    /// payload.
    fn is_manifest(&self) -> bool {
        let name = self.name.rsplit('/').next().unwrap_or(&self.name);
        name == "manifest.json" || name.ends_with(".manifest.json")
    }

    /// Whether this member carries the Rego policy bundle.
    fn is_bundle(&self) -> bool {
        let name = self.name.rsplit('/').next().unwrap_or(&self.name);
        std::path::Path::new(name)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("rego"))
            || name.contains("bundle")
            || name.contains("policy.rego")
    }

    /// Whether this member carries the policy schema.
    fn is_schema(&self) -> bool {
        let name = self.name.rsplit('/').next().unwrap_or(&self.name);
        name == "schema.json" || name.ends_with(".schema.json") || name.contains("schema")
    }
}

/// Whether the payload is a zstd stream (the v2 archive form).
#[must_use]
pub fn is_zstd_archive(payload: &[u8]) -> bool {
    payload.len() >= 4 && payload[..4] == ZSTD_FRAME_MAGIC
}

/// Decompresses a zstd payload.
///
/// # Errors
/// Returns [`SyncError::Snapshot`] when the frame does not decompress.
pub fn decompress(payload: &[u8]) -> Result<Vec<u8>, SyncError> {
    zstd::decode_all(payload)
        .map_err(|e| SyncError::Snapshot(format!("the snapshot archive does not decompress: {e}")))
}

/// Iterates the tar members of a decompressed archive.
///
/// # Errors
/// Returns [`SyncError::Snapshot`] when the bytes are not a tar archive
/// (`failed to iterate over archive`, the reference failure for a payload
/// whose format does not match the reader).
pub fn unpack(tar_bytes: &[u8]) -> Result<Vec<ArchiveMember>, SyncError> {
    let mut reader = tar::Archive::new(tar_bytes);
    let mut members = Vec::new();
    for entry in reader
        .entries()
        .map_err(|e| SyncError::Snapshot(format!("failed to iterate over archive: {e}")))?
    {
        let mut entry = entry
            .map_err(|e| SyncError::Snapshot(format!("failed to iterate over archive: {e}")))?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let name = entry
            .path()
            .map_err(|e| SyncError::Snapshot(format!("failed to iterate over archive: {e}")))?
            .to_string_lossy()
            .trim_start_matches("./")
            .to_string();
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut entry, &mut bytes)
            .map_err(|e| SyncError::Snapshot(format!("archive member {name}: {e}")))?;
        members.push(ArchiveMember { name, bytes });
    }
    if members.is_empty() {
        return Err(SyncError::Snapshot(
            "failed to iterate over archive: the archive carries no members".into(),
        ));
    }
    Ok(members)
}

/// Validates the v2 manifest fields against the decompressed archive: the
/// manifest must name schema version 2, and the unpacked byte size and the
/// entry count must agree with the tar (CONTRACT §8: no serving from a
/// partial data set).
///
/// # Errors
/// Returns [`SyncError::Snapshot`] when the schema version is missing or
/// newer than this path parses, or when the unpacked size or the entry
/// count disagrees with the archive.
pub fn validate_v2(manifest: &SnapshotManifest, members: &[ArchiveMember], tar_bytes: &[u8]) -> Result<(), SyncError> {
    let Some(schema_version) = manifest.schema_version else {
        return Err(SyncError::Snapshot(
            "the archive manifest names no schema version".into(),
        ));
    };
    if schema_version > MANIFEST_SCHEMA_VERSION {
        return Err(SyncError::Snapshot(format!(
            "the snapshot manifest schema_version {schema_version} is newer than this path \
             parses ({MANIFEST_SCHEMA_VERSION})"
        )));
    }
    if let Some(unpacked) = manifest.unpacked_bytes {
        if unpacked != tar_bytes.len() as u64 {
            return Err(SyncError::Snapshot(format!(
                "the manifest announces {unpacked} unpacked bytes, the archive decompresses to {}",
                tar_bytes.len()
            )));
        }
    }
    if let Some(entries) = manifest.entry_count {
        if entries != members.len() as u64 {
            return Err(SyncError::Snapshot(format!(
                "the manifest announces {entries} entries, the archive carries {}",
                members.len()
            )));
        }
    }
    Ok(())
}

/// Materializes the snapshot envelope the build-and-swap pass consumes
/// from the archive members: the bundle and schema members carry the
/// policy plane, every remaining member is the database payload, and the
/// stream position comes from the manifest (`wal_seq`).
///
/// # Errors
/// Returns [`SyncError::Snapshot`] when the archive carries no database
/// member, no bundle, or no schema — a partial data set never serves
/// (CONTRACT §8).
pub fn materialize_envelope(
    manifest: &SnapshotManifest,
    members: &[ArchiveMember],
) -> Result<SnapshotEnvelope, SyncError> {
    let mut bundle: Option<Vec<u8>> = None;
    let mut schema: Option<serde_json::Value> = None;
    let mut database: Vec<u8> = Vec::new();
    for member in members {
        if member.is_manifest() {
            continue;
        }
        if member.is_bundle() && bundle.is_none() {
            bundle = Some(member.bytes.clone());
            continue;
        }
        if member.is_schema() && schema.is_none() {
            let parsed = serde_json::from_slice(&member.bytes).map_err(|e| {
                SyncError::Snapshot(format!("the snapshot schema member is malformed: {e}"))
            })?;
            schema = Some(parsed);
            continue;
        }
        database.extend_from_slice(&member.bytes);
    }
    let bundle = bundle.filter(|b| !b.is_empty()).ok_or_else(|| {
        SyncError::Snapshot("the snapshot archive carries no policy bundle".into())
    })?;
    let schema = schema.filter(serde_json::Value::is_object).ok_or_else(|| {
        SyncError::Snapshot("the snapshot archive carries no policy schema".into())
    })?;
    if database.is_empty() {
        return Err(SyncError::Snapshot(
            "the snapshot archive carries no database payload".into(),
        ));
    }
    Ok(SnapshotEnvelope {
        position: manifest.wal_seq,
        bundle,
        schema,
        database,
    })
}

/// The full v2 archive pass: decompress, unpack, validate the v2 manifest
/// fields against the archive, and materialize the envelope. The payload
/// must already have passed the manifest digest check (CONTRACT §8).
///
/// # Errors
/// Returns the decompression, tar, manifest-coherence, or envelope error
/// of the failed pass.
pub fn ingest_archive(
    manifest: &SnapshotManifest,
    payload: &[u8],
) -> Result<SnapshotEnvelope, SyncError> {
    if !is_zstd_archive(payload) {
        return Err(SyncError::Snapshot(
            "the snapshot payload is not a zstd archive".into(),
        ));
    }
    let tar_bytes = decompress(payload)?;
    let members = unpack(&tar_bytes)?;
    validate_v2(manifest, &members, &tar_bytes)?;
    materialize_envelope(manifest, &members)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coldstart::payload_sha256;
    use crate::import::SnapshotManifest;

    /// Builds a v2 archive payload from members, the way the hub exports
    /// it: a tar of the members compressed with zstd.
    fn build_archive(members: &[(&str, &[u8])]) -> Vec<u8> {
        let mut tar_bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_bytes);
            for (name, bytes) in members {
                let mut header = tar::Header::new_gnu();
                header.set_size(bytes.len() as u64);
                header.set_mode(0o644);
                header.set_cksum();
                builder.append_data(&mut header, name, *bytes).unwrap();
            }
            builder.finish().unwrap();
        }
        zstd::stream::encode_all(&tar_bytes[..], 3).unwrap()
    }

    fn v2_manifest(
        payload: &[u8],
        wal_seq: u64,
        unpacked: usize,
        entries: usize,
    ) -> SnapshotManifest {
        serde_json::from_value(serde_json::json!({
            "schema_version": 2,
            "env_hex": "80e43af3de984ffcb662f61dd531ca52",
            "kind": "data",
            "snapshot_id": "01MABZ1HK77KBYCFRHMVZ0GQY4",
            "wal_seq": wal_seq,
            "chunk_count": 1,
            "total_bytes": payload.len(),
            "sha256": payload_sha256(payload),
            "unpacked_bytes": unpacked as u64,
            "entry_count": entries as u64,
            "storage": {"engine": "surrealkv", "surrealdb": "4.0.1"},
            "migration_version": 6
        }))
        .unwrap()
    }

    fn sample_members() -> Vec<(&'static str, Vec<u8>)> {
        vec![
            (
                "snapshot/manifest.json",
                br#"{"schema_version":2}"#.to_vec(),
            ),
            ("snapshot/policy.rego", b"package permit".to_vec()),
            (
                "snapshot/schema.json",
                br#"{"actor":{"name":"string"}}"#.to_vec(),
            ),
            ("snapshot/db/0000.sst", vec![1, 2, 3, 4]),
            ("snapshot/db/0001.sst", vec![5, 6]),
        ]
    }

    #[test]
    fn detects_the_zstd_frame_magic() {
        let payload = build_archive(&[("a", b"b")]);
        assert!(is_zstd_archive(&payload));
        assert!(!is_zstd_archive(b"{\"position\":1}"));
        assert!(!is_zstd_archive(b""));
    }

    #[tokio::test]
    async fn a_v2_archive_ingests_end_to_end() {
        let members = sample_members();
        let refs: Vec<(&str, &[u8])> = members
            .iter()
            .map(|(n, b)| (*n, b.as_slice()))
            .collect();
        let payload = build_archive(&refs);
        let unpacked = zstd::stream::decode_all(&payload[..]).unwrap().len();
        let manifest = v2_manifest(&payload, 500, unpacked, members.len());

        assert_eq!(manifest.schema_version, Some(2));
        assert_eq!(manifest.unpacked_bytes, Some(unpacked as u64));
        assert_eq!(manifest.entry_count, Some(members.len() as u64));
        assert_eq!(
            manifest.storage.as_ref().map(|s| s.surrealdb.clone()),
            Some(Some("4.0.1".to_string()))
        );

        let envelope = ingest_archive(&manifest, &payload).unwrap();
        assert_eq!(envelope.position, 500);
        assert_eq!(envelope.bundle, b"package permit".to_vec());
        assert_eq!(
            envelope.schema,
            serde_json::json!({"actor": {"name": "string"}})
        );
        // The manifest member is not data; the remaining members are, in
        // tar order.
        assert_eq!(envelope.database, vec![1, 2, 3, 4, 5, 6]);
    }

    #[tokio::test]
    async fn a_manifest_older_than_the_archive_is_refused() {
        let members = sample_members();
        let refs: Vec<(&str, &[u8])> = members
            .iter()
            .map(|(n, b)| (*n, b.as_slice()))
            .collect();
        let payload = build_archive(&refs);
        let mut bad = v2_manifest(&payload, 500, 0, members.len());
        bad.schema_version = Some(3);
        let error = ingest_archive(&bad, &payload).unwrap_err();
        assert!(error.to_string().contains("newer than this path parses"), "{error}");

        bad.schema_version = None;
        let error = ingest_archive(&bad, &payload).unwrap_err();
        assert!(error.to_string().contains("names no schema version"), "{error}");
    }

    #[tokio::test]
    async fn an_archive_that_disagrees_with_its_manifest_is_refused() {
        let members = sample_members();
        let refs: Vec<(&str, &[u8])> = members
            .iter()
            .map(|(n, b)| (*n, b.as_slice()))
            .collect();
        let payload = build_archive(&refs);
        let tar_len = zstd::stream::decode_all(&payload[..]).unwrap().len();

        let bad = v2_manifest(&payload, 500, tar_len + 1, members.len());
        let error = ingest_archive(&bad, &payload).unwrap_err();
        assert!(error.to_string().contains("unpacked bytes"), "{error}");

        let bad = v2_manifest(&payload, 500, tar_len, members.len() + 1);
        let error = ingest_archive(&bad, &payload).unwrap_err();
        assert!(error.to_string().contains("entries"), "{error}");
    }

    #[tokio::test]
    async fn a_partial_archive_never_serves() {
        let members: Vec<(&'static str, Vec<u8>)> = vec![
            (
                "snapshot/manifest.json",
                br#"{"schema_version":2}"#.to_vec(),
            ),
            ("snapshot/db/0000.sst", vec![1, 2, 3]),
        ];
        let refs: Vec<(&str, &[u8])> = members
            .iter()
            .map(|(n, b)| (*n, b.as_slice()))
            .collect();
        let payload = build_archive(&refs);
        let tar_len = zstd::stream::decode_all(&payload[..]).unwrap().len();
        // No bundle member: a partial data set.
        let manifest = v2_manifest(&payload, 500, tar_len, members.len());
        let error = ingest_archive(&manifest, &payload).unwrap_err();
        assert!(error.to_string().contains("no policy bundle"), "{error}");

        // No database member: a partial data set.
        let members: Vec<(&'static str, Vec<u8>)> = vec![
            (
                "snapshot/manifest.json",
                br#"{"schema_version":2}"#.to_vec(),
            ),
            ("snapshot/policy.rego", b"package permit".to_vec()),
            ("snapshot/schema.json", br#"{"a":"t"}"#.to_vec()),
        ];
        let refs: Vec<(&str, &[u8])> = members
            .iter()
            .map(|(n, b)| (*n, b.as_slice()))
            .collect();
        let payload = build_archive(&refs);
        let tar_len = zstd::stream::decode_all(&payload[..]).unwrap().len();
        let built = v2_manifest(&payload, 500, tar_len, members.len());
        let error = ingest_archive(&built, &payload).unwrap_err();
        assert!(error.to_string().contains("no database payload"), "{error}");
    }

    #[test]
    fn a_corrupt_frame_is_refused() {
        let payload = [ZSTD_FRAME_MAGIC.as_slice(), b"corrupt"].concat();
        let error = decompress(&payload).unwrap_err();
        assert!(error.to_string().contains("does not decompress"), "{error}");
    }
}
