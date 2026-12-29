//! Cold start (CONTRACT §8): a snapshot with pre-built database files
//! arrives in chunks, is verified by SHA-256 over the assembled payload,
//! and carries the Rego bundle, the schema, and the stream position. A
//! failed checksum, a missing chunk, or an empty snapshot means no serving
//! from a partial data set.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::types::SyncError;

/// One chunk of the snapshot payload, addressed by its index in a
/// `total`-chunk assembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotChunk {
    pub index: u32,
    pub total: u32,
    pub payload: Vec<u8>,
}

/// The assembled snapshot envelope (CONTRACT §8): the stream position to
/// resume from, the Rego bundle, and the policy schema, beside the
/// pre-built database payload the store materializes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SnapshotEnvelope {
    /// The stream position the snapshot carries; ingest resumes after it.
    pub position: u64,
    /// The Rego bundle bytes for the bundle loopback (CONTRACT §1).
    #[serde(with = "base64_bytes")]
    pub bundle: Vec<u8>,
    /// The policy schema the policy-data store must hold (CONTRACT §7.3,
    /// offline condition 4).
    pub schema: serde_json::Value,
    /// The pre-built database payload for `edge-store` to materialize.
    #[serde(with = "base64_bytes")]
    pub database: Vec<u8>,
}

mod base64_bytes {
    use base64::Engine as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(deserializer)?;
        base64::engine::general_purpose::STANDARD
            .decode(text.as_bytes())
            .map_err(serde::de::Error::custom)
    }
}

/// Assembles the chunks in index order. A missing chunk or an empty
/// assembly is refused before any byte is trusted (CONTRACT §8).
///
/// # Errors
/// Returns [`SyncError::Snapshot`] when the chunks disagree on the
/// assembly total, an index falls outside the total, a chunk arrives
/// twice, the assembled payload misses a chunk, or no chunk arrives.
pub fn assemble(chunks: impl IntoIterator<Item = SnapshotChunk>) -> Result<Vec<u8>, SyncError> {
    let mut by_index: Vec<Option<Vec<u8>>> = Vec::new();
    let mut total: Option<u32> = None;
    for chunk in chunks {
        if chunk.total == 0 {
            return Err(SyncError::Snapshot(
                "chunk announces an empty assembly".into(),
            ));
        }
        // Every chunk's index is checked, not only the one that names the
        // total: a later chunk outside the assembly must be refused, never
        // read out of bounds.
        if chunk.index >= chunk.total {
            return Err(SyncError::Snapshot(format!(
                "chunk index {} out of range for {} chunks",
                chunk.index, chunk.total
            )));
        }
        match total {
            Some(t) if t != chunk.total => {
                return Err(SyncError::Snapshot(format!(
                    "chunk totals disagree: {t} vs {}",
                    chunk.total
                )))
            }
            None => total = Some(chunk.total),
            _ => {}
        }
        // The slots grow only with the chunks that arrive: the total is a
        // count the sender names, never a size to preallocate, so a
        // garbled total is refused as the missing chunks it implies
        // instead of aborting on a doomed allocation.
        let index = chunk.index as usize;
        if index >= by_index.len() {
            by_index.resize_with(index + 1, || None);
        }
        let slot = &mut by_index[index];
        if slot.is_some() {
            return Err(SyncError::Snapshot(format!(
                "chunk {} arrived twice",
                chunk.index
            )));
        }
        *slot = Some(chunk.payload);
    }
    let Some(total) = total else {
        return Err(SyncError::Snapshot("the snapshot carries no chunks".into()));
    };
    let mut payload = Vec::new();
    for index in 0..total as usize {
        match by_index.get_mut(index) {
            Some(Some(bytes)) => payload.append(bytes),
            _ => {
                return Err(SyncError::Snapshot(format!(
                    "chunk {index} of {total} is missing"
                )))
            }
        }
    }
    Ok(payload)
}

/// The SHA-256 of an assembled payload, lowercase hex.
#[must_use]
pub fn payload_sha256(payload: &[u8]) -> String {
    let digest = Sha256::digest(payload);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Verifies the assembled payload against the expected digest before it is
/// parsed or served (CONTRACT §8).
///
/// # Errors
/// Returns [`SyncError::Snapshot`] when the digest of the payload does not
/// match the expected value.
pub fn verify_payload(payload: &[u8], expected_sha256: &str) -> Result<(), SyncError> {
    let actual = payload_sha256(payload);
    if actual.eq_ignore_ascii_case(expected_sha256) {
        Ok(())
    } else {
        Err(SyncError::Snapshot(format!(
            "snapshot checksum mismatch: expected {expected_sha256}, got {actual}"
        )))
    }
}

/// Parses the assembled payload into the snapshot envelope. An empty
/// bundle, an empty database payload, or a missing field refuses the
/// snapshot: no serving from a partial data set (CONTRACT §8).
///
/// # Errors
/// Returns [`SyncError::Snapshot`] when the payload is empty, is not a
/// valid envelope, or carries an empty bundle, an empty database payload,
/// or a schema that is not an object.
pub fn parse_envelope(payload: &[u8]) -> Result<SnapshotEnvelope, SyncError> {
    if payload.is_empty() {
        return Err(SyncError::Snapshot(
            "the assembled snapshot is empty".into(),
        ));
    }
    let envelope: SnapshotEnvelope = serde_json::from_slice(payload)
        .map_err(|e| SyncError::Snapshot(format!("snapshot envelope is malformed: {e}")))?;
    if envelope.bundle.is_empty() {
        return Err(SyncError::Snapshot("the snapshot carries no bundle".into()));
    }
    if envelope.database.is_empty() {
        return Err(SyncError::Snapshot(
            "the snapshot carries no database payload".into(),
        ));
    }
    if !envelope.schema.is_object() {
        return Err(SyncError::Snapshot("the snapshot carries no schema".into()));
    }
    Ok(envelope)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(index: u32, total: u32, payload: &[u8]) -> SnapshotChunk {
        SnapshotChunk {
            index,
            total,
            payload: payload.to_vec(),
        }
    }

    #[test]
    fn assembles_chunks_in_index_order() {
        let payload = assemble([chunk(2, 3, b"!"), chunk(0, 3, b"ab"), chunk(1, 3, b"c")]).unwrap();
        assert_eq!(payload, b"abc!");
    }

    #[test]
    fn refuses_missing_and_duplicated_chunks() {
        let missing = assemble([chunk(0, 2, b"a")]).unwrap_err();
        assert!(missing.to_string().contains("missing"));
        let duplicate = assemble([chunk(0, 1, b"a"), chunk(0, 1, b"b")]).unwrap_err();
        assert!(duplicate.to_string().contains("twice"));
        assert_eq!(
            assemble(Vec::new()).unwrap_err().to_string(),
            "snapshot error: the snapshot carries no chunks"
        );
    }

    #[test]
    fn refuses_disagreeing_totals_and_out_of_range_indexes() {
        let mixed = assemble([chunk(0, 2, b"a"), chunk(1, 3, b"b")]).unwrap_err();
        assert!(mixed.to_string().contains("disagree"));
        let range = assemble([chunk(5, 2, b"a")]).unwrap_err();
        assert!(range.to_string().contains("out of range"));
    }

    #[test]
    fn a_later_chunk_out_of_range_is_refused_not_a_panic() {
        // The range check must cover every chunk, not only the first one
        // that names the assembly total.
        let late = assemble([chunk(0, 2, b"a"), chunk(9, 2, b"b")]).unwrap_err();
        assert!(late.to_string().contains("out of range"), "{late}");
    }

    #[test]
    fn a_garbled_assembly_total_is_refused_not_fatal() {
        // The total names the assembly; it is never a size to preallocate.
        // A garbled total must come back as the missing chunks it implies,
        // not abort the node on a doomed allocation.
        let error = assemble([chunk(0, u32::MAX, b"a")]).unwrap_err();
        assert!(error.to_string().contains("missing"), "{error}");
    }

    #[test]
    fn checksum_round_trip() {
        let payload = b"deterministic bytes";
        let expected = payload_sha256(payload);
        verify_payload(payload, &expected).unwrap();
        let wrong = verify_payload(payload, "00");
        assert!(wrong.is_err());
    }

    #[test]
    fn envelope_round_trip_and_refusals() {
        let envelope = SnapshotEnvelope {
            position: 42,
            bundle: b"rego bundle bytes".to_vec(),
            schema: serde_json::json!({"actor": {"name": "string"}}),
            database: vec![1, 2, 3],
        };
        let raw = serde_json::to_vec(&envelope).unwrap();
        let back = parse_envelope(&raw).unwrap();
        assert_eq!(back.position, 42);
        assert_eq!(back.bundle, b"rego bundle bytes");
        assert_eq!(back.database, vec![1, 2, 3]);

        assert!(parse_envelope(b"").is_err());
        let empty_bundle = SnapshotEnvelope {
            position: 0,
            bundle: Vec::new(),
            schema: serde_json::json!({}),
            database: vec![1],
        };
        assert!(parse_envelope(&serde_json::to_vec(&empty_bundle).unwrap()).is_err());
        let no_db = SnapshotEnvelope {
            position: 0,
            bundle: vec![1],
            schema: serde_json::json!({}),
            database: Vec::new(),
        };
        assert!(parse_envelope(&serde_json::to_vec(&no_db).unwrap()).is_err());
        assert!(parse_envelope(b"[]").is_err());
    }
}
