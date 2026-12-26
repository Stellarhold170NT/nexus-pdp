//! The hub's KV cold-start data (the live hub's wire behavior, captured
//! 2026-12-26): the retained current policy values ride two `JetStream`
//! KV streams — `KV_POLICY_DATA` (the environment's policy-data entries,
//! the schema keys, their values small JSON documents) and
//! `KV_POLICY_FILES` (the policy files, the Rego bundle under the
//! `default.bundle` key, its value the binary bundle blob). The hub
//! publishes them on the KV subjects `$KV.<plane>.<key>`; the
//! signup-provisioned `data-source-…` / `kv-source-…` consumers push the
//! retained entries to the edge on
//! `deliver.<env>.data.<edge>` / `deliver.<env>.kv.<edge>` as `JetStream`
//! deliveries whose headers name the stream, the subject, the stream
//! sequence, and the KV operation.
//!
//! This module decodes those deliveries and applies them with the same
//! convergent rule the change ingest uses (CONTRACT §8), on the KV
//! streams' own position domain: a KV entry is identified by its key,
//! ordered by the hub stream sequence, and a stored value yields only to
//! a strictly newer sequence. The store persists one JSON document per
//! plane under the data directory and survives restarts.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;

use async_trait::async_trait;

use crate::ingest::ChangeApplier;
use crate::types::{ApplyOutcome, ChangeTransaction, SyncError};

/// The hub stream that carries the policy-data entries.
pub const KV_POLICY_DATA_STREAM: &str = "KV_POLICY_DATA";
/// The hub stream that carries the policy files (the Rego bundle).
pub const KV_POLICY_FILES_STREAM: &str = "KV_POLICY_FILES";

/// The subject namespace the hub's KV buckets publish on (the live
/// capture: `$KV.POLICY_DATA.<env>.data.schema.<key>`,
/// `$KV.POLICY_FILES.default.bundle`).
pub const KV_SUBJECT_PREFIX: &str = "$KV.";

/// The KV position domain: synthetic ingest positions derived from the
/// hub stream sequences, shifted above every WAL position so the two
/// domains can never collide (a hub stream sequence is a u64 far below
/// 2^61; a plane stride of 2^61 keeps the two KV planes disjoint too).
pub const KV_POSITION_BASE: u64 = 1 << 62;
/// The position distance between the two KV planes.
pub const KV_PLANE_STRIDE: u64 = 1 << 61;

/// The two KV planes the cold-start data rides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum KvPlane {
    /// The policy-data entries (`KV_POLICY_DATA`).
    PolicyData,
    /// The policy files, the Rego bundle (`KV_POLICY_FILES`).
    PolicyFiles,
}

impl KvPlane {
    /// The plane a hub stream name carries; `None` for any other stream.
    #[must_use]
    pub fn from_stream(stream: &str) -> Option<Self> {
        match stream {
            KV_POLICY_DATA_STREAM => Some(Self::PolicyData),
            KV_POLICY_FILES_STREAM => Some(Self::PolicyFiles),
            _ => None,
        }
    }

    /// The KV subject prefix the plane's bucket publishes on.
    #[must_use]
    pub fn subject_prefix(self) -> &'static str {
        match self {
            Self::PolicyData => "$KV.POLICY_DATA.",
            Self::PolicyFiles => "$KV.POLICY_FILES.",
        }
    }
}

/// The KV operation of one entry (the `KV-Operation` delivery header;
/// a delivery without one carries a value, the KV put).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KvOperation {
    /// The entry carries the current value of its key.
    Put,
    /// The entry removes its key.
    Delete,
}

/// One decoded KV entry of the hub's cold-start data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvEntry {
    /// The plane the entry rode.
    pub plane: KvPlane,
    /// The KV key: the delivery subject with the plane's `$KV.<plane>.`
    /// prefix removed (the live capture: `default.bundle`,
    /// `<env>.data.schema.role_permissions`).
    pub key: String,
    /// The KV operation.
    pub operation: KvOperation,
    /// The value bytes as delivered (the schema JSON, or the bundle
    /// blob); empty with [`KvOperation::Delete`].
    pub value: Vec<u8>,
    /// The hub stream sequence the entry was published at; the
    /// convergent order of the plane.
    pub hub_seq: u64,
}

impl KvEntry {
    /// The synthetic ingest position of the entry in the KV domain.
    #[must_use]
    pub fn position(&self) -> u64 {
        let plane_offset = match self.plane {
            KvPlane::PolicyData => 0,
            KvPlane::PolicyFiles => KV_PLANE_STRIDE,
        };
        KV_POSITION_BASE + plane_offset + self.hub_seq
    }

    /// The transaction id the KV ingest reports the entry under.
    #[must_use]
    pub fn transaction_id(&self) -> String {
        let plane = match self.plane {
            KvPlane::PolicyData => "policy-data",
            KvPlane::PolicyFiles => "policy-files",
        };
        format!("kv-{plane}-{}-{}", self.key, self.hub_seq)
    }

    /// The record key the entry applies under.
    #[must_use]
    pub fn record(&self) -> String {
        let plane = match self.plane {
            KvPlane::PolicyData => "policy-data",
            KvPlane::PolicyFiles => "policy-files",
        };
        format!("kv:{plane}:{}", self.key)
    }
}

/// One `JetStream` delivery's header block (`NATS/1.0\r\nKey: Value…`).
/// The headers this path consumes name the stream, the subject, the
/// stream sequence, and the KV operation.
#[must_use]
pub fn decode_kv_entry(headers: &str, payload: &[u8]) -> Option<KvEntry> {
    let mut stream = None;
    let mut subject = None;
    let mut seq = None;
    let mut delete = false;
    for line in headers.lines() {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim();
        let value = value.trim();
        match name {
            "Nats-Stream" => stream = Some(value.to_string()),
            "Nats-Subject" => subject = Some(value.to_string()),
            "Nats-Sequence" => seq = value.parse::<u64>().ok(),
            "KV-Operation" => delete = value.eq_ignore_ascii_case("DEL"),
            _ => {}
        }
    }
    let stream = stream.as_deref()?;
    let plane = KvPlane::from_stream(stream)?;
    let subject = subject?;
    let key = subject.strip_prefix(plane.subject_prefix())?;
    if key.is_empty() {
        return None;
    }
    Some(KvEntry {
        plane,
        key: key.to_string(),
        operation: if delete {
            KvOperation::Delete
        } else {
            KvOperation::Put
        },
        value: payload.to_vec(),
        hub_seq: seq.unwrap_or(0),
    })
}

/// The stored form of one KV value: the schema entries ride as JSON,
/// every other value (the bundle blob among them) rides base64 — the
/// document stays JSON either way, and `bytes` records the wire size.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredValue {
    pub operation: String,
    /// The hub stream sequence the stored write settled at.
    pub hub_seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub json: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_b64: Option<String>,
    /// The wire byte count of the stored write.
    pub bytes: usize,
}

/// The persisted snapshot of one plane's applied entries.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct PlaneDocument {
    entries: BTreeMap<String, StoredValue>,
    /// The highest settled hub sequence of the plane.
    through_seq: u64,
}

/// The durable KV snapshot the cold-start data applies onto: one JSON
/// document per plane under `<data dir>/kv-snapshot/`, converged per key
/// by the hub stream sequence. Implements [`ChangeApplier`] so the
/// entries flow through the one ingest pipeline; its positions live in
/// the KV domain, disjoint from the WAL store's.
pub struct KvSnapshotStore {
    dir: PathBuf,
    inner: Mutex<KvState>,
}

#[derive(Default)]
struct KvState {
    planes: BTreeMap<u8, PlaneDocument>,
}

impl KvSnapshotStore {
    /// Opens (or creates) the snapshot directory. A malformed document
    /// is an error: a partial KV snapshot must not silently pass for a
    /// whole one (CONTRACT §8).
    ///
    /// # Errors
    /// Returns [`SyncError::Io`] when the directory cannot be created or
    /// a stored document cannot be read or parsed.
    pub fn open(data_dir: &std::path::Path) -> Result<Self, SyncError> {
        let dir = data_dir.join("kv-snapshot");
        std::fs::create_dir_all(&dir)
            .map_err(|e| SyncError::Io(format!("the KV snapshot directory {}: {e}", dir.display())))?;
        let mut planes: BTreeMap<u8, PlaneDocument> = BTreeMap::new();
        for ((_stem, name), index) in plane_file_names().into_iter().zip(0u8..) {
            let path = dir.join(name);
            let Ok(raw) = std::fs::read(&path) else {
                continue;
            };
            if raw.is_empty() {
                continue;
            }
            let document: PlaneDocument = serde_json::from_slice(&raw).map_err(|e| {
                SyncError::Snapshot(format!(
                    "the KV snapshot document {} is malformed: {e}",
                    path.display()
                ))
            })?;
            planes.insert(index, document);
        }
        Ok(Self {
            dir,
            inner: Mutex::new(KvState { planes }),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, KvState> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn document_path(&self, index: u8) -> PathBuf {
        self.dir.join(plane_file_names()[index as usize].1)
    }

    /// Persists one plane's document atomically (write the temporary
    /// file, then rename over the live one).
    fn flush(&self, index: u8, document: &PlaneDocument) -> Result<(), SyncError> {
        let raw = serde_json::to_vec(document)
            .map_err(|e| SyncError::Snapshot(format!("the KV snapshot cannot serialize: {e}")))?;
        let path = self.document_path(index);
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, &raw)
            .map_err(|e| SyncError::Io(format!("the KV snapshot write {}: {e}", tmp.display())))?;
        std::fs::rename(&tmp, &path).map_err(|e| {
            SyncError::Io(format!(
                "the KV snapshot publish {} -> {}: {e}",
                tmp.display(),
                path.display()
            ))
        })?;
        Ok(())
    }

    /// How many entries each plane holds (the boot's evidence line).
    #[must_use]
    pub fn plane_counts(&self) -> BTreeMap<String, usize> {
        self.lock()
            .planes
            .iter()
            .map(|(index, doc)| {
                let name = plane_file_names()[*index as usize].0.to_string();
                (name, doc.entries.len())
            })
            .collect()
    }
}

/// `(document stem, file name)` per plane index.
fn plane_file_names() -> [(&'static str, &'static str); 2] {
    [
        ("policy-data", "policy-data.json"),
        ("policy-files", "policy-files.json"),
    ]
}

/// The stored form of a KV value: a put carries the value as JSON when
/// it parses as one (the schema entries), base64 otherwise (the bundle
/// blob); a delete records the removal.
fn stored_value(entry: &KvEntry) -> StoredValue {
    StoredValue {
        operation: match entry.operation {
            KvOperation::Put => "put".into(),
            KvOperation::Delete => "delete".into(),
        },
        hub_seq: entry.hub_seq,
        json: match entry.operation {
            KvOperation::Put if entry.plane == KvPlane::PolicyData => {
                serde_json::from_slice(&entry.value).ok()
            }
            _ => None,
        },
        value_b64: match entry.operation {
            KvOperation::Put if entry.plane != KvPlane::PolicyData => {
                use base64::Engine as _;
                Some(base64::engine::general_purpose::STANDARD.encode(&entry.value))
            }
            _ => None,
        },
        bytes: entry.value.len(),
    }
}

#[async_trait]
impl ChangeApplier for KvSnapshotStore {
    /// Applies one KV-domain transaction: the synthetic position carries
    /// the plane and the hub sequence, the one operation carries the
    /// key, the action, and the version (the hub sequence). A stored
    /// value yields only to a strictly newer sequence (CONTRACT §8's
    /// convergent merge, on the KV stream's own order).
    async fn apply(&self, transaction: &ChangeTransaction) -> Result<ApplyOutcome, SyncError> {
        let entry = transaction_to_entry(transaction);
        let Some(entry) = entry else {
            return Err(SyncError::Apply(
                "the KV snapshot received a transaction outside the KV domain".into(),
            ));
        };
        let mut state = self.lock();
        let index = match entry.plane {
            KvPlane::PolicyData => 0u8,
            KvPlane::PolicyFiles => 1u8,
        };
        let document = state.planes.entry(index).or_default();
        // The replay and staleness gates ride the plane's own high-water
        // mark: the two planes' position domains are disjoint, so a mark
        // shared across them would swallow a lagging plane's fresh
        // entries as replays.
        if entry.hub_seq <= document.through_seq {
            return Ok(ApplyOutcome::Replayed);
        }
        let stored_version = document
            .entries
            .get(&entry.key)
            .map_or(0, |stored| stored.hub_seq);
        if entry.hub_seq <= stored_version {
            return Ok(ApplyOutcome::Stale);
        }
        match entry.operation {
            KvOperation::Put => {
                document
                    .entries
                    .insert(entry.key.clone(), stored_value(&entry));
            }
            KvOperation::Delete => {
                document.entries.remove(&entry.key);
            }
        }
        document.through_seq = entry.hub_seq;
        // The document is settled either way; a flush failure is the
        // store's error so the pass does not advance past an unpersisted
        // write.
        self.flush(index, document)?;
        Ok(ApplyOutcome::Applied)
    }

    /// The lowest settled plane position: the ingest resumes from one
    /// number, so the floor of the two planes' high-water marks is the
    /// position nothing at or below is missing (an already-settled entry
    /// of the other plane replays harmlessly — the convergent merge
    /// settles it with no effect).
    async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
        let state = self.lock();
        Ok(state
            .planes
            .values()
            .map(|doc| doc.through_seq)
            .min()
            .map(|seq| KV_POSITION_BASE + seq))
    }
}

/// Rebuilds the entry a KV-domain transaction carries. `None` for a
/// transaction whose position does not name the KV domain.
#[must_use]
pub fn transaction_to_entry(transaction: &ChangeTransaction) -> Option<KvEntry> {
    if transaction.position < KV_POSITION_BASE {
        return None;
    }
    let relative = transaction.position - KV_POSITION_BASE;
    let (plane, hub_seq) = if relative < KV_PLANE_STRIDE {
        (KvPlane::PolicyData, relative)
    } else {
        (KvPlane::PolicyFiles, relative - KV_PLANE_STRIDE)
    };
    let operation = match transaction.operations.first() {
        Some(op) => match op.action {
            crate::types::OperationAction::Delete => KvOperation::Delete,
            crate::types::OperationAction::Set => KvOperation::Put,
        },
        None => KvOperation::Put,
    };
    let value = transaction
        .operations
        .first()
        .and_then(|op| op.value.as_ref())
        .map_or_else(Vec::new, |value| match value {
            serde_json::Value::String(text) => {
                use base64::Engine as _;
                base64::engine::general_purpose::STANDARD
                    .decode(text.as_bytes())
                    .unwrap_or_default()
            }
            other => serde_json::to_vec(other).unwrap_or_default(),
        });
    // The record is `kv:<plane>:<key>`; the key may hold colons itself,
    // so the two-segment prefix is stripped by name.
    let key = transaction
        .operations
        .first()
        .map_or(String::new(), |op| {
            let prefix = format!(
                "kv:{}:",
                match plane {
                    KvPlane::PolicyData => "policy-data",
                    KvPlane::PolicyFiles => "policy-files",
                }
            );
            op.record.strip_prefix(&prefix).unwrap_or(&op.record).to_string()
        });
    Some(KvEntry {
        plane,
        key,
        operation,
        value,
        hub_seq,
    })
}

/// The transaction the KV ingest carries one entry as. The value rides
/// the operation's JSON: a put on the policy-data plane carries the
/// decoded JSON document, every other value rides base64 of the wire
/// bytes; the version is the hub stream sequence.
#[must_use]
pub fn entry_to_transaction(entry: &KvEntry) -> ChangeTransaction {
    use crate::types::{ChangeOperation, OperationAction};
    let (action, value) = match entry.operation {
        KvOperation::Delete => (OperationAction::Delete, None),
        KvOperation::Put => {
            let json = match entry.plane {
                KvPlane::PolicyData => serde_json::from_slice::<serde_json::Value>(&entry.value)
                    .ok()
                    .unwrap_or_else(|| {
                        serde_json::Value::String(base64_bytes(&entry.value))
                    }),
                KvPlane::PolicyFiles => {
                    serde_json::Value::String(base64_bytes(&entry.value))
                }
            };
            (OperationAction::Set, Some(json))
        }
    };
    ChangeTransaction {
        transaction_id: crate::types::TransactionId(entry.transaction_id()),
        position: entry.position(),
        timestamp_millis: crate::hub::now_millis(),
        operations: vec![ChangeOperation {
            record: entry.record(),
            action,
            value,
            version: entry.hub_seq,
        }],
    }
}

/// The base64 of `bytes` (the standard alphabet, padded).
fn base64_bytes(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ChangeOperation, OperationAction, TransactionId};

    /// The data-plane delivery the live hub hands out: the schema key's
    /// JSON on the environment's subject, with the stream and sequence
    /// headers.
    #[test]
    fn decodes_a_policy_data_delivery() {
        let headers = "NATS/1.0\r\nNats-Stream: KV_POLICY_DATA\r\n\
             Nats-Subject: $KV.POLICY_DATA.80e43af3de984ffcb662f61dd531ca52.data.schema.role_permissions\r\n\
             Nats-Sequence: 15528779\r\nNats-Time-Stamp: 2026-12-26T10:36:55.461645958Z\r\n\r\n";
        let payload = br#"{"__tenant":{"reader":{"grants":{"doc":["read"]},"attributes":{}}}}"#;
        let entry = decode_kv_entry(headers, payload).expect("the delivery is a KV entry");
        assert_eq!(entry.plane, KvPlane::PolicyData);
        assert_eq!(
            entry.key,
            "80e43af3de984ffcb662f61dd531ca52.data.schema.role_permissions"
        );
        assert_eq!(entry.operation, KvOperation::Put);
        assert_eq!(entry.hub_seq, 15_528_779);
        assert_eq!(entry.value, payload.as_slice());
    }

    /// The files-plane delivery: the bundle blob under `default.bundle`.
    #[test]
    fn decodes_a_policy_files_delivery() {
        let headers = "NATS/1.0\r\nNats-Stream: KV_POLICY_FILES\r\n\
             Nats-Subject: $KV.POLICY_FILES.default.bundle\r\n\
             Nats-Sequence: 9\r\n\r\n";
        let entry = decode_kv_entry(headers, b"\x1f\x8b\x08bundled-bytes")
            .expect("the delivery is a KV entry");
        assert_eq!(entry.plane, KvPlane::PolicyFiles);
        assert_eq!(entry.key, "default.bundle");
        assert_eq!(entry.hub_seq, 9);
        assert_eq!(entry.value, b"\x1f\x8b\x08bundled-bytes");
    }

    /// A delete operation rides the `KV-Operation` header.
    #[test]
    fn decodes_the_kv_operation_header() {
        let headers = "NATS/1.0\r\nNats-Stream: KV_POLICY_DATA\r\n\
             Nats-Subject: $KV.POLICY_DATA.env.data.gone\r\nNats-Sequence: 4\r\n\
             KV-Operation: DEL\r\n\r\n";
        let entry = decode_kv_entry(headers, b"").unwrap();
        assert_eq!(entry.operation, KvOperation::Delete);
        let put = decode_kv_entry(
            "NATS/1.0\r\nNats-Stream: KV_POLICY_DATA\r\n\
             Nats-Subject: $KV.POLICY_DATA.env.data.back\r\nNats-Sequence: 5\r\n\r\n",
            b"{}",
        )
        .unwrap();
        assert_eq!(put.operation, KvOperation::Put);
    }

    /// A delivery that names no KV stream or carries no subject is not
    /// an entry.
    #[test]
    fn a_delivery_outside_the_kv_streams_is_not_an_entry() {
        assert!(decode_kv_entry("NATS/1.0\r\nNats-Stream: OPAL_WAL\r\n\r\n", b"{}").is_none());
        assert!(decode_kv_entry(
            "NATS/1.0\r\nNats-Subject: $KV.POLICY_DATA.env.data.x\r\n\r\n",
            b"{}"
        )
        .is_none());
        assert!(decode_kv_entry(
            "NATS/1.0\r\nNats-Stream: KV_POLICY_DATA\r\nNats-Subject: $KV.POLICY_DATA.\r\n\r\n",
            b"{}"
        )
        .is_none());
    }

    /// The synthetic positions of the two planes never collide with each
    /// other or with the WAL domain.
    #[test]
    fn the_kv_positions_are_disjoint_from_the_wal_domain() {
        let data = KvEntry {
            plane: KvPlane::PolicyData,
            key: "k".into(),
            operation: KvOperation::Put,
            value: vec![1],
            hub_seq: 12,
        };
        let files = KvEntry {
            plane: KvPlane::PolicyFiles,
            key: "k".into(),
            operation: KvOperation::Put,
            value: vec![1],
            hub_seq: 12,
        };
        assert!(data.position() >= KV_POSITION_BASE);
        assert_eq!(data.position(), KV_POSITION_BASE + 12);
        assert_eq!(files.position(), KV_POSITION_BASE + KV_PLANE_STRIDE + 12);
        assert_ne!(data.position(), files.position());
    }

    /// The convergent apply: a newer sequence replaces a stored value, an
    /// older one settles stale, and the same transaction replays as no
    /// effect. The store survives a reopen.
    #[tokio::test]
    async fn applies_convergently_by_hub_sequence_and_survives_a_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "kv-snapshot-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let entry = |seq: u64, value: &[u8]| KvEntry {
            plane: KvPlane::PolicyData,
            key: "env.data.schema.role_permissions".into(),
            operation: KvOperation::Put,
            value: value.to_vec(),
            hub_seq: seq,
        };
        {
            let store = KvSnapshotStore::open(&dir).unwrap();
            assert_eq!(store.applied_position().await.unwrap(), None);
            assert_eq!(
                store.apply(&entry_to_transaction(&entry(10, br#"{"v":10}"#))).await.unwrap(),
                ApplyOutcome::Applied
            );
            // An older sequence rides below the plane's high-water mark:
            // the pass settles it as a replay (it was already considered
            // when the mark advanced past it).
            assert_eq!(
                store.apply(&entry_to_transaction(&entry(5, b"old"))).await.unwrap(),
                ApplyOutcome::Replayed
            );
            // A newer sequence wins.
            assert_eq!(
                store.apply(&entry_to_transaction(&entry(20, br#"{"v":20}"#))).await.unwrap(),
                ApplyOutcome::Applied
            );
            let through = store.applied_position().await.unwrap();
            assert_eq!(through, Some(KV_POSITION_BASE + 20));
            assert_eq!(
                store.plane_counts().get("policy-data"),
                Some(&1),
                "one key, one stored value"
            );
        }
        // The reopen reads the persisted document and treats a settled
        // transaction as a replay.
        let reopened = KvSnapshotStore::open(&dir).unwrap();
        assert_eq!(
            reopened.applied_position().await.unwrap(),
            Some(KV_POSITION_BASE + 20)
        );
        assert_eq!(
            reopened
                .apply(&entry_to_transaction(&entry(20, br#"{"v":20}"#)))
                .await
                .unwrap(),
            ApplyOutcome::Replayed
        );
        // A delete at a newer sequence removes the key.
        let delete = KvEntry {
            plane: KvPlane::PolicyData,
            key: "env.data.schema.role_permissions".into(),
            operation: KvOperation::Delete,
            value: Vec::new(),
            hub_seq: 30,
        };
        assert_eq!(
            reopened.apply(&entry_to_transaction(&delete)).await.unwrap(),
            ApplyOutcome::Applied
        );
        assert_eq!(reopened.plane_counts().get("policy-data"), Some(&0));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The two planes store independently.
    #[tokio::test]
    async fn the_planes_store_independently() {
        let dir = std::env::temp_dir().join(format!(
            "kv-snapshot-planes-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = KvSnapshotStore::open(&dir).unwrap();
        let data = KvEntry {
            plane: KvPlane::PolicyData,
            key: "env.data.schema.resource_types".into(),
            operation: KvOperation::Put,
            value: br#"{"doc":{"actions":["read"]}}"#.to_vec(),
            hub_seq: 7,
        };
        let files = KvEntry {
            plane: KvPlane::PolicyFiles,
            key: "default.bundle".into(),
            operation: KvOperation::Put,
            value: b"bundle-bytes".to_vec(),
            hub_seq: 9,
        };
        assert_eq!(
            store.apply(&entry_to_transaction(&data)).await.unwrap(),
            ApplyOutcome::Applied
        );
        assert_eq!(
            store.apply(&entry_to_transaction(&files)).await.unwrap(),
            ApplyOutcome::Applied
        );
        let counts = store.plane_counts();
        assert_eq!(counts.get("policy-data"), Some(&1));
        assert_eq!(counts.get("policy-files"), Some(&1));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A transaction outside the KV domain is refused, never applied.
    #[tokio::test]
    async fn a_wal_domain_transaction_is_refused() {
        let dir = std::env::temp_dir().join(format!("kv-snapshot-wal-{}", std::process::id()));
        let store = KvSnapshotStore::open(&dir).unwrap();
        let wal = ChangeTransaction {
            transaction_id: TransactionId("wal".into()),
            position: 42,
            timestamp_millis: 0,
            operations: vec![ChangeOperation {
                record: "actor:1".into(),
                action: OperationAction::Set,
                value: Some(serde_json::json!({"v": 1})),
                version: 1,
            }],
        };
        let error = store.apply(&wal).await.unwrap_err();
        assert!(error.to_string().contains("outside the KV domain"), "{error}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The entry → transaction → entry round trip preserves the entry.
    #[test]
    fn the_transaction_round_trip_preserves_the_entry() {
        let entry = KvEntry {
            plane: KvPlane::PolicyFiles,
            key: "default.bundle".into(),
            operation: KvOperation::Put,
            value: vec![0, 1, 2, 250, 251],
            hub_seq: 9,
        };
        let transaction = entry_to_transaction(&entry);
        let back = transaction_to_entry(&transaction).unwrap();
        assert_eq!(back, entry);
    }
}
