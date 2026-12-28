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
//! a strictly newer sequence of the same key — the sequences of other
//! keys never decide. A delete keeps a tombstone at its sequence, so an
//! older put that arrives late cannot bring the key back. The store
//! persists one JSON document per plane under the data directory and
//! survives restarts.
//!
//! The policy delivery reads the store beside the ingest pipeline: share
//! one [`KvSnapshotStore`] in an `Arc`, call
//! [`subscribe`](KvSnapshotStore::subscribe) first, then read
//! [`policy_bundle`](KvSnapshotStore::policy_bundle) and
//! [`policy_data`](KvSnapshotStore::policy_data), and read again after
//! every change notification.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use tokio::sync::watch;

use crate::ingest::{ChangeApplier, ResumePoint};
use base64::Engine as _;
use crate::types::{ApplyOutcome, ChangeOperation, ChangeTransaction, OperationAction, SyncError, TransactionId};

/// The hub stream that carries the policy-data entries.
pub const KV_POLICY_DATA_STREAM: &str = "KV_POLICY_DATA";
/// The hub stream that carries the policy files (the Rego bundle).
pub const KV_POLICY_FILES_STREAM: &str = "KV_POLICY_FILES";

/// The policy-files key that holds the Rego bundle.
pub const DEFAULT_BUNDLE_KEY: &str = "default.bundle";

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
    /// Every plane, at its [`index`](Self::index).
    const ALL: [Self; 2] = [Self::PolicyData, Self::PolicyFiles];

    /// The slot of the plane in per-plane arrays.
    fn index(self) -> usize {
        match self {
            Self::PolicyData => 0,
            Self::PolicyFiles => 1,
        }
    }

    /// The plane's name, the stem of its document.
    fn name(self) -> &'static str {
        match self {
            Self::PolicyData => "policy-data",
            Self::PolicyFiles => "policy-files",
        }
    }

    /// The plane a hub stream name carries; `None` for any other stream.
    #[must_use]
    pub fn from_stream(stream: &str) -> Option<Self> {
        match stream {
            KV_POLICY_DATA_STREAM => Some(Self::PolicyData),
            KV_POLICY_FILES_STREAM => Some(Self::PolicyFiles),
            _ => None,
        }
    }

    /// The plane a KV bucket subject segment carries (the wire shape:
    /// `$KV.POLICY_DATA.…` / `$KV.POLICY_FILES.…` — the bucket name the
    /// subject names, without the stream's `KV_` prefix); `None` for any
    /// other bucket.
    #[must_use]
    pub fn from_bucket(bucket: &str) -> Option<Self> {
        match bucket {
            "POLICY_DATA" => Some(Self::PolicyData),
            "POLICY_FILES" => Some(Self::PolicyFiles),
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


/// The KV operation of one entry (the `KV-Operation` delivery header:
/// `DEL` and `PURGE` both remove the key; a delivery without one carries
/// a value, the KV put).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KvOperation {
    /// The entry carries the current value of its key.
    Put,
    /// The entry removes its key.
    Delete,
}

/// One decoded KV entry of the hub's cold-start data.
/// A proven-complete redelivery pass of one KV plane (from sequence 1
/// through `pending == 0` on one unbroken connection). Applying it
/// reconciles the plane to hold the exact live keys the hub holds,
/// removing keys purged without a marker and replacing keys whose
/// sequences restarted lower after a bucket recreation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvReconcilePass {
    pub plane: KvPlane,
    pub entries: Vec<KvEntry>,
}

/// Record-key prefix carrying a proven-complete [`KvReconcilePass`] through
/// the ingest pipeline.
const KV_RECONCILE_RECORD_PREFIX: &str = "kv-reconcile:";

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

/// One `JetStream` delivery decoded into a KV entry. The live hub hands
/// the KV entries out in the shape the 2026-12-26 capture shows: a plain
/// `MSG` whose subject is the bucket subject itself
/// (`$KV.<stream>.<key…>`) with the ack reply
/// `$JS.ACK.<stream>.<consumer>.<delivered>.<stream seq>.<nanos>.<pending>`
/// carrying the stream sequence; the delivery subscriptions on the
/// `deliver.<env>.{data,kv}.<edge>` subjects ride only the control
/// frames (idle heartbeats, flow control). A server that instead pushes
/// the consumer deliveries with their headers is honored too: the
/// `Nats-Stream` / `Nats-Subject` / `Nats-Sequence` / `KV-Operation`
/// headers name the same parts. `reply` is the frame's reply subject
/// when the protocol line carried one.
#[must_use]
pub fn decode_kv_entry(
    subject: &str,
    reply: Option<&str>,
    headers: &str,
    payload: &[u8],
) -> Option<KvEntry> {
    let mut header_subject = None;
    let mut header_seq = None;
    let mut header_delete = None;
    for line in headers.lines() {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim();
        let value = value.trim();
        match name {
            "Nats-Subject" => header_subject = Some(value),
            "Nats-Sequence" => header_seq = value.parse::<u64>().ok(),
            "KV-Operation" => {
                header_delete = Some(
                    value.eq_ignore_ascii_case("DEL") || value.eq_ignore_ascii_case("PURGE"),
                );
            }
            _ => {}
        }
    }
    // The bucket subject: the frame subject when it names the bucket
    // (`$KV.…`), else the subject the headers name.
    let kv_subject = if subject.starts_with(KV_SUBJECT_PREFIX) {
        Some(subject)
    } else {
        header_subject.filter(|candidate| candidate.starts_with(KV_SUBJECT_PREFIX))
    }?;
    let kv_subject = kv_subject
        .strip_prefix(KV_SUBJECT_PREFIX)?
        .split_once('.')?;
    let plane = KvPlane::from_bucket(kv_subject.0)?;
    let bucket_subject = kv_subject.1;
    if bucket_subject.is_empty() {
        return None;
    }
    // The convergent order: the stream sequence rides the ack reply. The
    // live capture's reply tail is `<…>.<delivered>.<stream seq>.<delivery
    // seq>.<nanos>.<pending>` (the 2026-12-26 capture:
    // `…-cebf6384211b.1.15528779.1.1798121785196537040.1`), so the stream
    // sequence is the fourth token from the end; a server that omits the
    // delivery-sequence token still leaves the sequence header as the
    // fallback, and a decode without either rides at sequence 0 (the
    // first write wins, the convergent merge keeps the stored value).
    let hub_seq = reply
        .filter(|reply| reply.starts_with("$JS.ACK."))
        .and_then(|reply| {
            reply
                .split('.')
                .rev()
                .nth(3)
                .and_then(|field| field.parse::<u64>().ok())
        })
        .or(header_seq)
        .unwrap_or(0);
    let operation = if header_delete.unwrap_or(payload.is_empty()) {
        KvOperation::Delete
    } else {
        KvOperation::Put
    };
    Some(KvEntry {
        plane,
        key: bucket_subject.to_string(),
        operation,
        value: payload.to_vec(),
        hub_seq,
    })
}

/// The document format this store writes. The previous format carried no
/// mark; it kept no tombstones, dropped values that were not JSON, and
/// its `through_seq` covered entries that were never applied.
const DOCUMENT_FORMAT: u32 = 2;

/// The stored form of one KV entry: a put carries the wire bytes as
/// base64, a delete is the tombstone of its key and carries none.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredValue {
    pub operation: String,
    /// The hub stream sequence the stored write settled at.
    pub hub_seq: u64,
    /// The value as the previous document format kept it; read, never
    /// written.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub json: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_b64: Option<String>,
    /// The wire byte count of the stored write.
    pub bytes: usize,
}

impl StoredValue {
    fn of(slot: &Slot) -> Self {
        Self {
            operation: if slot.value.is_some() { "put" } else { "delete" }.into(),
            hub_seq: slot.hub_seq,
            json: None,
            value_b64: slot.value.as_deref().map(base64_bytes),
            bytes: slot.value.as_deref().map_or(0, <[u8]>::len),
        }
    }

    /// The slot this entry describes; `None` when it does not hold what
    /// its operation says.
    fn slot(&self) -> Option<Slot> {
        use base64::Engine as _;
        let value: Option<Arc<[u8]>> = match self.operation.as_str() {
            "delete" => None,
            "put" => Some(match (&self.value_b64, &self.json) {
                (Some(text), _) => base64::engine::general_purpose::STANDARD
                    .decode(text)
                    .ok()?
                    .into(),
                (None, Some(json)) => serde_json::to_vec(json).ok()?.into(),
                (None, None) => return None,
            }),
            _ => return None,
        };
        Some(Slot {
            hub_seq: self.hub_seq,
            value,
        })
    }
}

/// The persisted snapshot of one plane's applied entries.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct PlaneDocument {
    /// [`DOCUMENT_FORMAT`]; zero for the previous, unmarked format.
    #[serde(default)]
    format: u32,
    entries: BTreeMap<String, StoredValue>,
    /// The highest settled hub sequence of the plane.
    through_seq: u64,
}

/// What the store holds for one key: the newest write it has seen, with
/// `None` as the tombstone of a delete.
#[derive(Debug, Clone)]
struct Slot {
    hub_seq: u64,
    value: Option<Arc<[u8]>>,
}

/// One plane in memory. The generations count the merges, so a write
/// knows whether the document on disk already covers it.
#[derive(Default)]
struct PlaneState {
    slots: BTreeMap<String, Slot>,
    through_seq: u64,
    generation: u64,
    durable_generation: u64,
    /// The `through_seq` of the document on disk.
    durable_through_seq: u64,
}

impl PlaneState {
    /// Merges one entry under the rule of its own key. Returns the
    /// outcome and whether the live values changed.
    fn merge(&mut self, entry: KvEntry) -> (ApplyOutcome, bool) {
        let stored = self.slots.get(&entry.key);
        if stored.is_some_and(|slot| slot.hub_seq >= entry.hub_seq) {
            return (ApplyOutcome::Replayed, false);
        }
        let was_live = stored.is_some_and(|slot| slot.value.is_some());
        let value = match entry.operation {
            KvOperation::Put => Some(Arc::from(entry.value)),
            KvOperation::Delete => None,
        };
        let visible = was_live || value.is_some();
        self.through_seq = self.through_seq.max(entry.hub_seq);
        self.slots.insert(
            entry.key,
            Slot {
                hub_seq: entry.hub_seq,
                value,
            },
        );
        self.generation += 1;
        (ApplyOutcome::Applied, visible)
    }

    /// Reconciles this plane against a proven-complete redelivery pass:
    /// keys absent from the pass are removed, and keys whose sequence
    /// restarted lower (recreated bucket) are replaced with the pass's
    /// authoritative entry. Returns whether the live state changed.
    fn reconcile(&mut self, entries: Vec<KvEntry>) -> bool {
        let mut next_slots: BTreeMap<String, Slot> = BTreeMap::new();
        let mut max_seq = 0u64;
        for entry in entries {
            max_seq = max_seq.max(entry.hub_seq);
            let replace = next_slots
                .get(&entry.key)
                .is_none_or(|existing| entry.hub_seq >= existing.hub_seq);
            if replace {
                let value = match entry.operation {
                    KvOperation::Put => Some(Arc::from(entry.value)),
                    KvOperation::Delete => None,
                };
                next_slots.insert(
                    entry.key,
                    Slot {
                        hub_seq: entry.hub_seq,
                        value,
                    },
                );
            }
        }
        let changed = self.slots.len() != next_slots.len()
            || self.slots.iter().zip(next_slots.iter()).any(|((k1, s1), (k2, s2))| {
                k1 != k2 || s1.hub_seq != s2.hub_seq || s1.value != s2.value
            });
        if !changed {
            return false;
        }
        self.slots = next_slots;
        self.through_seq = max_seq;
        self.generation += 1;
        true
    }
}

/// The current Rego bundle of the policy-files plane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyBundle {
    /// The bundle blob exactly as the hub published it.
    pub bytes: Arc<[u8]>,
    /// The hub stream sequence it was published at.
    pub hub_seq: u64,
}

/// One live entry of the policy-data plane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyDataEntry {
    /// The KV key, for example `<env>.data.schema.role_permissions`.
    pub key: String,
    /// The value exactly as the hub published it; usually, but not
    /// necessarily, a JSON document.
    pub value: Arc<[u8]>,
    /// The hub stream sequence it was published at.
    pub hub_seq: u64,
}

/// The change notification of the store: per plane, a counter that grows
/// whenever the live values of the plane change. The counters start at
/// zero on every open, also over a document that already holds values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KvRevision {
    pub policy_data: u64,
    pub policy_files: u64,
}

/// The durable KV snapshot the cold-start data applies onto: one JSON
/// document per plane under `<data dir>/kv-snapshot/`, converged per key
/// by the hub stream sequence. Implements [`ChangeApplier`] so the
/// entries flow through the one ingest pipeline; its positions live in
/// the KV domain, disjoint from the WAL store's.
///
/// A merged entry is visible to readers at once; its apply returns only
/// after a document that holds it is on disk. When that write fails, the
/// apply fails, the entry stays merged, and the write is retried by the
/// next apply or ingest pass.
pub struct KvSnapshotStore {
    shared: Arc<Shared>,
}

struct Shared {
    dir: PathBuf,
    planes: Mutex<[PlaneState; 2]>,
    /// Serializes the document writes of each plane. Taken before
    /// `planes`, and held across file I/O; `planes` never is.
    writers: [Mutex<()>; 2],
    revision: watch::Sender<KvRevision>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl KvSnapshotStore {
    /// Opens (or creates) the snapshot directory. A malformed document
    /// is an error: a partial KV snapshot must not silently pass for a
    /// whole one (CONTRACT §8). A document of the previous format opens
    /// when every entry in it is readable; one with an entry whose value
    /// was dropped is not used at all: the plane starts empty and the
    /// hub delivers it again.
    ///
    /// # Errors
    /// Returns [`SyncError::Io`] when the directory cannot be created or
    /// a stored document cannot be read, and [`SyncError::Snapshot`] when
    /// a document is malformed or of an unknown format.
    pub fn open(data_dir: &Path) -> Result<Self, SyncError> {
        let dir = data_dir.join("kv-snapshot");
        std::fs::create_dir_all(&dir)
            .map_err(|e| SyncError::Io(format!("the KV snapshot directory {}: {e}", dir.display())))?;
        let mut planes = <[PlaneState; 2]>::default();
        for plane in KvPlane::ALL {
            let path = document_path(&dir, plane);
            // The leftover of a write that never got published; the
            // document beside it is the whole one.
            std::fs::remove_file(temporary_path(&path)).ok();
            planes[plane.index()] = load_plane(&path)?;
        }
        Ok(Self {
            shared: Arc::new(Shared {
                dir,
                planes: Mutex::new(planes),
                writers: <[Mutex<()>; 2]>::default(),
                revision: watch::Sender::new(KvRevision::default()),
            }),
        })
    }

    /// How many live entries each plane holds (the boot's evidence
    /// line); a plane that never held an entry is absent.
    #[must_use]
    pub fn plane_counts(&self) -> BTreeMap<String, usize> {
        let planes = lock(&self.shared.planes);
        KvPlane::ALL
            .into_iter()
            .map(|plane| (plane, &planes[plane.index()].slots))
            .filter(|(_, slots)| !slots.is_empty())
            .map(|(plane, slots)| {
                let live = slots.values().filter(|slot| slot.value.is_some()).count();
                (plane.name().to_string(), live)
            })
            .collect()
    }

    /// The current Rego bundle ([`DEFAULT_BUNDLE_KEY`]), or `None` while
    /// the store holds none.
    #[must_use]
    pub fn policy_bundle(&self) -> Option<PolicyBundle> {
        let planes = lock(&self.shared.planes);
        let slot = planes[KvPlane::PolicyFiles.index()]
            .slots
            .get(DEFAULT_BUNDLE_KEY)?;
        Some(PolicyBundle {
            bytes: slot.value.clone()?,
            hub_seq: slot.hub_seq,
        })
    }

    /// The live policy-data entries in key order, all read at one
    /// moment. Deleted keys are absent.
    #[must_use]
    pub fn policy_data(&self) -> Vec<PolicyDataEntry> {
        lock(&self.shared.planes)[KvPlane::PolicyData.index()]
            .slots
            .iter()
            .filter_map(|(key, slot)| {
                Some(PolicyDataEntry {
                    key: key.clone(),
                    value: slot.value.clone()?,
                    hub_seq: slot.hub_seq,
                })
            })
            .collect()
    }

    /// Subscribes to the changes of the live values. The current
    /// revision counts as seen: subscribe first and read afterwards, and
    /// no change is missed. Several changes in a row may arrive as one
    /// notification. `changed()` fails once the store is dropped.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<KvRevision> {
        self.shared.revision.subscribe()
    }

    /// Atomically reconciles `pass.plane` to the exact live keys of a
    /// proven-complete hub redelivery pass and persists it to disk.
    ///
    /// # Errors
    /// Returns [`SyncError::Io`] if persisting the reconciled snapshot fails.
    pub async fn reconcile_plane(&self, pass: KvReconcilePass) -> Result<bool, SyncError> {
        let changed = {
            let mut planes = lock(&self.shared.planes);
            planes[pass.plane.index()].reconcile(pass.entries)
        };
        if changed {
            self.shared.revision.send_modify(|rev| match pass.plane {
                KvPlane::PolicyData => rev.policy_data += 1,
                KvPlane::PolicyFiles => rev.policy_files += 1,
            });
            self.settle(pass.plane).await?;
        }
        Ok(changed)
    }

    /// Returns once the document on disk covers everything merged into
    /// `plane`. Concurrent callers share one write.
    async fn settle(&self, plane: KvPlane) -> Result<(), SyncError> {
        if self.shared.is_durable(plane) {
            return Ok(());
        }
        let shared = Arc::clone(&self.shared);
        tokio::task::spawn_blocking(move || shared.persist(plane))
            .await
            .map_err(|join| SyncError::Io(format!("the KV snapshot write task failed: {join}")))?
    }

    /// Settles every plane `wanted` marks. Each is tried, whatever became
    /// of the one before it; the first failure is returned.
    async fn settle_planes(&self, wanted: [bool; 2]) -> Result<(), SyncError> {
        let mut settled = Ok(());
        for plane in KvPlane::ALL {
            if wanted[plane.index()] {
                settled = settled.and(self.settle(plane).await);
            }
        }
        settled
    }
}

impl Shared {
    fn is_durable(&self, plane: KvPlane) -> bool {
        let planes = lock(&self.planes);
        let held = &planes[plane.index()];
        held.durable_generation == held.generation
    }

    /// Writes the plane's document unless the one on disk is current.
    fn persist(&self, plane: KvPlane) -> Result<(), SyncError> {
        self.persist_with(plane, publish)
    }

    /// [`persist`](Self::persist) with the step that puts the bytes on
    /// disk as a parameter. That step runs without the `planes` lock, so
    /// entries keep merging meanwhile; the plane is marked durable only
    /// up to the state the document was made of.
    fn persist_with(
        &self,
        plane: KvPlane,
        publish: impl FnOnce(&Path, &[u8]) -> std::io::Result<()>,
    ) -> Result<(), SyncError> {
        let _writer = lock(&self.writers[plane.index()]);
        let (slots, through_seq, generation) = {
            let planes = lock(&self.planes);
            let held = &planes[plane.index()];
            if held.durable_generation == held.generation {
                return Ok(());
            }
            (held.slots.clone(), held.through_seq, held.generation)
        };
        let document = PlaneDocument {
            format: DOCUMENT_FORMAT,
            entries: slots
                .iter()
                .map(|(key, slot)| (key.clone(), StoredValue::of(slot)))
                .collect(),
            through_seq,
        };
        let raw = serde_json::to_vec(&document)
            .map_err(|e| SyncError::Snapshot(format!("the KV snapshot cannot serialize: {e}")))?;
        let path = document_path(&self.dir, plane);
        publish(&path, &raw).map_err(|e| {
            SyncError::Io(format!("the KV snapshot write {}: {e}", path.display()))
        })?;
        let mut planes = lock(&self.planes);
        let held = &mut planes[plane.index()];
        held.durable_generation = generation;
        held.durable_through_seq = through_seq;
        Ok(())
    }
}

/// Replaces the document at `path` in one step: the bytes reach the disk
/// under a temporary name before the rename, so a crash at any point
/// leaves either the old document or the new one.
fn publish(path: &Path, raw: &[u8]) -> std::io::Result<()> {
    let tmp = temporary_path(path);
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(raw)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)?;
    // The rename itself is durable once the directory is.
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

fn document_path(dir: &Path, plane: KvPlane) -> PathBuf {
    dir.join(format!("{}.json", plane.name()))
}

fn temporary_path(document: &Path) -> PathBuf {
    document.with_extension("json.tmp")
}

/// Reads one plane's document; an absent or empty one is an empty plane.
fn load_plane(path: &Path) -> Result<PlaneState, SyncError> {
    let raw = match std::fs::read(path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(PlaneState::default()),
        Err(e) => {
            return Err(SyncError::Io(format!(
                "the KV snapshot document {}: {e}",
                path.display()
            )))
        }
    };
    if raw.is_empty() {
        return Ok(PlaneState::default());
    }
    let malformed = |detail: String| {
        SyncError::Snapshot(format!(
            "the KV snapshot document {} is malformed: {detail}",
            path.display()
        ))
    };
    let document: PlaneDocument =
        serde_json::from_slice(&raw).map_err(|e| malformed(e.to_string()))?;
    let previous_format = document.format == 0;
    if !previous_format && document.format != DOCUMENT_FORMAT {
        return Err(malformed(format!("unknown format {}", document.format)));
    }
    let mut slots = BTreeMap::new();
    for (key, stored) in document.entries {
        let Some(slot) = stored.slot() else {
            if previous_format {
                tracing::warn!(
                    document = %path.display(),
                    key = %key,
                    "the KV snapshot document of the previous format lost a value; \
                     the plane starts empty and fills from the hub"
                );
                return Ok(PlaneState::default());
            }
            return Err(malformed(format!("the entry {key} holds no readable value")));
        };
        slots.insert(key, slot);
    }
    // The previous format's mark covered entries it had not applied.
    let through_seq = if previous_format { 0 } else { document.through_seq };
    Ok(PlaneState {
        slots,
        through_seq,
        durable_through_seq: through_seq,
        ..PlaneState::default()
    })
}

#[async_trait]
impl ChangeApplier for KvSnapshotStore {
    /// Applies one KV-domain transaction: the synthetic position carries
    /// the plane and the hub sequence, the one operation carries the
    /// key and the action. The key yields only to a strictly newer
    /// sequence (CONTRACT §8's convergent merge, on the KV stream's own
    /// order); anything else settles as a replay. An entry without a
    /// sequence (zero) lands only on a key the store has never seen.
    async fn apply(&self, transaction: &ChangeTransaction) -> Result<ApplyOutcome, SyncError> {
        let outcomes = self.apply_window(std::slice::from_ref(transaction)).await?;
        outcomes
            .and_then(|outcomes| outcomes.first().copied())
            .ok_or_else(|| SyncError::Apply("the KV snapshot settled no outcome".into()))
    }

    /// Merges the whole window in one step and writes each touched
    /// plane's document once.
    async fn apply_window(
        &self,
        window: &[ChangeTransaction],
    ) -> Result<Option<Vec<ApplyOutcome>>, SyncError> {
        enum KvWork {
            Entry(KvEntry),
            Reconcile(KvReconcilePass),
        }
        let mut work = Vec::with_capacity(window.len());
        for transaction in window {
            if let Some(pass) = transaction_to_reconcile(transaction) {
                work.push(KvWork::Reconcile(pass));
            } else if let Some(entry) = transaction_to_entry(transaction) {
                work.push(KvWork::Entry(entry));
            } else {
                return Err(SyncError::Apply(
                    "the KV snapshot received a transaction outside the KV domain".into(),
                ));
            }
        }
        let mut touched = [false; 2];
        let mut changed = [false; 2];
        let mut outcomes = Vec::with_capacity(work.len());
        {
            let mut planes = lock(&self.shared.planes);
            for item in work {
                match item {
                    KvWork::Entry(entry) => {
                        let index = entry.plane.index();
                        let (outcome, visible) = planes[index].merge(entry);
                        touched[index] = true;
                        changed[index] |= visible;
                        outcomes.push(outcome);
                    }
                    KvWork::Reconcile(pass) => {
                        let index = pass.plane.index();
                        let reconciled = planes[index].reconcile(pass.entries);
                        touched[index] = true;
                        changed[index] |= reconciled;
                        outcomes.push(if reconciled {
                            ApplyOutcome::Applied
                        } else {
                            ApplyOutcome::Replayed
                        });
                    }
                }
            }
            // Under the lock, so the revisions advance in merge order.
            if changed.contains(&true) {
                self.shared.revision.send_modify(|revision| {
                    revision.policy_data += u64::from(changed[KvPlane::PolicyData.index()]);
                    revision.policy_files += u64::from(changed[KvPlane::PolicyFiles.index()]);
                });
            }
        }
        // A replay waits too: the write that carried the entry may have
        // failed.
        self.settle_planes(touched).await?;
        Ok(Some(outcomes))
    }

    /// The highest policy-data sequence on disk, in the KV domain. The
    /// policy-files positions lie above every policy-data position, so
    /// the files plane alone claims nothing: a files position would
    /// cover policy data that never arrived. This is a progress report,
    /// not a resume position — a key may still arrive below it.
    async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
        let through = lock(&self.shared.planes)[KvPlane::PolicyData.index()].durable_through_seq;
        Ok((through > 0).then(|| KV_POSITION_BASE + through))
    }

    /// Always everything: the hub sequences of a plane are sparse and
    /// entries may arrive in any order, so no position proves that
    /// nothing below it is missing. Retries a document write an earlier
    /// pass could not finish; one that fails again does not end the pass,
    /// which may carry entries of the other plane. The plane stays owed,
    /// claims no position, and is retried by the next pass.
    async fn resume_point(&self) -> Result<ResumePoint, SyncError> {
        if let Err(error) = self.settle_planes([true; 2]).await {
            tracing::warn!(%error, "a KV snapshot document is still not on disk; retrying");
        }
        Ok(ResumePoint::Everything)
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
                    .unwrap_or_else(|_| serde_json::to_vec(value).unwrap_or_default())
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
/// the operation's JSON as the base64 text of the wire bytes on both
/// planes, so a value that is a JSON string, or no JSON at all, arrives
/// byte for byte; the version is the hub stream sequence.
/// Encodes a proven-complete [`KvReconcilePass`] as a [`ChangeTransaction`]
/// in the KV position domain so the existing ingest pipeline reconciles the
/// plane after applying the pass's deliveries.
#[must_use]
pub fn reconcile_to_transaction(pass: &KvReconcilePass, pass_id: u64) -> ChangeTransaction {
    let base = KV_POSITION_BASE
        + u64::try_from(pass.plane.index()).unwrap_or(0) * KV_PLANE_STRIDE
        + KV_PLANE_STRIDE / 2;
    let position = base.saturating_add(pass_id);
    let encoded_entries: Vec<serde_json::Value> = pass
        .entries
        .iter()
        .map(|entry| {
            serde_json::json!({
                "key": entry.key,
                "hub_seq": entry.hub_seq,
                "op": match entry.operation {
                    KvOperation::Put => "PUT",
                    KvOperation::Delete => "DEL",
                },
                "value": base64::engine::general_purpose::STANDARD.encode(&entry.value),
            })
        })
        .collect();
    ChangeTransaction {
        transaction_id: TransactionId(format!("kv-reconcile:{}:{pass_id}", pass.plane.name())),
        position,
        timestamp_millis: 0,
        operations: vec![ChangeOperation {
            record: format!("{KV_RECONCILE_RECORD_PREFIX}{}", pass.plane.name()),
            action: OperationAction::Set,
            version: pass_id,
            value: Some(serde_json::Value::Array(encoded_entries)),
        }],
    }
}

/// Decodes a [`KvReconcilePass`] from a [`ChangeTransaction`] produced by
/// [`reconcile_to_transaction`].
#[must_use]
pub fn transaction_to_reconcile(transaction: &ChangeTransaction) -> Option<KvReconcilePass> {
    let op = transaction.operations.first()?;
    let plane_name = op.record.strip_prefix(KV_RECONCILE_RECORD_PREFIX)?;
    let plane = match plane_name {
        "policy-data" => KvPlane::PolicyData,
        "policy-files" => KvPlane::PolicyFiles,
        _ => return None,
    };
    let arr = op.value.as_ref()?.as_array()?;
    let mut entries = Vec::with_capacity(arr.len());
    for item in arr {
        let key = item.get("key")?.as_str()?.to_string();
        let hub_seq = item.get("hub_seq")?.as_u64()?;
        let operation = match item.get("op")?.as_str()? {
            "DEL" => KvOperation::Delete,
            _ => KvOperation::Put,
        };
        let value = base64::engine::general_purpose::STANDARD
            .decode(item.get("value")?.as_str()?)
            .ok()?;
        entries.push(KvEntry {
            plane,
            key,
            operation,
            value,
            hub_seq,
        });
    }
    Some(KvReconcilePass { plane, entries })
}

#[must_use]
pub fn entry_to_transaction(entry: &KvEntry) -> ChangeTransaction {
    use crate::types::{ChangeOperation, OperationAction};
    let (action, value) = match entry.operation {
        KvOperation::Delete => (OperationAction::Delete, None),
        KvOperation::Put => {
            let json = serde_json::Value::String(base64_bytes(&entry.value));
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

    /// The data-plane delivery the live hub hands out — the wire shape
    /// the 2026-12-26 capture shows: a plain `MSG` on the bucket subject
    /// with the ack reply carrying the stream sequence.
    #[test]
    fn decodes_a_policy_data_delivery() {
        let subject = "$KV.POLICY_DATA.80e43af3de984ffcb662f61dd531ca52.data.schema.role_permissions";
        let reply = "$JS.ACK.KV_POLICY_DATA.data-source-80e43af3de984ffcb662f61dd531ca52-cebf6384211b.1.15528779.1.1798121785196537040.1";
        let payload = br#"{"__tenant":{"reader":{"grants":{"doc":["read"]},"attributes":{}}}}"#;
        let entry =
            decode_kv_entry(subject, Some(reply), "", payload).expect("the delivery is a KV entry");
        assert_eq!(entry.plane, KvPlane::PolicyData);
        assert_eq!(
            entry.key,
            "80e43af3de984ffcb662f61dd531ca52.data.schema.role_permissions"
        );
        assert_eq!(entry.operation, KvOperation::Put);
        assert_eq!(entry.hub_seq, 15_528_779);
        assert_eq!(entry.value, payload.as_slice());
    }

    /// The files-plane delivery: the bundle blob under `default.bundle`,
    /// the exact reply the live capture recorded.
    #[test]
    fn decodes_a_policy_files_delivery() {
        let reply = "$JS.ACK.KV_POLICY_FILES.kv-source-80e43af3de984ffcb662f61dd531ca52-cebf6384211b.1.9.1.1798064522720959975.0";
        let entry = decode_kv_entry(
            "$KV.POLICY_FILES.default.bundle",
            Some(reply),
            "",
            b"\x1f\x8b\x08bundled-bytes",
        )
        .expect("the delivery is a KV entry");
        assert_eq!(entry.plane, KvPlane::PolicyFiles);
        assert_eq!(entry.key, "default.bundle");
        assert_eq!(entry.hub_seq, 9);
        assert_eq!(entry.value, b"\x1f\x8b\x08bundled-bytes");
    }

    /// A header-carrying delivery (a server that pushes the consumer
    /// deliveries with their headers) decodes from the headers.
    #[test]
    fn decodes_a_header_carrying_delivery() {
        let headers = "NATS/1.0\r\nNats-Stream: KV_POLICY_DATA\r\n\
             Nats-Subject: $KV.POLICY_DATA.env.data.schema.role_permissions\r\n\
             Nats-Sequence: 15528779\r\nNats-Time-Stamp: 2026-12-26T10:36:55.461645958Z\r\n\r\n";
        let entry = decode_kv_entry(
            "deliver.env.data.edge1",
            None,
            headers,
            br#"{"reader":{"grants":{}}}"#,
        )
        .expect("the delivery is a KV entry");
        assert_eq!(entry.plane, KvPlane::PolicyData);
        assert_eq!(entry.key, "env.data.schema.role_permissions");
        assert_eq!(entry.hub_seq, 15_528_779);
    }

    /// A delete operation rides the `KV-Operation` header; a raw stream
    /// delivery of a KV delete carries an empty payload (the bucket's
    /// tombstone).
    #[test]
    fn decodes_the_kv_operation_header() {
        let headers = "NATS/1.0\r\nNats-Stream: KV_POLICY_DATA\r\n\
             Nats-Subject: $KV.POLICY_DATA.env.data.gone\r\nNats-Sequence: 4\r\n\
             KV-Operation: DEL\r\n\r\n";
        let entry = decode_kv_entry("deliver.env.data.edge1", None, headers, b"gone").unwrap();
        assert_eq!(entry.operation, KvOperation::Delete);
        let put = decode_kv_entry(
            "deliver.env.data.edge1",
            None,
            "NATS/1.0\r\nNats-Stream: KV_POLICY_DATA\r\n\
                 Nats-Subject: $KV.POLICY_DATA.env.data.back\r\nNats-Sequence: 5\r\n\r\n",
            b"{}",
        )
        .unwrap();
        assert_eq!(put.operation, KvOperation::Put);
        let raw_delete =
            decode_kv_entry("$KV.POLICY_DATA.env.data.gone", None, "", b"").unwrap();
        assert_eq!(raw_delete.operation, KvOperation::Delete);
    }

    /// A delivery that names no KV stream or carries no subject is not
    /// an entry.
    #[test]
    fn a_delivery_outside_the_kv_streams_is_not_an_entry() {
        assert!(decode_kv_entry("deliver.env.wal.edge1", None, "", b"{}").is_none());
        assert!(decode_kv_entry("$KV.OPAL_WAL.env.wal.edge1", None, "", b"{}").is_none());
        assert!(decode_kv_entry("$KV.POLICY_DATA.", None, "", b"{}").is_none());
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
            // An older sequence of the same key loses to the stored one
            // and settles as a replay.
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

/// The convergence of the store under every arrival order (CONTRACT §8),
/// observed through the persisted document and the ingest pipeline.
#[cfg(test)]
mod convergence_tests {
    use super::*;
    use crate::ingest::Ingestor;
    use crate::source::ChangeSource;
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// A private data directory, removed when the test ends.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "kv-convergence-{}-{}-{}",
                std::process::id(),
                crate::hub::now_millis(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(dir.join("kv-snapshot")).unwrap();
            Self(dir)
        }

        fn document(&self, name: &str) -> PathBuf {
            self.0.join("kv-snapshot").join(name)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).ok();
        }
    }

    fn entry(plane: KvPlane, key: &str, hub_seq: u64, value: Option<&[u8]>) -> KvEntry {
        KvEntry {
            plane,
            key: key.into(),
            operation: if value.is_some() {
                KvOperation::Put
            } else {
                KvOperation::Delete
            },
            value: value.unwrap_or_default().to_vec(),
            hub_seq,
        }
    }

    fn data(key: &str, hub_seq: u64, value: &[u8]) -> KvEntry {
        entry(KvPlane::PolicyData, key, hub_seq, Some(value))
    }

    fn deleted(key: &str, hub_seq: u64) -> KvEntry {
        entry(KvPlane::PolicyData, key, hub_seq, None)
    }

    fn bundle(hub_seq: u64, value: &[u8]) -> KvEntry {
        entry(KvPlane::PolicyFiles, "default.bundle", hub_seq, Some(value))
    }

    async fn apply(store: &KvSnapshotStore, entry: &KvEntry) -> ApplyOutcome {
        store.apply(&entry_to_transaction(entry)).await.unwrap()
    }

    /// The live value bytes a persisted document holds for `key`.
    fn on_disk(path: &Path, key: &str) -> Option<Vec<u8>> {
        use base64::Engine as _;
        let raw = std::fs::read(path).ok()?;
        let document: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        let stored = document["entries"].get(key)?;
        if let Some(text) = stored["value_b64"].as_str() {
            return Some(
                base64::engine::general_purpose::STANDARD
                    .decode(text)
                    .unwrap(),
            );
        }
        stored.get("json").map(|v| serde_json::to_vec(v).unwrap())
    }

    /// A source with the hand-out rule of the hub's KV view: a fetch
    /// consumes its window and drops everything below `from`.
    #[derive(Default)]
    struct DrainingSource(Mutex<Vec<ChangeTransaction>>);

    impl DrainingSource {
        fn push(&self, entry: &KvEntry) {
            self.0.lock().unwrap().push(entry_to_transaction(entry));
        }
    }

    #[async_trait]
    impl ChangeSource for DrainingSource {
        async fn fetch(&self, from: u64, limit: u32) -> Result<Vec<ChangeTransaction>, SyncError> {
            let mut held = self.0.lock().unwrap();
            held.sort_by_key(|tx| tx.position);
            held.retain(|tx| tx.position >= from);
            let count = held.len().min(limit as usize);
            Ok(held.drain(..count).collect())
        }

        async fn oldest_retained(&self) -> Result<u64, SyncError> {
            Ok(0)
        }

        async fn newest(&self) -> Result<Option<u64>, SyncError> {
            Ok(None)
        }

        fn mark_live(&self) {}

        fn last_live(&self) -> Option<Instant> {
            None
        }
    }

    #[tokio::test]
    async fn a_key_with_a_lower_sequence_than_another_key_lands() {
        let dir = TempDir::new();
        let store = KvSnapshotStore::open(&dir.0).unwrap();
        assert_eq!(apply(&store, &data("a", 10, b"{}")).await, ApplyOutcome::Applied);
        assert_eq!(apply(&store, &data("b", 9, b"[9]")).await, ApplyOutcome::Applied);
        let path = dir.document("policy-data.json");
        assert_eq!(on_disk(&path, "a").as_deref(), Some(&b"{}"[..]));
        assert_eq!(on_disk(&path, "b").as_deref(), Some(&b"[9]"[..]));
    }

    #[tokio::test]
    async fn every_arrival_order_converges_on_the_same_values() {
        let writes = [
            data("a", 10, b"[10]"),
            data("a", 20, b"[20]"),
            data("b", 15, b"[15]"),
            deleted("b", 30),
        ];
        for order in [
            [0, 1, 2, 3],
            [3, 2, 1, 0],
            [3, 0, 1, 2],
            [1, 3, 0, 2],
            [2, 3, 1, 0],
        ] {
            let dir = TempDir::new();
            let store = KvSnapshotStore::open(&dir.0).unwrap();
            for index in order {
                apply(&store, &writes[index]).await;
            }
            let path = dir.document("policy-data.json");
            assert_eq!(on_disk(&path, "a").as_deref(), Some(&b"[20]"[..]), "{order:?}");
            assert_eq!(on_disk(&path, "b"), None, "{order:?}");
            assert_eq!(store.plane_counts().get("policy-data"), Some(&1), "{order:?}");
        }
    }

    #[tokio::test]
    async fn an_older_put_never_resurrects_a_deleted_key() {
        let dir = TempDir::new();
        {
            let store = KvSnapshotStore::open(&dir.0).unwrap();
            apply(&store, &data("k", 10, b"[10]")).await;
            assert_eq!(apply(&store, &deleted("k", 30)).await, ApplyOutcome::Applied);
            assert_ne!(
                apply(&store, &data("k", 20, b"[20]")).await,
                ApplyOutcome::Applied
            );
        }
        // The tombstone survives the restart, also for a key that never
        // held a value here.
        let store = KvSnapshotStore::open(&dir.0).unwrap();
        assert_ne!(
            apply(&store, &data("k", 29, b"[29]")).await,
            ApplyOutcome::Applied
        );
        assert_eq!(
            apply(&store, &deleted("unseen", 25)).await,
            ApplyOutcome::Applied
        );
        assert_ne!(
            apply(&store, &data("unseen", 24, b"[24]")).await,
            ApplyOutcome::Applied
        );
        assert_eq!(store.plane_counts().get("policy-data"), Some(&0));
        // A newer put brings the key back.
        assert_eq!(
            apply(&store, &data("k", 31, b"[31]")).await,
            ApplyOutcome::Applied
        );
        assert_eq!(store.plane_counts().get("policy-data"), Some(&1));
    }

    #[tokio::test]
    async fn a_lone_files_plane_claims_nothing_of_the_data_plane() {
        let dir = TempDir::new();
        let store = Arc::new(KvSnapshotStore::open(&dir.0).unwrap());
        let source = Arc::new(DrainingSource::default());
        let ingestor = Ingestor::new(store.clone(), source.clone(), 4, Duration::from_millis(1));
        source.push(&bundle(9, b"bundle"));
        ingestor.catch_up_once().await.unwrap();
        assert_eq!(store.applied_position().await.unwrap(), None);
        source.push(&data("k", 5, b"[5]"));
        ingestor.catch_up_once().await.unwrap();
        assert_eq!(store.plane_counts().get("policy-data"), Some(&1));
    }

    #[tokio::test]
    async fn an_entry_below_the_settled_sequence_still_ingests_later() {
        let dir = TempDir::new();
        let source = Arc::new(DrainingSource::default());
        {
            let store = Arc::new(KvSnapshotStore::open(&dir.0).unwrap());
            let ingestor =
                Ingestor::new(store.clone(), source.clone(), 4, Duration::from_millis(1));
            source.push(&data("a", 10, b"[10]"));
            ingestor.catch_up_once().await.unwrap();
            source.push(&data("b", 9, b"[9]"));
            ingestor.catch_up_once().await.unwrap();
            assert_eq!(store.plane_counts().get("policy-data"), Some(&2));
        }
        // The same after a restart.
        let store = Arc::new(KvSnapshotStore::open(&dir.0).unwrap());
        let ingestor = Ingestor::new(store.clone(), source.clone(), 4, Duration::from_millis(1));
        source.push(&data("c", 8, b"[8]"));
        ingestor.catch_up_once().await.unwrap();
        assert_eq!(store.plane_counts().get("policy-data"), Some(&3));
    }

    #[tokio::test]
    async fn a_value_that_is_not_an_object_document_keeps_its_exact_bytes() {
        let dir = TempDir::new();
        let store = KvSnapshotStore::open(&dir.0).unwrap();
        let values: [&[u8]; 6] = [
            b"plain text, not JSON",
            b"\x00\xff\xfe",
            b"\"aGVsbG8=\"",
            b"null",
            b"{ \"z\": 1.10, \"a\": 2 }",
            b"123456789012345678901234567890",
        ];
        for (seq, value) in (1u64..).zip(values) {
            apply(&store, &data(&format!("k{seq}"), seq, value)).await;
        }
        let path = dir.document("policy-data.json");
        for (seq, value) in (1u64..).zip(values) {
            assert_eq!(on_disk(&path, &format!("k{seq}")).as_deref(), Some(value));
        }
    }

    #[tokio::test]
    async fn an_entry_without_a_sequence_lands_and_yields_to_any_sequence() {
        let dir = TempDir::new();
        let store = KvSnapshotStore::open(&dir.0).unwrap();
        let path = dir.document("policy-data.json");
        assert_eq!(apply(&store, &data("k", 0, b"[0]")).await, ApplyOutcome::Applied);
        assert_eq!(store.applied_position().await.unwrap(), None);
        // Unordered against each other: the first one stays.
        assert_eq!(apply(&store, &data("k", 0, b"[1]")).await, ApplyOutcome::Replayed);
        assert_eq!(on_disk(&path, "k").as_deref(), Some(&b"[0]"[..]));
        assert_eq!(apply(&store, &data("k", 1, b"[2]")).await, ApplyOutcome::Applied);
        assert_eq!(on_disk(&path, "k").as_deref(), Some(&b"[2]"[..]));
    }

    #[test]
    fn a_purge_marker_removes_the_key() {
        let headers = "NATS/1.0\r\nNats-Sequence: 4\r\nKV-Operation: PURGE\r\n\r\n";
        let entry = decode_kv_entry("$KV.POLICY_DATA.env.data.gone", None, headers, b"").unwrap();
        assert_eq!(entry.operation, KvOperation::Delete);
    }

    /// The previous document format: no format mark, values as JSON.
    #[tokio::test]
    async fn a_whole_document_of_the_previous_format_opens() {
        let dir = TempDir::new();
        std::fs::write(
            dir.document("policy-data.json"),
            br#"{"entries":{"a":{"operation":"put","hub_seq":10,"json":{"v":1},"bytes":7}},"through_seq":40}"#,
        )
        .unwrap();
        let store = KvSnapshotStore::open(&dir.0).unwrap();
        assert_eq!(store.plane_counts().get("policy-data"), Some(&1));
        // Its mark covered entries that were never applied: no claim.
        assert_eq!(store.applied_position().await.unwrap(), None);
        // The entry it lost lands when the hub delivers it again.
        assert_eq!(apply(&store, &data("b", 9, b"[9]")).await, ApplyOutcome::Applied);
        assert_eq!(apply(&store, &data("a", 10, b"{}")).await, ApplyOutcome::Replayed);
        let path = dir.document("policy-data.json");
        assert_eq!(on_disk(&path, "a").as_deref(), Some(&br#"{"v":1}"#[..]));
        assert_eq!(on_disk(&path, "b").as_deref(), Some(&b"[9]"[..]));
    }

    #[tokio::test]
    async fn a_document_of_the_previous_format_that_dropped_a_value_is_rebuilt() {
        let dir = TempDir::new();
        std::fs::write(
            dir.document("policy-data.json"),
            br#"{"entries":{"a":{"operation":"put","hub_seq":10,"json":{"v":1},"bytes":7},"lost":{"operation":"put","hub_seq":11,"bytes":5}},"through_seq":11}"#,
        )
        .unwrap();
        let store = KvSnapshotStore::open(&dir.0).unwrap();
        assert_eq!(store.plane_counts().get("policy-data").copied().unwrap_or(0), 0);
        assert_eq!(
            apply(&store, &data("lost", 11, b"plain")).await,
            ApplyOutcome::Applied
        );
        assert_eq!(apply(&store, &data("a", 10, b"[1]")).await, ApplyOutcome::Applied);
    }

    #[tokio::test]
    async fn an_interrupted_write_leaves_the_published_document_in_force() {
        let dir = TempDir::new();
        {
            let store = KvSnapshotStore::open(&dir.0).unwrap();
            apply(&store, &data("a", 10, b"[10]")).await;
        }
        let tmp = dir.document("policy-data.json.tmp");
        std::fs::write(&tmp, b"{\"entries\":{\"a\":").unwrap();
        let store = KvSnapshotStore::open(&dir.0).unwrap();
        assert_eq!(store.plane_counts().get("policy-data"), Some(&1));
        assert!(!tmp.exists(), "the leftover of the interrupted write is gone");
        assert_eq!(apply(&store, &data("b", 9, b"[9]")).await, ApplyOutcome::Applied);
    }

    /// A failed document write fails the apply, claims no position, and
    /// is completed by a later pass even when the source has nothing
    /// new: it handed the entry out already.
    #[tokio::test]
    async fn a_failed_write_claims_nothing_and_a_later_pass_completes_it() {
        let dir = TempDir::new();
        let store = Arc::new(KvSnapshotStore::open(&dir.0).unwrap());
        let source = Arc::new(DrainingSource::default());
        let ingestor = Ingestor::new(store.clone(), source.clone(), 4, Duration::from_millis(1));
        // A directory in the document's place refuses the rename.
        let path = dir.document("policy-data.json");
        std::fs::create_dir(&path).unwrap();
        source.push(&data("a", 10, b"[10]"));
        assert!(ingestor.catch_up_once().await.is_err());
        assert_eq!(store.applied_position().await.unwrap(), None);
        // A redelivery is no success either while nothing is on disk.
        let again = entry_to_transaction(&data("a", 10, b"[10]"));
        assert!(store.apply(&again).await.is_err());
        std::fs::remove_dir(&path).unwrap();
        ingestor.catch_up_once().await.unwrap();
        assert_eq!(on_disk(&path, "a").as_deref(), Some(&b"[10]"[..]));
        assert_eq!(
            store.applied_position().await.unwrap(),
            Some(KV_POSITION_BASE + 10)
        );
    }

    /// An entry that merges while a document is being written is not in
    /// that document: the write marks durable only what it contained,
    /// and the newer entry still gets a write of its own.
    #[tokio::test]
    async fn a_write_marks_durable_only_what_it_contained() {
        let dir = TempDir::new();
        let store = KvSnapshotStore::open(&dir.0).unwrap();
        let path = dir.document("policy-data.json");
        let merge = |entry: KvEntry| {
            lock(&store.shared.planes)[KvPlane::PolicyData.index()].merge(entry);
        };
        merge(data("a", 10, b"[10]"));
        store
            .shared
            .persist_with(KvPlane::PolicyData, |path, raw| {
                merge(data("a", 11, b"[11]"));
                merge(data("b", 12, b"[12]"));
                publish(path, raw)
            })
            .unwrap();
        assert_eq!(on_disk(&path, "a").as_deref(), Some(&b"[10]"[..]));
        assert_eq!(on_disk(&path, "b"), None);
        assert_eq!(
            store.applied_position().await.unwrap(),
            Some(KV_POSITION_BASE + 10),
            "the position covers an entry the document does not hold"
        );
        // The redelivery settles only once the newer entry is on disk.
        assert_eq!(
            apply(&store, &data("b", 12, b"[12]")).await,
            ApplyOutcome::Replayed
        );
        assert_eq!(on_disk(&path, "a").as_deref(), Some(&b"[11]"[..]));
        assert_eq!(on_disk(&path, "b").as_deref(), Some(&b"[12]"[..]));
        assert_eq!(
            store.applied_position().await.unwrap(),
            Some(KV_POSITION_BASE + 12)
        );
    }

    /// The planes are written apart: while the document of one cannot be
    /// written, the other keeps ingesting and reaching the disk, in the
    /// window that carries both and in every later pass. The failed
    /// plane claims nothing and completes once its document can be
    /// written again.
    #[tokio::test]
    async fn a_plane_that_cannot_be_written_does_not_stall_the_other() {
        for (blocked, other) in [
            (KvPlane::PolicyData, KvPlane::PolicyFiles),
            (KvPlane::PolicyFiles, KvPlane::PolicyData),
        ] {
            let dir = TempDir::new();
            let store = Arc::new(KvSnapshotStore::open(&dir.0).unwrap());
            let source = Arc::new(DrainingSource::default());
            let ingestor =
                Ingestor::new(store.clone(), source.clone(), 4, Duration::from_millis(1));
            let document = |plane: KvPlane| dir.document(&format!("{}.json", plane.name()));
            // A directory in the document's place refuses the rename.
            std::fs::create_dir(document(blocked)).unwrap();

            source.push(&entry(blocked, "k", 10, Some(b"[10]")));
            source.push(&entry(other, "k", 11, Some(b"[11]")));
            assert!(ingestor.catch_up_once().await.is_err());
            assert_eq!(
                on_disk(&document(other), "k").as_deref(),
                Some(&b"[11]"[..]),
                "the shared window left {other:?} off the disk"
            );

            source.push(&entry(other, "k", 12, Some(b"[12]")));
            ingestor.catch_up_once().await.unwrap();
            assert_eq!(
                on_disk(&document(other), "k").as_deref(),
                Some(&b"[12]"[..]),
                "a later pass did not reach {other:?}"
            );
            // The blocked plane is still owed, not forgotten.
            let again = entry_to_transaction(&entry(blocked, "k", 10, Some(b"[10]")));
            assert!(store.apply(&again).await.is_err());

            std::fs::remove_dir(document(blocked)).unwrap();
            ingestor.catch_up_once().await.unwrap();
            assert_eq!(
                on_disk(&document(blocked), "k").as_deref(),
                Some(&b"[10]"[..])
            );
        }
    }

    /// Pushes one more entry, below everything handed out so far, right
    /// after the first full window.
    struct LateArrival {
        source: DrainingSource,
        late: Mutex<Option<KvEntry>>,
    }

    #[async_trait]
    impl ChangeSource for LateArrival {
        async fn fetch(&self, from: u64, limit: u32) -> Result<Vec<ChangeTransaction>, SyncError> {
            let window = self.source.fetch(from, limit).await?;
            if let Some(late) = self.late.lock().unwrap().take() {
                self.source.push(&late);
            }
            Ok(window)
        }

        async fn oldest_retained(&self) -> Result<u64, SyncError> {
            Ok(0)
        }

        async fn newest(&self) -> Result<Option<u64>, SyncError> {
            Ok(None)
        }

        fn mark_live(&self) {}

        fn last_live(&self) -> Option<Instant> {
            None
        }
    }

    #[tokio::test]
    async fn an_entry_that_arrives_between_two_windows_of_one_pass_ingests() {
        let dir = TempDir::new();
        let store = Arc::new(KvSnapshotStore::open(&dir.0).unwrap());
        let source = Arc::new(LateArrival {
            source: DrainingSource::default(),
            late: Mutex::new(Some(data("late", 1, b"[1]"))),
        });
        for seq in 100..700u64 {
            source.source.push(&data(&format!("k{seq}"), seq, b"[]"));
        }
        let summary = Ingestor::new(store.clone(), source, 4, Duration::from_millis(1))
            .catch_up_once()
            .await
            .unwrap();
        assert_eq!(summary.applied, 601);
        assert_eq!(summary.position, Some(KV_POSITION_BASE + 699));
        assert_eq!(store.plane_counts().get("policy-data"), Some(&601));
    }

    /// A source that keeps what it handed out is read to its end.
    #[tokio::test]
    async fn a_source_that_retains_its_changes_is_read_to_the_end() {
        let dir = TempDir::new();
        let store = Arc::new(KvSnapshotStore::open(&dir.0).unwrap());
        let source = Arc::new(crate::source::MemorySource::new());
        for seq in 1..=700u64 {
            source.publish(entry_to_transaction(&data(&format!("k{seq}"), seq, b"[]")));
        }
        let ingestor = Ingestor::new(store.clone(), source, 4, Duration::from_millis(1));
        assert_eq!(ingestor.catch_up_once().await.unwrap().applied, 700);
        assert_eq!(store.plane_counts().get("policy-data"), Some(&700));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_applies_all_land_on_disk() {
        let dir = TempDir::new();
        let store = Arc::new(KvSnapshotStore::open(&dir.0).unwrap());
        let mut tasks = Vec::new();
        for seq in (1..=40u64).rev() {
            let store = Arc::clone(&store);
            tasks.push(tokio::spawn(async move {
                apply(&store, &data(&format!("k{}", seq % 10), seq, b"[]")).await
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        let held = store.policy_data();
        let newest: Vec<u64> = held.iter().map(|entry| entry.hub_seq).collect();
        assert_eq!(newest, [40, 31, 32, 33, 34, 35, 36, 37, 38, 39]);
        let reopened = KvSnapshotStore::open(&dir.0).unwrap();
        assert_eq!(reopened.policy_data(), held);
    }

    #[tokio::test]
    async fn the_reader_gets_the_bundle_the_policy_data_and_the_changes() {
        let dir = TempDir::new();
        let store = Arc::new(KvSnapshotStore::open(&dir.0).unwrap());
        let mut changes = store.subscribe();
        assert_eq!(store.policy_bundle(), None);
        assert_eq!(store.policy_data(), [] as [PolicyDataEntry; 0]);
        assert!(!changes.has_changed().unwrap());

        // The ingest side writes from another task, the reader waits.
        let writer = Arc::clone(&store);
        tokio::spawn(async move { apply(&writer, &bundle(9, b"\x1f\x8bblob")).await });
        changes.changed().await.unwrap();
        let revision = *changes.borrow_and_update();
        assert_eq!((revision.policy_data, revision.policy_files), (0, 1));
        let held = store.policy_bundle().unwrap();
        assert_eq!((&held.bytes[..], held.hub_seq), (&b"\x1f\x8bblob"[..], 9));

        apply(&store, &data("b", 7, b"not JSON")).await;
        apply(&store, &data("a", 5, b"{ \"x\": 1 }")).await;
        assert_eq!(changes.borrow_and_update().policy_data, 2);
        let read = |store: &KvSnapshotStore| -> Vec<(String, Vec<u8>, u64)> {
            store
                .policy_data()
                .into_iter()
                .map(|entry| (entry.key, entry.value.to_vec(), entry.hub_seq))
                .collect()
        };
        let expected = vec![
            ("a".to_string(), b"{ \"x\": 1 }".to_vec(), 5),
            ("b".to_string(), b"not JSON".to_vec(), 7),
        ];
        assert_eq!(read(&store), expected);

        // A replay and the delete of an unknown key change nothing live.
        apply(&store, &data("a", 5, b"{}")).await;
        apply(&store, &deleted("never-seen", 8)).await;
        assert!(!changes.has_changed().unwrap());
        assert_eq!(read(&store), expected);

        // A restart serves the same values; a delete takes one away.
        drop(store);
        assert!(changes.changed().await.is_err());
        let store = KvSnapshotStore::open(&dir.0).unwrap();
        assert_eq!(store.policy_bundle(), Some(held));
        assert_eq!(read(&store), expected);
        let changes = store.subscribe();
        apply(&store, &deleted("a", 12)).await;
        assert!(changes.has_changed().unwrap());
        assert_eq!(read(&store), expected[1..]);
        apply(&store, &entry(KvPlane::PolicyFiles, "default.bundle", 10, None)).await;
        assert_eq!(store.policy_bundle(), None);
    }

    #[test]
    fn a_damaged_or_unknown_document_does_not_open() {
        for raw in [
            &br#"{"entries":{"a":"#[..],
            br#"{"format":3,"entries":{},"through_seq":1}"#,
            br#"{"format":2,"entries":{"a":{"operation":"put","hub_seq":1,"bytes":4}},"through_seq":1}"#,
        ] {
            let dir = TempDir::new();
            std::fs::write(dir.document("policy-data.json"), raw).unwrap();
            assert!(matches!(
                KvSnapshotStore::open(&dir.0),
                Err(SyncError::Snapshot(_))
            ));
        }
    }
}
