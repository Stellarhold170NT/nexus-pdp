//! The sync path (CONTRACT §1, §7, §8): the NATS leaf link, the durable
//! local change stream, change ingest with convergent merge, the gap
//! detector, the rebuild orchestrator, cold start, retention, and the
//! offline boot rules.
//!
//! The crate owns the path from the control plane to the embedded
//! database; `edge-store` executes the writes (ADR-006), and readiness
//! reporting goes through the one state owner of `edge-health` (ADR-007).
//! The path and the request path meet only at the embedded database; sync
//! never blocks a decision (CONTRACT §1).

// The test suite asserts on exact outcomes and panics on any other, so
// `unwrap` is the honest expression there; the workspace deny on
// `unwrap_used` targets production paths (the sync pipeline below never
// unwraps), not test assertions.
#![cfg_attr(test, allow(clippy::unwrap_used))]

pub mod archive;
pub mod bundle;
pub mod coldstart;
pub mod detector;
pub mod hub;
pub mod hub_source;
pub mod import;
pub mod ingest;
pub mod leaf;
pub mod offline;
pub mod rebuild;
pub mod retention;
pub mod signup;
pub mod source;
pub mod types;

pub use archive::{ingest_archive, is_zstd_archive, SnapshotStorage};
pub use bundle::BootstrapCredsBundle;
pub use coldstart::{
    assemble, parse_envelope, payload_sha256, verify_payload, SnapshotChunk, SnapshotEnvelope,
};
pub use detector::{detect, Gap, GapDetector};
pub use hub::{
    classify_leafz, offline_verdict, probe_leaf_link, run_pipeline, run_signup_phase,
    GateSet, HubPipelineConfig, HubReporter, LeafLink, ServedState, SignupPhase,
    DEFAULT_LEAFZ_POLL, GATING_COMPONENTS, HUB_COMPONENTS, LOCAL_COMPONENTS,
    MONITOR_PROBE_TIMEOUT,
};
pub use import::{SnapshotImporter, SnapshotManifest};
pub use hub_source::{
    feed_targets, HubChangeSource, FeedTargets, HUB_JS_API_PREFIX, WAL_STREAM,
};
pub use ingest::{ChangeApplier, IngestSummary, Ingestor};
pub use leaf::{leaf_config, leaf_creds_file, write_leaf_config, write_leaf_creds};
pub use offline::{
    evaluate_offline_start, ActiveMarker, FreshMarker, OfflineInput, OfflineVerdict,
    ReconnectBackoff, ServeCap, SignupRecord, StopReason, HEAL_INACTIVITY, HEAL_WARM_WINDOW,
};
pub use rebuild::{
    required_free_bytes, GenerationBuilder, GenerationSwapper, RebuildDetail, RebuildOrchestrator,
    RebuildOutcome, RebuildReporter,
};
pub use retention::{Retention, RetentionView, WalPurge};
pub use signup::{
    instance_suffix, probe_hub, FeedGrant, HubAddress, HubReachability, SignupClient,
    SignupOutcome, HUB_PROBE_TIMEOUT,
};
pub use source::{ChangeSource, MemorySource};
pub use types::{
    ApplyOutcome, ChangeOperation, ChangeTransaction, OperationAction, SyncError, TransactionId,
};
