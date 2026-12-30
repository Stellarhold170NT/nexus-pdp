//! The hub data-feed source (CONTRACT §1, §8): the change stream of the
//! cloud data — the grants, the relations and the resource attributes the
//! hub distributes — as one [`ChangeSource`] the ingest pipeline consumes.
//! It dials the bundle's NATS URL the way the signup does — the same
//! wire transports, the plain TCP wire for `nats://` and the
//! WebSocket-TLS wire for `wss://` — answers the greeting's auth demand
//! the way the signup does, and binds the data feed the live hub serves:
//! the WAL change transactions of the signed-up account ride the hub's
//! `OPAL_WAL` stream (its subjects are `opal.wal.>`), delivered through
//! the durable `wal-source-…` consumer the signup reply's grant names,
//! pushed on `deliver.<env>.wal.<edge>` (the live capture of the
//! reference edge and its leaf, 2026-12-26: the consumer is created
//! through the hub's `HUB.API` `JetStream` API prefix, the deliveries
//! carry `JetStream` headers whose reply subject is the ack subject, and
//! the edge acknowledges every delivery it takes). The ingest pipeline then pulls
//! from the buffer with the same resume-from-applied-position contract
//! as the durable local WAL.
//!
//! The feed speaks the same wire shapes as the signup exchange (edge-sync
//! `signup.rs`): the server greets first, the client sends the `CONNECT`
//! the greeting demands, subscribes the delivery subjects and only then
//! binds the consumers. Every `MSG`/`HMSG` payload on the
//! delivery subscription is one JSON change transaction; a payload that
//! does not decode is dropped with a warning, never invented into a
//! transaction. A duplicate position (a mirror replay after a reconnect)
//! replaces the buffered copy only when its content differs; the
//! convergent merge settles either way, so the ingest result never
//! depends on the replay.
//!
//! The feed outlives its connections. A lost one is dialed again after a
//! jittered backoff and binds the same durables; the bind resets each
//! consumer to its ack floor (measured on nats-server 2.15.3: the
//! entries delivered without an ack come again, the acknowledged ones do
//! not, whatever deliver policy the request names), so the hub continues
//! where the acks stopped and the buffer keeps what it already holds. The
//! KV binds name sequence 1 instead and get the whole current state of
//! their bucket, removal markers included. A consumer the hub has dropped
//! leaves the bind unanswered.
//!
//! The hub pushes to whoever subscribes the delivery subject, and it
//! counts a connection that died without a close as a subscriber until its
//! own pings time out. So the subscription comes before the reset: the
//! other way round the reset delivers everything again to the dead
//! connection. The reset also restarts the consumer's delivery sequence at
//! 1, and from there every delivery counts up by one. A number that is
//! missing is an entry that went elsewhere: the feed ends the connection
//! and binds again instead of reading on past it.
//!
//! The consumers of the live hub (2.14.4, read from its bind answers on
//! 2026-12-27) have the ack policy `flow_control` and no ack wait. Such a
//! consumer ignores a reply to the ack subject. What acknowledges is the
//! answer to its flow-control request, when its headers name the last
//! delivery that arrived; without them the consumer stops for good after
//! `max_ack_pending` (1000) entries and goes on sending heartbeats. No
//! timer delivers an entry again there, only a reset does. The request
//! subject has two forms, with and without a domain and an account before
//! the stream, so the consumer is read from its end. A consumer that goes
//! on waiting although it was answered takes the feed down and is bound
//! again, and the feed reads up only once the new connection has outlived
//! the time such a stall takes to show ([`UpHold`]).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;

use crate::bundle::BootstrapCredsBundle;
use crate::kv_snapshot::{
    decode_kv_entry, entry_to_transaction, reconcile_to_transaction, KvEntry, KvOperation,
    KvPlane, KvReconcilePass, KV_PLANE_STRIDE, KV_POSITION_BASE,
};
use crate::offline::{ReconnectBackoff, SignupRecord, RECONNECT_BACKOFF_CEILING};
use crate::signup::{
    greeting_connect, inbox_suffix, jwt_expiry, jwt_sub_claim, parse_greeting,
    permitted_wal_subject, protocol_error, rejects_credentials, signup_transport, unsupported_reason, FeedGrant,
    HubAddress, SignupClient, SignupOutcome, SignupTransport, Wire, WAL_SUBJECT_PREFIX,
};
use crate::types::{ChangeOperation, ChangeTransaction, OperationAction, SyncError, TransactionId};

use crate::retention::WalPurge;
use super::source::{ChangeSource, EntryReport, Settlement};

/// The connect/read budget of the feed handshake: the signup's hub
/// probe window applies here too, so a silent hub never hangs the boot.
const FEED_TIMEOUT: Duration = crate::signup::HUB_PROBE_TIMEOUT;

/// The budget of one whole supervised handshake. It lies above the sum
/// of the per-answer budgets, so a consumer bind the hub leaves
/// unanswered is reported as such, and a hub that only trickles control
/// lines still ends the attempt.
const HANDSHAKE_BUDGET: Duration = Duration::from_secs(30);

/// The quiet budget of a connected feed: the hub's fact-pack (the
/// snapshot the ingest applies) should begin arriving once the data
/// subscription is up, and a subscription that stays empty past this
/// budget is the distinct no-data error — not a silent success, and not
/// a connection failure. The budget pins the live-hub observation the
/// boot smoke made: the signup accepted, the leaf linked, and the data
/// subject still carried nothing after 50 seconds.
pub const FEED_QUIET_BUDGET: Duration = Duration::from_secs(50);

/// The largest frame the feed reads: the hard cap a nats-server puts on
/// `max_payload`. A larger size is a corrupt line, not a delivery.
const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// The ack wait every bind names. The hub keeps its own consumer
/// configuration and only reads this.
const ACK_WAIT: Duration = Duration::from_secs(600);

/// How long an entry may keep failing to settle before the feed reports
/// [`FeedState::Down`] (stale), never acknowledging past it.
const STUCK_BUDGET: Duration = Duration::from_secs(60);

/// How long a failed late entry (below the asked position) waits before
/// it is offered again when `from` lies past it.
const RETRY_PAUSE: Duration = Duration::from_secs(5);

/// How many late entries one window carries. The store takes a good part
/// of a second for each, and a new change waits for the window before it.
const LATE_WINDOW: usize = 4;

/// How long due late entries let new ones go first before they get a
/// window in between.
const LATE_PATIENCE: Duration = Duration::from_secs(5);

/// The clocks of a supervised feed (the tests shrink them).
#[derive(Debug, Clone, Copy)]
struct FeedTiming {
    /// How long a connection may stay silent before the feed sends its
    /// own `PING`. A half-open connection carries no close, so silence
    /// is the only sign of it.
    idle_ping: Duration,
    /// How long that `PING` may stay unanswered before the connection
    /// counts as dead.
    pong_budget: Duration,
    /// The budget of one started frame with its answer.
    frame_budget: Duration,
    /// How long a connection must have lasted for the next loss to start
    /// the reconnect backoff over; a hub that accepts and drops at once
    /// keeps climbing it.
    settled_after: Duration,
    /// Divides the reconnect delays; 1 outside the tests.
    backoff_divisor: u32,
    /// How long a consumer may keep reporting that it waits for a
    /// flow-control answer, with the answers sent and no delivery coming.
    stall_budget: Duration,
    /// How long an entry may keep failing to settle before the feed reads
    /// [`FeedState::Down`].
    stuck_budget: Duration,
}

impl Default for FeedTiming {
    fn default() -> Self {
        FeedTiming {
            idle_ping: Duration::from_secs(20),
            pong_budget: Duration::from_secs(10),
            frame_budget: Duration::from_secs(60),
            settled_after: Duration::from_secs(30),
            backoff_divisor: 1,
            stall_budget: Duration::from_secs(10),
            stuck_budget: STUCK_BUDGET,
        }
    }
}

/// An entry the serving store refused for its own content rather than for
/// a storage failure: retrying it cannot succeed, so only a rebuild past
/// its position can clear it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnapplicableEntry {
    pub transaction_id: TransactionId,
    pub position: u64,
    pub reason: String,
}

/// Whether the hub data feed is delivering.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FeedState {
    /// No connection attempt has ended yet: the feed waits for its first
    /// grant or runs its first handshake.
    #[default]
    Starting,
    /// The hub confirmed the subscriptions of the current connection and
    /// started every consumer over on it, so nothing is still owed to an
    /// earlier connection. It does not say that the backlog has been
    /// applied.
    Up,
    /// The connection ended, could not be made, or the feed was stopped.
    /// What was buffered before still reaches the pipeline.
    Down,
    /// Down, and the hub also rejected the credentials this edge asked
    /// for a new grant with. An expired grant alone reads
    /// [`FeedState::Down`]: its renewal is still open. The feed keeps
    /// retrying, and this stands until the hub accepts the edge again.
    Rejected,
}

/// What a supervised feed runs on ([`HubChangeSource::supervise`]).
pub struct HubFeedConfig {
    /// The bundle inside `PDP_API_KEY`: the hub address, and the
    /// credentials a renewal signs up with.
    pub bundle: BootstrapCredsBundle,
    /// The data directory with the signup identity and the signup record.
    pub data_dir: PathBuf,
    /// The slot the signup publishes its grant into
    /// ([`crate::HubPipelineConfig::feed_grant_slot`]). The feed dials
    /// once it holds a grant, and a later grant replaces the current one
    /// at the next connection.
    pub grants: watch::Receiver<Option<Arc<FeedGrant>>>,
    /// Stops the feed when it turns true. A dropped sender is not a stop.
    pub shutdown: watch::Receiver<bool>,
}

/// A running supervised feed.
pub struct HubFeed {
    /// The change source the ingest pipelines read; the KV side is
    /// [`KvSourceView::new`] over it. Dropping every handle of the source
    /// ends the feed.
    pub source: Arc<HubChangeSource>,
    /// The feed state, for [`crate::hub::run_pipeline_with_feed`].
    pub state: watch::Receiver<FeedState>,
    /// The one task of the feed. It ends on the shutdown signal, or once
    /// the source is dropped.
    pub task: JoinHandle<()>,
}

/// The hub data feed as one change source. The buffer holds the
/// transactions the WAL subscription delivered, ordered by position, and
/// the KV entries the granted KV consumers delivered (the cold-start
/// data); the ingest pipelines fetch out of both from the applied
/// position on. The buffer outlives the connections: the hub forgets an
/// entry once it is acknowledged, so from then on this copy is the one
/// that must reach the store.
pub struct HubChangeSource {
    inner: Mutex<FeedBuffer>,
    state: watch::Sender<FeedState>,
    unapplicable: watch::Sender<Option<UnapplicableEntry>>,
    kv_caught_up: watch::Sender<bool>,
    ack_notify: Notify,
}

#[derive(Clone)]
struct PendingAck {
    link_id: u64,
    reply: String,
    consumer: Option<String>,
    number: u64,
    stream_seq: u64,
    by_flow_control: bool,
}

#[derive(Clone)]
struct BufferedWal {
    transaction: ChangeTransaction,
    ack: Option<PendingAck>,
    due: Instant,
}

#[derive(Clone)]
struct BufferedKv {
    entry: KvEntry,
    ack: Option<PendingAck>,
}

struct FailingEntry {
    position: u64,
    first_failed: Instant,
    refused: Option<String>,
}

#[derive(Default)]
struct FcTracker {
    /// Deliveries (`consumer_seq -> stream_seq`) buffered on the current
    /// connection and not yet reported [`Settlement::Settled`].
    unsettled: BTreeMap<u64, u64>,
    /// Highest `(consumer_seq, stream_seq)` settled on the current
    /// connection with no earlier delivery still unsettled.
    settled_watermark: Option<(u64, u64)>,
    /// Last `(consumer_seq, stream_seq)` acknowledged via a `$JS.FC.*` reply.
    last_fc_sent: Option<(u64, u64)>,
    /// Settled deliveries waiting behind an earlier unsettled one.
    settled_ahead: BTreeMap<u64, u64>,
    /// Held `$JS.FC.*` reply subject waiting for settlement to advance
    /// before acknowledging.
    held_reply: Option<String>,
}

impl FcTracker {
    fn record_delivery(&mut self, number: u64, stream_seq: u64) {
        if self.settled_watermark.is_none_or(|(w, _)| number > w)
            && !self.settled_ahead.contains_key(&number)
        {
            self.unsettled.insert(number, stream_seq);
        }
    }

    fn mark_settled(&mut self, number: u64, stream_seq: u64) -> Option<String> {
        self.unsettled.remove(&number);
        if self.settled_watermark.is_none_or(|(w, _)| number > w) {
            self.settled_ahead.insert(number, stream_seq);
        }
        while let Some((&first_settled, _)) = self.settled_ahead.first_key_value() {
            if self
                .unsettled
                .first_key_value()
                .is_some_and(|(&first_unsettled, _)| first_unsettled < first_settled)
            {
                break;
            }
            if let Some((n, seq)) = self.settled_ahead.pop_first() {
                self.settled_watermark = Some((n, seq));
            }
        }
        if self.settled_watermark > self.last_fc_sent || self.unsettled.is_empty() {
            if let Some(target) = self.held_reply.take() {
                self.last_fc_sent = self.settled_watermark;
                return Some(format_fc_reply(&target, self.settled_watermark));
            }
        }
        None
    }
}

fn format_fc_reply(target: &str, watermark: Option<(u64, u64)>) -> String {
    match watermark {
        Some((number, stream_seq)) => {
            let headers = format!(
                "NATS/1.0\r\nNats-Last-Consumer: {number}\r\nNats-Last-Stream: {stream_seq}\r\n\r\n"
            );
            format!("HPUB {target} {0} {0}\r\n{headers}\r\n", headers.len())
        }
        None => format!("PUB {target} 0\r\n\r\n"),
    }
}

#[derive(Default)]
struct FeedBuffer {
    transactions: Vec<BufferedWal>,
    /// The last window carried late entries (below `from`).
    late_served: bool,
    kv_entries: Vec<BufferedKv>,
    /// The deliver subjects of the KV bindings the current connection
    /// subscribed: a frame on one of them is a KV entry, not a WAL
    /// transaction.
    kv_deliver_subjects: Vec<String>,
    /// Generation id of the currently attached [`FeedLink`].
    active_link: u64,
    /// Outbound protocol frames (explicit acks and released flow-control
    /// replies) ready for the active [`FeedLink`] to write.
    ready_frames: VecDeque<String>,
    /// Per-consumer flow-control ack trackers on the active connection.
    fc_trackers: HashMap<String, FcTracker>,
    /// Per-plane reconnect redelivery trackers on the active connection.
    /// A pass completes only when `pending == 0` is observed on that link
    /// (or when the consumer bind reports an empty bucket).
    kv_pass_active: [bool; 2],
    kv_pass_entries: [BTreeMap<String, KvEntry>; 2],
    /// Completed KV reconciliation transactions waiting for `KvSourceView::fetch`.
    kv_reconciles: VecDeque<ChangeTransaction>,
    /// Transactions that failed to settle and have not settled since.
    failing: HashMap<TransactionId, FailingEntry>,
    newest_seen: Option<u64>,
    newest_kv_seen: Option<u64>,
    last_live: Option<Instant>,
}

impl HubChangeSource {
    /// An empty source, with the KV deliver subjects of its connection.
    fn buffering(kv_deliver_subjects: Vec<String>) -> Self {
        Self {
            inner: Mutex::new(FeedBuffer {
                kv_deliver_subjects,
                ..FeedBuffer::default()
            }),
            state: watch::Sender::new(FeedState::Starting),
            unapplicable: watch::Sender::new(None),
            kv_caught_up: watch::Sender::new(false),
            ack_notify: Notify::new(),
        }
    }

    /// Dials the bundle's NATS URL under the signup's feed grant and
    /// binds the consumers it names. The first connection failure is an
    /// error of this call. Afterwards the feed reconnects by itself with
    /// the reconnect backoff until the source is dropped, and it keeps
    /// answering the pipeline with what it buffered. It has no signup
    /// identity, so it cannot renew an expired grant and no stop signal
    /// reaches it: [`HubChangeSource::supervise`] does both.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the subject derivation fails or
    /// the handshake produces no subscription (connect, greeting,
    /// subscription, or write failure within [`FEED_TIMEOUT`]).
    pub async fn connect(
        bundle: &BootstrapCredsBundle,
        grant: Option<&FeedGrant>,
    ) -> Result<Arc<Self>, SyncError> {
        let grant = grant.map_or_else(|| FeedGrant::bootstrap(bundle), FeedGrant::clone);
        let supervisor = FeedSupervisor {
            address: HubAddress::of(bundle)?,
            bundle: bundle.clone(),
            data_dir: None,
            grants: None,
            grant: Some(Arc::new(grant)),
            renew: false,
            refusal_logged: false,
            rejected: false,
            acks: AckAccess::Assumed,
            timing: FeedTiming::default(),
            next_link_id: 1,
        };
        let mut supervisor = supervisor;
        let link = supervisor.dial(FEED_TIMEOUT).await.map_err(|f| f.error)?;
        let source = Arc::new(Self::buffering(Vec::new()));
        let (weak, dropped) = (Arc::downgrade(&source), source.feed_state());
        tokio::spawn(async move {
            tokio::select! {
                () = source_dropped(dropped) => {}
                () = supervisor.run(weak, Some(link)) => {}
            }
        });
        Ok(source)
    }

    /// Starts the feed as one background task and returns at once: it
    /// waits for the signup's grant, dials, and from then on keeps the
    /// feed alive. A lost connection is dialed again after a jittered
    /// backoff (CONTRACT §7.4), and a grant that expired or that the hub
    /// refuses is renewed through a new signup. Must be called inside a
    /// Tokio runtime.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the bundle names no usable hub
    /// address or a transport this build does not speak; no retry can
    /// change either.
    pub fn supervise(config: HubFeedConfig) -> Result<HubFeed, SyncError> {
        Self::supervise_with(config, FeedTiming::default())
    }

    fn supervise_with(config: HubFeedConfig, timing: FeedTiming) -> Result<HubFeed, SyncError> {
        let supervisor = FeedSupervisor {
            address: HubAddress::of(&config.bundle)?,
            bundle: config.bundle,
            data_dir: Some(config.data_dir),
            grants: Some(config.grants),
            grant: None,
            renew: false,
            refusal_logged: false,
            rejected: false,
            acks: AckAccess::Assumed,
            timing,
            next_link_id: 1,
        };
        supervisor.transport()?;
        let source = Arc::new(Self::buffering(Vec::new()));
        let state = source.feed_state();
        let (weak, dropped) = (Arc::downgrade(&source), source.feed_state());
        let shutdown = config.shutdown;
        let task = tokio::spawn(async move {
            // Dropping the losing branch closes the socket: every
            // buffered entry is complete, and one whose ack was not sent
            // is delivered again on the next bind.
            tokio::select! {
                biased;
                () = stop_requested(shutdown) => tracing::info!("the hub data feed stopped"),
                () = source_dropped(dropped) => {}
                () = supervisor.run(weak.clone(), None) => {}
            }
            if let Some(source) = weak.upgrade() {
                source.set_state(FeedState::Down);
            }
        });
        Ok(HubFeed {
            source,
            state,
            task,
        })
    }

    /// The feed state. The channel closes when the source is dropped.
    #[must_use]
    pub fn feed_state(&self) -> watch::Receiver<FeedState> {
        self.state.subscribe()
    }

    /// Signals an entry the serving store refused for its own content:
    /// retrying it cannot succeed, so only a rebuild past its position can
    /// clear it. Returns to `None` once that entry settles.
    #[must_use]
    pub fn unapplicable(&self) -> watch::Receiver<Option<UnapplicableEntry>> {
        self.unapplicable.subscribe()
    }

    /// Signals `true` once both KV planes (`policy-data` and `policy-files`)
    /// have completed their initial backlog (`pending == 0` in the `JetStream`
    /// ack subject, or an empty consumer on bind) and every buffered KV entry
    /// has settled onto the snapshot store.
    #[must_use]
    pub fn kv_caught_up(&self) -> watch::Receiver<bool> {
        self.kv_caught_up.subscribe()
    }

    fn begin_link(&self, link_id: u64, kv_deliver_subjects: Vec<String>, empty: [bool; 2]) {
        self.start_link(link_id, kv_deliver_subjects);
        self.mark_empty_kv_planes(empty);
    }

    fn mark_empty_kv_planes(&self, empty: [bool; 2]) {
        if empty[0] {
            self.mark_kv_plane_empty(KvPlane::PolicyData);
        }
        if empty[1] {
            self.mark_kv_plane_empty(KvPlane::PolicyFiles);
        }
    }

    fn mark_kv_plane_empty(&self, plane: KvPlane) {
        let plane_idx = match plane {
            KvPlane::PolicyData => 0,
            KvPlane::PolicyFiles => 1,
        };
        let caught_up = {
            let mut buffer = self.lock();
            buffer.kv_pass_active[plane_idx] = false;
            Self::is_kv_caught_up(&buffer)
        };
        if caught_up {
            let _ = self.kv_caught_up.send(true);
        }
    }

    fn is_kv_caught_up(buffer: &FeedBuffer) -> bool {
        !buffer.kv_pass_active[0]
            && !buffer.kv_pass_active[1]
            && buffer.kv_entries.is_empty()
            && buffer.kv_reconciles.is_empty()
    }

    fn start_link(&self, link_id: u64, kv_deliver_subjects: Vec<String>) {
        let mut buffer = self.lock();
        buffer.active_link = link_id;
        buffer.kv_deliver_subjects = kv_deliver_subjects;
        buffer.ready_frames.clear();
        buffer.fc_trackers.clear();
        buffer.kv_pass_active = [true, true];
        buffer.kv_pass_entries = [BTreeMap::new(), BTreeMap::new()];
        for item in &mut buffer.transactions {
            if item.ack.as_ref().is_some_and(|a| a.link_id != link_id) {
                item.ack = None;
            }
        }
        for item in &mut buffer.kv_entries {
            if item.ack.as_ref().is_some_and(|a| a.link_id != link_id) {
                item.ack = None;
            }
        }
    }

    fn take_ready_frames(&self) -> Vec<String> {
        self.lock().ready_frames.drain(..).collect()
    }

    fn is_stuck(&self, budget: Duration) -> bool {
        self.lock().is_stuck(budget)
    }

    fn time_until_stuck(&self, budget: Duration) -> Option<Duration> {
        self.lock().time_until_stuck(budget)
    }

    /// Handles a flow-control request for a `flow_control`-acked consumer:
    /// replies immediately when all buffered deliveries on that consumer
    /// have settled, otherwise holds the reply until they settle so the
    /// hub never advances its ack floor past unsettled data.
    fn handle_fc_ack_request(&self, consumer: &str, target: &str) -> Option<String> {
        let mut buffer = self.lock();
        let tracker = buffer.fc_trackers.entry(consumer.to_string()).or_default();
        if tracker.unsettled.is_empty() || tracker.settled_watermark > tracker.last_fc_sent {
            tracker.last_fc_sent = tracker.settled_watermark;
            Some(format_fc_reply(target, tracker.settled_watermark))
        } else {
            tracker.held_reply = Some(target.to_string());
            None
        }
    }

    fn fc_waiting_on_settlement(&self, consumer: &str) -> bool {
        self.lock()
            .fc_trackers
            .get(consumer)
            .is_some_and(|tracker| !tracker.unsettled.is_empty())
    }

    fn set_state(&self, state: FeedState) {
        self.state.send_if_modified(|current| {
            let changed = *current != state;
            *current = state;
            changed
        });
    }

    /// Buffers one wire frame: `line` is the protocol line, `headers`
    /// the header block of an `HMSG` (empty on a plain `MSG`), `payload`
    /// the frame body. The live hub's wire (the 2026-12-26 capture): the
    /// KV entries ride plain `MSG`s on the bucket subjects themselves
    /// (`$KV.<stream>.<key…>`) with the ack reply carrying the stream
    /// sequence, while the `deliver.<env>.…` subscriptions carry only
    /// the control frames — so a frame is a KV entry when its subject
    /// names the bucket namespace (or one of the KV deliver subjects
    /// this connection subscribed, the shape a header-pushing server
    /// delivers). A KV payload that does not decode is dropped with a
    /// warning, never invented into an entry. Any other `MSG`/`HMSG`
    /// payload decodes as a change transaction and enters the WAL
    /// buffer in position order — a duplicate position keeps the first
    /// copy (a mirror replay carries the same content; if it does not,
    /// the convergent merge still settles it).
    #[cfg(test)]
    fn buffer_frame(&self, line: &str, headers: &str, payload: &[u8]) {
        let link_id = self.lock().active_link;
        let _ = self.buffer_frame_for(line, headers, payload, link_id, |_| false);
    }

    /// Buffers one wire frame and returns `true` when it is a data entry
    /// whose acknowledgement is deferred until [`ChangeSource::report`]
    /// marks it [`Settlement::Settled`].
    fn buffer_frame_for(
        &self,
        line: &str,
        headers: &str,
        payload: &[u8],
        link_id: u64,
        is_flow_control: impl Fn(&str) -> bool,
    ) -> bool {
        let tokens: Vec<&str> = line.split_whitespace().collect();
        let subject = tokens.get(1).copied().unwrap_or_default();
        let reply = reply_subject(&tokens);

        if subject.is_empty() {
            return false;
        }
        // A removed KV key arrives as an acknowledged delivery on the
        // bucket subject with no payload: data, unlike the control frames.
        let bucket_frame = subject.starts_with(crate::kv_snapshot::KV_SUBJECT_PREFIX);
        let kv_removal =
            payload.is_empty() && bucket_frame && reply.is_some_and(|r| r.starts_with(ACK_PREFIX));
        if payload.is_empty() && !kv_removal {
            // A JetStream idle-heartbeat or flow-control frame: control,
            // not data — the quiet budget keeps counting true silence.
            tracing::trace!(subject = %subject, "the hub data feed carried a control frame");
            return false;
        }
        let parsed_delivery = reply
            .filter(|r| r.starts_with(ACK_PREFIX))
            .and_then(delivery_of);
        let delivery_pending = parsed_delivery.as_ref().map(|d| d.pending);
        let pending_ack = reply
            .filter(|r| r.starts_with(ACK_PREFIX))
            .map(|r| {
                let consumer = parsed_delivery.as_ref().map(|d| d.consumer.to_string());
                let by_flow_control = consumer.as_deref().is_some_and(&is_flow_control);
                PendingAck {
                    link_id,
                    reply: r.to_string(),
                    consumer,
                    number: parsed_delivery.as_ref().map_or(0, |d| d.number),
                    stream_seq: parsed_delivery.as_ref().map_or(0, |d| d.stream_seq),
                    by_flow_control,
                }
            });
        let kv_frame =
            bucket_frame || self.lock().kv_deliver_subjects.iter().any(|kv| kv == subject);
        if kv_frame {
            let Some(mut entry) = decode_kv_entry(subject, reply, headers, payload) else {
                tracing::warn!(
                    subject = %subject,
                    bytes = payload.len(),
                    "the hub data feed carried a KV delivery that does not decode"
                );
                return false;
            };
            if kv_removal {
                // A purge marker removes the key like a delete marker.
                entry.operation = KvOperation::Delete;
            }
            self.buffer_entry(entry, pending_ack, delivery_pending);
            return true;
        }
        let stream_seq = parsed_delivery.as_ref().map(|d| d.stream_seq);
        let Some(transaction) = decode_wal_transaction(payload, stream_seq) else {
            tracing::warn!(
                subject = %subject,
                bytes = payload.len(),
                "the hub data feed carried a payload that is not a change transaction"
            );
            return false;
        };
        let mut buffer = self.lock();
        if let Some(ack) = &pending_ack {
            if ack.by_flow_control {
                if let Some(consumer) = &ack.consumer {
                    buffer
                        .fc_trackers
                        .entry(consumer.clone())
                        .or_default()
                        .record_delivery(ack.number, ack.stream_seq);
                }
            }
        }
        buffer.insert(transaction, pending_ack);
        if buffer.newest_seen.is_none_or(|newest| {
            newest < buffer.transactions.last().map_or(0, |item| item.transaction.position)
        }) {
            buffer.newest_seen = buffer.transactions.last().map(|item| item.transaction.position);
        }
        buffer.last_live = Some(Instant::now());
        true
    }

    /// Buffers one decoded KV entry: a redelivery of the same key keeps
    /// only the strictly newest hub sequence (the KV bucket holds one
    /// value per key; a replay settles through the convergent merge
    /// either way). Any superseded delivery for the same key is
    /// acknowledged immediately once replaced by a newer sequence on the
    /// same link, or settled together with it.
    fn buffer_entry(&self, entry: KvEntry, ack: Option<PendingAck>, pending: Option<u64>) {
        let position = entry.position();
        let plane = entry.plane;
        let plane_idx = match plane {
            KvPlane::PolicyData => 0,
            KvPlane::PolicyFiles => 1,
        };
        let mut buffer = self.lock();
        if buffer.kv_pass_active[plane_idx] {
            let replace = buffer.kv_pass_entries[plane_idx]
                .get(&entry.key)
                .is_none_or(|kept| entry.hub_seq >= kept.hub_seq);
            if replace {
                buffer.kv_pass_entries[plane_idx].insert(entry.key.clone(), entry.clone());
            }
            if pending == Some(0) {
                buffer.kv_pass_active[plane_idx] = false;
                let entries: Vec<KvEntry> = std::mem::take(&mut buffer.kv_pass_entries[plane_idx])
                    .into_values()
                    .collect();
                let pass_id = buffer.active_link.max(1);
                let tx = reconcile_to_transaction(&KvReconcilePass { plane, entries }, pass_id);
                buffer.kv_reconciles.push_back(tx);
            }
        }
        if let Some(pending) = &ack {
            if pending.by_flow_control {
                if let Some(consumer) = &pending.consumer {
                    buffer
                        .fc_trackers
                        .entry(consumer.clone())
                        .or_default()
                        .record_delivery(pending.number, pending.stream_seq);
                }
            }
        }
        let active_link = buffer.active_link;
        let mut superseded_acks = Vec::new();
        buffer.kv_entries.retain(|kept| {
            let replace = kept.entry.plane == entry.plane
                && kept.entry.key == entry.key
                && kept.entry.hub_seq <= entry.hub_seq;
            if replace {
                if let Some(old_ack) = &kept.ack {
                    if old_ack.link_id == active_link && kept.entry.hub_seq < entry.hub_seq {
                        superseded_acks.push(old_ack.clone());
                    }
                }
            }
            !replace
        });
        for old_ack in superseded_acks {
            buffer.enqueue_ack(&old_ack);
        }
        buffer.kv_entries.push(BufferedKv { entry, ack });
        if buffer
            .newest_kv_seen
            .is_none_or(|newest| newest < position)
        {
            buffer.newest_kv_seen = Some(position);
        }
        buffer.last_live = Some(Instant::now());
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FeedBuffer> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn publish_unapplicable(&self, entry: Option<UnapplicableEntry>) {
        self.unapplicable.send_if_modified(|current| {
            let changed = *current != entry;
            *current = entry;
            changed
        });
    }
}

impl FeedBuffer {
    /// Inserts one transaction in position order; a position already held
    /// keeps its copy and refreshes its pending ack when a redelivery
    /// carries one.
    fn insert(&mut self, transaction: ChangeTransaction, ack: Option<PendingAck>) {
        match self
            .transactions
            .binary_search_by_key(&transaction.position, |item| item.transaction.position)
        {
            Ok(slot) => {
                if ack.is_some() {
                    self.transactions[slot].ack = ack;
                }
            }
            Err(slot) => {
                self.transactions.insert(
                    slot,
                    BufferedWal {
                        transaction,
                        ack,
                        due: Instant::now(),
                    },
                );
            }
        }
    }

    fn enqueue_ack(&mut self, ack: &PendingAck) {
        if ack.link_id != self.active_link {
            return;
        }
        if ack.by_flow_control {
            if let Some(consumer) = &ack.consumer {
                if let Some(reply) = self
                    .fc_trackers
                    .entry(consumer.clone())
                    .or_default()
                    .mark_settled(ack.number, ack.stream_seq)
                {
                    self.ready_frames.push_back(reply);
                }
            }
        } else {
            self.ready_frames
                .push_back(format!("PUB {} 0\r\n\r\n", ack.reply));
        }
    }

    fn record_failure(&mut self, transaction: &ChangeTransaction, refused: Option<String>) {
        let entry = self
            .failing
            .entry(transaction.transaction_id.clone())
            .or_insert_with(|| FailingEntry {
                position: transaction.position,
                first_failed: Instant::now(),
                refused: None,
            });
        if refused.is_some() {
            entry.refused = refused;
        }
    }

    fn is_stuck(&self, budget: Duration) -> bool {
        self.failing
            .values()
            .any(|entry| entry.first_failed.elapsed() >= budget)
    }

    fn time_until_stuck(&self, budget: Duration) -> Option<Duration> {
        self.failing
            .values()
            .map(|entry| budget.saturating_sub(entry.first_failed.elapsed()))
            .min()
    }

    fn first_refused(&self) -> Option<UnapplicableEntry> {
        self.failing
            .iter()
            .filter_map(|(id, entry)| {
                entry.refused.as_ref().map(|reason| UnapplicableEntry {
                    transaction_id: id.clone(),
                    position: entry.position,
                    reason: reason.clone(),
                })
            })
            .min_by_key(|entry| entry.position)
    }

    /// Offers unsettled entries below `from` (late/out-of-order arrivals):
    /// new entries (`>= from`) go first so a revoke never waits behind
    /// replays, and overdue late entries alternate so a steady stream
    /// never starves them. Unsettled entries are never dropped.
    fn offer_late(&mut self, from: u64, limit: usize) -> Vec<ChangeTransaction> {
        let now = Instant::now();
        let has_forward = self
            .transactions
            .iter()
            .any(|item| item.transaction.position >= from);
        let overdue = self
            .transactions
            .iter()
            .any(|item| item.transaction.position < from && item.due + LATE_PATIENCE <= now);
        self.late_served = !has_forward || (overdue && !self.late_served);
        if !self.late_served {
            return Vec::new();
        }
        let count = LATE_WINDOW.min(limit.saturating_sub(1)).max(1);
        let mut window = Vec::new();
        for item in self
            .transactions
            .iter_mut()
            .filter(|item| item.transaction.position < from && item.due <= now)
            .take(count)
        {
            window.push(item.transaction.clone());
            item.due = now + RETRY_PAUSE;
        }
        window
    }
}

/// The reply-subject prefix of a `JetStream` delivery: the ack target.
const ACK_PREFIX: &str = "$JS.ACK.";

/// The reply-subject prefix of a `JetStream` flow-control request.
const FLOW_CONTROL_PREFIX: &str = "$JS.FC.";

/// The reply subject of a split delivery line, when it names one:
/// `MSG <subject> <sid> [reply] <size>` and
/// `HMSG <subject> <sid> [reply] <header size> <total size>`.
fn reply_subject<'a>(tokens: &[&'a str]) -> Option<&'a str> {
    match (tokens.first().copied(), tokens.len()) {
        (Some("MSG"), 5..) | (Some("HMSG"), 6..) => Some(tokens[3]),
        _ => None,
    }
}

/// What an ack subject says about its delivery.
#[derive(Debug, PartialEq, Eq)]
struct Delivery<'a> {
    consumer: &'a str,
    /// How many times the server has delivered this entry (1 on first
    /// delivery, >= 2 on redelivery after `ack_wait`).
    delivered: u64,
    /// The sequence of the entry in its stream.
    stream_seq: u64,
    /// The number the consumer gave this delivery.
    number: u64,
    /// Remaining messages pending in the consumer backlog after this delivery.
    pending: u64,
}

/// Reads `$JS.ACK.[<domain>.<account>.]<stream>.<consumer>.<delivered>.
/// <stream seq>.<consumer seq>.<timestamp>.<pending>`, the bracketed part
/// only across a `JetStream` domain. `None` for a shape this feed does not
/// know, which then goes unchecked.
/// Decodes one WAL payload into a [`ChangeTransaction`]. Accepts both the
/// internal [`ChangeTransaction`] JSON shape (used by unit and stub-hub tests)
/// and the live Permit Cloud `opal.wal.<env>` format (`id`, `timestamp` in
/// nanoseconds, `operations` with `set-fact`/`delete-fact`/`set-relation`/
/// `delete-relation`).
#[derive(serde::Deserialize)]
struct CloudWalEnvelope {
    timestamp: u64,
    #[serde(default)]
    source: Option<CloudWalSource>,
    operations: Vec<serde_json::Value>,
}

#[derive(serde::Deserialize)]
struct CloudWalSource {
    commit_lsn: Option<u64>,
}

/// Extracts the exact raw `"id"` token (preserving full 128-bit integer digits
/// without `serde_json::Value`'s `f64` rounding) or quoted string.
fn extract_raw_cloud_id(payload: &[u8]) -> Option<String> {
    // The id is scraped from the raw text because a 128-bit id loses
    // precision through a JSON number. The scan reads only an `"id"` key
    // at the top level of the envelope: an unanchored find would take the
    // first `"id"` anywhere, and a nested one (say inside an operation's
    // attributes) would name the transaction for two distinct streams.
    let text = std::str::from_utf8(payload).ok()?;
    let bytes = text.as_bytes();
    let (mut depth, mut index) = (0u32, 0usize);
    while index < bytes.len() {
        if bytes[index] == b'"' {
            // A JSON string, a key or a value: read it whole, escapes
            // included, and only then test whether it names `id` at the
            // top level and is followed by a colon.
            let content = index + 1;
            let mut end = content;
            while end < bytes.len() && bytes[end] != b'"' {
                if bytes[end] == b'\\' {
                    end += 1;
                }
                end += 1;
            }
            if end < bytes.len() && depth == 1 && &text[content..end] == "id" {
                let after = text[end + 1..].trim_start();
                let Some(after) = after.strip_prefix(':') else {
                    index = end + 1;
                    continue;
                };
                let after = after.trim_start();
                if let Some(rest) = after.strip_prefix('"') {
                    let value_end = rest.find('"')?;
                    return Some(rest[..value_end].to_string());
                }
                let value_end = after
                    .find(|c: char| !c.is_ascii_digit())
                    .unwrap_or(after.len());
                if value_end == 0 {
                    return None;
                }
                return Some(after[..value_end].to_string());
            }
            index = if end < bytes.len() { end + 1 } else { bytes.len() };
            continue;
        }
        match bytes[index] {
            b'{' => depth += 1,
            b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
        index += 1;
    }
    None
}

fn decode_wal_transaction(payload: &[u8], stream_seq: Option<u64>) -> Option<ChangeTransaction> {
    if let Ok(tx) = serde_json::from_slice::<ChangeTransaction>(payload) {
        return Some(tx);
    }
    let env: CloudWalEnvelope = serde_json::from_slice(payload).ok()?;
    let tx_id = extract_raw_cloud_id(payload)?;
    let ts_ms = env.timestamp / 1_000_000;
    let position = stream_seq
        .or_else(|| env.source.and_then(|s| s.commit_lsn))
        .unwrap_or(1);
    let raw_ops = &env.operations;
    let mut operations = Vec::with_capacity(raw_ops.len());
    for op in raw_ops {
        // An operation the decoder cannot convert refuses the whole
        // transaction: applying the convertible rest would shrink the
        // change silently while the stream moves on past it.
        let converted = convert_cloud_wal_op(op, ts_ms)?;
        operations.push(converted);
    }
    Some(ChangeTransaction {
        transaction_id: TransactionId(tx_id),
        position,
        timestamp_millis: i64::try_from(ts_ms).unwrap_or(i64::MAX),
        operations,
    })
}

fn quote_part(part: &str) -> String {
    if part.contains(',') || part.contains('"') || part.contains(' ') {
        format!("'{part}'")
    } else {
        part.to_string()
    }
}

fn convert_cloud_wal_op(op: &serde_json::Value, version: u64) -> Option<ChangeOperation> {
    let op_type = op.get("type").and_then(serde_json::Value::as_str)?;
    let payload = op.get("payload")?.as_object()?;
    match op_type {
        "set-fact" | "delete-fact" => {
            let kind = payload.get("kind").and_then(serde_json::Value::as_str)?;
            let key = payload.get("key").and_then(serde_json::Value::as_str)?;
            let record = match kind {
                "actor" => format!("actor:{key}"),
                "instance" => {
                    let rtype = payload.get("type").and_then(serde_json::Value::as_str)?;
                    format!("instance:[{},{}]", quote_part(rtype), quote_part(key))
                }
                _ => return None,
            };
            let action = if op_type == "set-fact" {
                OperationAction::Set
            } else {
                OperationAction::Delete
            };
            let value = if action == OperationAction::Set {
                payload
                    .get("attributes")
                    .filter(|v| v.is_object())
                    .cloned()
            } else {
                None
            };
            Some(ChangeOperation {
                record,
                action,
                value,
                version,
            })
        }
        "set-relation" | "delete-relation" => {
            let source = payload.get("source")?.as_object()?;
            let target = payload.get("target")?.as_object()?;
            let rel_key = payload.get("key").and_then(serde_json::Value::as_str)?;
            let src_kind = source.get("kind").and_then(serde_json::Value::as_str)?;
            let dst_kind = target.get("kind").and_then(serde_json::Value::as_str)?;
            let src_key = source.get("key").and_then(serde_json::Value::as_str)?;
            let dst_type = target.get("type").and_then(serde_json::Value::as_str)?;
            let dst_key = target.get("key").and_then(serde_json::Value::as_str)?;
            let record = match (src_kind, dst_kind) {
                ("actor", "instance") => format!(
                    "assigned:[{},{},{},{}]",
                    quote_part(src_key),
                    quote_part(dst_type),
                    quote_part(dst_key),
                    quote_part(rel_key)
                ),
                ("instance", "instance") => {
                    let src_type = source.get("type").and_then(serde_json::Value::as_str)?;
                    format!(
                        "related:[{},{},{},{},{}]",
                        quote_part(src_type),
                        quote_part(src_key),
                        quote_part(dst_type),
                        quote_part(dst_key),
                        quote_part(rel_key)
                    )
                }
                _ => return None,
            };
            let action = if op_type == "set-relation" {
                OperationAction::Set
            } else {
                OperationAction::Delete
            };
            Some(ChangeOperation {
                record,
                action,
                value: None,
                version,
            })
        }
        _ => None,
    }
}

fn delivery_of(ack: &str) -> Option<Delivery<'_>> {
    let tokens: Vec<&str> = ack.strip_prefix(ACK_PREFIX)?.split('.').collect();
    let base = match tokens.len() {
        7 => 0,
        9.. => 2,
        _ => return None,
    };
    Some(Delivery {
        consumer: tokens[base + 1],
        delivered: tokens[base + 2].parse().ok()?,
        stream_seq: tokens[base + 3].parse().ok()?,
        number: tokens[base + 4].parse().ok()?,
        pending: tokens[base + 6].parse().ok()?,
    })
}

/// The consumer a flow-control subject names. It is read from the end:
/// `$JS.FC.<stream>.<consumer>.<token>`, or with the server's
/// `js_ack_fc_v2` flag `$JS.FC.<domain>.<account>.<stream>.<consumer>.<token>`
/// (both measured on nats-server 2.15.3).
fn flow_control_consumer(subject: &str) -> Option<&str> {
    subject
        .strip_prefix(FLOW_CONTROL_PREFIX)?
        .rsplit('.')
        .nth(1)
}

/// Resolves once the stop signal is raised, and never when its sender is
/// gone without raising it: nobody can ask for the stop any more, and a
/// feed that ended there would silently stop carrying revokes.
async fn stop_requested(mut shutdown: watch::Receiver<bool>) {
    if shutdown.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Resolves once the source, the owner of the state channel, is dropped.
async fn source_dropped(mut state: watch::Receiver<FeedState>) {
    while state.changed().await.is_ok() {}
}

/// Why one feed connection ended, or could not be made.
#[derive(Debug)]
struct FeedFailure {
    error: SyncError,
    /// The grant is what failed (expired or refused credentials, a
    /// consumer the hub no longer holds), so dialing again under the same
    /// grant cannot help: sign up again first.
    renew: bool,
    /// What the end of the connection says about the acks.
    acks: AckAccess,
}

impl From<SyncError> for FeedFailure {
    fn from(error: SyncError) -> Self {
        FeedFailure {
            error,
            renew: false,
            acks: AckAccess::Assumed,
        }
    }
}

impl FeedFailure {
    /// The connection failed; the grant may still be good.
    fn link(reason: impl Into<String>) -> Self {
        SyncError::Hub(reason.into()).into()
    }

    /// The hub does not serve this grant.
    fn grant(reason: impl Into<String>) -> Self {
        FeedFailure {
            renew: true,
            ..Self::link(reason)
        }
    }

    /// An `-ERR` the hub answered: an authentication or permission
    /// refusal rejects the grant, anything else (a stale connection, a
    /// connection limit, a restart) only ends the connection.
    fn refusal(line: &str) -> Self {
        let detail = protocol_error(line).unwrap_or(line);
        let reason = format!("the hub refused the data feed: {detail}");
        if rejects_credentials(detail) {
            Self::grant(reason)
        } else {
            Self::link(reason)
        }
    }

    fn read(error: &SyncError) -> Self {
        Self::link(format!("the hub data feed read failed: {error}"))
    }
}

/// One connection past its handshake.
struct FeedLink {
    id: u64,
    wire: Wire,
    /// The `PING`s of the handshake the hub has not answered yet. The
    /// answer to the last one confirms the subscriptions: a refusal of
    /// them arrives before it.
    pongs_owed: u32,
    kv_deliver_subjects: Vec<String>,
    /// The deliveries that arrived before the binds were answered. None
    /// of them is acknowledged yet.
    early: Vec<WireFrame>,
    /// How far each bound consumer has counted.
    progress: Vec<ConsumerProgress>,
    /// The hub denied the acks of an earlier connection: the feed stays
    /// down until one went through on this one.
    acks_unproven: bool,
    /// An ack is out with a `PING` behind it, which a denial would precede.
    ack_probed: bool,
    stall_budget: Duration,
    /// A consumer stalled on an earlier connection: the feed stays down
    /// until this one has outlived the time a stall takes to show.
    up_hold: Option<UpHold>,
    /// KV planes whose bind answer reported zero delivered and zero pending.
    empty_kv_planes: [bool; 2],
}

impl FeedLink {
    fn may_read_up(&self) -> bool {
        !self.acks_unproven && self.up_hold.is_none() && self.awaited().is_none()
    }

    /// A consumer whose bind answer counts deliveries that have not
    /// arrived yet.
    fn awaited(&self) -> Option<&ConsumerProgress> {
        self.progress
            .iter()
            .find(|progress| progress.next.is_some_and(|next| next <= progress.announced))
    }

    /// Checks one frame against the count of its consumer. Every delivery
    /// carries the next number, and a heartbeat names the last one; a
    /// consumer that was reset starts over at 1.
    fn count_delivery(&mut self, frame: &WireFrame) -> Result<(), FeedFailure> {
        let missed = |durable: &str, next: u64, got: u64| {
            FeedFailure::link(format!(
                "the hub data feed missed a delivery of {durable}: expected number {next}, the hub is at {got}"
            ))
        };
        if let Some(delivery) = frame.reply().and_then(delivery_of) {
            let number = delivery.number;
            if let Some(progress) = self.progress.iter_mut().find(|p| p.durable == delivery.consumer) {
                if delivery.delivered > 1 && progress.next.is_some_and(|next| number < next) {
                    // Redelivery of an earlier unacknowledged entry: does
                    // not move the consumer sequence backwards or signal a gap.
                    return Ok(());
                }
                match progress.next {
                    Some(next) if number != next && number != 1 => {
                        return Err(missed(delivery.consumer, next, number));
                    }
                    _ => progress.next = Some(number.saturating_add(1)),
                }
                progress.arrived = Some((number, delivery.stream_seq));
            }
        } else if let Some(last) = frame.last_consumer_sequence() {
            let subject = frame.subject();
            if let Some(progress) = self.progress.iter().find(|p| p.deliver_subject == subject) {
                if let Some(next) = progress.next.filter(|next| last >= *next) {
                    return Err(missed(&progress.durable, next, last));
                }
            }
        }
        Ok(())
    }
}

impl FeedLink {
    fn consumer_acks_by_flow_control(&self, consumer: &str) -> bool {
        self.progress
            .iter()
            .any(|p| p.acks_by_flow_control && p.durable == consumer)
    }

    /// What this frame asks the feed to publish immediately, if anything.
    /// Explicit acks of buffered data entries are deferred until
    /// [`ChangeSource::report`] settles them; for `flow_control`-acked
    /// consumers, flow-control replies are also held until buffered
    /// deliveries settle so the hub never advances its ack floor past
    /// unsettled data.
    fn answer_to(
        &self,
        frame: &WireFrame,
        source: &HubChangeSource,
        deferred_data: bool,
    ) -> Option<String> {
        let target = frame.reply().or_else(|| frame.stalled_on())?;
        if target.starts_with(FLOW_CONTROL_PREFIX) {
            let consumer = flow_control_consumer(target).unwrap_or_default();
            if self.consumer_acks_by_flow_control(consumer) {
                return source.handle_fc_ack_request(consumer, target);
            }
            let arrived = self
                .progress
                .iter()
                .find(|progress| progress.durable == consumer)
                .and_then(|progress| progress.arrived);
            return Some(format_fc_reply(target, arrived));
        }
        if deferred_data {
            return None;
        }
        // Non-data frames (or undecodable payloads dropped with a warning)
        // on explicit-ack consumers still answer their `$JS.ACK.*` reply.
        let consumer = delivery_of(target).map(|delivery| delivery.consumer);
        let by_flow_control = consumer.is_some_and(|c| self.consumer_acks_by_flow_control(c));
        (target.starts_with(ACK_PREFIX) && !by_flow_control)
            .then(|| format!("PUB {target} 0\r\n\r\n"))
    }
}

impl FeedLink {
    /// Fails the connection when the consumer behind this frame is
    /// stalled. The consumer is found by the subject it delivers on, so a
    /// request whose own subject has an unknown form counts as well.
    fn watch_stall(
        &mut self,
        frame: &WireFrame,
        source: &HubChangeSource,
    ) -> Result<(), FeedFailure> {
        let waits = frame
            .reply()
            .or_else(|| frame.stalled_on())
            .is_some_and(|target| target.starts_with(FLOW_CONTROL_PREFIX));
        if !waits {
            return Ok(());
        }
        let (now, budget, subject) = (Instant::now(), self.stall_budget, frame.subject());
        let Some(progress) = self.progress.iter_mut().find(|p| p.deliver_subject == subject) else {
            return Ok(());
        };
        if progress.acks_by_flow_control && source.fc_waiting_on_settlement(&progress.durable) {
            // We intentionally held the flow-control reply until buffered
            // deliveries settle; `stuck_budget` governs slow/failing apply.
            return Ok(());
        }
        if !progress.stalls(now, budget) {
            return Ok(());
        }
        Err(FeedFailure {
            acks: AckAccess::Ignored,
            ..FeedFailure::link(format!(
                "the hub data feed consumer {} is stalled: it delivers nothing and keeps \
                 waiting for a flow-control answer that was sent",
                progress.durable
            ))
        })
    }
}

/// Keeps the feed down on the connection after a stall, until that one had
/// the time to show the same stall: two stall budgets, and on while a
/// consumer still waits. A wait ends with a delivery, with the consumer
/// no longer repeating its request, or with the connection once it lasted
/// a whole budget. The hold ends in any case after `latest`, by when a
/// wait open at `ends` is decided: 33 s with the budget of 10 s, so one
/// stall and the hold after it fit the startup deadline of 120 s
/// (CONTRACT §7.3).
struct UpHold {
    ends: Instant,
    latest: Instant,
    /// A waiting consumer repeats its request about once a second. One
    /// that has not for this long took the answer.
    repeats_within: Duration,
}

impl UpHold {
    fn new(now: Instant, stall_budget: Duration) -> UpHold {
        let repeats_within = stall_budget * 3 / 10;
        let ends = now + stall_budget * 2;
        UpHold {
            ends,
            latest: ends + stall_budget + repeats_within,
            repeats_within,
        }
    }

    fn is_over(&self, now: Instant, consumers: &[ConsumerProgress]) -> bool {
        let waits = |consumer: &ConsumerProgress| consumer.waits(now, self.repeats_within);
        now >= self.latest || (now >= self.ends && !consumers.iter().any(waits))
    }
}

/// The delivery count of one bound consumer.
struct ConsumerProgress {
    durable: String,
    deliver_subject: String,
    /// The number the next delivery carries; `None` until one tells.
    next: Option<u64>,
    /// The number and the stream sequence of the last delivery that
    /// arrived.
    arrived: Option<(u64, u64)>,
    /// The deliveries the hub had counted when it answered the bind.
    announced: u64,
    /// The consumer takes the flow-control answers as its acks and
    /// ignores any other.
    acks_by_flow_control: bool,
    stall: Option<Stall>,
}

impl ConsumerProgress {
    /// Takes note of a flow-control request and says whether the consumer
    /// waits on although it was answered. It repeats its request, or names
    /// it in every heartbeat, and delivers nothing (each about once a
    /// second on nats-server 2.15.3). The clock starts at the first answer
    /// and starts over with each delivery: a slow reader finds several such
    /// frames behind a large backlog, but all at once, and the deliveries
    /// go on after its answer.
    fn stalls(&mut self, now: Instant, budget: Duration) -> bool {
        let arrived = self.arrived;
        // Two requests far apart are two requests, not one long wait.
        let stall = self
            .stall
            .take()
            .filter(|stall| stall.arrived == arrived && now.duration_since(stall.last) < budget);
        let since = stall.map_or(now, |stall| stall.since);
        self.stall = Some(Stall {
            since,
            last: now,
            arrived,
        });
        now.duration_since(since) >= budget
    }

    /// Whether the consumer asked for flow control within `span` and has
    /// delivered nothing since.
    fn waits(&self, now: Instant, span: Duration) -> bool {
        self.stall.as_ref().is_some_and(|stall| {
            stall.arrived == self.arrived && now.duration_since(stall.last) < span
        })
    }
}

/// A consumer that asks for flow control and delivers nothing.
struct Stall {
    /// The first request answered at this point of the count.
    since: Instant,
    last: Instant,
    /// The last delivery that had arrived.
    arrived: Option<(u64, u64)>,
}

/// One `MSG` or `HMSG` with its body.
struct WireFrame {
    line: String,
    headers: String,
    payload: Vec<u8>,
}

impl WireFrame {
    /// Reads the body `line` announces. `None` for a line that announces
    /// none (`+OK`, a re-sent `INFO`).
    async fn read(wire: &mut Wire, line: String) -> Result<Option<WireFrame>, FeedFailure> {
        let tokens: Vec<&str> = line.split_whitespace().collect();
        let with_headers = match tokens.first().copied() {
            Some("MSG") => false,
            Some("HMSG") => true,
            _ => return Ok(None),
        };
        let malformed = || FeedFailure::link("the hub data feed carried a malformed delivery line");
        let size = |back: usize| {
            tokens
                .len()
                .checked_sub(back)
                .filter(|index| *index >= 3)
                .and_then(|index| tokens[index].parse::<usize>().ok())
                .filter(|size| *size <= MAX_FRAME_BYTES)
                .ok_or_else(malformed)
        };
        let total = size(1)?;
        let header = if with_headers { size(2)? } else { 0 };
        if header > total {
            return Err(malformed());
        }
        let mut blob = wire
            .read_exact(total)
            .await
            .map_err(|e| FeedFailure::read(&e))?;
        wire.read_exact(2).await.map_err(|e| FeedFailure::read(&e))?;
        let payload = blob.split_off(header);
        Ok(Some(WireFrame {
            headers: String::from_utf8_lossy(&blob).into_owned(),
            payload,
            line,
        }))
    }

    fn subject(&self) -> &str {
        self.line.split_whitespace().nth(1).unwrap_or_default()
    }

    fn reply(&self) -> Option<&str> {
        reply_subject(&self.line.split_whitespace().collect::<Vec<_>>())
    }

    /// The delivery number an idle heartbeat names as the last one sent.
    fn last_consumer_sequence(&self) -> Option<u64> {
        self.control_header("Nats-Last-Consumer")?.parse().ok()
    }

    /// The flow-control request a heartbeat names while its consumer
    /// waits for the answer.
    fn stalled_on(&self) -> Option<&str> {
        self.control_header("Nats-Consumer-Stalled")
    }

    /// A header of a control frame without a reply subject.
    fn control_header(&self, wanted: &str) -> Option<&str> {
        if !self.payload.is_empty() || self.reply().is_some() {
            return None;
        }
        self.headers.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case(wanted).then(|| value.trim())
        })
    }
}

/// Keeps one feed alive. One task owns the socket and does all of its
/// reads and writes in turn, so a `PONG` never lands inside an ack.
struct FeedSupervisor {
    bundle: BootstrapCredsBundle,
    address: HubAddress,
    /// Where the signup identity lives; without it no renewal can run.
    data_dir: Option<PathBuf>,
    grants: Option<watch::Receiver<Option<Arc<FeedGrant>>>>,
    grant: Option<Arc<FeedGrant>>,
    /// The hub refused the current grant: sign up before the next dial.
    renew: bool,
    /// The refused renewal has been logged; the retries stay at debug.
    refusal_logged: bool,
    /// The hub rejected the credentials of the last answered renewal.
    rejected: bool,
    acks: AckAccess,
    timing: FeedTiming,
    next_link_id: u64,
}

/// Whether the hub takes the acks of this edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckAccess {
    /// Nothing says otherwise.
    Assumed,
    /// The hub denied an ack, and none has gone through since.
    Denied,
    /// A consumer went on waiting for an answer it had been sent.
    Ignored,
}

impl FeedSupervisor {
    /// Connects, reads until the connection ends, and starts over after
    /// the backoff. Every path back to the dial goes through that delay,
    /// so no failure can spin. Returns only when the source is dropped or
    /// no grant can ever arrive.
    async fn run(mut self, source: Weak<HubChangeSource>, mut link: Option<FeedLink>) {
        if !self.first_grant().await {
            tracing::warn!("the signup ended without a data-feed grant: the feed stays down");
            return;
        }
        let mut backoff = ReconnectBackoff::default();
        loop {
            let connected = match link.take() {
                Some(link) => Ok(link),
                None => self.establish().await,
            };
            let failure = match connected {
                Ok(link) => {
                    let connected_at = Instant::now();
                    let Some(failure) = self.read_link(link, &source).await else {
                        return;
                    };
                    if connected_at.elapsed() >= self.timing.settled_after {
                        backoff.reset();
                    }
                    failure
                }
                Err(failure) => failure,
            };
            self.renew |= failure.renew;
            if failure.acks != AckAccess::Assumed {
                self.acks = failure.acks;
            }
            {
                let Some(source) = source.upgrade() else {
                    return;
                };
                // A connection that came up is an acceptance.
                self.rejected &= *source.state.borrow() != FeedState::Up;
                source.set_state(if self.rejected {
                    FeedState::Rejected
                } else {
                    FeedState::Down
                });
            }
            let delay = jittered(backoff.next().unwrap_or(RECONNECT_BACKOFF_CEILING))
                / self.timing.backoff_divisor;
            tracing::warn!(
                error = %failure.error,
                retry_in_ms = delay.as_millis(),
                "the hub data feed is down; the edge serves what it already applied"
            );
            tokio::time::sleep(delay).await;
        }
    }

    /// Waits for the signup's first grant; `false` when its sender is
    /// gone without one.
    async fn first_grant(&mut self) -> bool {
        if self.grant.is_none() {
            if let Some(grants) = &mut self.grants {
                if let Ok(grant) = grants.wait_for(Option::is_some).await {
                    self.grant.clone_from(&grant);
                }
            }
        }
        self.grant.is_some()
    }

    /// One connection attempt under the newest grant, renewing it first
    /// when the hub refused it or it has expired.
    async fn establish(&mut self) -> Result<FeedLink, FeedFailure> {
        if let Some(grants) = &mut self.grants {
            if grants.has_changed().unwrap_or(false) {
                if let Some(grant) = grants.borrow_and_update().clone() {
                    self.grant = Some(grant);
                    self.renew = false;
                    self.rejected = false;
                }
            }
        }
        let expired = self
            .grant
            .as_ref()
            .and_then(|grant| jwt_expiry(&grant.user_jwt))
            .is_some_and(|expiry| {
                u64::try_from(crate::hub::now_millis() / 1000).is_ok_and(|now| now >= expiry)
            });
        if let Some(data_dir) = self.data_dir.clone().filter(|_| self.renew || expired) {
            // Whatever the signup answers, the next attempt dials again
            // unless the grant is known to be expired: the hub can stay
            // silent on a signup of an identity it still serves.
            self.renew = false;
            self.grant = Some(self.sign_up_again(&data_dir).await?);
        }
        self.dial(HANDSHAKE_BUDGET).await
    }

    /// Signs up again with the stored identity. A refusal removes nothing
    /// and is retried with the backoff (CONTRACT §7.4).
    async fn sign_up_again(
        &mut self,
        data_dir: &std::path::Path,
    ) -> Result<Arc<FeedGrant>, FeedFailure> {
        let outcome = SignupClient::new(&self.bundle)
            .signup_in(Some(data_dir))
            .await
            .map_err(|e| FeedFailure::link(format!("the grant renewal failed: {e}")))?;
        match outcome {
            SignupOutcome::SignedUp { feed } => {
                self.refusal_logged = false;
                self.rejected = false;
                tracing::info!("the hub renewed the data-feed grant");
                // The hub accepted this edge just now; the record says so.
                let recorded = self.bundle.env_hex().and_then(|environment| {
                    SignupRecord {
                        environment,
                        account: self.bundle.account_pub.clone(),
                        at_millis: crate::hub::now_millis(),
                    }
                    .write(data_dir)
                });
                if let Err(error) = recorded {
                    tracing::warn!(error = %error, "the signup record was not refreshed");
                }
                Ok(feed.unwrap_or_else(|| Arc::new(FeedGrant::bootstrap(&self.bundle))))
            }
            SignupOutcome::Refused { status } => {
                // 401 and 403 reject who asks. Any other status refuses
                // this signup only, and the edge heals on (CONTRACT §7.4).
                self.rejected = matches!(status, 401 | 403);
                if !std::mem::replace(&mut self.refusal_logged, true) {
                    tracing::warn!(status, "the hub refuses this edge's signup while it heals");
                }
                Err(FeedFailure::link(format!(
                    "the hub refused the grant renewal with status {status}"
                )))
            }
            SignupOutcome::Unsupported { reason } => Err(FeedFailure::link(reason)),
        }
    }

    /// The transport of the bundle's NATS URL.
    fn transport(&self) -> Result<SignupTransport, SyncError> {
        match signup_transport(&self.bundle.nats_url) {
            SignupTransport::Unsupported { scheme } => Err(SyncError::Hub(format!(
                "the hub data feed cannot dial the hub: {}",
                unsupported_reason(&scheme)
            ))),
            transport => Ok(transport),
        }
    }

    /// Dials the hub under the current grant and binds every consumer it
    /// names: the WAL source and the KV sources the cold-start data rides
    /// (the live capture of the reference edge, 2026-12-26:
    /// `wal-source-…` on `OPAL_WAL`, `data-source-…` on `KV_POLICY_DATA`,
    /// `kv-source-…` on `KV_POLICY_FILES`).
    async fn dial(&mut self, budget: Duration) -> Result<FeedLink, FeedFailure> {
        let Some(grant) = &self.grant else {
            return Err(FeedFailure::link("the hub data feed holds no grant"));
        };
        let transport = self
            .transport()
            .map_err(FeedFailure::from)?;
        let subject = feed_wal_subject(&grant.user_jwt);
        let bindings = feed_bindings(grant);
        let kv_deliver_subjects: Vec<String> = bindings
            .iter()
            .filter(|binding| binding.stream != WAL_STREAM)
            .map(|binding| binding.deliver_subject.clone())
            .collect();
        let link = tokio::time::timeout(budget, async {
            let wire = tokio::time::timeout(
                FEED_TIMEOUT,
                Wire::connect(&self.bundle.nats_url, &self.address, transport),
            )
            .await
            .map_err(|_| FeedFailure::link("the hub data feed connection timed out"))?
            .map_err(|e| {
                FeedFailure::link(format!("the hub data feed failed to connect: {e}"))
            })?;
            let link_id = self.next_link_id;
            self.next_link_id = self.next_link_id.saturating_add(1);
            let mut link = FeedLink {
                id: link_id,
                wire,
                pongs_owed: 0,
                kv_deliver_subjects,
                early: Vec::new(),
                progress: Vec::new(),
                empty_kv_planes: [false, false],
                acks_unproven: self.acks == AckAccess::Denied,
                ack_probed: false,
                stall_budget: self.timing.stall_budget,
                up_hold: (self.acks == AckAccess::Ignored)
                    .then(|| UpHold::new(Instant::now(), self.timing.stall_budget)),
            };
            subscribe(&mut link, &subject, &bindings, grant).await?;
            Ok::<_, FeedFailure>(link)
        })
        .await
        .map_err(|_| FeedFailure::link("the hub data feed did not answer within the budget"))??;
        tracing::info!(
            subject = %subject,
            kv_subjects = link.kv_deliver_subjects.len(),
            "the hub data feed connected"
        );
        Ok(link)
    }

    /// Reads one connection until it ends. `None` means the source is
    /// gone and nobody reads the feed any more.
    async fn read_link(
        &mut self,
        mut link: FeedLink,
        source: &Weak<HubChangeSource>,
    ) -> Option<FeedFailure> {
        let subjects = std::mem::take(&mut link.kv_deliver_subjects);
        source.upgrade()?.begin_link(link.id, subjects, link.empty_kv_planes);
        let connected_at = Instant::now();
        let mut quiet_reported = false;
        let mut stuck_down = false;
        // The unanswered liveness probe; the `PING` that closed the
        // handshake is the first one.
        let mut probed_at = Some(Instant::now());
        for frame in std::mem::take(&mut link.early) {
            match tokio::time::timeout(
                self.timing.frame_budget,
                accept_frame(&mut link, source, &frame, self.timing.stuck_budget),
            )
            .await
            {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => return None,
                Ok(Err(failure)) => return Some(failure),
                Err(_) => return Some(FeedFailure::link("the hub data feed cannot be written")),
            }
        }
        loop {
            let strong = source.upgrade()?;
            if let Err(failure) = tokio::time::timeout(
                self.timing.frame_budget,
                flush_ready_acks(&mut link, &strong),
            )
            .await
            .unwrap_or_else(|_| Err(FeedFailure::link("the hub data feed cannot be written")))
            {
                return Some(failure);
            }
            if link.up_hold.as_ref().is_some_and(|hold| hold.is_over(Instant::now(), &link.progress)) {
                link.up_hold = None;
            }
            if !link.acks_unproven && link.up_hold.is_none() {
                self.acks = AckAccess::Assumed;
            }
            let stuck = sync_stuck_state(&link, &strong, self.timing.stuck_budget, &mut stuck_down);
            if connected_at.elapsed() >= self.timing.pong_budget {
                if let Some(progress) = link.awaited() {
                    return Some(FeedFailure::link(format!(
                        "the hub counted {} deliveries of {} that did not arrive here",
                        progress.announced, progress.durable
                    )));
                }
            }
            let ping_wait = probed_at.map_or(self.timing.idle_ping, |at| {
                self.timing.pong_budget.saturating_sub(at.elapsed())
            });
            let stuck_wait = (!stuck)
                .then(|| strong.time_until_stuck(self.timing.stuck_budget))
                .flatten();
            let sleep_for = stuck_wait.map_or(ping_wait, |sw| ping_wait.min(sw));
            let wake = wait_link_event(&mut link.wire, &strong, sleep_for).await;
            drop(strong);
            match wake {
                Wake::Ack => continue,
                Wake::Readable(Ok(())) => {
                    probed_at = None;
                    let frame = read_frame_into(&mut link, source, self.timing.stuck_budget);
                    match tokio::time::timeout(self.timing.frame_budget, frame).await {
                        Ok(Ok(true)) => {}
                        Ok(Ok(false)) => return None,
                        Ok(Err(failure)) => return Some(failure),
                        Err(_) => {
                            return Some(FeedFailure::link("the hub data feed stalled in a frame"))
                        }
                    }
                }
                Wake::Readable(Err(error)) => return Some(FeedFailure::read(&error)),
                Wake::Timer => {
                    if let Some(strong) = source.upgrade() {
                        if strong.is_stuck(self.timing.stuck_budget) {
                            continue;
                        }
                    }
                    if let Some(at) = probed_at {
                        if at.elapsed() >= self.timing.pong_budget {
                            return Some(FeedFailure::link(
                                "the hub data feed went silent: the hub left a liveness PING unanswered",
                            ));
                        }
                        continue;
                    }
                    let ping = link.wire.send(b"PING\r\n");
                    match tokio::time::timeout(self.timing.pong_budget, ping).await {
                        Ok(Ok(())) => {}
                        _ => return Some(FeedFailure::link("the hub data feed cannot be written")),
                    }
                    link.pongs_owed = link.pongs_owed.saturating_add(1);
                    probed_at = Some(Instant::now());
                }
            }
            if !quiet_reported {
                let last_live = source.upgrade()?.last_live();
                report_quiet_silence(last_live, connected_at, &mut quiet_reported);
            }
        }
    }
}

enum Wake {
    Ack,
    Readable(Result<(), SyncError>),
    Timer,
}

fn sync_stuck_state(
    link: &FeedLink,
    source: &HubChangeSource,
    budget: Duration,
    stuck_down: &mut bool,
) -> bool {
    let stuck = source.is_stuck(budget);
    if stuck {
        if !*stuck_down {
            *stuck_down = true;
            tracing::error!(
                budget_secs = budget.as_secs(),
                "an entry failed to settle within the stuck budget:                  taking the hub data feed down without acknowledging past it"
            );
        }
        source.set_state(FeedState::Down);
    } else if *stuck_down {
        *stuck_down = false;
        if link.may_read_up() && link.pongs_owed == 0 {
            source.set_state(FeedState::Up);
        }
    }
    stuck
}

async fn wait_link_event(wire: &mut Wire, source: &HubChangeSource, sleep_for: Duration) -> Wake {
    let woken_by_ack = source.ack_notify.notified();
    tokio::pin!(woken_by_ack);
    tokio::select! {
        () = &mut woken_by_ack => Wake::Ack,
        res = wire.readable() => Wake::Readable(res),
        () = tokio::time::sleep(sleep_for) => Wake::Timer,
    }
}

fn report_quiet_silence(
    last_live: Option<Instant>,
    connected_at: Instant,
    quiet_reported: &mut bool,
) {
    if let Some(quiet_for) = feed_silence(last_live, connected_at, FEED_QUIET_BUDGET) {
        *quiet_reported = true;
        tracing::error!(
            quiet_for_secs = quiet_for.as_secs(),
            budget_secs = FEED_QUIET_BUDGET.as_secs(),
            "the hub published nothing on the data feed within the quiet budget: \
             the signed-up data subscription delivered no transaction, so no \
             snapshot can ingest"
        );
    }
}

/// A random delay in the upper half of `ceiling`: edges that lost the
/// same hub do not return in step, and none returns at once.
fn jittered(ceiling: Duration) -> Duration {
    ceiling.mul_f64(0.5 + rand::random::<f64>() / 2.0)
}


/// The consumer-config document the consumer bind publishes: an explicit
/// ack policy (every delivery is acknowledged on its reply subject), all
/// positions redelivered from the stream's retained start, and the ack
/// budget the reference sets explicitly (the hub may reap a consumer
/// that never acks within the default window). A KV binding narrows the
/// consumer to its plane's KV subjects — the wire-observed shapes the
/// hub publishes the cold-start values on (`$KV.POLICY_DATA.<env>.…`,
/// `$KV.POLICY_FILES.…`), so a consumer bound on the hub's shared
/// streams delivers only this environment's entries.
fn consumer_config(binding: &FeedBinding) -> String {
    // The KV buckets publish on `$KV.<stream name>.…` (the wire capture:
    // `$KV.POLICY_DATA.<env>.data.schema.role_permissions`,
    // `$KV.POLICY_FILES.default.bundle`), so the filter derives from the
    // stream name; the data plane narrows further to this environment.
    let filter = match binding.stream {
        crate::kv_snapshot::KV_POLICY_DATA_STREAM => {
            Some(format!("$KV.{}.{}>", binding.stream, binding.env))
        }
        crate::kv_snapshot::KV_POLICY_FILES_STREAM => Some(format!("$KV.{}>", binding.stream)),
        _ => None,
    };
    let mut config = serde_json::json!({
        "stream_name": binding.stream,
        "config": {
            "durable_name": binding.durable,
            "deliver_subject": binding.deliver_subject,
            "deliver_policy": "all",
            "ack_policy": "explicit",
            "ack_wait": u64::try_from(ACK_WAIT.as_nanos()).unwrap_or(u64::MAX),
            "max_ack_pending": 1024,
            "replay_policy": "instant"
        }
    });
    if let Some(filter) = filter {
        config["config"]["filter_subject"] = serde_json::Value::String(filter);
        // A bucket holds the current value of each key, and the KV store
        // resumes from no position: every bind asks for the whole state
        // again. Without a sequence the reset resumes behind the last ack,
        // and an entry that was acknowledged but never reached the disk
        // would stay missing.
        config["seq"] = serde_json::Value::from(1);
    }
    config.to_string()
}

/// The handshake of one feed connection: greeting, the `CONNECT` the
/// greeting demands (the issued feed credentials, or the bootstrap
/// pair), the delivery subscription of every binding the grant names (the
/// WAL source, then the KV sources the cold-start data rides), one
/// `CONSUMER.RESET` per binding, and the liveness `PING` — on the wire the
/// bundle's URL names. The issued feed JWT's subscribe allow-list grants
/// the environment's subjects (the live capture of the reference's issued
/// credentials, 2026-12-26: `opal.wal.<env>` and the `deliver.<env>.>`
/// namespace). Without any binding (a legacy reply, or the tests' bare
/// grants), the plain WAL subscription rides. Leaves the wire open for the
/// reader, with the deliveries that were faster than the bind answers.
async fn subscribe(
    link: &mut FeedLink,
    subject: &str,
    bindings: &[FeedBinding],
    grant: &FeedGrant,
) -> Result<(), FeedFailure> {
    // The server speaks first; a protocol refusal before the handshake
    // completes is a credential rejection the feed reports.
    let greeting = match tokio::time::timeout(FEED_TIMEOUT, link.wire.read_line()).await {
        Ok(Ok(Some(greeting))) => greeting,
        Ok(Ok(None)) => {
            return Err(FeedFailure::link(
                "the hub closed the feed connection before the greeting",
            ))
        }
        Ok(Err(e)) => return Err(FeedFailure::read(&e)),
        Err(_) => {
            return Err(FeedFailure::link(
                "the hub data feed greeting did not arrive within the budget",
            ))
        }
    };
    if greeting.starts_with("-ERR") {
        return Err(FeedFailure::refusal(&greeting));
    }
    let parsed = parse_greeting(&greeting).map_err(FeedFailure::from)?;
    let connect = greeting_connect(&grant.user_jwt, &grant.user_seed, &parsed)
        .map_err(|error| FeedFailure {
            renew: true,
            ..error.into()
        })?;
    let Some(first) = bindings.first() else {
        let request = format!("CONNECT {connect}\r\nSUB {subject} 1\r\nPING\r\n");
        // Fire-and-forget: the subscription is live once written, and a
        // first push delivery may race the PONG — the reader consumes
        // every frame from here (a refusal arrives as -ERR and ends it,
        // the quiet budget reports the silence).
        link.pongs_owed = 1;
        return reply(&mut link.wire, request.as_bytes()).await;
    };
    // The consumer binds: one request on the hub's consumer-reset API per
    // binding, all answered on a reply inbox inside the environment's
    // granted namespace (`_INBOX_<env>.<suffix>`; the issued JWT scopes
    // the reply inbox to the environment hex). A bind the hub refuses (an
    // unknown consumer name, a delivery subject outside the account's
    // export) is the feed's credential gap — an error, never a silent
    // empty subscription.
    let inbox = format!("_INBOX_{}.{}", first.env, inbox_suffix());
    let mut opening = format!("CONNECT {connect}\r\nSUB {inbox} 1\r\n");
    // The delivery subscriptions go first. The reset delivers the
    // unacknowledged entries again at once, to whoever subscribes then.
    for (offset, binding) in bindings.iter().enumerate() {
        let _ = write!(opening, "SUB {} {}\r\n", binding.deliver_subject, offset + 2);
    }
    reply(&mut link.wire, opening.as_bytes()).await?;
    for binding in bindings {
        let answer = bind_consumer(link, binding, &inbox).await?;
        settle_bind(link, binding, &answer);
        if answer.num_pending == Some(0) && answer.delivered == 0 {
            if binding.stream == "KV_POLICY_DATA" {
                link.empty_kv_planes[0] = true;
            } else if binding.stream == "KV_POLICY_FILES" {
                link.empty_kv_planes[1] = true;
            }
        }
    }
    link.pongs_owed = link.pongs_owed.saturating_add(1);
    reply(&mut link.wire, b"PING\r\n").await
}

/// Resets one consumer and returns the hub's answer. A KV bind asks from
/// the first entry on, and a hub that refuses that is not bound at all: a
/// reset behind the last ack leaves out what was acknowledged and not yet
/// on disk when the edge died, and the feed would read up over an old
/// plane.
async fn bind_consumer(
    link: &mut FeedLink,
    binding: &FeedBinding,
    inbox: &str,
) -> Result<BindAnswer, FeedFailure> {
    let config = consumer_config(binding);
    let request = format!(
        "PUB HUB.API.CONSUMER.RESET.{}.{} {inbox} {}\r\n{config}\r\nPING\r\n",
        binding.stream,
        binding.durable,
        config.len()
    );
    link.pongs_owed = link.pongs_owed.saturating_add(1);
    reply(&mut link.wire, request.as_bytes()).await?;
    let response = read_bind_answer(link, inbox).await?;
    consumer_bind_verdict(&response).map_err(|error| {
        let from = if binding.stream == WAL_STREAM {
            "behind its last ack"
        } else {
            "from its first entry"
        };
        FeedFailure::grant(format!("no reset of {} {from}: {error}", binding.stream))
    })
}

/// Sorts what arrived of a consumer before its bind was answered. What the
/// hub sent before the reset comes again behind the older entries, so that
/// copy is left without an ack; what it sent after the reset counts from 1
/// and stays. Both precede the answer on the wire.
fn settle_bind(link: &mut FeedLink, binding: &FeedBinding, answer: &BindAnswer) {
    let number = |frame: &WireFrame| {
        frame
            .reply()
            .and_then(delivery_of)
            .filter(|delivery| delivery.consumer == binding.durable)
            .map(|delivery| delivery.number)
    };
    if answer.restarted {
        let start = link.early.iter().rposition(|frame| number(frame) == Some(1));
        let mut index = 0;
        link.early.retain(|frame| {
            let keep = number(frame).is_none() || start.is_some_and(|start| index >= start);
            index += 1;
            // A heartbeat from before the reset names the old count.
            let heartbeat = frame.subject() == binding.deliver_subject
                && frame.last_consumer_sequence().is_some();
            keep && !heartbeat
        });
    }
    link.progress.push(ConsumerProgress {
        durable: binding.durable.clone(),
        deliver_subject: binding.deliver_subject.clone(),
        next: answer.restarted.then_some(1),
        arrived: None,
        announced: answer.delivered,
        acks_by_flow_control: answer.acks_by_flow_control,
        stall: None,
    });
}

/// The WAL subject the feed subscribes: the exact subject the
/// credentials' NATS permissions name (`opal.wal.<env>` — the live hub
/// grants it verbatim), or the derived `opal.wal.<sub-claim>` shape when
/// the JWT carries no permissions (the stub exchanges and self-hosted
/// plain path).
#[must_use]
pub fn feed_wal_subject(jwt: &str) -> String {
    if let Some(subject) = permitted_wal_subject(jwt) {
        return subject;
    }
    match jwt_sub_claim(jwt) {
        Ok(env) => format!("{WAL_SUBJECT_PREFIX}{env}"),
        Err(_) => format!("{WAL_SUBJECT_PREFIX}unknown"),
    }
}

/// The stream the WAL consumer rides.
pub const WAL_STREAM: &str = "OPAL_WAL";

/// One consumer binding of the data feed: the stream the consumer rides,
/// the durable the hub provisioned at signup, and the delivery subject
/// that consumer pushes on. The segments derive from the consumer name
/// (`wal-source-<env>-<edge>` rides `OPAL_WAL` and pushes on
/// `deliver.<env>.wal.<edge>`; `data-source-…` rides `KV_POLICY_DATA`
/// and pushes on `deliver.<env>.data.<edge>`; `kv-source-…` rides
/// `KV_POLICY_FILES` and pushes on `deliver.<env>.kv.<edge>` — the live
/// capture of the reference edge, 2026-12-26), so nothing is guessed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedBinding {
    pub stream: &'static str,
    pub durable: String,
    pub deliver_subject: String,
    pub env: String,
}

/// Parses the consumer bindings out of the signup reply's grant: every
/// consumer the reply names whose prefix this feed speaks
/// (`wal-source-`, `data-source-`, `kv-source-`). Empty when the reply
/// named none (a legacy reply, or the tests' bare grants) — the feed
/// then falls back to the plain WAL subscription.
#[must_use]
pub fn feed_bindings(grant: &FeedGrant) -> Vec<FeedBinding> {
    let mut bindings = Vec::new();
    for consumer in &grant.consumers {
        let Some((prefix, stream, segment)) = binding_shape(consumer) else {
            continue;
        };
        let Some(rest) = consumer.strip_prefix(prefix) else {
            continue;
        };
        let env = rest.split('-').next().unwrap_or_default().to_string();
        let Some(suffix) = rest.strip_prefix(&env).and_then(|r| r.strip_prefix('-')) else {
            continue;
        };
        if env.is_empty() || suffix.is_empty() {
            continue;
        }
        bindings.push(FeedBinding {
            stream,
            durable: consumer.clone(),
            deliver_subject: format!("deliver.{env}.{segment}.{suffix}"),
            env,
        });
    }
    bindings
}

/// The consumer-name prefix, its hub stream, and its deliver-subject
/// segment.
#[must_use]
fn binding_shape(consumer: &str) -> Option<(&'static str, &'static str, &'static str)> {
    if consumer.starts_with("wal-source-") {
        Some(("wal-source-", WAL_STREAM, "wal"))
    } else if consumer.starts_with("data-source-") {
        Some((
            "data-source-",
            crate::kv_snapshot::KV_POLICY_DATA_STREAM,
            "data",
        ))
    } else if consumer.starts_with("kv-source-") {
        Some((
            "kv-source-",
            crate::kv_snapshot::KV_POLICY_FILES_STREAM,
            "kv",
        ))
    } else {
        None
    }
}

/// The WAL feed binding of the grant, for the paths that speak only
/// about the WAL source. `None` when the reply named no WAL consumer.
#[must_use]
pub fn feed_targets(grant: &FeedGrant) -> Option<FeedBinding> {
    feed_bindings(grant)
        .into_iter()
        .find(|binding| binding.stream == WAL_STREAM)
}

/// Reads the answer to the pending bind off `inbox`. Whatever else arrives
/// is kept for the reader: the deliveries of a consumer may precede the
/// answer to its reset. Silence here means the hub no longer holds the
/// consumer: the server answers a reset of an unknown consumer with
/// nothing at all.
async fn read_bind_answer(feed: &mut FeedLink, inbox: &str) -> Result<Vec<u8>, FeedFailure> {
    let mut deadline = tokio::time::Instant::now() + FEED_TIMEOUT;
    let unanswered =
        || FeedFailure::grant("the hub data feed consumer bind did not answer within the budget");
    loop {
        let line = match tokio::time::timeout_at(deadline, feed.wire.read_line()).await {
            Ok(Ok(Some(line))) => line,
            Ok(Ok(None)) => {
                return Err(FeedFailure::link(
                    "the hub closed the feed connection during the consumer bind",
                ))
            }
            Ok(Err(e)) => return Err(FeedFailure::read(&e)),
            Err(_) => return Err(unanswered()),
        };
        if line.starts_with("-ERR") {
            return Err(FeedFailure::refusal(&line));
        }
        if line == "PING" {
            reply(&mut feed.wire, b"PONG\r\n").await?;
            continue;
        }
        if line == "PONG" {
            feed.pongs_owed = feed.pongs_owed.saturating_sub(1);
            continue;
        }
        let Some(frame) = WireFrame::read(&mut feed.wire, line).await? else {
            continue;
        };
        if frame.subject() == inbox {
            return Ok(frame.payload);
        }
        // A backlog on its way is not silence. The hub stops at the
        // consumer's limit of unacknowledged entries, and at a
        // flow-control request, which waits for its turn like the rest:
        // the answer acknowledges what came before it.
        if frame.reply().is_some_and(|r| r.starts_with(ACK_PREFIX)) {
            deadline = tokio::time::Instant::now() + FEED_TIMEOUT;
        }
        feed.early.push(frame);
    }
}

/// What the answer to a bind says about the consumer.
#[derive(Debug, PartialEq, Eq)]
struct BindAnswer {
    /// The answer names the sequence the reset resumed at, so the hub
    /// speaks the reset that restarts the delivery count at 1 (measured
    /// on 2.15.3, and answered so by the live 2.14.4).
    restarted: bool,
    /// The deliveries the hub had counted since the reset.
    delivered: u64,
    /// The ack policy is `flow_control`.
    acks_by_flow_control: bool,
    /// Remaining pending messages reported by `JetStream` on bind.
    num_pending: Option<u64>,
}

/// The bind verdict: a `JetStream` response with an `error` member is the
/// hub's refusal (the grant names a consumer this account may not bind,
/// the delivery subject is outside the export, or the hub does not reset
/// the consumer to the entry the bind names) — an error carrying the hub's
/// own code, never a silent empty feed. "Already exists" is one as well:
/// the consumer was not reset, so entries may still wait for a dead
/// connection, and the live hub would never send them again.
fn consumer_bind_verdict(response: &[u8]) -> Result<BindAnswer, String> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(response) else {
        // The content stays out of the error: it is logged, and nobody
        // knows what it holds.
        return Err(format!(
            "the hub data feed consumer bind answered no JetStream document ({} bytes)",
            response.len()
        ));
    };
    if let Some(error) = value.get("error").filter(|e| !e.is_null()) {
        let code = error
            .get("code")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let description = error
            .get("description")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        return Err(format!(
            "the hub refused the data feed consumer bind ({code}): {description}"
        ));
    }
    let restarted = value["reset_seq"].as_u64().is_some_and(|seq| seq > 0);
    Ok(BindAnswer {
        restarted,
        delivered: value["delivered"]["consumer_seq"]
            .as_u64()
            .filter(|_| restarted)
            .unwrap_or(0),
        acks_by_flow_control: value["config"]["ack_policy"] == "flow_control",
        num_pending: value["num_pending"].as_u64(),
    })
}

/// The quiet-budget decision of one quiet-monitor tick: `Some(quiet_for)`
/// when no data frame was ever delivered and the connected feed has been
/// quiet past `budget`, `None` while the budget still runs or data
/// arrived. The connected moment anchors the budget, so a slow first
/// delivery is not a false error.
#[must_use]
fn feed_silence(
    last_live: Option<Instant>,
    connected_at: Instant,
    budget: Duration,
) -> Option<Duration> {
    if last_live.is_some() {
        return None;
    }
    let quiet_for = connected_at.elapsed();
    (quiet_for >= budget).then_some(quiet_for)
}

/// Reads one protocol line of the feed, with the payload of a delivery,
/// and answers what it asks for: a `PING` with the `PONG`, a delivery
/// with its ack once the payload is buffered, a flow-control request with
/// its reply. `Ok(false)` means the source is gone.
async fn flush_ready_acks(
    feed: &mut FeedLink,
    source: &HubChangeSource,
) -> Result<(), FeedFailure> {
    let frames = source.take_ready_frames();
    if frames.is_empty() {
        return Ok(());
    }
    let mut batch = String::new();
    for frame in frames {
        batch.push_str(&frame);
    }
    if feed.acks_unproven && !feed.ack_probed {
        batch.push_str("PING\r\n");
        feed.pongs_owed = feed.pongs_owed.saturating_add(1);
        feed.ack_probed = true;
    }
    reply(&mut feed.wire, batch.as_bytes()).await
}

async fn read_frame_into(
    feed: &mut FeedLink,
    source: &Weak<HubChangeSource>,
    stuck_budget: Duration,
) -> Result<bool, FeedFailure> {
    let line = feed
        .wire
        .read_line()
        .await
        .map_err(|e| FeedFailure::read(&e))?
        .ok_or_else(|| FeedFailure::link("the hub closed the data feed"))?;
    if line == "PING" {
        reply(&mut feed.wire, b"PONG\r\n").await?;
        return Ok(true);
    }
    if line == "PONG" {
        feed.pongs_owed = feed.pongs_owed.saturating_sub(1);
        if feed.pongs_owed == 0 {
            if std::mem::take(&mut feed.ack_probed) {
                feed.acks_unproven = false;
            }
            if feed.may_read_up() {
                let Some(source) = source.upgrade() else {
                    return Ok(false);
                };
                if !source.is_stuck(stuck_budget) {
                    source.set_state(FeedState::Up);
                }
            }
        }
        return Ok(true);
    }
    if line.starts_with("-ERR") {
        if line.to_ascii_lowercase().contains("permissions violation for publish") {
            // The hub keeps the connection, but all this feed publishes
            // is acks and flow-control replies. Without them the consumer
            // stops at its limit of unacknowledged entries.
            return Err(FeedFailure {
                acks: AckAccess::Denied,
                ..FeedFailure::refusal(&line)
            });
        }
        return Err(FeedFailure::refusal(&line));
    }
    match WireFrame::read(&mut feed.wire, line).await? {
        Some(frame) => accept_frame(feed, source, &frame, stuck_budget).await,
        // +OK, a re-sent INFO: nothing to answer.
        None => Ok(true),
    }
}

/// Buffers one delivery and answers any control frame it carries. Data
/// deliveries are NOT acknowledged here: they are acknowledged only when
/// [`ChangeSource::report`] marks them [`Settlement::Settled`]. An entry
/// that shows a gap before it is neither buffered nor acknowledged: the
/// next bind brings it again behind the missing one. `Ok(false)` means
/// the source is gone.
async fn accept_frame(
    feed: &mut FeedLink,
    source: &Weak<HubChangeSource>,
    frame: &WireFrame,
    stuck_budget: Duration,
) -> Result<bool, FeedFailure> {
    tracing::debug!(line = %frame.line, "the hub data feed carried a frame");
    feed.count_delivery(frame)?;
    let Some(strong) = source.upgrade() else {
        return Ok(false);
    };
    let deferred_data = strong.buffer_frame_for(
        &frame.line,
        &frame.headers,
        &frame.payload,
        feed.id,
        |consumer| feed.consumer_acks_by_flow_control(consumer),
    );
    // A delivery proves the subscription as well as the PONG does.
    if feed.may_read_up() && !strong.is_stuck(stuck_budget) {
        strong.set_state(FeedState::Up);
    }
    if let Some(mut answer) = feed.answer_to(frame, &strong, deferred_data) {
        if feed.acks_unproven && !feed.ack_probed {
            answer.push_str("PING\r\n");
            feed.pongs_owed = feed.pongs_owed.saturating_add(1);
            feed.ack_probed = true;
        }
        reply(&mut feed.wire, answer.as_bytes()).await?;
    }
    feed.watch_stall(frame, &strong)?;
    Ok(true)
}

/// Writes one answer; a wire that cannot be written is a dead connection.
async fn reply(wire: &mut Wire, bytes: &[u8]) -> Result<(), FeedFailure> {
    wire.send(bytes)
        .await
        .map_err(|e| FeedFailure::link(format!("the hub data feed answer failed: {e}")))
}


#[async_trait::async_trait]
impl ChangeSource for HubChangeSource {
    async fn fetch(&self, from: u64, limit: u32) -> Result<Vec<ChangeTransaction>, SyncError> {
        let mut guard = self.lock();
        let buffer = &mut *guard;
        // Unacknowledged entries without a hub ack (e.g. plain test frames
        // with no `$JS.ACK.*` reply) that were not reported failing may be
        // trimmed once the caller advances `from` past them. Entries with
        // a pending hub ack stay until `report(Settlement::Settled)`.
        let failing = &buffer.failing;
        buffer.transactions.retain(|item| {
            item.transaction.position >= from
                || item.ack.is_some()
                || failing.contains_key(&item.transaction.transaction_id)
        });
        let limit = limit as usize;
        let late = buffer.offer_late(from, limit);
        if !late.is_empty() {
            return Ok(late);
        }
        let window: Vec<ChangeTransaction> = buffer
            .transactions
            .iter()
            .filter(|item| item.transaction.position >= from)
            .take(limit)
            .map(|item| item.transaction.clone())
            .collect();
        Ok(window)
    }

    async fn oldest_retained(&self) -> Result<u64, SyncError> {
        let buffer = self.lock();
        Ok(buffer
            .transactions
            .first()
            .map_or(0, |item| item.transaction.position))
    }

    async fn newest(&self) -> Result<Option<u64>, SyncError> {
        Ok(self.lock().newest_seen)
    }

    fn report(&self, entries: &[EntryReport<'_>]) {
        if entries.is_empty() {
            return;
        }
        let (unapplicable, wake) = {
            let mut buffer = self.lock();
            let had_failing = !buffer.failing.is_empty();
            for entry in entries {
                match &entry.settlement {
                    Settlement::Settled => {
                        buffer.failing.remove(&entry.transaction.transaction_id);
                        if let Some(idx) = buffer.transactions.iter().position(|item| {
                            item.transaction.transaction_id == entry.transaction.transaction_id
                                || item.transaction.position == entry.transaction.position
                        }) {
                            let removed = buffer.transactions.remove(idx);
                            if let Some(ack) = &removed.ack {
                                buffer.enqueue_ack(ack);
                            }
                        }
                    }
                    Settlement::Failed(_) => {
                        buffer.record_failure(entry.transaction, None);
                        if let Some(item) = buffer.transactions.iter_mut().find(|item| {
                            item.transaction.transaction_id == entry.transaction.transaction_id
                        }) {
                            item.due = Instant::now() + RETRY_PAUSE;
                        }
                    }
                    Settlement::Refused(reason) => {
                        buffer.record_failure(entry.transaction, Some(reason.clone()));
                        if let Some(item) = buffer.transactions.iter_mut().find(|item| {
                            item.transaction.transaction_id == entry.transaction.transaction_id
                        }) {
                            item.due = Instant::now() + RETRY_PAUSE;
                        }
                    }
                }
            }
            let wake =
                !buffer.ready_frames.is_empty() || !buffer.failing.is_empty() || had_failing;
            (buffer.first_refused(), wake)
        };
        self.publish_unapplicable(unapplicable);
        if wake {
            self.ack_notify.notify_one();
        }
    }

    fn mark_live(&self) {
        self.lock().last_live = Some(Instant::now());
    }

    fn last_live(&self) -> Option<Instant> {
        self.lock().last_live
    }
}

#[async_trait::async_trait]
impl WalPurge for HubChangeSource {
    async fn purge_through(&self, through: u64) -> Result<u64, SyncError> {
        let mut buffer = self.lock();
        let FeedBuffer {
            transactions,
            failing,
            ..
        } = &mut *buffer;
        let before = transactions.len();
        transactions.retain(|item| {
            item.transaction.position > through
                || item.ack.is_some()
                || failing.contains_key(&item.transaction.transaction_id)
        });
        let removed = before.saturating_sub(transactions.len());
        Ok(u64::try_from(removed).unwrap_or(u64::MAX))
    }
}

/// Which KV plane's stride a position of the KV domain lies in.
fn plane_of(position: u64) -> u64 {
    position.saturating_sub(KV_POSITION_BASE) / KV_PLANE_STRIDE
}

/// The KV side of one hub data feed as a change source: the decoded KV
/// entries the granted KV consumers delivered, carried through the one
/// ingest pipeline as transactions of the KV position domain. The feed's
/// liveness is shared with the WAL view — one frame on either marks the
/// feed live.
pub struct KvSourceView {
    source: Arc<HubChangeSource>,
}

impl KvSourceView {
    /// The KV view of `source`.
    #[must_use]
    pub fn new(source: Arc<HubChangeSource>) -> Self {
        Self { source }
    }
}

#[async_trait::async_trait]
impl ChangeSource for KvSourceView {
    async fn fetch(&self, from: u64, limit: u32) -> Result<Vec<ChangeTransaction>, SyncError> {
        let mut buffer = self.source.lock();
        let mut entries: Vec<&BufferedKv> = buffer
            .kv_entries
            .iter()
            .filter(|item| item.entry.position() >= from)
            .collect();
        entries.sort_by_key(|item| item.entry.position());
        let window: Vec<ChangeTransaction> = entries
            .into_iter()
            .take(limit as usize)
            .map(|item| entry_to_transaction(&item.entry))
            .collect();
        // Entries with a pending hub ack stay until `report(Settlement::Settled)`
        // confirms the snapshot document is on disk. Entries without an ack
        // (plain test frames) keep the consumed-prefix trim per plane.
        let cutoff = window
            .last()
            .map_or(from.saturating_sub(1), |tx| tx.position);
        buffer.kv_entries.retain(|item| {
            item.ack.is_some()
                || item.entry.position() > cutoff
                || plane_of(item.entry.position()) != plane_of(cutoff)
        });
        if window.is_empty() && buffer.kv_entries.is_empty() {
            let reconciles: Vec<ChangeTransaction> = buffer
                .kv_reconciles
                .iter()
                .filter(|tx| tx.position >= from)
                .take(limit as usize)
                .cloned()
                .collect();
            return Ok(reconciles);
        }
        Ok(window)
    }

    async fn oldest_retained(&self) -> Result<u64, SyncError> {
        let buffer = self.source.lock();
        Ok(buffer
            .kv_entries
            .iter()
            .map(|item| item.entry.position())
            .min()
            .unwrap_or(0))
    }

    async fn newest(&self) -> Result<Option<u64>, SyncError> {
        Ok(self.source.lock().newest_kv_seen)
    }

    fn report(&self, entries: &[EntryReport<'_>]) {
        if entries.is_empty() {
            return;
        }
        let (unapplicable, wake, caught_up) = {
            let mut buffer = self.source.lock();
            let had_failing = !buffer.failing.is_empty();
            for entry in entries {
                match &entry.settlement {
                    Settlement::Settled => {
                        buffer.failing.remove(&entry.transaction.transaction_id);
                        if let Some(idx) = buffer.kv_reconciles.iter().position(|tx| {
                            tx.transaction_id == entry.transaction.transaction_id
                        }) {
                            buffer.kv_reconciles.remove(idx);
                        } else if let Some(idx) = buffer.kv_entries.iter().position(|item| {
                            item.entry.position() == entry.transaction.position
                        }) {
                            let removed = buffer.kv_entries.remove(idx);
                            if let Some(ack) = &removed.ack {
                                buffer.enqueue_ack(ack);
                            }
                        }
                    }
                    Settlement::Failed(_) => {
                        buffer.record_failure(entry.transaction, None);
                    }
                    Settlement::Refused(reason) => {
                        buffer.record_failure(entry.transaction, Some(reason.clone()));
                    }
                }
            }
            let caught_up = HubChangeSource::is_kv_caught_up(&buffer);
            let wake =
                !buffer.ready_frames.is_empty() || !buffer.failing.is_empty() || had_failing;
            (buffer.first_refused(), wake, caught_up)
        };
        if caught_up {
            let _ = self.source.kv_caught_up.send(true);
        }
        self.source.publish_unapplicable(unapplicable);
        if wake {
            self.source.ack_notify.notify_one();
        }
    }

    fn mark_live(&self) {
        self.source.lock().last_live = Some(Instant::now());
    }

    fn last_live(&self) -> Option<Instant> {
        self.source.lock().last_live
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::signup::test_support::{NKEY_PUB, NKEY_SEED};
    use crate::types::{ChangeOperation, OperationAction, TransactionId};

    /// The issued feed JWT the live hub hands out: the environment's
    /// WAL subject rides the subscribe allow-list verbatim.
    fn issued_jwt(env: &str) -> (String, String) {
        use base64::Engine as _;
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            format!(
                r#"{{"name":"bootstrap-80e43af3de984ffcb662f61dd531ca52","sub":"UBEAQOALUSERPUB1234567890ABCDEFGHIJKLMNOPQR","nats":{{"pub":{{"allow":["opal.signup.{env}","HUB.API.CONSUMER.RESET.OPAL_WAL.wal-source-{env}-edge0001","$JS.ACK.OPAL_WAL.wal-source-{env}-edge0001.>"]}},"sub":{{"allow":["opal.wal.{env}","deliver.{env}.>","_INBOX_{env}.>"],"deny":["_INBOX.>"]}}}}}}"#
            )
            .as_bytes(),
        );
        (format!("{header}.{payload}.sig"), payload)
    }

    /// The issued-credential bundle and grant the live signup hands the
    /// edge: the bootstrap pair carries the issued JWT, and the grant
    /// names the hub-provisioned WAL consumer.
    fn issued_bundle(env: &str, port: u16, jwt: &str) -> (crate::bundle::BootstrapCredsBundle, FeedGrant) {
        use base64::Engine as _;
        let raw = format!(
            r#"{{"account_pub":"a","bootstrap_user_jwt":"{jwt}","bootstrap_user_seed":"{NKEY_SEED}","nats_url":"nats://127.0.0.1:{port}"}}"#
        );
        let bundle = crate::bundle::BootstrapCredsBundle::decode(
            &base64::engine::general_purpose::STANDARD.encode(raw),
        )
        .unwrap();
        let grant = FeedGrant {
            user_jwt: jwt.to_string(),
            user_seed: NKEY_SEED.into(),
            consumers: vec![format!("wal-source-{env}-edge0001")],
        };
        (bundle, grant)
    }

    /// One `JetStream` delivery on the consumer's delivery subject, its
    /// payload a change transaction at `position`; the server then reads
    /// the ack the feed publishes on the delivery's reply subject.
    /// Replaces the former ack-on-receipt assertion: acknowledging a
    /// delivery before durable settlement loses revokes on a crash between
    /// receipt and apply, because the consumer resumes at the ack floor.
    /// Verifies that no ack is sent on receipt and that the ack arrives
    /// only once the pipeline reports `Settlement::Settled`.
    async fn deliver_change_and_expect_ack_after_settlement(
        reader: &mut tokio::io::BufReader<tokio::net::TcpStream>,
        deliver: &str,
        durable: &str,
        settled_rx: tokio::sync::oneshot::Receiver<()>,
    ) {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};
        let tx = serde_json::json!({
            "transaction_id": "01ARZ3NDEKTSV4RRFFQ69G5FAVQ",
            "position": 7,
            "timestamp_millis": 1_700_000_000_000u64,
            "operations": []
        });
        let body = tx.to_string();
        let headers = format!("NATS/1.0\r\nNats-Stream: OPAL_WAL\r\nNats-Consumer: {durable}\r\n\r\n");
        reader
            .get_mut()
            .write_all(
                format!("HMSG {deliver} 2 $JS.ACK.OPAL_WAL.{durable}.1.7.1.1 0 {} {}\r\n", headers.len(), headers.len() + body.len()).as_bytes(),
            )
            .await
            .unwrap();
        reader.get_mut().write_all(headers.as_bytes()).await.unwrap();
        reader.get_mut().write_all(body.as_bytes()).await.unwrap();
        reader.get_mut().write_all(b"\r\n").await.unwrap();
        // No ack may be sent before settlement.
        let mut early = String::new();
        assert!(
            tokio::time::timeout(Duration::from_millis(80), reader.read_line(&mut early))
                .await
                .is_err(),
            "an unsettled delivery must not be acknowledged on receipt: {early:?}"
        );
        settled_rx.await.unwrap();
        // Once settled, the ack arrives as a publish to the reply subject.
        let mut ack = String::new();
        reader.read_line(&mut ack).await.unwrap();
        assert!(
            ack.starts_with(&format!("PUB $JS.ACK.OPAL_WAL.{durable}.")),
            "the settled delivery is acknowledged: {ack}"
        );
    }

    /// The signed handshake of the feed: a hub greeting with an NKEY
    /// nonce challenge is answered with the proof of the issued
    /// credentials; the WAL consumer the grant names is bound through
    /// the hub's consumer-reset API with a reply inbox inside the
    /// environment's granted namespace, and the consumer's delivery
    /// subject is subscribed; a `JetStream` delivery is buffered and
    /// acknowledged on its reply subject only after `Settlement::Settled`.
    #[tokio::test]
    async fn the_feed_handshake_binds_the_grant_consumer_and_subscribes_the_delivery() {
        use base64::Engine as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let env = "80e43af3de984ffcb662f61dd531ca52";
        let (jwt, _) = issued_jwt(env);
        let (bundle, grant) = issued_bundle(env, port, &jwt);
        let durable = format!("wal-source-{env}-edge0001");
        let deliver = format!("deliver.{env}.wal.edge0001");
        let expected_jwt = jwt;
        let (settled_tx, settled_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = tokio::io::BufReader::new(stream);
            reader
                .get_mut()
                .write_all(b"INFO {\"server_id\":\"NTEST\",\"auth_required\":true,\"nonce\":\"QUJDREVGR0hJSg\"}\r\n")
                .await
                .unwrap();
            // The CONNECT (the issued credentials), the bind's reply-inbox
            // SUB inside the environment's namespace, and the reset request.
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let document: serde_json::Value =
                serde_json::from_str(line["CONNECT ".len()..].trim()).unwrap();
            assert_eq!(
                document["jwt"], expected_jwt,
                "the feed dials under the issued credentials"
            );
            let sig = document["sig"].as_str().unwrap();
            let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(sig)
                .unwrap();
            let pair = nkeys::KeyPair::from_public_key(NKEY_PUB).unwrap();
            pair.verify(b"QUJDREVGR0hJSg", &raw)
                .expect("the feed answers the nonce with its proof");
            let mut inbox_line = String::new();
            reader.read_line(&mut inbox_line).await.unwrap();
            let inbox = inbox_line
                .strip_prefix("SUB ")
                .and_then(|rest| rest.split_whitespace().next())
                .unwrap()
                .to_string();
            assert!(
                inbox.starts_with(&format!("_INBOX_{env}.")),
                "the reply inbox rides the environment's granted namespace: {inbox}"
            );
            // The delivery SUB comes before the reset, which delivers at
            // once to whoever subscribes then.
            let mut deliver_line = String::new();
            reader.read_line(&mut deliver_line).await.unwrap();
            assert!(
                deliver_line.starts_with(&format!("SUB {deliver} 2")),
                "{deliver_line}"
            );
            let mut pub_line = String::new();
            reader.read_line(&mut pub_line).await.unwrap();
            assert!(
                pub_line.starts_with(&format!(
                    "PUB HUB.API.CONSUMER.RESET.OPAL_WAL.{durable} {inbox} "
                )),
                "{pub_line}"
            );
            let size: usize = pub_line.split_whitespace().next_back().unwrap().parse().unwrap();
            let mut config = vec![0u8; size + 2];
            reader.read_exact(&mut config).await.unwrap();
            let bound: serde_json::Value = serde_json::from_slice(&config[..size]).unwrap();
            assert_eq!(bound["stream_name"], "OPAL_WAL");
            assert_eq!(bound["config"]["durable_name"], durable);
            assert_eq!(bound["config"]["deliver_subject"], deliver);
            assert_eq!(bound["config"]["ack_policy"], "explicit");
            let mut ping = String::new();
            reader.read_line(&mut ping).await.unwrap();
            assert_eq!(ping.trim(), "PING");
            // The bind answer, then the PING that ends the handshake.
            let answer = serde_json::json!({"type":"io.nats.jetstream.api.v1.consumer_create_response"});
            let body = answer.to_string();
            reader
                .get_mut()
                .write_all(format!("MSG {inbox} 1 {}\r\n{body}\r\n", body.len()).as_bytes())
                .await
                .unwrap();
            let mut ping = String::new();
            reader.read_line(&mut ping).await.unwrap();
            assert_eq!(ping.trim(), "PING");
            // One `JetStream` delivery with the ack subject as its reply;
            // the feed buffers it and acknowledges only after settlement.
            deliver_change_and_expect_ack_after_settlement(&mut reader, &deliver, &durable, settled_rx).await;
        });
        let source = HubChangeSource::connect(&bundle, Some(&grant)).await.unwrap();
        // The delivered transaction is buffered at its position.
        let mut window = Vec::new();
        for _ in 0..100 {
            window = source.fetch(7, 10).await.unwrap();
            if !window.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(window.len(), 1);
        assert_eq!(window[0].position, 7);
        // Hold off reporting settled until after the server's 80 ms no-early-ack check.
        tokio::time::sleep(Duration::from_millis(120)).await;
        settle_all(&*source, &window);
        let _ = settled_tx.send(());
        server.await.unwrap();
    }

    /// A feed the hub refuses at the protocol level (-ERR) is the feed's
    /// error, naming the hub's own detail — never a silent empty feed.
    #[tokio::test]
    async fn a_refused_feed_subscription_is_an_error_naming_the_hub_detail() {
        use base64::Engine as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let env = "80e43af3de984ffcb662f61dd531ca52";
        let (jwt, _) = issued_jwt(env);
        let raw = format!(
            r#"{{"account_pub":"a","bootstrap_user_jwt":"{jwt}","bootstrap_user_seed":"{NKEY_SEED}","nats_url":"nats://127.0.0.1:{port}"}}"#
        );
        let bundle = crate::bundle::BootstrapCredsBundle::decode(
            &base64::engine::general_purpose::STANDARD.encode(raw),
        )
        .unwrap();
        let grant = FeedGrant {
            user_jwt: jwt,
            user_seed: NKEY_SEED.into(),
            consumers: vec!["wal-source-other".into()],
        };
        let server = tokio::spawn(async move {
            use tokio::io::AsyncWriteExt as _;
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = tokio::io::BufReader::new(stream);
            reader
                .get_mut()
                .write_all(b"-ERR 'authorization violation'\r\n")
                .await
                .unwrap();
        });
        let Err(error) = HubChangeSource::connect(&bundle, Some(&grant)).await else {
            panic!("a refused feed is an error, never a live feed")
        };
        assert!(
            error.to_string().contains("authorization violation"),
            "{error}"
        );
        server.await.unwrap();
    }

    #[test]
    fn the_quiet_budget_errors_only_past_the_budget_with_no_data() {
        // A connected feed that delivered nothing past the budget: the
        // error condition, with the quiet time it reports.
        let connected_at = Instant::now()
            .checked_sub(std::time::Duration::from_secs(51))
            .unwrap();
        let quiet = feed_silence(None, connected_at, FEED_QUIET_BUDGET)
            .expect("a feed quiet past the budget is the error condition");
        assert!(quiet >= FEED_QUIET_BUDGET);
        // Data arrived: never the error, however long the feed runs.
        assert_eq!(
            feed_silence(Some(Instant::now()), connected_at, FEED_QUIET_BUDGET),
            None
        );
        // Still inside the budget: no error yet.
        let fresh = Instant::now()
            .checked_sub(std::time::Duration::from_secs(10))
            .unwrap();
        assert_eq!(feed_silence(None, fresh, FEED_QUIET_BUDGET), None);
    }

    /// One transaction of one operation at `position`.
    fn tx(position: u64, record: &str) -> ChangeTransaction {
        ChangeTransaction {
            transaction_id: TransactionId(format!("01ARZ3NDEKTSV4RRFFQ69G5FA{position:02}")),
            position,
            timestamp_millis: 1_700_000_000_000,
            operations: vec![ChangeOperation {
                record: record.into(),
                action: OperationAction::Set,
                value: Some(serde_json::json!({"v": position})),
                version: 1_000 + position,
            }],
        }
    }

    fn frame(transaction: &ChangeTransaction) -> (String, Vec<u8>) {
        let payload = serde_json::to_vec(transaction).unwrap();
        (
            format!("MSG opal.data.test 1 {}", payload.len()),
            payload,
        )
    }

    #[test]
    fn frames_buffer_in_position_order_and_dedupe() {
        let source = HubChangeSource::buffering(Vec::new());
        for position in [3u64, 1, 2] {
            let (line, payload) = frame(&tx(position, "actor:1"));
            source.buffer_frame(&line, "", &payload);
        }
        // A duplicate of position 2 does not double the buffer.
        let (line, payload) = frame(&tx(2, "actor:1"));
        source.buffer_frame(&line, "", &payload);
        assert_eq!(source.inner.lock().unwrap().transactions.len(), 3);
        assert!(source.last_live().is_some());
    }

    #[tokio::test]
    async fn fetch_reads_the_buffer_in_position_order() {
        let source = HubChangeSource::buffering(Vec::new());
        for position in [3u64, 1, 2] {
            let (line, payload) = frame(&tx(position, "actor:1"));
            source.buffer_frame(&line, "", &payload);
        }
        let positions: Vec<u64> = source
            .fetch(1, 10)
            .await
            .unwrap()
            .iter()
            .map(|tx| tx.position)
            .collect();
        assert_eq!(positions, vec![1, 2, 3]);
        assert_eq!(source.newest().await.unwrap(), Some(3));
    }

    #[tokio::test]
    async fn a_payload_that_is_not_a_transaction_is_dropped_with_a_warning() {
        let source = HubChangeSource::buffering(Vec::new());
        source.buffer_frame("MSG opal.data.test 1 7", "", b"not json");
        assert_eq!(source.inner.lock().unwrap().transactions.len(), 0);
        assert!(source.newest().await.unwrap().is_none());
    }

    /// A frame on one of the KV deliver subjects decodes as a KV entry
    /// and rides the KV buffer — never the WAL buffer — with the fetch
    /// window handing it out as a transaction of the KV position domain.
    #[tokio::test]
    async fn a_kv_deliver_frame_buffers_as_a_kv_entry() {
        let source = HubChangeSource::buffering(vec![
                "deliver.env.data.edge1".into(),
                "deliver.env.kv.edge1".into(),
            ]);
        let headers = "NATS/1.0\r\nNats-Stream: KV_POLICY_DATA\r\n\
             Nats-Subject: $KV.POLICY_DATA.env.data.schema.role_permissions\r\n\
             Nats-Sequence: 7\r\n\r\n";
        source.buffer_frame(
            &format!("HMSG deliver.env.data.edge1 1 {} {}", headers.len(), headers.len() + 2),
            headers,
            br#"{"reader":{"grants":{}}}"#,
        );
        let headers = "NATS/1.0\r\nNats-Stream: KV_POLICY_FILES\r\n\
             Nats-Subject: $KV.POLICY_FILES.default.bundle\r\n\
             Nats-Sequence: 9\r\n\r\n";
        source.buffer_frame(
            &format!("HMSG deliver.env.kv.edge1 2 {} {}", headers.len(), headers.len() + 2),
            headers,
            b"bundle-bytes",
        );
        // Nothing entered the WAL buffer.
        assert_eq!(source.inner.lock().unwrap().transactions.len(), 0);
        // The KV fetch hands both out, ordered by position (the files
        // plane's stride puts its entries above the data plane's).
        let window = crate::hub_source::KvSourceView::new(Arc::new(source))
            .fetch(1, 10)
            .await
            .unwrap();
        assert_eq!(window.len(), 2);
        assert_eq!(window[0].position, crate::kv_snapshot::KV_POSITION_BASE + 7);
        assert_eq!(
            window[1].position,
            crate::kv_snapshot::KV_POSITION_BASE + crate::kv_snapshot::KV_PLANE_STRIDE + 9
        );
        assert_eq!(window[1].operations[0].record, "kv:policy-files:default.bundle");
    }

    /// A KV delivery that does not decode (no stream header, an unknown
    /// stream) is dropped with a warning — never invented into an entry.
    #[tokio::test]
    async fn a_kv_delivery_that_does_not_decode_is_dropped() {
        let source = HubChangeSource::buffering(vec!["deliver.env.data.edge1".into()]);
        source.buffer_frame(
            "HMSG deliver.env.data.edge1 1 20 22",
            "NATS/1.0\r\n\r\n",
            b"{}",
        );
        source.buffer_frame(
            "HMSG deliver.env.data.edge1 2 60 62",
            "NATS/1.0\r\nNats-Stream: OPAL_WAL\r\n\r\n",
            b"{}",
        );
        let buffer = source.inner.lock().unwrap();
        assert_eq!(buffer.transactions.len(), 0);
        assert_eq!(buffer.kv_entries.len(), 0);
    }

    /// The exact wire line the live hub delivered on 2026-12-26 — a
    /// plain `MSG` on the bucket subject with the ack reply — buffers
    /// as a KV entry with the ack's stream sequence, on neither the WAL
    /// buffer nor the deliver-subject list.
    #[tokio::test]
    async fn the_live_bucket_msg_line_buffers_as_a_kv_entry() {
        let source = HubChangeSource::buffering(vec![
                "deliver.80e43af3de984ffcb662f61dd531ca52.data.cebf6384211b".into(),
                "deliver.80e43af3de984ffcb662f61dd531ca52.kv.cebf6384211b".into(),
            ]);
        let line = "MSG $KV.POLICY_DATA.80e43af3de984ffcb662f61dd531ca52.data.schema.role_permissions 4 $JS.ACK.KV_POLICY_DATA.data-source-80e43af3de984ffcb662f61dd531ca52-cebf6384211b.1.15528779.1.1798121785196537040.1 183";
        let payload = br#"{"__tenant":{"reader":{"grants":{"doc":["read"]},"attributes":{}}}}"#;
        source.buffer_frame(line, "", payload);
        let buffer = source.inner.lock().unwrap();
        assert_eq!(buffer.transactions.len(), 0);
        assert_eq!(buffer.kv_entries.len(), 1);
        assert_eq!(buffer.kv_entries[0].entry.hub_seq, 15_528_779);
        assert_eq!(buffer.kv_entries[0].entry.plane, crate::kv_snapshot::KvPlane::PolicyData);
        assert_eq!(buffer.kv_entries[0].entry.value, payload.as_slice());
    }

    #[tokio::test]
    async fn fetch_trims_the_consumed_prefix_and_keeps_the_newest_seen() {
        let source = HubChangeSource::buffering(Vec::new());
        for position in 1..=5u64 {
            let (line, payload) = frame(&tx(position, "actor:1"));
            source.buffer_frame(&line, "", &payload);
        }
        let window = source.fetch(2, 2).await.unwrap();
        assert_eq!(
            window.iter().map(|tx| tx.position).collect::<Vec<_>>(),
            vec![2, 3]
        );
        settle_all(&source, &window);
        // Positions up to `from - 1` and settled entries leave the buffer;
        // the newest seen stays for the gap detector.
        let buffered = source.inner.lock().unwrap().transactions.clone();
        assert_eq!(
            buffered.iter().map(|item| item.transaction.position).collect::<Vec<_>>(),
            vec![4, 5]
        );
        assert_eq!(source.newest().await.unwrap(), Some(5));
        assert_eq!(source.oldest_retained().await.unwrap(), 4);
    }

    /// The environment the liveness tests run under.
    const ENV: &str = "80e43af3de984ffcb662f61dd531ca52";

    /// The step budget of the liveness tests: far above what a local
    /// exchange takes, so only a missing step runs into it.
    const STEP: std::time::Duration = std::time::Duration::from_secs(8);

    /// One accepted feed connection of the local hub, past its handshake.
    struct HubConn {
        reader: tokio::io::BufReader<tokio::net::TcpStream>,
        /// The JWT the client presented.
        jwt: String,
        /// The consumer-reset subjects the client bound.
        binds: Vec<String>,
        /// The sequence each bind asked for, when it named one.
        bind_seqs: Vec<Option<u64>>,
        /// The deliveries the WAL consumer counted since its reset.
        delivered: u64,
    }

    /// One consumer reset as the local hub received it.
    struct Reset {
        /// `<stream>.<durable>`.
        consumer: String,
        inbox: String,
        seq: Option<u64>,
        /// The connection subscribed the delivery subject before it asked.
        /// A real hub sends the redelivery to the connections that did,
        /// a dead one among them, and to nobody else.
        subscribed: bool,
    }

    impl Reset {
        /// The answer of nats-server 2.15.3, less the members no client
        /// reads.
        fn accepted(&self) -> String {
            self.answer(
                r#"{"type":"io.nats.jetstream.api.v1.consumer_reset_response","delivered":{"consumer_seq":0,"stream_seq":0},"num_ack_pending":0,"reset_seq":1}"#,
            )
        }

        fn answer(&self, body: &str) -> String {
            format!("MSG {} 1 {}\r\n{body}\r\n", self.inbox, body.len())
        }
    }

    /// The delivery of the WAL transaction at `position` as the
    /// `number`th of its consumer.
    fn wal_delivery(position: u64, number: u64) -> String {
        let body = serde_json::to_string(&tx(position, "actor:1")).unwrap();
        format!(
            "MSG opal.wal.{ENV} 2 $JS.ACK.OPAL_WAL.wal-source-{ENV}-edge0001.1.{position}.{number}.1.0 {}\r\n{body}\r\n",
            body.len()
        )
    }

    impl HubConn {
        /// Accepts one connection and answers the handshake up to the
        /// `PING` that ends it.
        async fn accept(listener: &tokio::net::TcpListener) -> HubConn {
            Self::accept_with(listener, Reset::accepted).await
        }

        /// [`Self::accept`], with `on_reset` writing what the hub sends
        /// for each consumer reset.
        fn over(stream: tokio::net::TcpStream) -> HubConn {
            HubConn {
                reader: tokio::io::BufReader::new(stream),
                jwt: String::new(),
                binds: Vec::new(),
                bind_seqs: Vec::new(),
                delivered: 0,
            }
        }

        /// The next consumer reset; `None` once the client closed.
        async fn next_reset(&mut self) -> Option<Reset> {
            use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _};
            loop {
                let mut line = String::new();
                if self.reader.read_line(&mut line).await.ok()? == 0 {
                    return None;
                }
                let Some(rest) = line.strip_prefix("PUB ") else {
                    continue;
                };
                let fields: Vec<&str> = rest.split_whitespace().collect();
                let mut body = vec![0u8; fields[2].parse::<usize>().unwrap() + 2];
                self.reader.read_exact(&mut body).await.unwrap();
                let request: serde_json::Value = serde_json::from_slice(&body[..body.len() - 2]).unwrap();
                return Some(Reset {
                    consumer: fields[0].trim_start_matches("HUB.API.CONSUMER.RESET.").to_string(),
                    inbox: fields[1].to_string(),
                    seq: request["seq"].as_u64(),
                    subscribed: true,
                });
            }
        }

        async fn accept_with(
            listener: &tokio::net::TcpListener,
            mut on_reset: impl FnMut(&Reset) -> String,
        ) -> HubConn {
            use tokio::io::AsyncReadExt as _;
            let (stream, _) = tokio::time::timeout(STEP, listener.accept())
                .await
                .expect("the feed dials the hub")
                .unwrap();
            let mut conn = HubConn::over(stream);
            conn.write("INFO {\"server_id\":\"NTEST\",\"nonce\":\"QUJDREVGR0hJSg\"}\r\n").await;
            let mut subscriptions = Vec::new();
            // Each reset carries a PING; one without a reset ends it.
            let mut reset_pings = 0;
            loop {
                let line = conn.line().await;
                if let Some(connect) = line.strip_prefix("CONNECT ") {
                    let document: serde_json::Value = serde_json::from_str(connect).unwrap();
                    conn.jwt = document["jwt"].as_str().unwrap().to_string();
                } else if let Some(rest) = line.strip_prefix("PUB ") {
                    let fields: Vec<&str> = rest.split_whitespace().collect();
                    let size: usize = fields[2].parse().unwrap();
                    let mut body = vec![0u8; size + 2];
                    conn.reader.read_exact(&mut body).await.unwrap();
                    let request: serde_json::Value = serde_json::from_slice(&body[..size]).unwrap();
                    conn.binds.push(fields[0].to_string());
                    conn.bind_seqs.push(request["seq"].as_u64());
                    let deliver = request["config"]["deliver_subject"].as_str().unwrap();
                    let answer = on_reset(&Reset {
                        consumer: fields[0].trim_start_matches("HUB.API.CONSUMER.RESET.").to_string(),
                        inbox: fields[1].to_string(),
                        seq: request["seq"].as_u64(),
                        subscribed: subscriptions.iter().any(|subject| subject == deliver),
                    });
                    conn.write(&answer).await;
                    reset_pings += 1;
                } else if let Some(rest) = line.strip_prefix("SUB ") {
                    subscriptions.push(rest.split_whitespace().next().unwrap().to_string());
                } else if line == "PING" {
                    conn.write("PONG\r\n").await;
                    if reset_pings == 0 {
                        return conn;
                    }
                    reset_pings -= 1;
                }
            }
        }

        async fn write(&mut self, text: &str) {
            use tokio::io::AsyncWriteExt as _;
            self.reader.get_mut().write_all(text.as_bytes()).await.unwrap();
        }

        /// Writes to a client that may have hung up.
        async fn write_lossy(&mut self, text: &str) {
            use tokio::io::AsyncWriteExt as _;
            self.reader.get_mut().write_all(text.as_bytes()).await.ok();
        }

        /// The next protocol line of the client.
        async fn line(&mut self) -> String {
            use tokio::io::AsyncBufReadExt as _;
            let mut line = String::new();
            let read = tokio::time::timeout(STEP, self.reader.read_line(&mut line))
                .await
                .expect("the feed answers within the step budget")
                .unwrap();
            assert!(read > 0, "the feed closed the connection");
            line.trim_end().to_string()
        }

        /// Pushes one WAL transaction at `position` the way the server
        /// does: on the subject it was published on, with the ack reply.
        async fn push(&mut self, position: u64) {
            self.delivered += 1;
            self.write(&wal_delivery(position, self.delivered)).await;
        }

        /// The next line that is not a liveness probe; those are answered.
        /// The step budget bounds them all, so a client that only sends
        /// probes fails the test.
        async fn answer(&mut self) -> String {
            let deadline = Instant::now() + STEP;
            loop {
                let line = self.line().await;
                assert!(Instant::now() < deadline, "the feed sent nothing but probes");
                if line != "PING" {
                    return line;
                }
                self.write("PONG\r\n").await;
            }
        }

        /// Answers the client's probes; `false` once it closed.
        async fn answer_or_close(&mut self) -> bool {
            use tokio::io::AsyncBufReadExt as _;
            let mut line = String::new();
            if !matches!(self.reader.read_line(&mut line).await, Ok(read) if read > 0) {
                return false;
            }
            if line.trim_end() == "PING" {
                self.write("PONG\r\n").await;
            }
            true
        }

        /// Reads the ack of the delivery at `position`.
        async fn expect_ack(&mut self, position: u64) {
            let line = self.answer().await;
            assert!(
                line.starts_with("PUB $JS.ACK.") && line.contains(&format!(".1.{position}.")),
                "expected the ack of {position}, got {line}"
            );
            assert_eq!(self.line().await, "", "an ack carries no payload");
        }
    }

    fn settle_all(source: &dyn ChangeSource, window: &[ChangeTransaction]) {
        let reports: Vec<EntryReport<'_>> = window
            .iter()
            .map(|transaction| EntryReport {
                transaction,
                settlement: Settlement::Settled,
            })
            .collect();
        source.report(&reports);
    }

    /// Waits until the feed holds `count` transactions from `from` on,
    /// fetches them, and reports them settled.
    async fn fetch_exactly(source: &HubChangeSource, from: u64, count: usize) -> Vec<u64> {
        let deadline = Instant::now() + STEP;
        loop {
            let held = source
                .lock()
                .transactions
                .iter()
                .filter(|item| item.transaction.position >= from)
                .count();
            if held >= count {
                let window = source.fetch(from, 100).await.unwrap();
                settle_all(source, &window);
                return window.iter().map(|tx| tx.position).collect();
            }
            assert!(Instant::now() < deadline, "the feed holds {held} of {count} transactions");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// A server drops a client that never answers its `PING`. The answer
    /// shares the socket with the acks, so both must arrive whole.
    #[tokio::test]
    async fn a_server_ping_is_answered_between_the_acks() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (jwt, _) = issued_jwt(ENV);
        let (bundle, grant) = issued_bundle(ENV, port, &jwt);
        let server = tokio::spawn(async move {
            let mut conn = HubConn::accept(&listener).await;
            conn.push(1).await;
            conn.write("PING\r\n").await;
            conn.push(2).await;
            assert_eq!(conn.answer().await, "PONG");
            conn.expect_ack(1).await;
            conn.expect_ack(2).await;
        });
        let source = HubChangeSource::connect(&bundle, Some(&grant)).await.unwrap();
        assert_eq!(fetch_exactly(&source, 1, 2).await, vec![1, 2]);
        server.await.unwrap();
    }

    /// The hub closes the socket: the feed dials again, binds the same
    /// consumer and resumes. The entry the hub had delivered without
    /// seeing its ack arrives twice and is handed out once.
    #[tokio::test]
    async fn a_closed_connection_is_dialed_again_and_the_stream_resumes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (jwt, _) = issued_jwt(ENV);
        let (bundle, grant) = issued_bundle(ENV, port, &jwt);
        let server = tokio::spawn(async move {
            let mut conn = HubConn::accept(&listener).await;
            conn.push(1).await;
            conn.push(2).await;
            conn.expect_ack(1).await;
            let first_binds = conn.binds.clone();
            drop(conn);
            let mut conn = HubConn::accept(&listener).await;
            assert_eq!(conn.binds, first_binds, "the same consumer is bound again");
            conn.push(2).await;
            conn.push(3).await;
            conn.expect_ack(2).await;
            conn.expect_ack(3).await;
            conn
        });
        let source = HubChangeSource::connect(&bundle, Some(&grant)).await.unwrap();
        // Settle only position 1 on the first connection so position 2 stays
        // unacknowledged across the disconnect and is redelivered on reconnect.
        let deadline = Instant::now() + STEP;
        let first = loop {
            let batch = source.fetch(1, 1).await.unwrap();
            if !batch.is_empty() {
                break batch;
            }
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert_eq!(positions(&first), vec![1]);
        settle_all(&*source, &first);
        assert_eq!(fetch_exactly(&source, 2, 2).await, vec![2, 3]);
        let _conn = server.await.unwrap();
        assert_eq!(source.fetch(4, 100).await.unwrap(), Vec::new());
    }

    /// The clocks of the liveness tests; the reconnect delays run at a
    /// hundredth of their length.
    const FAST: FeedTiming = FeedTiming {
        idle_ping: Duration::from_secs(3),
        pong_budget: Duration::from_secs(3),
        frame_budget: Duration::from_secs(5),
        settled_after: Duration::from_secs(30),
        backoff_divisor: 100,
        stall_budget: Duration::from_secs(10),
        stuck_budget: Duration::from_secs(60),
    };

    /// A supervised feed against the local hub, with the ends the wiring
    /// holds: the grant slot and the stop signal.
    struct Supervised {
        feed: HubFeed,
        grants: watch::Sender<Option<Arc<FeedGrant>>>,
        stop: watch::Sender<bool>,
        data_dir: PathBuf,
    }

    impl Supervised {
        fn start(name: &str, port: u16, grant_jwt: Option<&str>) -> Supervised {
            let grant = grant_jwt.map(|jwt| issued_bundle(ENV, port, jwt).1);
            Self::start_with(name, port, grant, FAST)
        }

        fn start_with(
            name: &str,
            port: u16,
            grant: Option<FeedGrant>,
            timing: FeedTiming,
        ) -> Supervised {
            let (bundle, _) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
            let grant = grant.map(Arc::new);
            let (grants, grants_rx) = watch::channel(grant);
            let (stop, shutdown) = watch::channel(false);
            let data_dir = std::env::temp_dir().join(format!("hub-feed-{name}-{}", std::process::id()));
            let feed = HubChangeSource::supervise_with(
                HubFeedConfig {
                    bundle,
                    data_dir: data_dir.clone(),
                    grants: grants_rx,
                    shutdown,
                },
                timing,
            )
            .unwrap();
            Supervised {
                feed,
                grants,
                stop,
                data_dir,
            }
        }

        async fn expect_state(&mut self, state: FeedState) {
            tokio::time::timeout(STEP, self.feed.state.wait_for(|now| *now == state))
                .await
                .unwrap_or_else(|_| panic!("the feed never read {state:?}"))
                .unwrap();
        }

        /// Repeats `sign` until the feed goes down.
        async fn stall(&mut self, conn: &mut HubConn, sign: &str) {
            let begun = Instant::now();
            while *self.feed.state.borrow() == FeedState::Up {
                assert!(begun.elapsed() < STEP, "the feed reads up over a stall");
                conn.write_lossy(sign).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            self.feed.state.mark_unchanged();
        }
    }

    impl Drop for Supervised {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.data_dir).ok();
        }
    }

    /// A user JWT of the issued shape that expires at `exp`; `marker`
    /// tells two of them apart.
    fn expiring_jwt(marker: &str, exp: u64) -> String {
        use base64::Engine as _;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!(
            r#"{{"name":"bootstrap-{ENV}","jti":"{marker}","sub":"U1","exp":{exp},"nats":{{"sub":{{"allow":["opal.wal.{ENV}"]}}}}}}"#
        ));
        format!("e30.{payload}.sig")
    }

    async fn local_hub() -> (tokio::net::TcpListener, u16) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        (listener, port)
    }

    /// Serves one signup exchange with `reply`; panics when the client
    /// binds a consumer instead of signing up.
    async fn serve_signup(listener: &tokio::net::TcpListener, reply: &str) {
        use tokio::io::AsyncReadExt as _;
        let (stream, _) = tokio::time::timeout(STEP, listener.accept())
            .await
            .expect("the feed signs up")
            .unwrap();
        let mut conn = HubConn::over(stream);
        conn.write("INFO {\"server_id\":\"NTEST\",\"nonce\":\"QUJDREVGR0hJSg\"}\r\n").await;
        let mut inbox = String::new();
        loop {
            let line = conn.line().await;
            if let Some(rest) = line.strip_prefix("PUB ") {
                let fields: Vec<&str> = rest.split_whitespace().collect();
                assert!(fields[0].starts_with("opal.signup."), "expected a signup, got {line}");
                inbox = fields[1].to_string();
                let mut body = vec![0u8; fields[2].parse::<usize>().unwrap() + 2];
                conn.reader.read_exact(&mut body).await.unwrap();
            } else if line == "PING" {
                break;
            }
        }
        conn.write(&format!("PONG\r\nMSG {inbox} 1 {}\r\n{reply}\r\n", reply.len())).await;
        // The client reads the reply and closes.
        let mut rest = Vec::new();
        let _ = conn.reader.read_to_end(&mut rest).await;
    }

    fn signup_reply(jwt: &str) -> String {
        serde_json::json!({
            "success": true,
            "user_jwt": jwt,
            "consumers": [format!("wal-source-{ENV}-edge0001")],
        })
        .to_string()
    }

    /// The states a consumer of the feed sees across a loss: down once
    /// the connection is gone, up after the reconnect.
    #[tokio::test]
    async fn the_state_follows_the_connection_down_and_up_again() {
        let (listener, port) = local_hub().await;
        let mut hub = Supervised::start("state", port, None);
        // Nothing is dialed before the signup handed out its grant.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept()).await.is_err(),
            "the feed dialed without a grant"
        );
        assert_eq!(*hub.feed.state.borrow(), FeedState::Starting);
        let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        hub.grants.send(Some(Arc::new(grant))).unwrap();
        let conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        drop(conn);
        hub.expect_state(FeedState::Down).await;
        let _conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
    }

    /// A hub that accepts and closes at once, and one that is not there
    /// at all: the feed reads down, and the attempts stay spaced by the
    /// growing backoff.
    #[tokio::test]
    async fn a_failing_hub_reads_down_and_is_not_hammered() {
        let (listener, port) = local_hub().await;
        let mut hub = Supervised::start("spin", port, Some(&issued_jwt(ENV).0));
        let mut attempts = 0u32;
        let window = tokio::time::sleep(Duration::from_millis(700));
        tokio::pin!(window);
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    drop(accepted.unwrap());
                    attempts += 1;
                }
                () = &mut window => break,
            }
        }
        // The delays run 10..20, 20..40, 40..80, 80..160, 160..320 ms.
        assert!((3..=8).contains(&attempts), "{attempts} attempts in 700 ms");
        hub.expect_state(FeedState::Down).await;

        drop(listener);
        let mut dead = Supervised::start("dead", port, Some(&issued_jwt(ENV).0));
        dead.expect_state(FeedState::Down).await;
        assert!(!dead.feed.task.is_finished(), "an unreachable hub is retried");
    }

    /// A half-open connection closes nothing: only the unanswered
    /// liveness probe shows it.
    #[tokio::test]
    async fn a_silent_connection_is_given_up_and_dialed_again() {
        let (listener, port) = local_hub().await;
        let timing = FeedTiming {
            idle_ping: Duration::from_millis(100),
            pong_budget: Duration::from_millis(500),
            ..FAST
        };
        let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let mut hub = Supervised::start_with("silent", port, Some(grant), timing);
        let mut first = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        // The first probe is answered, so the connection holds.
        assert_eq!(first.line().await, "PING");
        first.write("PONG\r\n").await;
        assert_eq!(first.line().await, "PING");
        // This one is not; the socket itself stays open.
        hub.expect_state(FeedState::Down).await;
        let _second = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        drop(first);
    }

    /// The hub ends a connection whose credentials expired: the feed
    /// signs up again and comes back under the new grant.
    #[tokio::test]
    async fn refused_credentials_are_renewed_through_a_new_signup() {
        let (listener, port) = local_hub().await;
        let mut hub = Supervised::start("renew", port, Some(&issued_jwt(ENV).0));
        let mut conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        conn.write("-ERR 'User Authentication Expired'\r\n").await;
        drop(conn);
        // A refused renewal ends nothing: the old grant is tried again,
        // refused again, and the next signup is accepted.
        serve_signup(&listener, r#"{"success":false,"error_code":"BUSY"}"#).await;
        let (stream, _) = listener.accept().await.unwrap();
        let mut refused = tokio::io::BufReader::new(stream);
        {
            use tokio::io::AsyncWriteExt as _;
            refused.get_mut().write_all(b"-ERR 'Authorization Violation'\r\n").await.unwrap();
        }
        drop(refused);
        let renewed = expiring_jwt("renewed", u64::MAX);
        serve_signup(&listener, &signup_reply(&renewed)).await;
        let mut conn = HubConn::accept(&listener).await;
        assert_eq!(conn.jwt, renewed, "the feed dials under the renewed grant");
        hub.expect_state(FeedState::Up).await;
        conn.push(4).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![4]);
        conn.expect_ack(4).await;
        assert!(
            SignupRecord::read(&hub.data_dir).unwrap().is_some(),
            "an accepted signup refreshes the record"
        );
    }

    /// Expired credentials read as down while their renewal is open. Once
    /// the hub rejects the renewal's credentials too the feed reads as
    /// rejected, also while the old grant is tried again, and recovers when
    /// the hub accepts the edge.
    #[tokio::test]
    async fn a_rejected_renewal_reads_as_rejected_until_the_hub_accepts_again() {
        let (listener, port) = local_hub().await;
        let mut hub = Supervised::start("rejected", port, Some(&issued_jwt(ENV).0));
        let mut states = hub.feed.source.feed_state();
        let seen = tokio::spawn(async move {
            let mut seen = Vec::new();
            while seen.last() != Some(&FeedState::Rejected) {
                states.changed().await.unwrap();
                seen.push(*states.borrow_and_update());
            }
            seen
        });
        let mut conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        conn.write("-ERR 'User Authentication Expired'\r\n").await;
        drop(conn);
        hub.expect_state(FeedState::Down).await;
        serve_signup(&listener, r#"{"status":403}"#).await;
        hub.expect_state(FeedState::Rejected).await;
        assert_eq!(
            tokio::time::timeout(STEP, seen).await.unwrap().unwrap(),
            vec![FeedState::Up, FeedState::Down, FeedState::Rejected]
        );
        // The old grant is tried again and refused: still rejected.
        hub.feed.state.mark_unchanged();
        let (mut stream, _) = listener.accept().await.unwrap();
        {
            use tokio::io::AsyncWriteExt as _;
            stream.write_all(b"-ERR 'Authorization Violation'\r\n").await.unwrap();
        }
        drop(stream);
        let renewed = expiring_jwt("renewed", u64::MAX);
        serve_signup(&listener, &signup_reply(&renewed)).await;
        assert!(!hub.feed.state.has_changed().unwrap(), "the state never flapped");
        let _conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
    }

    /// A grant already past its `exp` is not worth a dial.
    #[tokio::test]
    async fn an_expired_grant_signs_up_before_it_dials() {
        let (listener, port) = local_hub().await;
        let mut hub = Supervised::start("expired", port, Some(&expiring_jwt("old", 1)));
        let renewed = expiring_jwt("renewed", u64::MAX);
        serve_signup(&listener, &signup_reply(&renewed)).await;
        let conn = HubConn::accept(&listener).await;
        assert_eq!(conn.jwt, renewed);
        hub.expect_state(FeedState::Up).await;
    }

    /// The hub drops an idle consumer after its reap window, and the
    /// server leaves the reset of an unknown consumer unanswered: the
    /// silent bind asks for a new grant, a closed connection does not.
    #[tokio::test]
    async fn an_unanswered_bind_asks_for_a_new_grant() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let (listener, port) = local_hub().await;
        let (bundle, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let server = tokio::spawn(async move {
            for hold in [true, false] {
                let (mut stream, _) = listener.accept().await.unwrap();
                stream.write_all(b"INFO {\"server_id\":\"NTEST\"}\r\nPONG\r\nPING\r\n").await.unwrap();
                let mut request = vec![0u8; 64];
                stream.read_exact(&mut request).await.unwrap();
                if hold {
                    let mut rest = Vec::new();
                    stream.read_to_end(&mut rest).await.unwrap();
                    assert!(rest.ends_with(b"PONG\r\n"), "a PING during the bind is answered");
                }
            }
        });
        let mut supervisor = FeedSupervisor {
            address: HubAddress::of(&bundle).unwrap(),
            bundle,
            data_dir: None,
            grants: None,
            grant: Some(Arc::new(grant)),
            renew: false,
            refusal_logged: false,
            rejected: false,
            acks: AckAccess::Assumed,
            timing: FAST,
            next_link_id: 1,
        };
        let Err(silent) = supervisor.dial(HANDSHAKE_BUDGET).await else {
            panic!("a bind without an answer is no feed")
        };
        assert!(silent.renew, "{silent:?}");
        let Err(closed) = supervisor.dial(HANDSHAKE_BUDGET).await else {
            panic!("a closed bind is no feed")
        };
        assert!(!closed.renew, "{closed:?}");
        server.await.unwrap();
    }

    #[test]
    fn only_a_rejected_grant_is_renewed() {
        for (line, renew) in [
            ("-ERR 'Authorization Violation'", true),
            ("-ERR 'User Authentication Expired'", true),
            ("-ERR 'User Authentication Revoked'", true),
            ("-ERR 'Permissions Violation for Subscription to \"deliver.x\"'", true),
            ("-ERR 'Stale Connection'", false),
            ("-ERR 'maximum connections exceeded'", false),
            ("-ERR 'Slow Consumer'", false),
        ] {
            assert_eq!(FeedFailure::refusal(line).renew, renew, "{line}");
        }
    }

    /// The stop signal ends the task and the connection, mid-stream or
    /// while waiting, and what was buffered stays readable.
    #[tokio::test]
    async fn the_stop_signal_ends_the_task_and_closes_the_connection() {
        use tokio::io::AsyncReadExt as _;
        let (listener, port) = local_hub().await;
        let mut hub = Supervised::start("stop", port, Some(&issued_jwt(ENV).0));
        let mut conn = HubConn::accept(&listener).await;
        conn.push(1).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);
        conn.expect_ack(1).await;
        hub.stop.send(true).unwrap();
        tokio::time::timeout(STEP, &mut hub.feed.task).await.unwrap().unwrap();
        let mut rest = Vec::new();
        // The end of the stream, or a reset when bytes were left unread.
        let _ = tokio::time::timeout(STEP, conn.reader.read_to_end(&mut rest)).await.unwrap();
        assert_eq!(*hub.feed.state.borrow(), FeedState::Down);

        // Before any grant arrived the signal works too.
        let mut idle = Supervised::start("stop-idle", port, None);
        idle.stop.send(true).unwrap();
        tokio::time::timeout(STEP, &mut idle.feed.task).await.unwrap().unwrap();
    }

    /// Dropping the source ends a feed that has no stop signal.
    #[tokio::test]
    async fn dropping_the_source_closes_the_connection() {
        use tokio::io::AsyncReadExt as _;
        let (listener, port) = local_hub().await;
        let (bundle, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let (source, mut conn) = tokio::join!(
            HubChangeSource::connect(&bundle, Some(&grant)),
            HubConn::accept(&listener)
        );
        let state = source.as_ref().unwrap().feed_state();
        drop(source);
        let mut rest = Vec::new();
        // The end of the stream, or a reset when bytes were left unread.
        let _ = tokio::time::timeout(STEP, conn.reader.read_to_end(&mut rest)).await.unwrap();
        assert!(state.has_changed().is_err(), "the state channel closes with the source");
    }

    /// A flow-control request stalls the consumer until it is answered.
    #[tokio::test]
    async fn a_flow_control_request_is_answered() {
        let (listener, port) = local_hub().await;
        let _hub = Supervised::start("flow", port, Some(&issued_jwt(ENV).0));
        let mut conn = HubConn::accept(&listener).await;
        let headers = "NATS/1.0 100 FlowControl Request\r\n\r\n";
        conn.write(&format!(
            "HMSG deliver.{ENV}.wal.edge0001 2 $JS.FC.OPAL_WAL.x.1 {0} {0}\r\n{headers}\r\n",
            headers.len()
        ))
        .await;
        assert_eq!(conn.answer().await, "PUB $JS.FC.OPAL_WAL.x.1 0");
    }

    /// Without its acks the consumer runs into its limit and stops, so a
    /// hub that denies them has no live feed. A new connection alone
    /// proves nothing: the feed reads up again after an ack went through.
    #[tokio::test]
    async fn denied_acks_keep_the_feed_down_until_one_goes_through() {
        let (listener, port) = local_hub().await;
        let mut hub = Supervised::start("denied", port, None);
        // Without an expired grant or a data directory to sign up from,
        // the renewal fails over to the same grant; serve it here.
        let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        hub.grants.send(Some(Arc::new(grant))).unwrap();
        let mut conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        let denial = format!(
            "-ERR 'Permissions Violation for Publish to \"$JS.ACK.OPAL_WAL.wal-source-{ENV}-edge0001.1.1.1.1.0\"'\r\n"
        );
        conn.push(1).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);
        conn.expect_ack(1).await;
        conn.write(&denial).await;
        hub.expect_state(FeedState::Down).await;
        hub.feed.state.mark_unchanged();
        for denied in [true, false] {
            serve_signup(&listener, &signup_reply(&issued_jwt(ENV).0)).await;
            let mut conn = HubConn::accept(&listener).await;
            conn.push(1).await;
            assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);
            conn.expect_ack(1).await;
            assert!(
                !hub.feed.state.has_changed().unwrap(),
                "the feed reads down while no ack is known to pass"
            );
            if denied {
                conn.write(&denial).await;
                continue;
            }
            assert_eq!(conn.line().await, "PING");
            conn.write("PONG\r\n").await;
            hub.expect_state(FeedState::Up).await;
        }
    }

    /// The hub still counts a dead connection as the subscriber, and it
    /// pushed an entry there. The new connection must subscribe before it
    /// resets the consumer, or the redelivery goes to the dead one too.
    /// The redelivery may also overtake the answer to the reset.
    #[tokio::test]
    async fn a_half_open_loss_is_redelivered_to_the_new_connection() {
        let (listener, port) = local_hub().await;
        let timing = FeedTiming {
            idle_ping: Duration::from_millis(100),
            pong_budget: Duration::from_millis(500),
            ..FAST
        };
        let (_, mut grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let data = format!("data-source-{ENV}-edge0001");
        grant.consumers.push(data.clone());
        let mut hub = Supervised::start_with("half-open", port, Some(grant), timing);
        let mut old = HubConn::accept(&listener).await;
        old.push(1).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);
        old.expect_ack(1).await;
        // The old connection stays open and silent; WAL entry 2 and the
        // new value of the KV key go into it.
        hub.expect_state(FeedState::Down).await;
        let kv_update = format!(
            "MSG $KV.POLICY_DATA.{ENV}.data.k 3 $JS.ACK.KV_POLICY_DATA.{data}.2.5.1.1.0 2\r\n{{}}\r\n"
        );
        let mut conn = HubConn::accept_with(&listener, |reset| {
            let redelivery = if reset.consumer.starts_with("OPAL_WAL.") {
                wal_delivery(2, 1)
            } else {
                kv_update.clone()
            };
            if reset.subscribed {
                redelivery + &reset.accepted()
            } else {
                reset.accepted()
            }
        })
        .await;
        conn.delivered = 1;
        hub.expect_state(FeedState::Up).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 2, 1).await, vec![2]);
        conn.expect_ack(2).await;
        let view = KvSourceView::new(Arc::clone(&hub.feed.source));
        let kv = view.fetch(1, 10).await.unwrap();
        assert_eq!(kv.len(), 1);
        settle_all(&view, &kv);
        assert!(conn.answer().await.starts_with(&format!("PUB $JS.ACK.KV_POLICY_DATA.{data}.")));
        assert_eq!(conn.line().await, "");
        conn.push(3).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 3, 1).await, vec![3]);
        conn.expect_ack(3).await;
        drop(old);
    }

    /// A change published between the subscription and the reset arrives
    /// ahead of the older entries the reset brings. That copy is not
    /// acknowledged, so the hub sends it again in its place.
    #[tokio::test]
    async fn a_delivery_from_before_the_reset_waits_for_its_turn() {
        let (listener, port) = local_hub().await;
        let hub = Supervised::start("overtaken", port, Some(&issued_jwt(ENV).0));
        let headers = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 7\r\n\r\n";
        let heartbeat =
            format!("HMSG deliver.{ENV}.wal.edge0001 2 {0} {0}\r\n{headers}\r\n", headers.len());
        let mut conn = HubConn::accept_with(&listener, |reset| {
            wal_delivery(3, 7) + &heartbeat + &wal_delivery(2, 1) + &reset.accepted()
        })
        .await;
        conn.delivered = 1;
        assert_eq!(fetch_exactly(&hub.feed.source, 2, 1).await, vec![2]);
        conn.expect_ack(2).await;
        conn.push(3).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 3, 1).await, vec![3]);
        conn.expect_ack(3).await;
    }

    /// A number the consumer skipped is an entry that went elsewhere. The
    /// feed does not read past it: it acknowledges nothing behind the gap,
    /// goes down and binds again. A heartbeat shows the same at the end
    /// of the stream.
    #[tokio::test]
    async fn a_missed_delivery_ends_the_connection() {
        let (listener, port) = local_hub().await;
        // No probe is due within the test: silence cannot end it.
        let timing = FeedTiming {
            idle_ping: Duration::from_secs(60),
            pong_budget: Duration::from_secs(60),
            ..FAST
        };
        let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let mut hub = Supervised::start_with("gap", port, Some(grant), timing);
        let mut conn = HubConn::accept(&listener).await;
        conn.push(1).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);
        conn.expect_ack(1).await;
        conn.write(&wal_delivery(3, 3)).await;
        hub.expect_state(FeedState::Down).await;
        let mut conn = HubConn::accept(&listener).await;
        conn.push(2).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 2, 1).await, vec![2]);
        conn.expect_ack(2).await;
        let heartbeat = |last: u64| {
            let headers =
                format!("NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: {last}\r\nNats-Last-Stream: 9\r\n\r\n");
            format!("HMSG deliver.{ENV}.wal.edge0001 2 {0} {0}\r\n{headers}\r\n", headers.len())
        };
        hub.expect_state(FeedState::Up).await;
        conn.write(&heartbeat(1)).await;
        conn.push(3).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 3, 1).await, vec![3]);
        conn.expect_ack(3).await;
        conn.write(&heartbeat(3)).await;
        hub.expect_state(FeedState::Down).await;
        let _conn = HubConn::accept(&listener).await;
    }

    /// The deliveries the bind answer already counts must arrive before
    /// the feed reads up. They usually trail the answer by a moment; when
    /// they do not come, the feed binds again and does not wait for a
    /// timer, which could outlast the startup deadline of the process.
    #[tokio::test]
    async fn announced_deliveries_arrive_before_the_feed_reads_up() {
        let (listener, port) = local_hub().await;
        let timing = FeedTiming {
            pong_budget: Duration::from_millis(500),
            idle_ping: Duration::from_millis(100),
            ..FAST
        };
        let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let mut hub = Supervised::start_with("announced", port, Some(grant), timing);
        let announced =
            |reset: &Reset| reset.answer(r#"{"delivered":{"consumer_seq":1},"num_ack_pending":1,"reset_seq":1}"#);
        let mut lost = HubConn::accept_with(&listener, announced).await;
        let probes = tokio::spawn(async move { while lost.answer_or_close().await {} });
        hub.expect_state(FeedState::Down).await;
        probes.await.unwrap();
        hub.feed.state.mark_unchanged();
        let mut conn = HubConn::accept_with(&listener, announced).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!hub.feed.state.has_changed().unwrap(), "the feed read up too early");
        conn.push(1).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);
        conn.expect_ack(1).await;
        hub.expect_state(FeedState::Up).await;
    }

    /// A KV reset that does not start at the first entry would leave a gap
    /// nobody sees, and a consumer that was not reset may keep entries for
    /// a dead connection. Neither is bound: no second request without the
    /// sequence, no feed, and the error names the refusal.
    #[tokio::test]
    async fn a_refused_reset_leaves_the_feed_down() {
        for refusal in ["invalid reset: not allowed", "consumer already exists"] {
            let (listener, port) = local_hub().await;
            let (bundle, mut grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
            grant.consumers.push(format!("data-source-{ENV}-edge0001"));
            let server = tokio::spawn(async move {
                let mut asked = Vec::new();
                let (stream, _) = listener.accept().await.unwrap();
                let mut conn = HubConn::over(stream);
                conn.write("INFO {\"server_id\":\"NTEST\",\"nonce\":\"QUJDREVGR0hJSg\"}\r\n").await;
                while let Some(reset) = conn.next_reset().await {
                    asked.push(reset.seq);
                    let answer = match reset.seq {
                        Some(_) => reset.answer(&format!(
                            r#"{{"error":{{"code":400,"err_code":10204,"description":"{refusal}"}},"reset_seq":0}}"#
                        )),
                        None => reset.accepted(),
                    };
                    conn.write(&answer).await;
                }
                asked
            });
            let Err(error) = HubChangeSource::connect(&bundle, Some(&grant)).await else {
                panic!("a KV plane that was not reset is no feed")
            };
            let error = error.to_string();
            assert!(
                error.contains(refusal) && error.contains("KV_POLICY_DATA") && error.contains("first entry"),
                "{error}"
            );
            assert_eq!(server.await.unwrap(), vec![None, Some(1)]);
        }
    }

    /// The consumers of the live hub acknowledge by flow control: the
    /// answer to the request names the last delivery that arrived, a
    /// stalled consumer names its request in the heartbeat, and nothing
    /// goes to the ack subjects.
    #[tokio::test]
    async fn a_flow_control_consumer_is_acknowledged_by_its_answers() {
        let (listener, port) = local_hub().await;
        let mut hub = Supervised::start("fc-acks", port, Some(&issued_jwt(ENV).0));
        let durable = format!("wal-source-{ENV}-edge0001");
        let mut conn = HubConn::accept_with(&listener, |reset| {
            reset.answer(r#"{"config":{"ack_policy":"flow_control"},"delivered":{"consumer_seq":0},"reset_seq":7}"#)
        })
        .await;
        hub.expect_state(FeedState::Up).await;
        let control = |reply: &str, headers: &str| {
            format!("HMSG deliver.{ENV}.wal.edge0001 2 {reply}{0} {0}\r\n{headers}\r\n", headers.len())
        };
        let request = format!("$JS.FC.OPAL_WAL.{durable}.a1b2");
        conn.write(&control(&format!("{request} "), "NATS/1.0 100 FlowControl Request\r\n\r\n")).await;
        assert_eq!(conn.answer().await, format!("PUB {request} 0"), "nothing arrived yet");
        assert_eq!(conn.line().await, "");
        conn.write(&wal_delivery(40, 1)).await;
        conn.write(&wal_delivery(42, 2)).await;
        // Flow-control acks must wait until buffered deliveries settle.
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 2).await, vec![40, 42]);
        for frame in [
            control(&format!("{request} "), "NATS/1.0 100 FlowControl Request\r\n\r\n"),
            control(
                "",
                &format!("NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 2\r\nNats-Consumer-Stalled: {request}\r\n\r\n"),
            ),
        ] {
            conn.write(&frame).await;
            let line = conn.answer().await;
            assert!(line.starts_with(&format!("HPUB {request} ")), "{line}");
            assert_eq!(conn.line().await, "NATS/1.0");
            assert_eq!(conn.line().await, "Nats-Last-Consumer: 2");
            assert_eq!(conn.line().await, "Nats-Last-Stream: 42");
            assert_eq!(conn.line().await, "");
            assert_eq!(conn.line().await, "");
        }
    }

    /// A bind answer that is no `JetStream` document stays out of the
    /// error, and a frame size past the cap is refused before anything is
    /// allocated for it.
    #[tokio::test]
    async fn a_bad_bind_answer_is_neither_quoted_nor_allocated() {
        let refusal = consumer_bind_verdict(b"secret-token").unwrap_err();
        assert!(!refusal.contains("secret"), "{refusal}");

        let (listener, port) = local_hub().await;
        let (bundle, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let server = tokio::spawn(async move {
            use tokio::io::AsyncWriteExt as _;
            let (mut stream, _) = listener.accept().await.unwrap();
            let line = format!("INFO {{\"server_id\":\"NTEST\"}}\r\nMSG _INBOX_x 1 {}\r\n", usize::MAX);
            stream.write_all(line.as_bytes()).await.unwrap();
            stream
        });
        let Err(error) = HubChangeSource::connect(&bundle, Some(&grant)).await else {
            panic!("an oversized frame is no feed")
        };
        assert!(error.to_string().contains("malformed"), "{error}");
        drop(server.await.unwrap());
    }

    #[test]
    fn the_delivery_number_is_read_from_both_ack_shapes() {
        for (ack, known) in [
            ("$JS.ACK.OPAL_WAL.d.1.7.3.99.0", true),
            ("$JS.ACK.hub.HASH.OPAL_WAL.d.1.7.3.99.0", true),
            ("$JS.ACK.hub.HASH.OPAL_WAL.d.1.7.3.99.0.token", true),
            ("$JS.ACK.OPAL_WAL.d.1.7", false),
            ("$JS.FC.OPAL_WAL.d.1.7.3.99", false),
        ] {
            let expected = known.then_some(Delivery {
                consumer: "d",
                delivered: 1,
                stream_seq: 7,
                number: 3,
                pending: 0,
            });
            assert_eq!(delivery_of(ack), expected, "{ack}");
        }
    }

    /// Buffers the acknowledged delivery of the transaction at `position`.
    fn buffer_acked(source: &HubChangeSource, position: u64) {
        let payload = serde_json::to_vec(&tx(position, "actor:1")).unwrap();
        let line = format!("MSG opal.wal.x 2 $JS.ACK.OPAL_WAL.d.1.{position}.1.1.0 {}", payload.len());
        source.buffer_frame(&line, "", &payload);
    }

    #[test]
    fn the_consumer_is_read_from_both_flow_control_subjects() {
        for (subject, consumer) in [
            ("$JS.FC.OPAL_WAL.wal-1.XAWg", Some("wal-1")),
            ("$JS.FC._.szMpdrwD.OPAL_WAL.wal-1.09UL", Some("wal-1")),
            ("$JS.FC.hub.szMpdrwD.OPAL_WAL.wal-1.09UL", Some("wal-1")),
            ("$JS.FC.x", None),
            ("$JS.ACK.OPAL_WAL.wal-1.1.7.3.99.0", None),
        ] {
            assert_eq!(flow_control_consumer(subject), consumer, "{subject}");
        }
    }

    /// A flow-control request on its own, or named in a heartbeat.
    fn stall_sign(subject: &str, heartbeat: bool) -> String {
        let (reply, headers) = if heartbeat {
            (String::new(), format!("NATS/1.0 100 Idle Heartbeat\r\nNats-Consumer-Stalled: {subject}\r\n\r\n"))
        } else {
            (format!("{subject} "), "NATS/1.0 100 FlowControl Request\r\n\r\n".to_string())
        };
        format!("HMSG deliver.{ENV}.wal.edge0001 2 {reply}{0} {0}\r\n{headers}\r\n", headers.len())
    }

    /// A consumer that keeps waiting although it is answered carries no
    /// further revoke, however well its connection looks. The feed goes
    /// down and binds again, and it does not read up on the next
    /// connection before that one had the time to show the same stall.
    #[tokio::test]
    async fn a_consumer_that_stays_stalled_takes_the_feed_down() {
        let (listener, port) = local_hub().await;
        let timing = FeedTiming {
            stall_budget: Duration::from_millis(400),
            ..FAST
        };
        for (heartbeat, subject) in [
            (true, format!("$JS.FC.OPAL_WAL.wal-source-{ENV}-edge0001.a1")),
            (false, "$JS.FC.a.form.nobody.knows.yet.a1".to_string()),
        ] {
            let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
            let mut hub = Supervised::start_with("stalled", port, Some(grant), timing);
            let mut conn = HubConn::accept(&listener).await;
            conn.push(1).await;
            assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);
            conn.expect_ack(1).await;
            hub.expect_state(FeedState::Up).await;
            let sign = stall_sign(&subject, heartbeat);
            let stalled_at = Instant::now();
            while *hub.feed.state.borrow() == FeedState::Up {
                assert!(stalled_at.elapsed() < Duration::from_secs(3), "the feed reads up over a stall");
                conn.write(&sign).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(stalled_at.elapsed() >= timing.stall_budget);
            hub.feed.state.mark_unchanged();
            let bound_at = Instant::now();
            let mut conn = HubConn::accept(&listener).await;
            conn.push(2).await;
            assert_eq!(fetch_exactly(&hub.feed.source, 2, 1).await, vec![2]);
            conn.expect_ack(2).await;
            // Heartbeats without a stall, as an idle consumer sends them.
            let headers = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 1\r\n\r\n";
            let idle = format!("HMSG deliver.{ENV}.wal.edge0001 2 {0} {0}\r\n{headers}\r\n", headers.len());
            while !hub.feed.state.has_changed().unwrap() {
                assert!(bound_at.elapsed() < Duration::from_secs(3), "the feed never came back");
                conn.write(&idle).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(*hub.feed.state.borrow(), FeedState::Up);
            assert!(bound_at.elapsed() >= timing.stall_budget * 2);
        }
    }

    /// The consumer stalls on every connection, on the second one only
    /// shortly before the feed would read up again. The feed stays down
    /// from the first stall on.
    #[tokio::test]
    async fn a_stall_that_comes_back_never_reads_up() {
        let (listener, port) = local_hub().await;
        let timing = FeedTiming {
            stall_budget: Duration::from_millis(400),
            ..FAST
        };
        let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let mut hub = Supervised::start_with("stalled-again", port, Some(grant), timing);
        let mut conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        let sign = stall_sign(&format!("$JS.FC.OPAL_WAL.wal-source-{ENV}-edge0001.a1"), true);
        hub.stall(&mut conn, &sign).await;
        for (connection, quiet) in [(2, 700), (3, 0)] {
            let bound_at = Instant::now();
            let mut conn = HubConn::accept(&listener).await;
            tokio::time::sleep(Duration::from_millis(quiet)).await;
            // The feed hangs up, and the next connection is its proof.
            let next = tokio::time::timeout(STEP, async {
                loop {
                    tokio::select! {
                        next = listener.accept() => break next.unwrap(),
                        () = tokio::time::sleep(Duration::from_millis(50)) => {}
                    }
                    conn.write_lossy(&sign).await;
                }
            });
            drop(next.await.unwrap_or_else(|_| panic!("connection {connection} never ended")));
            assert!(bound_at.elapsed() >= timing.stall_budget);
            assert!(!hub.feed.state.has_changed().unwrap(), "the feed read up on connection {connection}");
        }
    }

    /// A connection lost within the hold for any other reason proves
    /// nothing about the stall: the next one is held as long.
    #[tokio::test]
    async fn a_connection_lost_in_the_hold_does_not_end_it() {
        let (listener, port) = local_hub().await;
        let timing = FeedTiming {
            stall_budget: Duration::from_millis(400),
            ..FAST
        };
        let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let mut hub = Supervised::start_with("lost-in-hold", port, Some(grant), timing);
        let mut conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        let sign = stall_sign(&format!("$JS.FC.OPAL_WAL.wal-source-{ENV}-edge0001.a1"), true);
        hub.stall(&mut conn, &sign).await;
        let mut conn = HubConn::accept(&listener).await;
        conn.push(1).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);
        conn.expect_ack(1).await;
        drop(conn);
        let bound_at = Instant::now();
        let mut conn = HubConn::accept(&listener).await;
        for position in 2.. {
            conn.push(position).await;
            assert_eq!(fetch_exactly(&hub.feed.source, position, 1).await, vec![position]);
            conn.expect_ack(position).await;
            if hub.feed.state.has_changed().unwrap() {
                break;
            }
            assert!(bound_at.elapsed() < STEP, "the feed never came back");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(*hub.feed.state.borrow(), FeedState::Up);
        assert!(bound_at.elapsed() >= timing.stall_budget * 2);
    }

    /// Changes that trickle in after a cleared stall each leave an
    /// answered request behind. The feed is current and reads up as soon
    /// as the hold ends.
    #[tokio::test]
    async fn a_trickle_after_a_stall_reads_up() {
        let (listener, port) = local_hub().await;
        let timing = FeedTiming {
            stall_budget: Duration::from_millis(500),
            ..FAST
        };
        let sign = stall_sign(&format!("$JS.FC.OPAL_WAL.wal-source-{ENV}-edge0001.a1"), false);
        for gap in [200, 300, 450] {
            let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
            let mut hub = Supervised::start_with(&format!("trickle-{gap}"), port, Some(grant), timing);
            let mut conn = HubConn::accept(&listener).await;
            hub.expect_state(FeedState::Up).await;
            hub.stall(&mut conn, &sign).await;
            let mut conn = HubConn::accept(&listener).await;
            let bound_at = Instant::now();
            for position in 1.. {
                conn.push(position).await;
                conn.write(&sign).await;
                tokio::time::sleep(Duration::from_millis(gap)).await;
                if hub.feed.state.has_changed().unwrap() {
                    break;
                }
                assert!(bound_at.elapsed() < timing.stall_budget * 4, "a change every {gap} ms holds the feed down");
            }
            assert_eq!(*hub.feed.state.borrow(), FeedState::Up);
        }
    }

    /// The hold after a stall with the real budget, on a clock of its own.
    struct HoldClock {
        start: Instant,
        consumers: Vec<ConsumerProgress>,
        hold: UpHold,
    }

    const BUDGET: Duration = Duration::from_secs(10);

    impl HoldClock {
        fn new(consumers: usize) -> HoldClock {
            let start = Instant::now();
            let consumer = |n| ConsumerProgress {
                durable: format!("c{n}"),
                deliver_subject: String::new(),
                next: None,
                arrived: None,
                announced: 0,
                acks_by_flow_control: true,
                stall: None,
            };
            HoldClock {
                start,
                consumers: (0..consumers).map(consumer).collect(),
                hold: UpHold::new(start, BUDGET),
            }
        }

        /// When the hold ends, with a change on each consumer in turn after
        /// each of `gaps` (ms). A request and a stalled heartbeat follow
        /// every change at once, and the frames of a second look at the clock.
        fn trickle(mut self, mut gaps: impl FnMut() -> u64) -> u64 {
            let (mut due, mut number) = (0, 0);
            for ms in 0..200_000 {
                let now = self.start + Duration::from_millis(ms);
                if ms == due {
                    let turn = usize::try_from(number).unwrap() % self.consumers.len();
                    let consumer = &mut self.consumers[turn];
                    number += 1;
                    consumer.arrived = Some((number, number));
                    if self.hold.is_over(now, &self.consumers) {
                        return ms;
                    }
                    for _ in 0..2 {
                        assert!(!self.consumers[turn].stalls(now, BUDGET), "a trickle is no stall");
                    }
                    due += gaps().max(1);
                }
                if ms % 1000 == 0 && self.hold.is_over(now, &self.consumers) {
                    return ms;
                }
            }
            u64::MAX
        }
    }

    #[test]
    fn a_trickle_does_not_prolong_the_hold() {
        for gap in [500, 1000, 2000, 2999, 4000, 6000, 9000, 9999, 12_000, 30_000] {
            let over = HoldClock::new(1).trickle(|| gap);
            assert!((20_000..=23_000).contains(&over), "a change every {gap} ms: {over} ms");
        }
        let mut seed: u64 = 1;
        for mean in [500, 2000, 4000, 6000, 9000] {
            for _ in 0..50 {
                let over = HoldClock::new(1).trickle(|| {
                    seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                    (seed >> 33) % (2 * mean)
                });
                assert!((20_000..=23_000).contains(&over), "a random change, {mean} ms on average: {over} ms");
            }
        }
        // Consumers that take turns leave an open request at any moment.
        for gap in [500, 900] {
            let over = HoldClock::new(3).trickle(|| gap);
            assert!((20_000..=33_000).contains(&over), "three consumers, {gap} ms: {over} ms");
        }
    }

    /// Wherever within the hold a lasting stall begins, it is found before
    /// the hold ends.
    #[test]
    fn a_lasting_stall_ends_before_the_hold() {
        for begins in (0..20_000).step_by(100) {
            let mut clock = HoldClock::new(1);
            clock.consumers[0].arrived = Some((1000, 1000));
            let mut found = false;
            for ms in (0..40_000).step_by(100) {
                let now = clock.start + Duration::from_millis(ms);
                if ms >= begins && (ms - begins) % 1000 == 0 && clock.consumers[0].stalls(now, BUDGET) {
                    found = true;
                    break;
                }
                assert!(!clock.hold.is_over(now, &clock.consumers), "begun at {begins} ms, up at {ms} ms");
            }
            assert!(found, "begun at {begins} ms");
        }
    }

    /// A large backlog asks for flow control all the time, and a slow
    /// reader finds several requests for the same point at once. Neither
    /// is a stall as long as deliveries follow, nor are two requests with
    /// a long quiet stream between them.
    #[tokio::test]
    async fn a_draining_backlog_is_not_a_stall() {
        let (listener, port) = local_hub().await;
        let timing = FeedTiming {
            stall_budget: Duration::from_millis(400),
            ..FAST
        };
        let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let mut hub = Supervised::start_with("draining", port, Some(grant), timing);
        let mut conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        hub.feed.state.mark_unchanged();
        let subject = format!("$JS.FC.OPAL_WAL.wal-source-{ENV}-edge0001.a1");
        let signs = stall_sign(&subject, false) + &stall_sign(&subject, true).repeat(3);
        // Three times the budget, with a delivery inside each budget.
        for position in 1..=12 {
            conn.push(position).await;
            conn.write(&signs).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        for _ in 0..2 {
            tokio::time::sleep(timing.stall_budget + Duration::from_millis(100)).await;
            conn.write(&signs).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!hub.feed.state.has_changed().unwrap(), "a healthy drain took the feed down");
    }


    fn positions(window: &[ChangeTransaction]) -> Vec<u64> {
        window.iter().map(|tx| tx.position).collect()
    }

    /// An entry below the asked position stays in the buffer until
    /// `report(Settlement::Settled)` settles it — it is never dropped
    /// before settlement and its ack is queued only on settlement.
    #[tokio::test]
    async fn an_unseen_entry_below_the_asked_position_is_handed_out() {
        let source = HubChangeSource::buffering(Vec::new());
        buffer_acked(&source, 1);
        buffer_acked(&source, 3);
        let first = source.fetch(1, 10).await.unwrap();
        assert_eq!(positions(&first), vec![1, 3]);
        settle_all(&source, &first);
        assert_eq!(source.take_ready_frames().len(), 2);
        buffer_acked(&source, 2);
        let late = source.fetch(4, 10).await.unwrap();
        assert_eq!(positions(&late), vec![2]);
        assert_eq!(source.fetch(4, 10).await.unwrap(), Vec::new(), "not before the pause is over");
        for item in &mut source.lock().transactions {
            item.due = Instant::now();
        }
        // Still kept until settled, never dropped.
        let again = source.fetch(4, 10).await.unwrap();
        assert_eq!(positions(&again), vec![2]);
        assert!(source.take_ready_frames().is_empty(), "not acked before settlement");
        settle_all(&source, &again);
        assert_eq!(source.take_ready_frames().len(), 1, "acked on settlement");
        assert_eq!(source.fetch(4, 10).await.unwrap(), Vec::new());
        assert!(source.lock().transactions.is_empty());
    }

    /// A revoke that arrives while hundreds of entries below the position
    /// wait is in the very next window. A steady stream of changes does
    /// not starve the late entries either.
    #[tokio::test]
    async fn new_entries_go_before_late_ones() {
        let source = HubChangeSource::buffering(Vec::new());
        for position in 1..=90 {
            buffer_acked(&source, position);
        }
        let first = positions(&source.fetch(100, 256).await.unwrap());
        assert_eq!(first, vec![1, 2, 3, 4], "a few at a time, so a new entry waits for few");
        buffer_acked(&source, 100);
        let w100 = source.fetch(100, 256).await.unwrap();
        assert_eq!(positions(&w100), vec![100]);
        settle_all(&source, &w100);
        for item in &mut source.lock().transactions {
            if item.transaction.position < 100 {
                item.due = Instant::now().checked_sub(LATE_PATIENCE).unwrap();
            }
        }
        let mut served = Vec::new();
        for position in 101..=104 {
            buffer_acked(&source, position);
            let w = source.fetch(101, 256).await.unwrap();
            served.push(positions(&w));
            if w.iter().all(|tx| tx.position < 100) {
                settle_all(&source, &w);
            }
        }
        assert_eq!(served[0], vec![1, 2, 3, 4], "overdue late entries get a turn");
        assert_eq!(served[1], vec![101, 102]);
        assert_eq!(served[2], vec![5, 6, 7, 8]);
        assert_eq!(served[3], vec![101, 102, 103, 104]);
    }

    /// A store with the convergent merge that fails its first pass over
    /// one position.
    #[derive(Default)]
    struct FlakyStore {
        settled: Mutex<Vec<u64>>,
        fail_once: Mutex<Option<u64>>,
    }

    #[async_trait::async_trait]
    impl crate::ingest::ChangeApplier for FlakyStore {
        async fn apply(
            &self,
            tx: &ChangeTransaction,
        ) -> Result<crate::types::ApplyOutcome, SyncError> {
            let mut fail_once = self.fail_once.lock().unwrap();
            if *fail_once == Some(tx.position) {
                *fail_once = None;
                return Err(SyncError::Apply("the disk is full".into()));
            }
            let mut settled = self.settled.lock().unwrap();
            if settled.contains(&tx.position) {
                return Ok(crate::types::ApplyOutcome::Replayed);
            }
            settled.push(tx.position);
            Ok(crate::types::ApplyOutcome::Applied)
        }

        async fn applied_position(&self) -> Result<Option<u64>, SyncError> {
            Ok(self.settled.lock().unwrap().iter().max().copied())
        }
    }

    /// The late entry through the real pipeline: a pass that fails on it
    /// does not lose it.
    #[tokio::test]
    async fn a_late_entry_survives_a_failed_pass() {
        let source = Arc::new(HubChangeSource::buffering(Vec::new()));
        let store = Arc::new(FlakyStore::default());
        let ingestor = crate::Ingestor::new(
            Arc::clone(&store),
            Arc::clone(&source),
            4,
            Duration::from_millis(10),
        );
        buffer_acked(&source, 1);
        buffer_acked(&source, 3);
        ingestor.catch_up_once().await.unwrap();
        buffer_acked(&source, 2);
        *store.fail_once.lock().unwrap() = Some(2);
        assert!(ingestor.catch_up_once().await.is_err());
        for item in &mut source.lock().transactions {
            item.due = Instant::now();
        }
        ingestor.catch_up_once().await.unwrap();
        assert_eq!(*store.settled.lock().unwrap(), vec![1, 3, 2]);
    }

    /// A pass that failed to apply its window asks for the same position
    /// again. The hub saw the acks, so the feed must still hold it.
    #[tokio::test]
    async fn a_window_that_was_not_applied_is_offered_again() {
        let source = HubChangeSource::buffering(Vec::new());
        for position in 1..=3u64 {
            let (line, payload) = frame(&tx(position, "actor:1"));
            source.buffer_frame(&line, "", &payload);
        }
        let positions = |window: Vec<ChangeTransaction>| -> Vec<u64> {
            window.iter().map(|tx| tx.position).collect()
        };
        assert_eq!(positions(source.fetch(1, 10).await.unwrap()), vec![1, 2, 3]);
        assert_eq!(positions(source.fetch(2, 10).await.unwrap()), vec![2, 3]);
        // Position 3 settled: a redelivery of the whole stream after a
        // reconnect brings nothing back.
        assert_eq!(source.fetch(4, 10).await.unwrap(), Vec::new());
        for position in 1..=4u64 {
            let (line, payload) = frame(&tx(position, "actor:1"));
            source.buffer_frame(&line, "", &payload);
        }
        assert_eq!(positions(source.fetch(4, 10).await.unwrap()), vec![4]);
        assert_eq!(source.fetch(5, 10).await.unwrap(), Vec::new());
        assert!(source.lock().transactions.is_empty());
    }

    /// A key removed from a bucket arrives with no payload; it is a
    /// removal, not a control frame. An entry of the data plane that
    /// arrives while a pass stands in the files plane is kept.
    #[tokio::test]
    async fn a_kv_removal_and_a_late_data_entry_reach_the_pipeline() {
        let source = Arc::new(HubChangeSource::buffering(Vec::new()));
        let view = KvSourceView::new(Arc::clone(&source));
        source.buffer_frame("MSG $KV.POLICY_FILES.default.bundle 3 $JS.ACK.KV_POLICY_FILES.k.1.9.1.1.0 1", "", b"x");
        let files = view.fetch(1, 10).await.unwrap();
        assert_eq!(files.len(), 1);
        settle_all(&view, &files);
        for (seq, operation) in [(5, "DEL"), (6, "PURGE")] {
            let headers = format!("NATS/1.0\r\nKV-Operation: {operation}\r\n\r\n");
            source.buffer_frame(
                &format!(
                    "HMSG $KV.POLICY_DATA.{ENV}.data.k{seq} 2 $JS.ACK.KV_POLICY_DATA.d.1.{seq}.1.1.0 {0} {0}",
                    headers.len()
                ),
                &headers,
                b"",
            );
        }
        assert_eq!(view.fetch(files[0].position + 1, 10).await.unwrap(), Vec::new());
        let removals = view.fetch(1, 10).await.unwrap();
        assert_eq!(removals.len(), 2);
        for removal in removals {
            assert_eq!(removal.operations[0].action, OperationAction::Delete);
        }
    }

    /// The removal markers as nats-server 2.15.3 delivers them: a header
    /// frame on the bucket subject, no payload, an ack reply. They reach
    /// the pipeline and are acknowledged; a heartbeat does neither. After
    /// a reconnect the KV binds ask for the whole state again, the WAL
    /// bind for what follows its acks, and every entry is handed out once.
    #[tokio::test]
    async fn kv_removals_are_acknowledged_and_the_kv_state_is_asked_for_again() {
        let (listener, port) = local_hub().await;
        let (_, mut grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        grant.consumers.push(format!("data-source-{ENV}-edge0001"));
        let hub = Supervised::start_with("kv", port, Some(grant), FAST);
        let view = KvSourceView::new(Arc::clone(&hub.feed.source));
        for _ in 0..2 {
            let mut conn = HubConn::accept(&listener).await;
            assert_eq!(conn.bind_seqs, vec![None, Some(1)], "{:?}", conn.binds);
            let heartbeat = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Stream: 7\r\n\r\n";
            conn.write(&format!(
                "HMSG deliver.{ENV}.data.edge0001 3 {0} {0}\r\n{heartbeat}\r\n",
                heartbeat.len()
            ))
            .await;
            for (seq, operation) in [(6, "DEL"), (7, "PURGE")] {
                let headers = format!("NATS/1.0\r\nKV-Operation: {operation}\r\n\r\n");
                conn.write(&format!(
                    "HMSG $KV.POLICY_DATA.{ENV}.data.k{seq} 3 $JS.ACK.KV_POLICY_DATA.d.1.{seq}.1.1.0 {0} {0}\r\n{headers}\r\n",
                    headers.len()
                ))
                .await;
            }
            let deadline = Instant::now() + STEP;
            let removals = loop {
                let batch = view.fetch(1, 10).await.unwrap();
                if batch.len() == 2 {
                    break batch;
                }
                assert!(Instant::now() < deadline, "waited for 2 kv removals, got {}", batch.len());
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            let seen: Vec<_> = removals
                .iter()
                .map(|tx| (tx.position - KV_POSITION_BASE, tx.operations[0].action))
                .collect();
            assert_eq!(
                seen,
                vec![(6, OperationAction::Delete), (7, OperationAction::Delete)]
            );
            // Acks are sent only after settlement.
            settle_all(&view, &removals);
            conn.expect_ack(6).await;
            conn.expect_ack(7).await;
            let after = view.fetch(1, 10).await.unwrap();
            if !after.is_empty() {
                settle_all(&view, &after);
            }
            assert_eq!(view.fetch(1, 10).await.unwrap(), Vec::new(), "removed once settled");
        }
    }

    /// One request to the local nats-server on `port`, answered on `r`.
    async fn nats(port: u16, request: String) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream
            .write_all(format!("CONNECT {{\"headers\":true}}\r\nSUB r 1\r\n{request}PING\r\n").as_bytes())
            .await
            .unwrap();
        let mut out = Vec::new();
        let _ = tokio::time::timeout(Duration::from_millis(400), stream.read_to_end(&mut out)).await;
        String::from_utf8_lossy(&out).into_owned()
    }

    fn publish(subject: &str, body: &str) -> String {
        format!("PUB {subject} r {}\r\n{body}\r\n", body.len())
    }

    /// A TCP proxy in front of `upstream` that swallows both directions of
    /// every connection it holds each time `dead` counts up, and closes
    /// none of them: what a half-open connection looks like from both ends.
    async fn half_open_proxy(upstream: u16, dead: watch::Receiver<u32>) -> u16 {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let (listener, port) = local_hub().await;
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = tokio::net::TcpStream::connect(("127.0.0.1", upstream)).await.unwrap();
                let generation = *dead.borrow();
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                for (mut from, mut to) in [(client_read, server_write), (server_read, client_write)] {
                    let dead = dead.clone();
                    tokio::spawn(async move {
                        let mut chunk = vec![0u8; 65536];
                        while let Ok(read) = from.read(&mut chunk).await {
                            let swallowed = *dead.borrow() != generation;
                            if read == 0 || (!swallowed && to.write_all(&chunk[..read]).await.is_err()) {
                                break;
                            }
                        }
                        // The far end learns nothing of a swallowed close.
                        if *dead.borrow() != generation {
                            std::future::pending::<()>().await;
                        }
                    });
                }
            }
        });
        port
    }

    /// The half-open loss against a real server, whose pings (every two
    /// minutes) keep the dead connection subscribed for the whole test.
    /// What was published into it arrives after the reconnect and not
    /// after the ack wait of ten minutes, for consumers that take each
    /// ack of its own and for the configuration of the live hub, which
    /// acknowledges by flow control and never sends an entry again by
    /// itself, with either form of its flow-control subjects. There a
    /// backlog past `max_ack_pending` must arrive whole, and a revoke
    /// after it.
    #[tokio::test]
    #[ignore = "needs a nats-server binary (measured with 2.15.3); run explicitly with --ignored"]
    async fn a_real_server_redelivers_past_a_half_open_connection() {
        for (ack_policy, flags) in [
            ("explicit", ""),
            ("flow_control", ""),
            ("flow_control", "feature_flags { js_ack_fc_v2: true }"),
        ] {
            half_open_loss_on_a_real_server(ack_policy, flags).await;
        }
    }

    /// A nats-server with an empty store; dropping it ends the process.
    struct Server(std::process::Child, PathBuf);
    impl Drop for Server {
        fn drop(&mut self) {
            self.0.kill().ok();
            self.0.wait().ok();
            std::fs::remove_dir_all(&self.1).ok();
        }
    }

    async fn local_nats_server(name: &str, flags: &str) -> (Server, u16) {
        let dir = std::env::temp_dir().join(format!("hub-feed-nats-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (free, port) = local_hub().await;
        drop(free);
        let conf = dir.join("nats.conf");
        std::fs::write(
            &conf,
            format!(
                "listen: 127.0.0.1:{port}\njetstream {{ store_dir: \"{}\" }}\nmappings = {{ \"HUB.API.>\": \"$JS.API.>\" }}\n{flags}\n",
                dir.display()
            ),
        )
        .unwrap();
        let child = std::process::Command::new("nats-server")
            .arg("-c")
            .arg(&conf)
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("a nats-server binary is on the PATH");
        let server = Server(child, dir.clone());
        let deadline = Instant::now() + STEP;
        while tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_err() {
            assert!(Instant::now() < deadline, "the nats-server never listened");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (server, port)
    }

    async fn half_open_loss_on_a_real_server(ack_policy: &str, flags: &str) {
        let (_server, port) = local_nats_server(ack_policy, flags).await;
        let wal = format!("wal-source-{ENV}-edge0001");
        let data = format!("data-source-{ENV}-edge0001");
        for (stream, subjects, extra) in [
            ("OPAL_WAL", "opal.wal.>", ""),
            ("KV_POLICY_DATA", "$KV.POLICY_DATA.>", r#","max_msgs_per_subject":1"#),
        ] {
            let body = format!(r#"{{"name":"{stream}","subjects":["{subjects}"]{extra}}}"#);
            let answer = nats(port, publish(&format!("$JS.API.STREAM.CREATE.{stream}"), &body)).await;
            assert!(!answer.contains("\"error\""), "{answer}");
        }
        let ack_wait = if ack_policy == "explicit" { r#","ack_wait":600000000000"# } else { "" };
        for (stream, durable, segment) in [("OPAL_WAL", &wal, "wal"), ("KV_POLICY_DATA", &data, "data")] {
            let filter = if segment == "wal" { "opal.wal.>".to_string() } else { format!("$KV.POLICY_DATA.{ENV}.>") };
            let body = format!(
                r#"{{"stream_name":"{stream}","config":{{"durable_name":"{durable}","deliver_subject":"deliver.{ENV}.{segment}.edge0001","deliver_policy":"all","filter_subject":"{filter}","ack_policy":"{ack_policy}"{ack_wait},"max_ack_pending":1000,"flow_control":true,"idle_heartbeat":1000000000}}}}"#
            );
            let answer = nats(port, publish(&format!("$JS.API.CONSUMER.DURABLE.CREATE.{stream}.{durable}"), &body)).await;
            assert!(!answer.contains("\"error\""), "{answer}");
        }
        let change = |position| {
            publish(&format!("opal.wal.{ENV}"), &serde_json::to_string(&tx(position, "actor:1")).unwrap())
        };
        let grants_key = format!("$KV.POLICY_DATA.{ENV}.data.role_permissions");
        nats(port, change(1) + &publish(&grants_key, r#"["read","write"]"#)).await;

        let (dead, dead_rx) = watch::channel(0u32);
        let proxy = half_open_proxy(port, dead_rx).await;
        let timing = FeedTiming {
            idle_ping: Duration::from_millis(1500),
            pong_budget: Duration::from_millis(1500),
            ..FAST
        };
        let (_, mut grant) = issued_bundle(ENV, proxy, &issued_jwt(ENV).0);
        grant.consumers.push(data.clone());
        let mut hub = Supervised::start_with(&format!("real-{ack_policy}"), proxy, Some(grant), timing);
        let view = KvSourceView::new(Arc::clone(&hub.feed.source));
        hub.expect_state(FeedState::Up).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);
        let value = |window: &[ChangeTransaction]| window.last().and_then(|tx| tx.operations[0].value.clone());
        tokio::time::sleep(Duration::from_millis(200)).await;
        let granted = view.fetch(1, 10).await.unwrap();
        assert_eq!(granted.len(), 1);
        settle_all(&view, &granted);

        dead.send(1).unwrap();
        nats(port, change(2) + &publish(&grants_key, r#"["read"]"#)).await;
        hub.expect_state(FeedState::Down).await;
        hub.expect_state(FeedState::Up).await;
        nats(port, change(3)).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 2, 2).await, vec![2, 3], "{ack_policy}");
        let revoked = view.fetch(1, 10).await.unwrap();
        assert_eq!(revoked.len(), 1, "{ack_policy}: the revoke arrives with the reconnect");
        assert_ne!(value(&revoked), value(&granted));
        settle_all(&view, &revoked);
        // Heartbeats and flow control do not disturb the count.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(*hub.feed.state.borrow(), FeedState::Up);
        // More than twice what the hub sends without an ack.
        for chunk in (4..2504u64).collect::<Vec<_>>().chunks(500) {
            nats(port, chunk.iter().map(|position| change(*position)).collect()).await;
        }
        let deadline = Instant::now() + STEP;
        let mut from = 4;
        while from < 2504 {
            assert!(Instant::now() < deadline, "{ack_policy}: the feed stopped at {from}");
            let window = hub.feed.source.fetch(from, 256).await.unwrap();
            if let Some(last) = window.last() {
                settle_all(&*hub.feed.source, &window);
                if window[0].position >= from {
                    assert_eq!(window[0].position, from);
                    from = last.position + 1;
                }
            } else {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        nats(port, change(2504) + &publish(&grants_key, "[]")).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 2504, 1).await, vec![2504], "{ack_policy} {flags}");
        let final_kv_deadline = Instant::now() + STEP;
        loop {
            let cleared = view.fetch(1, 10).await.unwrap();
            if !cleared.is_empty() {
                settle_all(&view, &cleared);
                break;
            }
            assert!(Instant::now() < final_kv_deadline, "{ack_policy}: final KV did not arrive");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for (stream, durable) in [("OPAL_WAL", &wal), ("KV_POLICY_DATA", &data)] {
            let deadline = Instant::now() + STEP;
            loop {
                let info = nats(port, publish(&format!("$JS.API.CONSUMER.INFO.{stream}.{durable}"), "")).await;
                if info.contains("\"num_ack_pending\":0") {
                    break;
                }
                assert!(Instant::now() < deadline, "{ack_policy}: {info}");
            }
        }
    }

    /// An entry that keeps failing past `stuck_budget` takes the feed
    /// `Down` without acknowledging past it, and recovers when it settles.
    #[tokio::test]
    async fn an_entry_failing_past_the_stuck_budget_takes_the_feed_down_without_acking() {
        let (listener, port) = local_hub().await;
        let timing = FeedTiming {
            stuck_budget: Duration::from_millis(150),
            ..FAST
        };
        let (_, grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        let mut hub = Supervised::start_with("stuck", port, Some(grant), timing);
        let mut conn = HubConn::accept(&listener).await;
        hub.expect_state(FeedState::Up).await;
        conn.push(1).await;
        let deadline = Instant::now() + STEP;
        let window = loop {
            let batch = hub.feed.source.fetch(1, 10).await.unwrap();
            if !batch.is_empty() {
                break batch;
            }
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        hub.feed.source.report(&[EntryReport {
            transaction: &window[0],
            settlement: Settlement::Failed("disk full".into()),
        }]);
        hub.expect_state(FeedState::Down).await;
        // Must not have acknowledged position 1.
        let mut early = String::new();
        assert!(
            tokio::time::timeout(Duration::from_millis(60), async {
                use tokio::io::AsyncBufReadExt as _;
                conn.reader.read_line(&mut early).await
            })
            .await
            .is_err(),
            "failing entry must never be acknowledged: {early:?}"
        );
        // Once the store recovers and settles position 1, the ack goes out
        // and the feed returns Up.
        settle_all(&*hub.feed.source, &window);
        conn.expect_ack(1).await;
        hub.expect_state(FeedState::Up).await;
    }

    /// A refused entry publishes a typed `UnapplicableEntry` signal for
    /// the rebuild path and clears it once settled.
    #[tokio::test]
    async fn a_refused_entry_signals_rebuild_until_settled() {
        let source = HubChangeSource::buffering(Vec::new());
        let rx = source.unapplicable();
        assert_eq!(*rx.borrow(), None);
        buffer_acked(&source, 5);
        let window = source.fetch(1, 10).await.unwrap();
        assert_eq!(positions(&window), vec![5]);
        source.report(&[EntryReport {
            transaction: &window[0],
            settlement: Settlement::Refused("corrupt record".into()),
        }]);
        assert_eq!(
            *rx.borrow(),
            Some(UnapplicableEntry {
                transaction_id: window[0].transaction_id.clone(),
                position: 5,
                reason: "corrupt record".into(),
            })
        );
        assert!(source.take_ready_frames().is_empty(), "refused entry is never acked");
        settle_all(&source, &window);
        assert_eq!(*rx.borrow(), None, "cleared once settled");
        assert_eq!(source.take_ready_frames().len(), 1);
    }

    /// Real local nats-server acceptance: kill the feed between receipt
    /// and apply, restart against the same server, and prove the revoke is
    /// redelivered and applied exactly once in effect (both `explicit` and
    /// `flow_control` ack policies).
    #[tokio::test]
    #[ignore = "requires a nats-server binary on PATH"]
    async fn a_crash_between_receipt_and_apply_redelivers_on_a_real_nats_server() {
        for ack_policy in ["explicit", "flow_control"] {
            crash_between_receipt_and_apply_on_real_server(ack_policy).await;
        }
    }

    async fn crash_between_receipt_and_apply_on_real_server(ack_policy: &str) {
        let (_server, port) = local_nats_server(&format!("crash-{ack_policy}"), "").await;
        let wal = format!("wal-source-{ENV}-edge0001");
        let stream_body = r#"{"name":"OPAL_WAL","subjects":["opal.wal.>"]}"#;
        let answer = nats(port, publish("$JS.API.STREAM.CREATE.OPAL_WAL", stream_body)).await;
        assert!(!answer.contains("\"error\""), "{answer}");
        let ack_wait = if ack_policy == "explicit" {
            r#","ack_wait":600000000000"#
        } else {
            ""
        };
        let consumer_body = format!(
            r#"{{"stream_name":"OPAL_WAL","config":{{"durable_name":"{wal}","deliver_subject":"deliver.{ENV}.wal.edge0001","deliver_policy":"all","filter_subject":"opal.wal.>","ack_policy":"{ack_policy}"{ack_wait},"max_ack_pending":1000,"flow_control":true,"idle_heartbeat":1000000000}}}}"#
        );
        let answer = nats(
            port,
            publish(&format!("$JS.API.CONSUMER.DURABLE.CREATE.OPAL_WAL.{wal}"), &consumer_body),
        )
        .await;
        assert!(!answer.contains("\"error\""), "{answer}");

        let revoke = tx(1, "user:alice");
        nats(
            port,
            publish(&format!("opal.wal.{ENV}"), &serde_json::to_string(&revoke).unwrap()),
        )
        .await;

        // First process: receive and fetch the revoke, then crash BEFORE applying/settling.
        let mut first = Supervised::start(&format!("crash1-{ack_policy}"), port, Some(&issued_jwt(ENV).0));
        first.expect_state(FeedState::Up).await;
        let deadline = Instant::now() + STEP;
        let received = loop {
            let batch = first.feed.source.fetch(1, 10).await.unwrap();
            if !batch.is_empty() {
                break batch;
            }
            assert!(Instant::now() < deadline, "{ack_policy}: revoke never arrived");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(positions(&received), vec![1]);
        // Simulate crash between receipt and apply: drop without calling report(Settled).
        first.stop.send(true).unwrap();
        let _ = (&mut first.feed.task).await;
        drop(first);

        // Second process: reconnects to the same nats-server and runs the real Ingestor.
        let mut second = Supervised::start(&format!("crash2-{ack_policy}"), port, Some(&issued_jwt(ENV).0));
        second.expect_state(FeedState::Up).await;
        let store = Arc::new(FlakyStore::default());
        let ingestor = crate::Ingestor::new(
            Arc::clone(&store),
            Arc::clone(&second.feed.source),
            4,
            Duration::from_millis(10),
        );
        let deadline = Instant::now() + STEP;
        loop {
            let _ = ingestor.catch_up_once().await.unwrap();
            if *store.settled.lock().unwrap() == vec![1] {
                break;
            }
            assert!(Instant::now() < deadline, "{ack_policy}: revoke was not redelivered after crash");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Hub sees num_ack_pending == 0 once settled.
        let deadline = Instant::now() + STEP;
        loop {
            let info = nats(port, publish(&format!("$JS.API.CONSUMER.INFO.OPAL_WAL.{wal}"), "")).await;
            if info.contains("\"num_ack_pending\":0") {
                break;
            }
            assert!(Instant::now() < deadline, "{ack_policy}: ack never reached hub: {info}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        second.stop.send(true).unwrap();
        let _ = (&mut second.feed.task).await;
        drop(second);

        // Third process: restarts with the already-applied store; entry is applied exactly once.
        let mut third = Supervised::start(&format!("crash3-{ack_policy}"), port, Some(&issued_jwt(ENV).0));
        third.expect_state(FeedState::Up).await;
        let ingestor3 = crate::Ingestor::new(
            Arc::clone(&store),
            Arc::clone(&third.feed.source),
            4,
            Duration::from_millis(10),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = ingestor3.catch_up_once().await.unwrap();
        assert_eq!(*store.settled.lock().unwrap(), vec![1], "{ack_policy}: applied exactly once");
        third.stop.send(true).unwrap();
        let _ = (&mut third.feed.task).await;
    }


    /// Real local nats-server acceptance for KV reconnect reconciliation:
    /// 1. A key purged without a marker while the edge is away is removed
    ///    once the reconnect redelivery completes.
    /// 2. A recreated bucket whose sequences restart lower replaces the
    ///    older higher-sequence value.
    /// 3. A redelivery cut short before `pending == 0` never empties the
    ///    served plane.
    #[tokio::test]
    #[ignore = "requires a nats-server binary on PATH"]
    async fn kv_reconnect_reconciles_purged_and_recreated_buckets_without_emptying_on_partial_pass() {
        let (_server, port) = local_nats_server("kv-reconcile", "").await;
        let data = format!("data-source-{ENV}-edge0001");
        let create_bucket = |port: u16, durable: String| async move {
            let body = r#"{"name":"KV_POLICY_DATA","subjects":["$KV.POLICY_DATA.>"],"max_msgs_per_subject":1}"#;
            let ans = nats(port, publish("$JS.API.STREAM.CREATE.KV_POLICY_DATA", body)).await;
            assert!(!ans.contains("\"error\""), "{ans}");
            let cbody = format!(
                r#"{{"stream_name":"KV_POLICY_DATA","config":{{"durable_name":"{durable}","deliver_subject":"deliver.{ENV}.data.edge0001","deliver_policy":"all","filter_subject":"$KV.POLICY_DATA.{ENV}.>","ack_policy":"explicit","ack_wait":600000000000,"max_ack_pending":1000,"flow_control":true,"idle_heartbeat":1000000000}}}}"#
            );
            let ans = nats(port, publish(&format!("$JS.API.CONSUMER.DURABLE.CREATE.KV_POLICY_DATA.{durable}"), &cbody)).await;
            assert!(!ans.contains("\"error\""), "{ans}");
        };
        // Also create OPAL_WAL so the default WAL binding succeeds.
        let wal = format!("wal-source-{ENV}-edge0001");
        let ans = nats(port, publish("$JS.API.STREAM.CREATE.OPAL_WAL", r#"{"name":"OPAL_WAL","subjects":["opal.wal.>"]}"#)).await;
        assert!(!ans.contains("\"error\""), "{ans}");
        let wal_c = format!(
            r#"{{"stream_name":"OPAL_WAL","config":{{"durable_name":"{wal}","deliver_subject":"deliver.{ENV}.wal.edge0001","deliver_policy":"all","filter_subject":"opal.wal.>","ack_policy":"explicit","ack_wait":600000000000,"max_ack_pending":1000}}}}"#
        );
        let ans = nats(port, publish(&format!("$JS.API.CONSUMER.DURABLE.CREATE.OPAL_WAL.{wal}"), &wal_c)).await;
        assert!(!ans.contains("\"error\""), "{ans}");

        create_bucket(port, data.clone()).await;
        let k1 = format!("$KV.POLICY_DATA.{ENV}.data.role_a");
        let k2 = format!("$KV.POLICY_DATA.{ENV}.data.role_b");
        nats(port, publish(&k1, r#"{"allow":true}"#) + &publish(&k2, r#"{"allow":true}"#)).await;
        // Bump sequence of k1 so a recreated bucket starts strictly lower.
        for _ in 0..4 {
            nats(port, publish(&k1, r#"{"allow":true}"#)).await;
        }

        let dir = std::env::temp_dir().join(format!("nexus-kv-reconcile-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let kv_store = Arc::new(crate::kv_snapshot::KvSnapshotStore::open(&dir).unwrap());

        let run_until = |kv_store: Arc<crate::kv_snapshot::KvSnapshotStore>,
                         grant: FeedGrant,
                         target_count: usize,
                         expected_k1: Option<&'static str>| async move {
            let mut hub = Supervised::start_with("kv-rec", port, Some(grant), FAST);
            let view = Arc::new(KvSourceView::new(Arc::clone(&hub.feed.source)));
            let ingestor = crate::Ingestor::new(
                Arc::clone(&kv_store),
                view,
                4,
                Duration::from_millis(10),
            );
            hub.expect_state(FeedState::Up).await;
            let deadline = Instant::now() + STEP;
            loop {
                let _ = ingestor.catch_up_once().await.unwrap();
                let entries = kv_store.policy_data();
                let k1_ok = match expected_k1 {
                    Some(val) => entries.iter().any(|e| e.key.ends_with("role_a") && e.value.as_ref() == val.as_bytes()),
                    None => true,
                };
                if entries.len() == target_count && k1_ok {
                    break;
                }
                assert!(Instant::now() < deadline, "entries={:?}", entries.iter().map(|e| (&e.key, e.hub_seq)).collect::<Vec<_>>());
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            hub.stop.send(true).unwrap();
            let _ = (&mut hub.feed.task).await;
        };

        let (_, mut grant) = issued_bundle(ENV, port, &issued_jwt(ENV).0);
        grant.consumers.push(data.clone());

        // Pass 1: initial sync gets both keys (role_a at high seq, role_b).
        run_until(Arc::clone(&kv_store), grant.clone(), 2, Some(r#"{"allow":true}"#)).await;

        // 1. Purge role_b directly from stream without a delete marker while away.
        let purge = format!(r#"{{"filter":"{k2}"}}"#);
        let ans = nats(port, publish("$JS.API.STREAM.PURGE.KV_POLICY_DATA", &purge)).await;
        assert!(!ans.contains("\"error\""), "{ans}");
        run_until(Arc::clone(&kv_store), grant.clone(), 1, Some(r#"{"allow":true}"#)).await;
        assert!(kv_store.policy_data().iter().all(|e| !e.key.ends_with("role_b")));

        // 2. Recreate the bucket so role_a restarts at seq=1 with a revoked value.
        let ans = nats(port, publish("$JS.API.STREAM.DELETE.KV_POLICY_DATA", "")).await;
        assert!(!ans.contains("\"error\""), "{ans}");
        create_bucket(port, data.clone()).await;
        nats(port, publish(&k1, r#"{"allow":false}"#)).await;
        run_until(Arc::clone(&kv_store), grant.clone(), 1, Some(r#"{"allow":false}"#)).await;

        // 3. Interrupted redelivery (pending > 0, connection cut before pending == 0):
        //    must NEVER emit a reconcile pass or empty the store.
        let source = Arc::new(HubChangeSource::buffering(Vec::new()));
        source.start_link(1, Vec::new());
        let partial_line = format!(
            "MSG $KV.POLICY_DATA.{ENV}.data.role_c 3 $JS.ACK.KV_POLICY_DATA.{data}.1.1.1.1.5 14"
        );
        source.buffer_frame(&partial_line, "", br#"{"allow":true}"#);
        // Simulate disconnect before pending == 0: start_link(2) discards incomplete pass.
        source.start_link(2, Vec::new());
        assert!(
            source.lock().kv_reconciles.is_empty(),
            "an interrupted redelivery must never emit a reconciliation pass"
        );
        assert_eq!(kv_store.policy_data().len(), 1, "served policy never emptied");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_cloud_wal_id_is_taken_from_the_top_level_not_a_nested_field() {
        // A nested `id` field that precedes the top-level one in the raw
        // text must not name the transaction: two distinct transactions
        // that share only the nested value would collapse into a replay.
        let first = br#"{"env_id":"env1","timestamp":1798503059681361000,"format":1,"operations":[{"type":"set-fact","payload":{"kind":"actor","type":"__user","key":"u9","attributes":{"id":7}}}],"id":1114256785504754940133308944219242497}"#;
        let second = br#"{"env_id":"env1","timestamp":1798503069681361000,"format":1,"operations":[{"type":"set-fact","payload":{"kind":"actor","type":"__user","key":"u9","attributes":{"id":7}}}],"id":1114256785504754940133308944219350017}"#;
        let a = decode_wal_transaction(first, Some(1)).expect("decode first");
        let b = decode_wal_transaction(second, Some(2)).expect("decode second");
        assert_ne!(
            a.transaction_id, b.transaction_id,
            "two distinct transactions must not collapse onto the nested id"
        );
    }

    #[test]
    fn a_top_level_string_value_equal_to_id_does_not_hide_the_id_key() {
        let payload = br#"{"description":"id","env_id":"env1","timestamp":1798503059681361000,"format":1,"operations":[],"id":1114256785504754940133308944219242497}"#;
        let tx = decode_wal_transaction(payload, Some(9)).expect("decode past string value 'id'");
        assert_eq!(tx.transaction_id.0, "1114256785504754940133308944219242497");
    }

    #[test]
    fn an_unconvertible_cloud_wal_operation_is_not_silently_dropped() {
        // A payload that decodes as a cloud envelope but carries an
        // operation the decoder cannot convert must never be applied as a
        // smaller transaction: the dropped change would vanish silently
        // while the stream moves on past it.
        let mixed = br#"{"id":1114256785504754940133308944219242497,"env_id":"env1","timestamp":1798503059681361000,"format":1,"operations":[{"type":"set-fact","payload":{"kind":"actor","type":"__user","key":"good-u1"}},{"type":"set-fact","payload":{"kind":"resource","type":"__doc","key":"k1"}}]}"#;
        assert!(
            decode_wal_transaction(mixed, Some(1)).is_none(),
            "a transaction that cannot be converted whole must not be applied as a smaller one"
        );
    }

    #[test]
    fn the_jittered_delay_stays_in_the_upper_half() {
        for _ in 0..200 {
            let delay = jittered(Duration::from_secs(2));
            assert!((Duration::from_secs(1)..=Duration::from_secs(2)).contains(&delay));
        }
    }

    #[test]
    fn cloud_wal_format_decodes_facts_and_relations() {
        let set_rel = br#"{"id":2174256785504754940133308944219242497,"env_id":"env1","timestamp":1798503059681361000,"format":1,"operations":[{"type":"set-relation","payload":{"source":{"kind":"actor","type":"__user","key":"live-u1"},"target":{"kind":"instance","type":"__tenant","key":"default"},"key":"reader"}}]}"#;
        let tx = decode_wal_transaction(set_rel, Some(42)).expect("decode set-relation");
        assert_eq!(tx.position, 42);
        assert_eq!(tx.timestamp_millis, 1_798_503_059_681);
        assert_eq!(tx.operations.len(), 1);
        assert_eq!(tx.operations[0].record, "assigned:[live-u1,__tenant,default,reader]");
        assert_eq!(tx.operations[0].action, OperationAction::Set);

        let del_fact = br#"{"id":2174256810938136516565698948773445633,"env_id":"env1","timestamp":1798503080719638000,"format":1,"operations":[{"type":"delete-fact","payload":{"kind":"actor","type":"__user","key":"live-u1"}}]}"#;
        let tx2 = decode_wal_transaction(del_fact, Some(43)).expect("decode delete-fact");
        assert_eq!(tx2.position, 43);
        assert_eq!(tx2.operations[0].record, "actor:live-u1");
        assert_eq!(tx2.operations[0].action, OperationAction::Delete);

        let set_rel_b = br#"{"id":2174256785504754940133308944219308033,"env_id":"env1","timestamp":1798503059681361000,"format":1,"operations":[]}"#;
        let tx_b = decode_wal_transaction(set_rel_b, Some(44)).expect("decode second 128-bit id");
        assert_ne!(
            tx.transaction_id, tx_b.transaction_id,
            "128-bit transaction IDs must not collide via f64 rounding"
        );
    }
}
