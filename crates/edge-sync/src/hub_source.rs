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
//! the edge acknowledges every delivery). The ingest pipeline then pulls
//! from the buffer with the same resume-from-applied-position contract
//! as the durable local WAL.
//!
//! The feed speaks the same wire shapes as the signup exchange (edge-sync
//! `signup.rs`): the server greets first, the client sends the `CONNECT`
//! the greeting demands, then binds the consumer and subscribes the
//! delivery subject before the `PING`. Every `MSG`/`HMSG` payload on the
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

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::bundle::BootstrapCredsBundle;
use crate::kv_snapshot::{
    decode_kv_entry, entry_to_transaction, KvEntry, KvOperation, KV_PLANE_STRIDE, KV_POSITION_BASE,
};
use crate::offline::{ReconnectBackoff, SignupRecord, RECONNECT_BACKOFF_CEILING};
use crate::signup::{
    greeting_connect, inbox_suffix, jwt_expiry, jwt_sub_claim, parse_greeting,
    permitted_wal_subject, protocol_error, rejects_credentials, signup_transport, unsupported_reason, FeedGrant,
    HubAddress, SignupClient, SignupOutcome, SignupTransport, Wire, WAL_SUBJECT_PREFIX,
};
use crate::types::{ChangeTransaction, SyncError};

use super::source::ChangeSource;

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
}

impl Default for FeedTiming {
    fn default() -> Self {
        FeedTiming {
            idle_ping: Duration::from_secs(20),
            pong_budget: Duration::from_secs(10),
            frame_budget: Duration::from_secs(60),
            settled_after: Duration::from_secs(30),
            backoff_divisor: 1,
        }
    }
}

/// Whether the hub data feed is delivering.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FeedState {
    /// No connection attempt has ended yet: the feed waits for its first
    /// grant or runs its first handshake.
    #[default]
    Starting,
    /// The hub confirmed the subscriptions of the current connection. It
    /// does not say that the backlog has been applied.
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
}

#[derive(Default)]
struct FeedBuffer {
    transactions: Vec<ChangeTransaction>,
    /// The transactions the last fetch handed out. They stay here until
    /// the pipeline asks for a later position, which proves them settled;
    /// a pass that failed to apply them asks for them again.
    handed_out: Vec<ChangeTransaction>,
    kv_entries: Vec<KvEntry>,
    /// The deliver subjects of the KV bindings the current connection
    /// subscribed: a frame on one of them is a KV entry, not a WAL
    /// transaction.
    kv_deliver_subjects: Vec<String>,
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
            timing: FeedTiming::default(),
        };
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
            timing,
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
    fn buffer_frame(&self, line: &str, headers: &str, payload: &[u8]) {
        let tokens: Vec<&str> = line.split_whitespace().collect();
        let subject = tokens.get(1).copied().unwrap_or_default();
        let reply = reply_subject(&tokens);

        if subject.is_empty() {
            return;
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
            return;
        }
        let kv_frame =
            bucket_frame || self.lock().kv_deliver_subjects.iter().any(|kv| kv == subject);
        if kv_frame {
            let Some(mut entry) = decode_kv_entry(subject, reply, headers, payload) else {
                tracing::warn!(
                    subject = %subject,
                    bytes = payload.len(),
                    "the hub data feed carried a KV delivery that does not decode"
                );
                return;
            };
            if kv_removal {
                // A purge marker removes the key like a delete marker.
                entry.operation = KvOperation::Delete;
            }
            self.buffer_entry(entry);
            return;
        }
        let Ok(transaction) = serde_json::from_slice::<ChangeTransaction>(payload) else {
            tracing::warn!(
                subject = %subject,
                bytes = payload.len(),
                "the hub data feed carried a payload that is not a change transaction"
            );
            return;
        };
        let mut buffer = self.lock();
        buffer.insert(transaction);
        if buffer
            .newest_seen
            .is_none_or(|newest| newest < buffer.transactions.last().map_or(0, |tx| tx.position))
        {
            buffer.newest_seen = buffer.transactions.last().map(|tx| tx.position);
        }
        buffer.last_live = Some(Instant::now());
    }


    /// Buffers one decoded KV entry: a redelivery of the same key keeps
    /// only the strictly newest hub sequence (the KV bucket holds one
    /// value per key; a replay settles through the convergent merge
    /// either way).
    fn buffer_entry(&self, entry: KvEntry) {
        let position = entry.position();
        let mut buffer = self.lock();
        buffer
            .kv_entries
            .retain(|kept| !(kept.plane == entry.plane && kept.key == entry.key && kept.hub_seq <= entry.hub_seq));
        buffer.kv_entries.push(entry);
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
}

impl FeedBuffer {
    /// Inserts one transaction in position order; a position already held
    /// keeps its copy.
    fn insert(&mut self, transaction: ChangeTransaction) {
        if let Err(slot) = self
            .transactions
            .binary_search_by_key(&transaction.position, |tx| tx.position)
        {
            self.transactions.insert(slot, transaction);
        }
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
}

impl FeedFailure {
    /// The connection failed; the grant may still be good.
    fn link(reason: impl Into<String>) -> Self {
        FeedFailure {
            error: SyncError::Hub(reason.into()),
            renew: false,
        }
    }

    /// The hub does not serve this grant.
    fn grant(reason: impl Into<String>) -> Self {
        FeedFailure {
            error: SyncError::Hub(reason.into()),
            renew: true,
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
    wire: Wire,
    /// The `PING`s of the handshake the hub has not answered yet. The
    /// answer to the last one confirms the subscriptions: a refusal of
    /// them arrives before it.
    pongs_owed: u32,
    kv_deliver_subjects: Vec<String>,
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
    timing: FeedTiming,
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
    async fn dial(&self, budget: Duration) -> Result<FeedLink, FeedFailure> {
        let Some(grant) = &self.grant else {
            return Err(FeedFailure::link("the hub data feed holds no grant"));
        };
        let transport = self
            .transport()
            .map_err(|error| FeedFailure { error, renew: false })?;
        let subject = feed_wal_subject(&grant.user_jwt);
        let bindings = feed_bindings(grant);
        let kv_deliver_subjects: Vec<String> = bindings
            .iter()
            .filter(|binding| binding.stream != WAL_STREAM)
            .map(|binding| binding.deliver_subject.clone())
            .collect();
        let (wire, pongs_owed) = tokio::time::timeout(budget, async {
            let mut wire = tokio::time::timeout(
                FEED_TIMEOUT,
                Wire::connect(&self.bundle.nats_url, &self.address, transport),
            )
            .await
            .map_err(|_| FeedFailure::link("the hub data feed connection timed out"))?
            .map_err(|e| {
                FeedFailure::link(format!("the hub data feed failed to connect: {e}"))
            })?;
            let pongs_owed = subscribe(
                &mut wire,
                &subject,
                &bindings,
                &grant.user_jwt,
                &grant.user_seed,
            )
            .await?;
            Ok::<_, FeedFailure>((wire, pongs_owed))
        })
        .await
        .map_err(|_| FeedFailure::link("the hub data feed did not answer within the budget"))??;
        tracing::info!(
            subject = %subject,
            kv_subjects = kv_deliver_subjects.len(),
            "the hub data feed connected"
        );
        Ok(FeedLink {
            wire,
            pongs_owed,
            kv_deliver_subjects,
        })
    }

    /// Reads one connection until it ends. `None` means the source is
    /// gone and nobody reads the feed any more.
    async fn read_link(
        &self,
        mut link: FeedLink,
        source: &Weak<HubChangeSource>,
    ) -> Option<FeedFailure> {
        source.upgrade()?.lock().kv_deliver_subjects =
            std::mem::take(&mut link.kv_deliver_subjects);
        let connected_at = Instant::now();
        let mut quiet_reported = false;
        // The unanswered liveness probe; the `PING` that closed the
        // handshake is the first one.
        let mut probed_at = Some(Instant::now());
        loop {
            let wait = probed_at.map_or(self.timing.idle_ping, |at| {
                self.timing.pong_budget.saturating_sub(at.elapsed())
            });
            match tokio::time::timeout(wait, link.wire.readable()).await {
                Ok(Ok(())) => {
                    probed_at = None;
                    let frame = read_frame_into(&mut link, source);
                    match tokio::time::timeout(self.timing.frame_budget, frame).await {
                        Ok(Ok(true)) => {}
                        Ok(Ok(false)) => return None,
                        Ok(Err(failure)) => return Some(failure),
                        Err(_) => {
                            return Some(FeedFailure::link("the hub data feed stalled in a frame"))
                        }
                    }
                }
                Ok(Err(error)) => return Some(FeedFailure::read(&error)),
                Err(_) if probed_at.is_some() => {
                    return Some(FeedFailure::link(
                        "the hub data feed went silent: the hub left a liveness PING unanswered",
                    ))
                }
                Err(_) => {
                    let ping = link.wire.send(b"PING\r\n");
                    match tokio::time::timeout(self.timing.pong_budget, ping).await {
                        Ok(Ok(())) => {}
                        _ => return Some(FeedFailure::link("the hub data feed cannot be written")),
                    }
                    link.pongs_owed = link.pongs_owed.saturating_add(1);
                    probed_at = Some(Instant::now());
                }
            }
            // One distinct error when the connected subscription delivers
            // nothing within the quiet budget. A late delivery still
            // ingests, so the line never fakes a failure.
            if !quiet_reported {
                let last_live = source.upgrade()?.last_live();
                if let Some(quiet_for) = feed_silence(last_live, connected_at, FEED_QUIET_BUDGET) {
                    quiet_reported = true;
                    tracing::error!(
                        quiet_for_secs = quiet_for.as_secs(),
                        budget_secs = FEED_QUIET_BUDGET.as_secs(),
                        "the hub published nothing on the data feed within the quiet budget: \
                         the signed-up data subscription delivered no transaction, so no \
                         snapshot can ingest"
                    );
                }
            }
        }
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
            "ack_wait": 600_000_000_000u64,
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
/// pair), one `CONSUMER.RESET` and one delivery subscription per binding
/// the grant names (the WAL source, then the KV sources the cold-start
/// data rides), and the liveness `PING` — on the wire the bundle's URL
/// names. The issued feed JWT's subscribe allow-list grants the
/// environment's subjects (the live capture of the reference's issued
/// credentials, 2026-12-26: `opal.wal.<env>` and the `deliver.<env>.>`
/// namespace). Without any binding (a legacy reply, or the tests' bare
/// grants), the plain WAL subscription rides. Returns with the wire open
/// for the reader and the number of `PING`s the hub still owes an answer.
async fn subscribe(
    wire: &mut Wire,
    subject: &str,
    bindings: &[FeedBinding],
    jwt: &str,
    seed: &str,
) -> Result<u32, FeedFailure> {
    // The server speaks first; a protocol refusal before the handshake
    // completes is a credential rejection the feed reports.
    let greeting = match tokio::time::timeout(FEED_TIMEOUT, wire.read_line()).await {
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
    let parsed = parse_greeting(&greeting).map_err(|error| FeedFailure { error, renew: false })?;
    let connect = greeting_connect(jwt, seed, &parsed)
        .map_err(|error| FeedFailure { error, renew: true })?;
    if bindings.is_empty() {
        let request = format!("CONNECT {connect}\r\nSUB {subject} 1\r\nPING\r\n");
        wire.send(request.as_bytes())
            .await
            .map_err(|e| FeedFailure::link(format!("the hub data feed subscription failed: {e}")))?;
        // Fire-and-forget: the subscription is live once written, and a
        // first push delivery may race the PONG — the reader consumes
        // every frame from here (a refusal arrives as -ERR and ends it,
        // the quiet budget reports the silence).
        return Ok(1);
    }
    // The consumer binds: one request on the hub's consumer-reset API per
    // binding, all answered on a reply inbox inside the environment's
    // granted namespace (`_INBOX_<env>.<suffix>`; the issued JWT scopes
    // the reply inbox to the environment hex). A bind the hub refuses (an
    // unknown consumer name, a delivery subject outside the account's
    // export) is the feed's credential gap — an error, never a silent
    // empty subscription.
    let env = bindings[0].env.clone();
    let inbox = format!("_INBOX_{}.{}", env, inbox_suffix());
    let mut request = format!("CONNECT {connect}\r\nSUB {inbox} 1\r\n");
    for binding in bindings {
        let config = consumer_config(binding);
        let reset_subject =
            format!("HUB.API.CONSUMER.RESET.{}.{}", binding.stream, binding.durable);
        let len = config.len();
        let _ = write!(request, "PUB {reset_subject} {inbox} {len}\r\n{config}\r\n");
    }
    request.push_str("PING\r\n");
    wire.send(request.as_bytes())
        .await
        .map_err(|e| FeedFailure::link(format!("the hub data feed consumer bind failed: {e}")))?;
    let mut pongs_owed = 1;
    for _ in bindings {
        let response = read_frame(wire, &mut pongs_owed).await?;
        consumer_bind_verdict(&response).map_err(|error| FeedFailure { error, renew: true })?;
    }
    // The delivery subscriptions ride after the binds, then the PING.
    let mut deliveries = String::new();
    for (offset, binding) in bindings.iter().enumerate() {
        let _ = writeln!(deliveries, "SUB {} {}", binding.deliver_subject, offset + 2);
    }
    deliveries.push_str("PING\r\n");
    wire.send(deliveries.as_bytes())
        .await
        .map_err(|e| FeedFailure::link(format!("the hub data feed subscription failed: {e}")))?;
    Ok(pongs_owed + 1)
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

/// Reads the next frame answered on `inbox`: the protocol line, then the
/// payload (with its header block when the line is an `HMSG`). Silence
/// here means the hub no longer holds the consumer: the server answers a
/// reset of an unknown consumer with nothing at all.
async fn read_frame(wire: &mut Wire, pongs_owed: &mut u32) -> Result<String, FeedFailure> {
    loop {
        let line = match tokio::time::timeout(FEED_TIMEOUT, wire.read_line()).await {
            Ok(Ok(Some(line))) => line,
            Ok(Ok(None)) => {
                return Err(FeedFailure::link(
                    "the hub closed the feed connection during the consumer bind",
                ))
            }
            Ok(Err(e)) => return Err(FeedFailure::read(&e)),
            Err(_) => {
                return Err(FeedFailure::grant(
                    "the hub data feed consumer bind did not answer within the budget",
                ))
            }
        };
        if line.starts_with("-ERR") {
            return Err(FeedFailure::refusal(&line));
        }
        if line == "PING" {
            reply(wire, b"PONG\r\n").await?;
            continue;
        }
        if line == "PONG" {
            *pongs_owed = pongs_owed.saturating_sub(1);
            continue;
        }
        if line.starts_with("+OK") || line.starts_with("INFO ") {
            continue;
        }
        if let Some(rest) = line.strip_prefix("HMSG ") {
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.len() < 4 {
                return Err(FeedFailure::link("the hub data feed consumer bind answered a malformed header frame"));
            }
            let header: usize = tokens[tokens.len() - 2]
                .parse()
                .map_err(|_| FeedFailure::link("the hub data feed consumer bind answered a malformed header size"))?;
            let total: usize = tokens[tokens.len() - 1]
                .parse()
                .map_err(|_| FeedFailure::link("the hub data feed consumer bind answered a malformed frame size"))?;
            let blob = wire
                .read_exact(total)
                .await
                .map_err(|e| FeedFailure::read(&e))?;
            if wire.read_exact(2).await.is_err() {
                return Err(FeedFailure::link("the hub closed the feed connection during the consumer bind"));
            }
            return Ok(String::from_utf8_lossy(&blob[header.min(blob.len())..]).into_owned());
        }
        if let Some(rest) = line.strip_prefix("MSG ") {
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.len() < 3 {
                return Err(FeedFailure::link("the hub data feed consumer bind answered a malformed frame"));
            }
            let size: usize = tokens[tokens.len() - 1]
                .parse()
                .map_err(|_| FeedFailure::link("the hub data feed consumer bind answered a malformed frame size"))?;
            let payload = wire
                .read_exact(size)
                .await
                .map_err(|e| FeedFailure::read(&e))?;
            if wire.read_exact(2).await.is_err() {
                return Err(FeedFailure::link(
                    "the hub closed the feed connection during the consumer bind",
                ));
            }
            return Ok(String::from_utf8_lossy(&payload).into_owned());
        }
        // Anything else (a re-sent INFO, +OK): not the bind answer.
    }
}

/// The bind verdict: a `JetStream` response with an `error` member is the
/// hub's refusal (the grant names a consumer this account may not bind,
/// or the delivery subject is outside the export) — an error carrying
/// the hub's own code, never a silent empty feed. An error that proves
/// the consumer already exists ("consumer already exists", an outdated
/// reply racing the hub's own provisioning at signup) is not a refusal:
/// the durable the grant names is bound, and the delivery subscription
/// rides anyway.
fn consumer_bind_verdict(response: &str) -> Result<(), SyncError> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(response) else {
        return Err(SyncError::Hub(format!(
            "the hub data feed consumer bind answered no JetStream document: {response}"
        )));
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
        let lower = description.to_ascii_lowercase();
        if lower.contains("already") || lower.contains("outdated") {
            tracing::warn!(
                code,
                description,
                "the hub data feed consumer already exists — subscribing its deliveries"
            );
            return Ok(());
        }
        return Err(SyncError::Hub(format!(
            "the hub refused the data feed consumer bind ({code}): {description}"
        )));
    }
    Ok(())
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
async fn read_frame_into(
    feed: &mut FeedLink,
    source: &Weak<HubChangeSource>,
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
        if feed.pongs_owed == 1 {
            let Some(source) = source.upgrade() else {
                return Ok(false);
            };
            source.set_state(FeedState::Up);
        }
        feed.pongs_owed = feed.pongs_owed.saturating_sub(1);
        return Ok(true);
    }
    if line.starts_with("-ERR") {
        if line.to_ascii_lowercase().contains("permissions violation for publish") {
            // The hub keeps the connection: only this one publish (an
            // ack, a flow-control reply) was dropped.
            tracing::warn!(detail = %line, "the hub denied a publish of the data feed");
            return Ok(true);
        }
        return Err(FeedFailure::refusal(&line));
    }
    let tokens: Vec<&str> = line.split_whitespace().collect();
    let with_headers = match tokens.first().copied() {
        Some("MSG") => false,
        Some("HMSG") => true,
        // +OK, a re-sent INFO: nothing to answer.
        _ => return Ok(true),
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
    let blob = feed
        .wire
        .read_exact(total)
        .await
        .map_err(|e| FeedFailure::read(&e))?;
    feed.wire
        .read_exact(2)
        .await
        .map_err(|e| FeedFailure::read(&e))?;
    let headers = String::from_utf8_lossy(&blob[..header]);
    tracing::debug!(line = %line, "the hub data feed carried a frame");
    {
        let Some(source) = source.upgrade() else {
            return Ok(false);
        };
        source.buffer_frame(&line, &headers, &blob[header..]);
        // A delivery proves the subscription as well as the PONG does.
        source.set_state(FeedState::Up);
    }
    // Only a JetStream reply subject is ours to answer: the ack target of
    // a delivery, or a flow-control request, which stalls the consumer
    // while it waits. The reply subject of a plain publish is the
    // producer's own request channel.
    if let Some(target) = reply_subject(&tokens)
        .filter(|r| r.starts_with(ACK_PREFIX) || r.starts_with(FLOW_CONTROL_PREFIX))
    {
        reply(&mut feed.wire, format!("PUB {target} 0\r\n\r\n").as_bytes()).await?;
    }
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
        let mut buffer = self.lock();
        // Asking from `from` on proves everything before it settled. What
        // the last window handed out beyond that was not applied: it is
        // offered again, because the hub, which saw its ack, will not
        // deliver it a second time.
        for transaction in std::mem::take(&mut buffer.handed_out) {
            if transaction.position >= from {
                buffer.insert(transaction);
            }
        }
        let window: Vec<ChangeTransaction> = buffer
            .transactions
            .iter()
            .filter(|tx| tx.position >= from)
            .take(limit as usize)
            .cloned()
            .collect();
        // The returned window leaves the pending entries together with
        // whatever precedes it, a redelivery of settled positions among
        // them.
        let cutoff = window
            .last()
            .map_or(from.saturating_sub(1), |tx| tx.position);
        buffer.transactions.retain(|tx| tx.position > cutoff);
        buffer.handed_out.clone_from(&window);
        Ok(window)
    }

    async fn oldest_retained(&self) -> Result<u64, SyncError> {
        let buffer = self.lock();
        Ok(buffer
            .transactions
            .first()
            .map_or(0, |tx| tx.position))
    }

    async fn newest(&self) -> Result<Option<u64>, SyncError> {
        Ok(self.lock().newest_seen)
    }

    fn mark_live(&self) {
        self.lock().last_live = Some(Instant::now());
    }

    fn last_live(&self) -> Option<Instant> {
        self.lock().last_live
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
        let mut entries: Vec<&KvEntry> = buffer
            .kv_entries
            .iter()
            .filter(|entry| entry.position() >= from)
            .collect();
        entries.sort_by_key(|entry| entry.position());
        let window: Vec<ChangeTransaction> = entries
            .into_iter()
            .take(limit as usize)
            .map(entry_to_transaction)
            .collect();
        // The returned window is the consumed prefix; a reconnect replay
        // settles through the convergent merge. The two planes are
        // ordered apart, so a position of the files plane says nothing
        // about the data plane: an entry of the other plane that arrived
        // since stays for the next pass.
        let cutoff = window
            .last()
            .map_or(from.saturating_sub(1), |tx| tx.position);
        buffer
            .kv_entries
            .retain(|entry| entry.position() > cutoff || plane_of(entry.position()) != plane_of(cutoff));
        Ok(window)
    }

    async fn oldest_retained(&self) -> Result<u64, SyncError> {
        let buffer = self.source.lock();
        Ok(buffer
            .kv_entries
            .iter()
            .map(KvEntry::position)
            .min()
            .unwrap_or(0))
    }

    async fn newest(&self) -> Result<Option<u64>, SyncError> {
        Ok(self.source.lock().newest_kv_seen)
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
    async fn deliver_change_and_expect_ack(
        reader: &mut tokio::io::BufReader<tokio::net::TcpStream>,
        deliver: &str,
        durable: &str,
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
        // The ack arrives as a publish to the reply subject.
        let mut ack = String::new();
        reader.read_line(&mut ack).await.unwrap();
        assert!(
            ack.starts_with(&format!("PUB $JS.ACK.OPAL_WAL.{durable}.")),
            "the delivery is acknowledged: {ack}"
        );
    }

    /// The signed handshake of the feed: a hub greeting with an NKEY
    /// nonce challenge is answered with the proof of the issued
    /// credentials; the WAL consumer the grant names is bound through
    /// the hub's consumer-reset API with a reply inbox inside the
    /// environment's granted namespace, and the consumer's delivery
    /// subject is subscribed; a `JetStream` delivery is buffered and
    /// acknowledged on its reply subject.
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
            // The bind answer, then the delivery SUB.
            let answer = serde_json::json!({"type":"io.nats.jetstream.api.v1.consumer_create_response"});
            let body = answer.to_string();
            reader
                .get_mut()
                .write_all(format!("MSG {inbox} 1 {}\r\n{body}\r\n", body.len()).as_bytes())
                .await
                .unwrap();
            let mut deliver_line = String::new();
            reader.read_line(&mut deliver_line).await.unwrap();
            assert!(
                deliver_line.starts_with(&format!("SUB {deliver} 2")),
                "{deliver_line}"
            );
            let mut ping = String::new();
            reader.read_line(&mut ping).await.unwrap();
            assert_eq!(ping.trim(), "PING");
            // One `JetStream` delivery with the ack subject as its reply;
            // the feed buffers it and acknowledges.
            deliver_change_and_expect_ack(&mut reader, &deliver, &durable).await;
        });
        let source = HubChangeSource::connect(&bundle, Some(&grant)).await.unwrap();
        server.await.unwrap();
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
        assert_eq!(buffer.kv_entries[0].hub_seq, 15_528_779);
        assert_eq!(buffer.kv_entries[0].plane, crate::kv_snapshot::KvPlane::PolicyData);
        assert_eq!(buffer.kv_entries[0].value, payload.as_slice());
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
        // Positions up to `from - 1` leave the buffer; the newest seen
        // stays for the gap detector.
        let buffered = source.inner.lock().unwrap().transactions.clone();
        assert_eq!(
            buffered.iter().map(|tx| tx.position).collect::<Vec<_>>(),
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
    }

    impl HubConn {
        /// Accepts one connection and answers the handshake up to the
        /// `PING` that follows the delivery subscriptions.
        async fn accept(listener: &tokio::net::TcpListener) -> HubConn {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let (stream, _) = tokio::time::timeout(STEP, listener.accept())
                .await
                .expect("the feed dials the hub")
                .unwrap();
            let mut conn = HubConn {
                reader: tokio::io::BufReader::new(stream),
                jwt: String::new(),
                binds: Vec::new(),
                bind_seqs: Vec::new(),
            };
            conn.write("INFO {\"server_id\":\"NTEST\",\"nonce\":\"QUJDREVGR0hJSg\"}\r\n").await;
            let mut subscribed = false;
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
                    let answer = r#"{"type":"io.nats.jetstream.api.v1.consumer_reset_response"}"#;
                    let inbox = fields[1];
                    conn.write(&format!("MSG {inbox} 1 {}\r\n{answer}\r\n", answer.len())).await;
                } else if line.starts_with("SUB deliver.") {
                    subscribed = true;
                } else if line == "PING" {
                    conn.reader.get_mut().write_all(b"PONG\r\n").await.unwrap();
                    if subscribed {
                        return conn;
                    }
                }
            }
        }

        async fn write(&mut self, text: &str) {
            use tokio::io::AsyncWriteExt as _;
            self.reader.get_mut().write_all(text.as_bytes()).await.unwrap();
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
            let body = serde_json::to_string(&tx(position, "actor:1")).unwrap();
            self.write(&format!(
                "MSG opal.wal.{ENV} 2 $JS.ACK.OPAL_WAL.wal-source-{ENV}-edge0001.1.{position}.{position}.1.0 {}\r\n{body}\r\n",
                body.len()
            ))
            .await;
        }

        /// The next line that is not a liveness probe; those are answered.
        async fn answer(&mut self) -> String {
            loop {
                let line = self.line().await;
                if line != "PING" {
                    return line;
                }
                self.write("PONG\r\n").await;
            }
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

    /// Waits until the feed holds `count` transactions from `from` on.
    async fn fetch_exactly(source: &HubChangeSource, from: u64, count: usize) -> Vec<u64> {
        let deadline = Instant::now() + STEP;
        loop {
            let held = source.lock().transactions.iter().filter(|tx| tx.position >= from).count();
            if held >= count {
                let window = source.fetch(from, 100).await.unwrap();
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
            conn.expect_ack(1).await;
            assert_eq!(conn.answer().await, "PONG");
            conn.expect_ack(2).await;
        });
        let source = HubChangeSource::connect(&bundle, Some(&grant)).await.unwrap();
        server.await.unwrap();
        assert_eq!(fetch_exactly(&source, 1, 2).await, vec![1, 2]);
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
        assert_eq!(fetch_exactly(&source, 1, 2).await, vec![1, 2]);
        let _conn = server.await.unwrap();
        assert_eq!(fetch_exactly(&source, 3, 1).await, vec![3]);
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
        let mut conn = HubConn {
            reader: tokio::io::BufReader::new(stream),
            jwt: String::new(),
            binds: Vec::new(),
            bind_seqs: Vec::new(),
        };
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
        conn.expect_ack(4).await;
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![4]);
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
        let supervisor = FeedSupervisor {
            address: HubAddress::of(&bundle).unwrap(),
            bundle,
            data_dir: None,
            grants: None,
            grant: Some(Arc::new(grant)),
            renew: false,
            refusal_logged: false,
            rejected: false,
            timing: FAST,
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
        conn.expect_ack(1).await;
        hub.stop.send(true).unwrap();
        tokio::time::timeout(STEP, &mut hub.feed.task).await.unwrap().unwrap();
        let mut rest = Vec::new();
        // The end of the stream, or a reset when bytes were left unread.
        let _ = tokio::time::timeout(STEP, conn.reader.read_to_end(&mut rest)).await.unwrap();
        assert_eq!(*hub.feed.state.borrow(), FeedState::Down);
        assert_eq!(fetch_exactly(&hub.feed.source, 1, 1).await, vec![1]);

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

    /// The hub denies one publish and asks for flow control: neither ends
    /// the connection, and the request is answered.
    #[tokio::test]
    async fn a_flow_control_request_is_answered_and_a_denied_publish_is_survived() {
        let (listener, port) = local_hub().await;
        let _hub = Supervised::start("flow", port, Some(&issued_jwt(ENV).0));
        let mut conn = HubConn::accept(&listener).await;
        conn.write("-ERR 'Permissions Violation for Publish to \"$JS.ACK.x\"'\r\n").await;
        let headers = "NATS/1.0 100 FlowControl Request\r\n\r\n";
        conn.write(&format!(
            "HMSG deliver.{ENV}.wal.edge0001 2 $JS.FC.OPAL_WAL.x.1 {0} {0}\r\n{headers}\r\n",
            headers.len()
        ))
        .await;
        assert_eq!(conn.answer().await, "PUB $JS.FC.OPAL_WAL.x.1 0");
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
        assert_eq!(source.lock().transactions, Vec::new());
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
                conn.expect_ack(seq).await;
            }
            // The buffer took each entry before its ack was written.
            let removals = view.fetch(1, 10).await.unwrap();
            let seen: Vec<_> = removals
                .iter()
                .map(|tx| (tx.position - KV_POSITION_BASE, tx.operations[0].action))
                .collect();
            assert_eq!(
                seen,
                vec![(6, OperationAction::Delete), (7, OperationAction::Delete)]
            );
            assert_eq!(view.fetch(1, 10).await.unwrap(), Vec::new(), "handed out once");
        }
    }

    #[test]
    fn the_jittered_delay_stays_in_the_upper_half() {
        for _ in 0..200 {
            let delay = jittered(Duration::from_secs(2));
            assert!((Duration::from_secs(1)..=Duration::from_secs(2)).contains(&delay));
        }
    }
}
