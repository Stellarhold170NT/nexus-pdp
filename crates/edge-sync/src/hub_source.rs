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

use std::sync::Mutex;
use std::time::Instant;

use crate::signup::{
    greeting_connect, inbox_suffix, jwt_sub_claim, parse_greeting, permitted_wal_subject,
    protocol_error, signup_transport, unsupported_reason, FeedGrant, HubAddress, SignupTransport,
    Wire, WAL_SUBJECT_PREFIX,
};
use crate::types::{ChangeTransaction, SyncError};

use super::source::ChangeSource;

/// The connect/read budget of the feed handshake: the signup's hub
/// probe window applies here too, so a silent hub never hangs the boot.
const FEED_TIMEOUT: std::time::Duration = crate::signup::HUB_PROBE_TIMEOUT;

/// The quiet budget of a connected feed: the hub's fact-pack (the
/// snapshot the ingest applies) should begin arriving once the data
/// subscription is up, and a subscription that stays empty past this
/// budget is the distinct no-data error — not a silent success, and not
/// a connection failure. The budget pins the live-hub observation the
/// boot smoke made: the signup accepted, the leaf linked, and the data
/// subject still carried nothing after 50 seconds.
pub const FEED_QUIET_BUDGET: std::time::Duration = std::time::Duration::from_secs(50);

/// The hub data feed as one change source. The buffer holds the
/// transactions the subscription delivered, ordered by position; the
/// ingest pipeline fetches out of it from the applied position on.
pub struct HubChangeSource {
    inner: Mutex<FeedBuffer>,
}

#[derive(Default)]
struct FeedBuffer {
    transactions: Vec<ChangeTransaction>,
    newest_seen: Option<u64>,
    last_live: Option<Instant>,
}

impl HubChangeSource {
    /// Dials the bundle's NATS URL under the signup's feed grant,
    /// subscribes the WAL subject the credentials name, and leaves the
    /// reader task buffering what the hub publishes. The connection
    /// failure is an error of this call; everything after the handshake
    /// (a close, a refusal, an undecodable payload) only ends the
    /// reader, and the feed keeps answering the pipeline with what it
    /// buffered — the edge serves the volume data until the feed
    /// returns.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the subject derivation fails or
    /// the handshake produces no subscription (connect, greeting,
    /// subscription, or write failure within [`FEED_TIMEOUT`]).
    pub async fn connect(
        bundle: &crate::bundle::BootstrapCredsBundle,
        grant: Option<&FeedGrant>,
    ) -> Result<std::sync::Arc<Self>, SyncError> {
        let address = HubAddress::of(bundle)?;
        // The feed dials under the issued credentials the grant carries
        // (the hub provisions the data plane under the signup's NATS
        // user); without a grant the bootstrap credentials ride, the
        // shape the stub exchanges and the legacy replies hold.
        let (jwt, seed) = match grant {
            Some(grant) => (grant.user_jwt.as_str(), grant.user_seed.as_str()),
            None => (
                bundle.bootstrap_user_jwt(),
                bundle.bootstrap_user_seed(),
            ),
        };
        let subject = feed_wal_subject(jwt);
        let targets = grant.and_then(feed_targets);
        let transport = signup_transport(&bundle.nats_url);
        if let SignupTransport::Unsupported { scheme } = transport {
            return Err(SyncError::Hub(format!(
                "the hub data feed cannot dial the hub: {}",
                unsupported_reason(&scheme)
            )));
        }
        let nats_url = bundle.nats_url.clone();
        let jwt = jwt.to_string();
        let seed = seed.to_string();
        let connect = tokio::time::timeout(FEED_TIMEOUT, async {
            let mut wire = Wire::connect(&nats_url, &address, transport)
                .await
                .map_err(|e| SyncError::Hub(format!("the hub data feed failed to connect: {e}")))?;
            subscribe(&mut wire, &subject, targets.as_ref(), &jwt, &seed).await?;
            Ok::<_, SyncError>(wire)
        })
        .await
        .map_err(|_| SyncError::Hub("the hub data feed did not answer within the budget".into()))??;

        tracing::info!(subject = %subject, "the hub data feed connected");

        let source = std::sync::Arc::new(Self {
            inner: Mutex::new(FeedBuffer::default()),
        });
        let reader_source = std::sync::Arc::clone(&source);
        tokio::spawn(async move {
            read_feed(connect, reader_source).await;
        });
        // The quiet monitor: one distinct error when the connected
        // subscription delivers nothing within the quiet budget. It exits
        // at the first data frame; a late delivery after the error still
        // ingests through the reader, so the line never fakes a failure
        // the feed recovered from.
        let quiet_monitor_source = std::sync::Arc::clone(&source);
        tokio::spawn(async move {
            let connected_at = Instant::now();
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let last_live = quiet_monitor_source.last_live();
                if last_live.is_some() {
                    return;
                }
                if let Some(quiet_for) = feed_silence(None, connected_at, FEED_QUIET_BUDGET) {
                    tracing::error!(
                        quiet_for_secs = quiet_for.as_secs(),
                        budget_secs = FEED_QUIET_BUDGET.as_secs(),
                        "the hub published nothing on the data feed within the quiet budget: \
                         the signed-up data subscription delivered no transaction, so no \
                         snapshot can ingest"
                    );
                    return;
                }
            }
        });
        Ok(source)
    }

    /// Buffers one wire frame: `line` is the protocol line, `payload` the
    /// frame body. A `MSG`/`HMSG` payload that decodes as a change
    /// transaction enters the buffer in position order; a duplicate
    /// position keeps the first copy (a mirror replay carries the same
    /// content; if it does not, the convergent merge still settles it).
    fn buffer_frame(&self, line: &str, payload: &[u8]) {
        let subject = line
            .strip_prefix("MSG ")
            .or_else(|| line.strip_prefix("HMSG "))
            .and_then(|rest| rest.split_whitespace().next())
            .unwrap_or_default()
            .to_string();
        if subject.is_empty() {
            return;
        }
        if payload.is_empty() {
            // A JetStream idle-heartbeat or flow-control frame: control,
            // not data — the quiet budget keeps counting true silence.
            tracing::trace!(subject = %subject, "the hub data feed carried a control frame");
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
        if let Err(slot) = buffer
            .transactions
            .binary_search_by_key(&transaction.position, |tx| tx.position)
        {
            buffer.transactions.insert(slot, transaction);
        }
        if buffer
            .newest_seen
            .is_none_or(|newest| newest < buffer.transactions.last().map_or(0, |tx| tx.position))
        {
            buffer.newest_seen = buffer.transactions.last().map(|tx| tx.position);
        }
        buffer.last_live = Some(Instant::now());
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FeedBuffer> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The consumer-config document the consumer bind publishes: an explicit
/// ack policy (every delivery is acknowledged on its reply subject), all
/// positions redelivered from the stream's retained start, and the
/// ack budget the reference sets explicitly (the hub may reap a consumer
/// that never acks within the default window).
fn consumer_config(targets: &FeedTargets) -> String {
    serde_json::json!({
        "stream_name": "OPAL_WAL",
        "config": {
            "durable_name": targets.durable,
            "deliver_subject": targets.deliver_subject,
            "deliver_policy": "all",
            "ack_policy": "explicit",
            "ack_wait": 600_000_000_000u64,
            "max_ack_pending": 1024,
            "replay_policy": "instant"
        }
    })
    .to_string()
}

/// The handshake of one feed connection: greeting, the `CONNECT` the
/// greeting demands (the issued feed credentials, or the bootstrap
/// pair), the plain subscription of the WAL subject the credentials
/// name, and the liveness `PING` — on the wire the bundle's URL names.
/// The issued feed JWT's subscribe allow-list grants the environment's
/// WAL subject verbatim (`opal.wal.<env>`; the live capture of the
/// reference's issued credentials, 2026-12-26). With a WAL consumer in
/// the grant, the feed first binds it through the hub's `CONSUMER.RESET`
/// API (the retained WAL history redelivers only through the consumer;
/// a plain subscription sees live publishes only) and subscribes its
/// delivery subject; without one, the plain WAL subscription rides.
/// Returns with the wire open for the reader.
async fn subscribe(
    wire: &mut Wire,
    subject: &str,
    targets: Option<&FeedTargets>,
    jwt: &str,
    seed: &str,
) -> Result<(), SyncError> {
    // The server speaks first; a protocol refusal before the handshake
    // completes is a credential rejection the feed reports.
    let greeting = match tokio::time::timeout(FEED_TIMEOUT, wire.read_line()).await {
        Ok(Ok(Some(greeting))) => greeting,
        Ok(Ok(None)) => {
            return Err(SyncError::Hub(
                "the hub closed the feed connection before the greeting".into(),
            ))
        }
        Ok(Err(e)) => return Err(SyncError::Hub(format!("the hub data feed read failed: {e}"))),
        Err(_) => {
            return Err(SyncError::Hub(
                "the hub data feed greeting did not arrive within the budget".into(),
            ))
        }
    };
    if greeting.starts_with("-ERR") {
        let detail = protocol_error(&greeting)
            .unwrap_or(greeting.as_str())
            .to_string();
        return Err(SyncError::Hub(format!("the hub refused the data feed: {detail}")));
    }
    let parsed = parse_greeting(&greeting)?;
    let connect = greeting_connect(jwt, seed, &parsed)?;
    let Some(targets) = targets else {
        let request = format!("CONNECT {connect}\r\nSUB {subject} 1\r\nPING\r\n");
        wire.send(request.as_bytes())
            .await
            .map_err(|e| SyncError::Hub(format!("the hub data feed subscription failed: {e}")))?;
        // Fire-and-forget: the subscription is live once written, and a
        // first push delivery may race the PONG — the reader consumes
        // every frame from here (a refusal arrives as -ERR and ends it,
        // the quiet budget reports the silence).
        return Ok(());
    };
    // The consumer bind: a request on the hub's consumer-reset API for
    // the durable the grant names, answered on a reply inbox inside the
    // environment's granted namespace (`_INBOX_<env>.<suffix>`; the
    // issued JWT scopes the reply inbox to the environment hex). A bind
    // the hub refuses (an unknown consumer name, a delivery subject
    // outside the account's export) is the feed's credential gap — an
    // error, never a silent empty subscription.
    let inbox = format!("_INBOX_{}.{}", targets.env, inbox_suffix());
    let config = consumer_config(targets);
    let reset_subject = format!("HUB.API.CONSUMER.RESET.OPAL_WAL.{}", targets.durable);
    let request = format!(
        "CONNECT {connect}\r\nSUB {inbox} 1\r\nPUB {reset_subject} {inbox} {len}\r\n{config}\r\nPING\r\n",
        len = config.len(),
    );
    wire.send(request.as_bytes())
        .await
        .map_err(|e| SyncError::Hub(format!("the hub data feed consumer bind failed: {e}")))?;
    let response = read_frame(wire).await?;
    consumer_bind_verdict(&response)?;
    // The delivery subscription rides after the bind, then the PING.
    let delivery = format!("SUB {} 2\r\nPING\r\n", targets.deliver_subject);
    wire.send(delivery.as_bytes())
        .await
        .map_err(|e| SyncError::Hub(format!("the hub data feed subscription failed: {e}")))?;
    Ok(())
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

/// The feed binding the grant names: the WAL consumer the hub
/// provisioned at signup (`wal-source-<env>-<edge>`), the delivery
/// subject that consumer pushes on (`deliver.<env>.wal.<edge>`), and the
/// environment both derive from — the consumer name itself carries the
/// segments, so nothing is guessed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedTargets {
    pub durable: String,
    pub deliver_subject: String,
    pub env: String,
}

/// Parses the WAL feed binding out of the signup reply's grant: the
/// consumer whose name starts `wal-source-`. `None` when the reply named
/// no WAL consumer (a legacy reply, or the tests' bare grants) — the
/// feed then falls back to the plain WAL subscription.
#[must_use]
pub fn feed_targets(grant: &FeedGrant) -> Option<FeedTargets> {
    let durable = grant
        .consumers
        .iter()
        .find(|name| name.starts_with("wal-source-"))?;
    let rest = durable.strip_prefix("wal-source-")?;
    let env = rest.split('-').next()?.to_string();
    let suffix = rest.strip_prefix(&env)?.strip_prefix('-')?;
    Some(FeedTargets {
        deliver_subject: format!("deliver.{env}.wal.{suffix}"),
        durable: durable.clone(),
        env,
    })
}

/// Reads the next frame answered on `inbox`: the protocol line, then the
/// payload (with its header block when the line is an `HMSG`).
async fn read_frame(wire: &mut Wire) -> Result<String, SyncError> {
    loop {
        let line = match tokio::time::timeout(FEED_TIMEOUT, wire.read_line()).await {
            Ok(Ok(Some(line))) => line,
            Ok(Ok(None)) => {
                return Err(SyncError::Hub(
                    "the hub closed the feed connection during the consumer bind".into(),
                ))
            }
            Ok(Err(e)) => return Err(SyncError::Hub(format!("the hub data feed read failed: {e}"))),
            Err(_) => {
                return Err(SyncError::Hub(
                    "the hub data feed consumer bind did not answer within the budget".into(),
                ))
            }
        };
        if line.starts_with("-ERR") {
            let detail = protocol_error(&line).unwrap_or(line.as_str()).to_string();
            return Err(SyncError::Hub(format!("the hub refused the data feed: {detail}")));
        }
        if line.starts_with("PONG") || line.starts_with("+OK") || line.starts_with("INFO ") {
            continue;
        }
        if let Some(rest) = line.strip_prefix("HMSG ") {
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.len() < 4 {
                return Err(SyncError::Hub("the hub data feed consumer bind answered a malformed header frame".into()));
            }
            let header: usize = tokens[tokens.len() - 2]
                .parse()
                .map_err(|_| SyncError::Hub("the hub data feed consumer bind answered a malformed header size".into()))?;
            let total: usize = tokens[tokens.len() - 1]
                .parse()
                .map_err(|_| SyncError::Hub("the hub data feed consumer bind answered a malformed frame size".into()))?;
            let blob = wire
                .read_exact(total)
                .await
                .map_err(|e| SyncError::Hub(format!("the hub data feed read failed: {e}")))?;
            if wire.read_exact(2).await.is_err() {
                return Err(SyncError::Hub("the hub closed the feed connection during the consumer bind".into()));
            }
            return Ok(String::from_utf8_lossy(&blob[header.min(blob.len())..]).into_owned());
        }
        if let Some(rest) = line.strip_prefix("MSG ") {
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.len() < 3 {
                return Err(SyncError::Hub("the hub data feed consumer bind answered a malformed frame".into()));
            }
            let size: usize = tokens[tokens.len() - 1]
                .parse()
                .map_err(|_| SyncError::Hub("the hub data feed consumer bind answered a malformed frame size".into()))?;
            let payload = wire
                .read_exact(size)
                .await
                .map_err(|e| SyncError::Hub(format!("the hub data feed read failed: {e}")))?;
            if wire.read_exact(2).await.is_err() {
                return Err(SyncError::Hub(
                    "the hub closed the feed connection during the consumer bind".into(),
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
    budget: std::time::Duration,
) -> Option<std::time::Duration> {
    if last_live.is_some() {
        return None;
    }
    let quiet_for = connected_at.elapsed();
    (quiet_for >= budget).then_some(quiet_for)
}

/// The reader of one feed connection: frames until the peer closes. A
/// `JetStream` delivery carries its ack subject as the reply subject (its
/// header block names the stream and sequence); the reader acknowledges
/// it, then buffers the payload. The connection carries no state the
/// store depends on — its end only stops the buffer from growing.
async fn read_feed(mut wire: Wire, source: std::sync::Arc<HubChangeSource>) {
    loop {
        let line = match wire.read_line().await {
            Ok(Some(line)) => line,
            Ok(None) => return, // the hub closed the feed
            Err(e) => {
                tracing::warn!(error = %e, "the hub data feed read failed");
                return;
            }
        };
        if line.starts_with("-ERR") {
            let detail = protocol_error(&line).unwrap_or(line.as_str());
            tracing::warn!(
                detail = %detail,
                "the hub data feed subscription was refused; the feed ends and the quiet budget reports"
            );
            return;
        }
        if let Some(rest) = line.strip_prefix("HMSG ") {
            // HMSG <subject> <sid> [reply] <header-bytes> <total-bytes>;
            // the payload follows the header block, each with its CRLF.
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.len() < 4 {
                tracing::warn!("the hub data feed carried a malformed header frame");
                return;
            }
            let reply = tokens.get(2).copied();
            let Ok(header) = tokens[tokens.len() - 2].parse::<usize>() else { return };
            let Ok(total) = tokens[tokens.len() - 1].parse::<usize>() else { return };
            let Ok(blob) = wire.read_exact(total).await else { return };
            if wire.read_exact(2).await.is_err() {
                return;
            }
            let payload = &blob[header.min(blob.len())..];
            source.buffer_frame(&line, payload);
            // Only a JetStream delivery's reply subject is an ack target
            // (`$JS.ACK.…`); a plain publish's reply subject is the
            // producer's own request channel, never ours to answer.
            if let Some(ack) = reply.filter(|reply| reply.starts_with("$JS.ACK.")) {
                let ack_line = format!("PUB {ack} 0\r\n\r\n");
                if wire.send(ack_line.as_bytes()).await.is_err() {
                    tracing::warn!("the hub data feed ack failed");
                }
            }
        } else if let Some(rest) = line.strip_prefix("MSG ") {
            // The frame header names the byte count; the payload follows
            // with its own CRLF.
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            let size = tokens
                .last()
                .and_then(|field| field.parse::<usize>().ok())
                .unwrap_or(0);
            let Ok(payload) = wire.read_exact(size).await else { return };
            if wire.read_exact(2).await.is_err() {
                return;
            }
            source.buffer_frame(&line, &payload);
            // A plain WAL publish carries no ack protocol: the position
            // rides the transaction payload itself.
        }
        // PING, +OK, a re-sent INFO: not data, keep reading.
    }
}

#[async_trait::async_trait]
impl ChangeSource for HubChangeSource {
    async fn fetch(&self, from: u64, limit: u32) -> Result<Vec<ChangeTransaction>, SyncError> {
        let mut buffer = self.lock();
        let window: Vec<ChangeTransaction> = buffer
            .transactions
            .iter()
            .filter(|tx| tx.position >= from)
            .take(limit as usize)
            .cloned()
            .collect();
        // The returned window is the consumed prefix: the pipeline holds
        // it, and a later reconnect replay settles through the convergent
        // merge, so the buffer never grows past what the pipeline
        // consumed.
        let cutoff = window
            .last()
            .map_or(from.saturating_sub(1), |tx| tx.position);
        buffer.transactions.retain(|tx| tx.position > cutoff);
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
        let source = HubChangeSource {
            inner: Mutex::new(FeedBuffer::default()),
        };
        for position in [3u64, 1, 2] {
            let (line, payload) = frame(&tx(position, "actor:1"));
            source.buffer_frame(&line, &payload);
        }
        // A duplicate of position 2 does not double the buffer.
        let (line, payload) = frame(&tx(2, "actor:1"));
        source.buffer_frame(&line, &payload);
        assert_eq!(source.inner.lock().unwrap().transactions.len(), 3);
        assert!(source.last_live().is_some());
    }

    #[tokio::test]
    async fn fetch_reads_the_buffer_in_position_order() {
        let source = HubChangeSource {
            inner: Mutex::new(FeedBuffer::default()),
        };
        for position in [3u64, 1, 2] {
            let (line, payload) = frame(&tx(position, "actor:1"));
            source.buffer_frame(&line, &payload);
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
        let source = HubChangeSource {
            inner: Mutex::new(FeedBuffer::default()),
        };
        source.buffer_frame("MSG opal.data.test 1 7", b"not json");
        assert_eq!(source.inner.lock().unwrap().transactions.len(), 0);
        assert!(source.newest().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn fetch_trims_the_consumed_prefix_and_keeps_the_newest_seen() {
        let source = HubChangeSource {
            inner: Mutex::new(FeedBuffer::default()),
        };
        for position in 1..=5u64 {
            let (line, payload) = frame(&tx(position, "actor:1"));
            source.buffer_frame(&line, &payload);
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
}
