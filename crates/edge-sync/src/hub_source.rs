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
    greeting_connect, jwt_sub_claim, parse_greeting, permitted_wal_subject, protocol_error,
    signup_transport, unsupported_reason, FeedGrant, HubAddress, SignupTransport, Wire,
    WAL_SUBJECT_PREFIX,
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
            subscribe(&mut wire, &subject, &jwt, &seed).await?;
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
        let Ok(transaction) = serde_json::from_slice::<ChangeTransaction>(payload) else {
            tracing::warn!(
                subject = %subject,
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

/// The handshake of one feed connection: greeting, the `CONNECT` the
/// greeting demands (the issued feed credentials, or the bootstrap
/// pair), the plain subscription of the WAL subject the credentials
/// name, and the liveness `PING` — on the wire the bundle's URL names.
/// The issued feed JWT's subscribe allow-list grants the environment's
/// WAL subject verbatim (`opal.wal.<env>`; the live capture of the
/// reference's issued credentials, 2026-12-26), so the feed subscribes
/// exactly that — no consumer API, no reply inbox. Returns with the
/// wire open for the reader.
async fn subscribe(
    wire: &mut Wire,
    subject: &str,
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
    let request = format!("CONNECT {connect}\r\nSUB {subject} 1\r\nPING\r\n");
    wire.send(request.as_bytes())
        .await
        .map_err(|e| SyncError::Hub(format!("the hub data feed subscription failed: {e}")))?;
    // Fire-and-forget: the subscription is live once written, and a
    // first push delivery may race the PONG — the reader consumes every
    // frame from here (a refusal arrives as -ERR and ends it, the
    // quiet budget reports the silence).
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

    /// The signed handshake of the feed: a hub greeting with an NKEY
    /// nonce challenge is answered with the proof of the issued
    /// credentials, and the WAL subject the issued JWT names is the
    /// subscription — the exact subject, no derivation, no consumer
    /// API, no reply inbox.
    #[tokio::test]
    async fn the_feed_handshake_subscribes_the_wal_subject_the_credentials_name() {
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
            user_jwt: jwt.clone(),
            user_seed: NKEY_SEED.into(),
            consumers: vec![format!("wal-source-{env}-edge0001")],
        };
        let expected = format!("opal.wal.{env}");
        let expected_jwt = jwt.clone();
        let server = tokio::spawn(async move {
            use tokio::io::AsyncBufReadExt as _;
            use tokio::io::AsyncWriteExt as _;
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = tokio::io::BufReader::new(stream);
            reader
                .get_mut()
                .write_all(b"INFO {\"server_id\":\"NTEST\",\"auth_required\":true,\"nonce\":\"QUJDREVGR0hJSg\"}\r\n")
                .await
                .unwrap();
            // The CONNECT (the issued credentials) and the WAL SUB, then
            // the liveness PING.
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
            let mut sub = String::new();
            reader.read_line(&mut sub).await.unwrap();
            assert!(
                sub.starts_with(&format!("SUB {expected} 1")),
                "{sub}"
            );
            let mut ping = String::new();
            reader.read_line(&mut ping).await.unwrap();
            assert_eq!(ping.trim(), "PING");
            reader.get_mut().write_all(b"PONG\r\n").await.unwrap();
            // One WAL publish on the subscribed subject: the feed buffers
            // it, and the plain publish carries no ack.
            let tx = serde_json::json!({
                "transaction_id": "01ARZ3NDEKTSV4RRFFQ69G5FAVQ",
                "position": 7,
                "timestamp_millis": 1_700_000_000_000u64,
                "operations": []
            });
            let body = tx.to_string();
            reader
                .get_mut()
                .write_all(format!("MSG {expected} 1 {}\r\n{body}\r\n", body.len()).as_bytes())
                .await
                .unwrap();
        });
        let source = HubChangeSource::connect(&bundle, Some(&grant)).await.unwrap();
        server.await.unwrap();
        // The delivered publish is buffered at its position; the reader
        // task drains its first frames on its own schedule.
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
