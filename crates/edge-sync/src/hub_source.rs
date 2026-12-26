//! The hub data-feed source (CONTRACT §1, §8): the change stream of the
//! cloud data — the grants, the relations and the resource attributes the
//! hub distributes — as one [`ChangeSource`] the ingest pipeline consumes.
//! It dials the bundle's NATS URL the way the signup does — the same
//! wire transports, the plain TCP wire for `nats://` and the
//! WebSocket-TLS wire for `wss://` — answers the greeting's auth demand
//! the way the signup does (the JWT auth token, or the signed NKEY nonce
//! proof when the greeting carries the challenge), subscribes the data
//! subject of the signed-up user, and buffers every change transaction
//! the hub publishes onto that subscription; the ingest pipeline then
//! pulls from the buffer with the same resume-from-applied-position
//! contract as the durable local WAL.
//!
//! The feed speaks the same wire shapes as the signup exchange (edge-sync
//! `signup.rs`): the server greets first, the client sends the `CONNECT`
//! the greeting demands, then `SUB` and `PING`. Every `MSG` payload on
//! the subscription is one JSON change transaction; a payload that does
//! not decode is dropped with a warning, never invented into a
//! transaction. A duplicate position (a mirror replay after a reconnect)
//! replaces the buffered copy only when its content differs; the
//! convergent merge settles either way, so the ingest result never
//! depends on the replay.

use std::sync::Mutex;
use std::time::Instant;

use crate::signup::{
    greeting_connect, jwt_sub_claim, parse_greeting, protocol_error, signup_transport,
    unsupported_reason, HubAddress, SignupTransport, Wire,
};
use crate::types::{ChangeTransaction, SyncError};

use super::source::ChangeSource;

/// The subject prefix of the cloud data feed: the hub publishes the
/// change transactions of the signed-up account's data on
/// `opal.data.<the JWT's sub claim>`, the same subject-naming convention
/// the signup request uses (`opal.signup.<sub>`).
pub const DATA_SUBJECT_PREFIX: &str = "opal.data.";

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
    /// Dials the bundle's NATS URL, subscribes the data subject, and
    /// leaves the reader task buffering what the hub publishes. The
    /// connection failure is an error of this call; everything after the
    /// handshake (a close, a refusal, an undecodable payload) only ends
    /// the reader, and the feed keeps answering the pipeline with what it
    /// buffered — the edge serves the volume data until the feed returns.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the subject derivation fails or
    /// the handshake produces no subscription (connect, greeting, or
    /// write failure within [`FEED_TIMEOUT`]).
    pub async fn connect(
        bundle: &crate::bundle::BootstrapCredsBundle,
    ) -> Result<std::sync::Arc<Self>, SyncError> {
        let address = HubAddress::of(bundle)?;
        let subject = format!(
            "{DATA_SUBJECT_PREFIX}{}",
            jwt_sub_claim(bundle.bootstrap_user_jwt())?
        );
        let transport = signup_transport(&bundle.nats_url);
        if let SignupTransport::Unsupported { scheme } = transport {
            return Err(SyncError::Hub(format!(
                "the hub data feed cannot dial the hub: {}",
                unsupported_reason(&scheme)
            )));
        }
        let nats_url = bundle.nats_url.clone();
        let jwt = bundle.bootstrap_user_jwt().to_string();
        let seed = bundle.bootstrap_user_seed().to_string();
        let connect = tokio::time::timeout(FEED_TIMEOUT, async {
            let mut wire = Wire::connect(&nats_url, &address, transport)
                .await
                .map_err(|e| SyncError::Hub(format!("the hub data feed failed to connect: {e}")))?;
            subscribe(&mut wire, &subject, &jwt, &seed).await?;
            Ok::<_, SyncError>(wire)
        })
        .await
        .map_err(|_| SyncError::Hub("the hub data feed did not answer within the budget".into()))??;

        tracing::info!("the hub data feed connected");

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
    /// frame body. A `MSG` payload that decodes as a change transaction
    /// enters the buffer in position order; a duplicate position keeps
    /// the first copy (a mirror replay carries the same content; if it
    /// does not, the convergent merge still settles it).
    fn buffer_frame(&self, line: &str, payload: &[u8]) {
        let Some(rest) = line.strip_prefix("MSG ") else {
            return;
        };
        let Ok(transaction) = serde_json::from_slice::<ChangeTransaction>(payload) else {
            tracing::warn!(
                subject = %rest.split_whitespace().next().unwrap_or_default(),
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
/// greeting demands (the JWT auth token, or the signed NKEY nonce proof),
/// the data subscription, and the liveness `PING` — on the wire the
/// bundle's URL names. Returns with the wire open for the reader.
async fn subscribe(wire: &mut Wire, subject: &str, jwt: &str, seed: &str) -> Result<(), SyncError> {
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
    let request = format!(
        "CONNECT {connect}\r\nSUB {subject} 1\r\nPING\r\n",
    );
    wire.send(request.as_bytes())
        .await
        .map_err(|e| SyncError::Hub(format!("the hub data feed subscription failed: {e}")))?;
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

/// The reader of one feed connection: frames until the peer closes. The
/// connection carries no state the store depends on — its end only stops
/// the buffer from growing.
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
        if line.starts_with("MSG ") {
            // The frame header names the byte count; the payload follows
            // with its own CRLF.
            let size = line
                .split_whitespace()
                .next_back()
                .and_then(|field| field.parse::<usize>().ok())
                .unwrap_or(0);
            let Ok(payload) = wire.read_exact(size).await else { return };            if wire.read_exact(2).await.is_err() {
                return;
            }
            source.buffer_frame(&line, &payload);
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

    /// The signed handshake of the feed: a hub greeting with an NKEY
    /// nonce challenge is answered with the signed proof, and the data
    /// subscription rides after it.
    #[tokio::test]
    async fn the_feed_handshake_answers_a_nonce_greeting_with_the_proof() {
        use base64::Engine as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            br#"{"name":"bootstrap-deadbeef","sub":"UBEAQOALUSERPUB1234567890ABCDEFGHIJKLMNOPQR"}"#,
        );
        let raw = format!(
            r#"{{"account_pub":"a","bootstrap_user_jwt":"{header}.{payload}.sig","bootstrap_user_seed":"{NKEY_SEED}","nats_url":"nats://127.0.0.1:{port}"}}"#
        );
        let bundle = crate::bundle::BootstrapCredsBundle::decode(
            &base64::engine::general_purpose::STANDARD.encode(raw),
        )
        .unwrap();
        let jwt = bundle.bootstrap_user_jwt().to_string();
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
            // The CONNECT: the jwt field with the bundle JWT and the sig
            // field with the proof; then the data SUB and the PING.
            let mut connect = String::new();
            reader.read_line(&mut connect).await.unwrap();
            let document: serde_json::Value =
                serde_json::from_str(connect["CONNECT ".len()..].trim()).unwrap();
            assert_eq!(document["jwt"], jwt);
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
                sub.starts_with(&format!("SUB {DATA_SUBJECT_PREFIX}{}", "UBEAQOALUSERPUB1234567890ABCDEFGHIJKLMNOPQR")),
                "{sub}"
            );
            let mut ping = String::new();
            reader.read_line(&mut ping).await.unwrap();
            assert_eq!(ping.trim(), "PING");
        });
        let source = HubChangeSource::connect(&bundle).await.unwrap();
        server.await.unwrap();
        // The reader ends with the closed wire; the buffer stays empty.
        assert_eq!(source.newest().await.unwrap(), None);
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
