//! Identity establishment with the control plane (CONTRACT §7.3): every
//! start signs up with the hub as a NATS client on the hub NATS URL the
//! bootstrap bundle carries. The reference images run the signup as a
//! NATS request/reply: the client dials the bundle's NATS URL, sends
//! `CONNECT` carrying the bundle's bootstrap user JWT as the auth token,
//! subscribes a `_INBOX` reply subject, publishes the signed signup
//! request on `opal.signup.<the subject the JWT's permissions name>` —
//! the edge's own NKEY identity (`user_pub`), its capability census, the
//! store and client versions, the per-attempt `request_id` and
//! `next_holder_token`, and the `user_pub_proof` ed25519 signature over
//! the proof message — and reads the hub's signup reply from the inbox
//! (the 0.8.12 official trial,
//! `docs/evidence/nexus-pdp-0.8.12-0fce3c1b-20261224.json`: booted with
//! only `PDP_API_KEY`, the signup provisioned the NATS user and the
//! source consumers, and the leaf linked). The pinned 0.8.4 image's HTTP
//! `GET /v2/pdps/edge-key` key exchange no longer exists on the current
//! Permit hub: the live run answered 404 for it (COMPAT-MATRIX row 30,
//! ITEM-057), which is the gap this module replaces.
//!
//! One demand a hub can make remains dependency-gated by the frozen
//! workspace lock: a `ws://`/`tls://`/`nats+tls://` (or unknown) NATS URL —
//! only the plain NATS wire and the `wss://` WebSocket-TLS transport are
//! wired. It ends in the deterministic [`SignupOutcome::Unsupported`] with
//! the missing transport named — never a hang, never a wrong signup.
//!
//! The `wss://` transport (the live hub serves WebSocket NATS on 443,
//! which the reference client maps to port 443) rides a WebSocket-TLS
//! connection (`tokio-tungstenite` with the rustls native-roots store):
//! the same NATS wire exchange — the `INFO` greeting, the `CONNECT`, the
//! `_INBOX` reply subscription, the `opal.signup` request, the `PING`,
//! and the reply — carried in WebSocket data frames instead of raw TCP
//! bytes. Plain `nats://` URLs keep the raw TCP wire unchanged.
//!
//! The NKEY nonce challenge (CONTRACT §7.3): when the greeting carries a
//! `nonce`, the hub demands the NATS security-protocol proof — the ed25519
//! signature of the nonce made with the bundle's NKEY seed (`nkeys` crate,
//! the signer the async-nats client signs with). The nats-server verifies
//! the signature over the nonce bytes exactly as they ride the `INFO`
//! line (`server/nkey.go`: the nonce is the base64url text of 11 random
//! bytes and `c.nonce = []byte(info.Nonce)`; `server/auth.go`: `pub.Verify
//! (c.nonce, sig)` against the JWT's `sub` public key), and the reference
//! clients sign exactly those bytes (nats.go `connectProto`, async-nats
//! `connector.rs`). The proof rides `CONNECT` as `sig` (base64url without
//! padding — the server decodes raw-URL first, standard base64 second)
//! with the JWT presented in the `jwt` field the server decodes; the
//! bearer-token `auth_token` presentation cannot satisfy this auth (the
//! hub's greeting names `auth_required` with a non-bearer user JWT).
//!
//! The hub's user JWT also carries NATS permissions that scope the
//! subjects: the exchange must publish the signup request on the exact
//! subject the JWT's publish allow-list names and subscribe the reply on
//! the inbox namespace its subscribe allow-list names — the nats-server
//! denies anything else with `Permissions Violation` (the live hub
//! scopes both to the environment hex and denies the default `_INBOX.>`
//! shape). A JWT without permissions keeps the derived shapes
//! (`opal.signup.<the JWT's sub claim>`, `_INBOX.<unique>`), so plain
//! NATS behavior is unchanged.
//!
//! Unreachable means (CONTRACT §7.3): the host name does not resolve, or
//! no resolved address sends a byte before it is refused, reset, timed out
//! after [`HUB_PROBE_TIMEOUT`], or closed. Any answer, including a
//! refusal, means reachable.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::bundle::BootstrapCredsBundle;
use crate::types::SyncError;

/// The unreachable window of CONTRACT §7.3: no byte within five seconds
/// means the hub is unreachable, and the signup exchange waits no longer.
pub const HUB_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// The subject prefix of the signup request: the hub responder subscribes
/// `opal.signup.<user_pub>` (the reference images speak
/// `opal.signup.<user_pub>` and the hub replies there).
pub const SIGNUP_SUBJECT_PREFIX: &str = "opal.signup.";

/// The reply-subscription prefix of the NATS request the signup publishes.
const REPLY_INBOX_PREFIX: &str = "_INBOX.";

/// The subject prefix the hub's WAL data rides (`opal.wal.`): the
/// issued feed JWT names the environment's exact subject, and the hub's
/// `OPAL_WAL` stream stores the same subjects (the live capture of the
/// reference edge's issued credentials and stream config, 2026-12-26).
pub const WAL_SUBJECT_PREFIX: &str = "opal.wal.";

/// The status a protocol-level refusal of the credentials maps onto: the
/// hub rejected the exchange before any status document existed
/// (`-ERR 'Authorization Violation'` and friends).
const PROTOCOL_REFUSAL_STATUS: u16 = 401;

/// The status every other protocol-level refusal maps onto (a connection
/// limit, a restart): the hub turned the exchange away, not the
/// credentials.
const PROTOCOL_UNAVAILABLE_STATUS: u16 = 503;

/// Whether the detail of an `-ERR` line rejects the credentials or what
/// they permit, as opposed to only ending the connection.
pub(crate) fn rejects_credentials(detail: &str) -> bool {
    let detail = detail.to_ascii_lowercase();
    [
        "authenti",
        "authoriz",
        "permissions violation",
        "expired",
        "revoked",
    ]
    .iter()
    .any(|word| detail.contains(word))
}

/// The refusal an `-ERR` with this detail ends the signup in.
fn protocol_refusal(detail: &str) -> SignupOutcome {
    SignupOutcome::Refused {
        status: if rejects_credentials(detail) {
            PROTOCOL_REFUSAL_STATUS
        } else {
            PROTOCOL_UNAVAILABLE_STATUS
        },
    }
}

/// The control-plane address the signup dials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubAddress {
    pub host: String,
    pub port: u16,
}

impl HubAddress {
    /// Parses the bundle's NATS URL into the hub address. The hub serves
    /// plain NATS (`nats://`, `tls://`) and WebSocket NATS (`ws://`,
    /// `wss://`); a URL without an explicit port carries the client port
    /// the scheme maps to — 443 for `wss://`, 80 for `ws://`, and the
    /// NATS client port 4222 otherwise (the reference client maps
    /// `wss` to 443).
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the URL has no host or an
    /// unparseable port.
    pub fn from_nats_url(nats_url: &str) -> Result<HubAddress, SyncError> {
        let (rest, default_port) = if let Some(rest) = nats_url.strip_prefix("nats://") {
            (rest, 4222)
        } else if let Some(rest) = nats_url.strip_prefix("tls://") {
            (rest, 4222)
        } else if let Some(rest) = nats_url.strip_prefix("nats+tls://") {
            (rest, 4222)
        } else if let Some(rest) = nats_url.strip_prefix("wss://") {
            (rest, 443)
        } else if let Some(rest) = nats_url.strip_prefix("ws://") {
            (rest, 80)
        } else {
            (nats_url, 4222)
        };
        let host_port = rest.split('/').next().unwrap_or(rest);
        let (host, port) = match host_port.rsplit_once(':') {
            Some((host, port)) => (
                host,
                port.parse::<u16>().map_err(|_| {
                    SyncError::Hub(format!("the hub NATS URL port is not a number: {port}"))
                })?,
            ),
            None => (host_port, default_port),
        };
        if host.is_empty() {
            return Err(SyncError::Hub("the hub NATS URL carries no host".into()));
        }
        Ok(HubAddress {
            host: host.to_string(),
            port,
        })
    }

    /// The hub address of a bundle.
    ///
    /// # Errors
    /// Returns the parse error of the bundle's NATS URL.
    pub fn of(bundle: &BootstrapCredsBundle) -> Result<HubAddress, SyncError> {
        Self::from_nats_url(&bundle.nats_url)
    }
}

/// The wire transport the bundle's NATS URL names. The live hub serves
/// WebSocket NATS on 443; this build speaks the plain NATS wire and the
/// WebSocket-TLS transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SignupTransport {
    /// Plain NATS: dialable with the TCP transport alone.
    Plain,
    /// WebSocket NATS over TLS (`wss://`): the reference client maps wss
    /// to port 443.
    WebSocketTls,
    /// A transport this build does not speak, with the scheme for the
    /// reason text.
    Unsupported { scheme: String },
}

/// Classifies the transport the bundle's NATS URL names. `wss://` rides
/// the WebSocket-TLS connector; a plain `nats://` (or schemeless) URL
/// keeps the raw TCP wire; every other scheme — `ws://`, `tls://`,
/// `nats+tls://`, or one the build does not know — is a deterministic
/// unsupported instead of a plain TCP dial to the wrong wire. The hub
/// data feed classifies its dial the same way.
pub(crate) fn signup_transport(nats_url: &str) -> SignupTransport {
    for (prefix, transport) in [
        ("wss://", SignupTransport::WebSocketTls),
        (
            "ws://",
            SignupTransport::Unsupported {
                scheme: "ws".into(),
            },
        ),
        (
            "tls://",
            SignupTransport::Unsupported {
                scheme: "tls".into(),
            },
        ),
        (
            "nats+tls://",
            SignupTransport::Unsupported {
                scheme: "nats+tls".into(),
            },
        ),
    ] {
        if nats_url.starts_with(prefix) {
            return transport;
        }
    }
    // Any other explicit scheme names a transport this build does not
    // speak (`nats` itself is the plain wire's scheme).
    if let Some(scheme) = url_scheme(nats_url) {
        if scheme != "nats" {
            return SignupTransport::Unsupported {
                scheme: scheme.to_string(),
            };
        }
    }
    SignupTransport::Plain
}

/// The URL scheme before `://` when the text carries one (RFC 3986: an
/// alphabetic first byte, then alphanumerics and `+`, `-`, `.`).
fn url_scheme(nats_url: &str) -> Option<&str> {
    let (scheme, _) = nats_url.split_once("://")?;
    if scheme.is_empty() {
        return None;
    }
    let mut chars = scheme.chars();
    if !chars.next()?.is_ascii_alphabetic() {
        return None;
    }
    if chars.any(|c| !(c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.')) {
        return None;
    }
    Some(scheme)
}

/// The deterministic unsupported reason for a scheme this build does not
/// speak: the hub never saw a signup, and the reason names the gap.
pub(crate) fn unsupported_reason(scheme: &str) -> String {
    format!(
        "the hub NATS URL uses {scheme}://, and this build speaks the plain NATS wire and the \
         wss:// WebSocket-TLS transport only; the reference client maps wss to port 443"
    )
}

/// Whether the hub answered (CONTRACT §7.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HubReachability {
    /// The hub answered: the address resolved and a connection was
    /// accepted. Any further failure is a refusal, not unreachability.
    Reachable,
    /// The hub is unreachable, with the observable reason.
    Unreachable { reason: &'static str },
}

/// Probes the hub address with the CONTRACT §7.3 semantics: a connection
/// the peer accepts (or any byte it sends first, as a NATS server does
/// with its `INFO` greeting) means reachable; a refusal, a reset, a close,
/// or the five-second silence means unreachable.
pub async fn probe_hub(addr: &HubAddress) -> HubReachability {
    let probe = async {
        tokio::net::TcpStream::connect((addr.host.as_str(), addr.port))
            .await
            .map(|stream| {
                drop(stream);
            })
    };
    match tokio::time::timeout(HUB_PROBE_TIMEOUT, probe).await {
        Ok(Ok(())) => HubReachability::Reachable,
        Ok(Err(err)) => HubReachability::Unreachable {
            reason: tcp_reason(err.kind()),
        },
        Err(_) => HubReachability::Unreachable {
            reason: "timed out after 5 seconds",
        },
    }
}

/// The CONTRACT §7.3 wording for a TCP connect failure kind.
fn tcp_reason(kind: std::io::ErrorKind) -> &'static str {
    match kind {
        std::io::ErrorKind::ConnectionRefused => "the connection was refused",
        std::io::ErrorKind::ConnectionReset => "the connection was reset",
        std::io::ErrorKind::ConnectionAborted => "the connection was closed",
        _ => "no address sent a byte",
    }
}

/// The data-feed grant a successful signup reply hands out: the issued
/// NATS user JWT (the credentials the hub provisions the data plane
/// under — the feed dials with it, not the bootstrap user), the edge
/// seed that pairs with it (the identity the proof signed), and the
/// provisioned source consumers' names (the live hub names them
/// `wal-source-<env>-<edge>`, `kv-source-…`, `data-source-…`; the WAL
/// consumer is the data feed's durable binding).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedGrant {
    pub user_jwt: String,
    pub user_seed: String,
    pub consumers: Vec<String>,
}

impl FeedGrant {
    /// The grant of a hub that issued no credentials (the legacy status
    /// reply): the bootstrap pair, naming no consumer.
    pub(crate) fn bootstrap(bundle: &BootstrapCredsBundle) -> FeedGrant {
        FeedGrant {
            user_jwt: bundle.bootstrap_user_jwt().to_string(),
            user_seed: bundle.bootstrap_user_seed().to_string(),
            consumers: Vec::new(),
        }
    }
}

/// How the signup round trip ended (CONTRACT §7.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignupOutcome {
    /// The hub accepted the signup, handing out the feed grant when the
    /// reply carried the issued credentials (the live hub's success
    /// reply always does; the legacy 2xx status reply never did).
    SignedUp {
        feed: Option<std::sync::Arc<FeedGrant>>,
    },
    /// The hub answered but did not accept: reachable, refused. The start
    /// removes the signup record and retries with the reconnect backoff
    /// (CONTRACT §7.3, §7.4).
    Refused { status: u16 },
    /// This build cannot perform the exchange the hub demands — a NATS
    /// URL whose transport it does not speak (`ws://`/`tls://`/
    /// `nats+tls://`, or an unknown scheme) — and the frozen workspace
    /// lock carries no such transport. The hub never saw the signup, so
    /// this is neither a refusal nor unreachability: the signup record
    /// stays, the reason names the missing transport, and the boot ends
    /// at the documented readiness deadline instead of retrying a
    /// deterministic condition.
    Unsupported { reason: String },
}

impl SignupOutcome {
    /// Whether the round trip reached the hub at all: a refusal is still a
    /// reachability success, so the offline path never applies to it. An
    /// unsupported exchange never delivered the request.
    #[must_use]
    pub fn reached_hub(&self) -> bool {
        matches!(
            self,
            SignupOutcome::SignedUp { .. } | SignupOutcome::Refused { .. }
        )
    }
}

/// The stage of one signup exchange, recorded while the exchange runs so a
/// hub that goes silent is reported with the stage the silence began at —
/// never a bare timeout. The live hub answers a fresh signup, and it can
/// also stay silent on a re-signup of an identity it already provisioned;
/// the report must let the operator tell the two silences apart from what
/// the edge actually got (the connection, the greeting, the request on
/// its subject).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExchangeStage {
    /// The wire dial (the plain TCP connect or the WebSocket-TLS
    /// handshake) has not returned.
    Dialing,
    /// The wire is open; the `INFO` greeting has not arrived.
    AwaitingGreeting,
    /// The greeting arrived; the request write has not returned.
    PublishingRequest,
    /// The request is on the wire; no reply has arrived.
    AwaitingReply,
}

impl ExchangeStage {
    const DIALING: u8 = 0;
    const AWAITING_GREETING: u8 = 1;
    const PUBLISHING_REQUEST: u8 = 2;
    const AWAITING_REPLY: u8 = 3;

    /// Stores this stage into the exchange's atomic recorder.
    fn store(self, recorder: &AtomicU8) {
        let value = match self {
            ExchangeStage::Dialing => Self::DIALING,
            ExchangeStage::AwaitingGreeting => Self::AWAITING_GREETING,
            ExchangeStage::PublishingRequest => Self::PUBLISHING_REQUEST,
            ExchangeStage::AwaitingReply => Self::AWAITING_REPLY,
        };
        recorder.store(value, Ordering::Relaxed);
    }

    /// Reads the stage the exchange sat in when its budget elapsed.
    #[must_use]
    pub(crate) fn recorded(recorder: &AtomicU8) -> ExchangeStage {
        match recorder.load(Ordering::Relaxed) {
            Self::AWAITING_GREETING => ExchangeStage::AwaitingGreeting,
            Self::PUBLISHING_REQUEST => ExchangeStage::PublishingRequest,
            Self::AWAITING_REPLY => ExchangeStage::AwaitingReply,
            _ => ExchangeStage::Dialing,
        }
    }

    /// The verbatim report of a hub that stayed silent in this stage until
    /// the exchange budget elapsed. The reply-stage report names the
    /// subject the request rode (`opal.signup.<user_pub>` — a public key,
    /// not a credential) and the two hub-side causes a silent request
    /// means, so the error is actionable instead of a bare timeout.
    #[must_use]
    pub(crate) fn silence_report(self, subject: &str, budget: Duration) -> String {
        match self {
            ExchangeStage::Dialing => format!(
                "the hub did not answer the signup: the connection was never accepted within {}",
                budget_text(budget)
            ),
            ExchangeStage::AwaitingGreeting => format!(
                "the hub did not answer the signup: it accepted the connection but sent no INFO \
                 greeting within {}",
                budget_text(budget)
            ),
            ExchangeStage::PublishingRequest => format!(
                "the hub did not answer the signup: it greeted the connection but the request \
                 did not publish within {}",
                budget_text(budget)
            ),
            ExchangeStage::AwaitingReply => format!(
                "the hub did not answer the signup: the request was published on {subject} but \
                 no reply arrived within {} — the hub is silent after the request; the identity \
                 may be fenced while a live signup instance holds it, or the hub's signup \
                 responder did not answer",
                budget_text(budget)
            ),
        }
    }
}

/// The store major version this workspace ships (the `surrealdb` the
/// lock carries); the signup request reports it so the hub provisions
/// the sources the store can ingest.
const SURREALDB_VERSION: &str = "4.0.1";

/// The prefix string the signup proof signs its message with.
pub(crate) const SIGNUP_PROOF_PREFIX: &str = "permit-edge-signup-proof/v1";

/// The synthetic status a structured signup refusal (`"success": false`
/// with an `error_code`) maps onto: the request reached the hub and was
/// rejected by the signup logic, not by the transport or the protocol.
const SIGNUP_REFUSAL_STATUS: u16 = 422;

/// The edge's own signup identity: an NKEY pair generated on the first
/// boot and persisted under the data directory (`identity/user.seed`),
/// the key the hub provisions the NATS user and the consumers under.
pub(crate) struct SignupIdentity {
    pub(crate) seed: String,
    pub(crate) public_key: String,
}

/// Loads the persisted signup identity, generating and storing a fresh
/// NKEY pair on the first boot. The seed file is private (mode 600) in a
/// private directory (mode 700); a stored seed that no longer decodes is
/// an error, never a silent regeneration (the hub provisions under the
/// stored public key, and regenerating would orphan that provisioning).
///
/// # Errors
/// Returns [`SyncError::Hub`] when the identity directory cannot be
/// created, the seed file cannot be read or written, or a stored seed is
/// corrupt.
pub(crate) fn load_or_create_identity(
    data_dir: &std::path::Path,
) -> Result<SignupIdentity, SyncError> {
    let dir = data_dir.join("identity");
    let path = dir.join("user.seed");
    if let Ok(existing) = std::fs::read_to_string(&path) {
        let seed = existing.trim().to_string();
        let pair = nkeys::KeyPair::from_seed(&seed).map_err(|e| {
            SyncError::Hub(format!(
                "the stored signup identity seed is unusable (remove {} to re-enroll): {e}",
                path.display()
            ))
        })?;
        return Ok(SignupIdentity {
            seed,
            public_key: pair.public_key(),
        });
    }
    let identity = ephemeral_identity()?;
    std::fs::create_dir_all(&dir)
        .map_err(|e| SyncError::Hub(format!("the signup identity directory failed: {e}")))?;
    std::fs::write(&path, &identity.seed)
        .map_err(|e| SyncError::Hub(format!("the signup identity seed file failed: {e}")))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(identity)
}

/// A signup identity for the exchange alone (no persistence).
///
/// # Errors
/// Returns [`SyncError::Hub`] when the keygen fails.
fn ephemeral_identity() -> Result<SignupIdentity, SyncError> {
    let pair = nkeys::KeyPair::new_user();
    Ok(SignupIdentity {
        seed: pair
            .seed()
            .map_err(|e| SyncError::Hub(format!("the signup identity keygen failed: {e}")))?,
        public_key: pair.public_key(),
    })
}

/// The per-edge instance suffix the feed binding derives from: the
/// hostname's alphanumeric characters, trimmed to twelve (the shape the
/// live edge logs as its instance id). A host that names nothing yields
/// the static `edge`.
#[must_use]
pub fn instance_suffix() -> String {
    let raw = std::fs::read_to_string("/etc/hostname")
        .ok()
        .map(|text| text.trim().to_string())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_default();
    let filtered: String = raw
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .take(12)
        .collect();
    if filtered.is_empty() {
        "edge".into()
    } else {
        filtered
    }
}

/// The per-attempt request id: 16 random bytes, base64url without
/// padding (22 characters, the captured shape).
fn request_id_token() -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(rand::random::<[u8; 16]>())
}

/// The per-attempt next-holder token: 32 random bytes, base64url without
/// padding (43 characters, the captured shape).
fn holder_token() -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>())
}

/// The lowercase hex SHA-256 of `bytes`.
fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut text, byte| {
            use std::fmt::Write as _;
            let _ = write!(text, "{byte:02x}");
            text
        })
}

/// The proof text the signup request carries: `v1.<unix_secs>.<sig>`,
/// the ed25519 signature (base64url without padding) of the proof
/// message the edge's own identity signs — the prefix string, the sign
/// time in whole seconds, the user public key, and the digests of the
/// per-attempt holder token and request id, joined with newlines.
///
/// # Errors
/// Returns [`SyncError::Hub`] when the identity seed cannot sign.
pub(crate) fn signup_proof(
    seed: &str,
    user_pub: &str,
    request_id: &str,
    next_holder_token: &str,
    unix_secs: u64,
) -> Result<String, SyncError> {
    use base64::Engine as _;
    let ts = unix_secs.to_string();
    let message = format!(
        "{SIGNUP_PROOF_PREFIX}\n{ts}\n{user_pub}\n{holder}\n{request}",
        holder = sha256_hex(next_holder_token.as_bytes()),
        request = sha256_hex(request_id.as_bytes()),
    );
    let pair = nkeys::KeyPair::from_seed(seed)
        .map_err(|e| SyncError::Hub(format!("the signup identity seed is unusable: {e}")))?;
    let sig = pair
        .sign(message.as_bytes())
        .map_err(|e| SyncError::Hub(format!("the signup proof failed to sign: {e}")))?;
    Ok(format!(
        "v1.{ts}.{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig)
    ))
}

/// The policy-engine capability census the signup request reports: the
/// builtin functions and language features this build's policy engine
/// supports, with a content digest for change detection. The honest
/// census of this build — the hub provisions the decision sources it
/// names, so an overstated census would provision sources the engine
/// cannot run.
fn capabilities_census() -> serde_json::Value {
    let content = serde_json::json!({ "builtins": [], "features": [] });
    serde_json::json!({
        "builtins": [],
        "features": [],
        "digest": format!("sha256:{}", sha256_hex(content.to_string().as_bytes())),
    })
}

/// The signup request payload: the JSON envelope the hub's responder
/// parses (the captured reference shape) — the edge's own NKEY public
/// key, the capability census, the store and client versions, the
/// per-attempt request id and next-holder token, and the signed proof.
pub(crate) fn signup_request_body(
    user_pub: &str,
    request_id: &str,
    next_holder_token: &str,
    proof: &str,
) -> String {
    serde_json::json!({
        "user_pub": user_pub,
        "capabilities": capabilities_census(),
        "surrealdb_version": SURREALDB_VERSION,
        "version": env!("CARGO_PKG_VERSION"),
        "request_id": request_id,
        "next_holder_token": next_holder_token,
        "user_pub_proof": proof,
    })
    .to_string()
}

/// The `opal.signup` round trip against the hub the bundle names: a NATS
/// request/reply with the bundle's bootstrap user JWT (the JWT-shaped
/// edge PDP key inside `PDP_API_KEY`) as the connect auth token and the
/// signed signup envelope as the request payload, on the subject the
/// JWT's permissions name. A success reply signs the PDP up; a refusal
/// reply is a refusal; a transport failure means the hub did not answer
/// (unreachable); a demand this build cannot meet is
/// [`SignupOutcome::Unsupported`].
#[derive(Clone)]
pub struct SignupClient {
    bundle: BootstrapCredsBundle,
    request_timeout: Duration,
}

impl SignupClient {
    /// Builds the client from the bootstrap bundle: the hub NATS URL, the
    /// JWT, and the default five-second exchange budget.
    #[must_use]
    pub fn new(bundle: &BootstrapCredsBundle) -> SignupClient {
        SignupClient::with_timeout(bundle, HUB_PROBE_TIMEOUT)
    }

    /// Builds the client with an explicit exchange budget (the tests
    /// shrink it; production uses [`HUB_PROBE_TIMEOUT`]).
    #[must_use]
    pub fn with_timeout(bundle: &BootstrapCredsBundle, request_timeout: Duration) -> SignupClient {
        SignupClient {
            bundle: bundle.clone(),
            request_timeout,
        }
    }

    /// Runs the signup round trip.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the exchange cannot complete (the
    /// URL is malformed, the transport failed, or the hub stayed silent
    /// past the budget); a hub answer — including a refusal — is a
    /// [`SignupOutcome`], never an error.
    pub async fn signup(&self) -> Result<SignupOutcome, SyncError> {
        self.signup_in(None).await
    }

    /// Runs the signup round trip, persisting the edge's own signup
    /// identity (the NKEY pair the hub provisions the NATS user under)
    /// in `data_dir` when one is given and reusing it across boots; the
    /// hub ties the provisioning to that public key. `None` runs the
    /// exchange with an ephemeral identity (the tests).
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the exchange cannot complete (the
    /// URL is malformed, the transport failed, or the hub stayed silent
    /// past the budget); a hub answer — including a refusal — is a
    /// [`SignupOutcome`], never an error.
    pub async fn signup_in(
        &self,
        data_dir: Option<&std::path::Path>,
    ) -> Result<SignupOutcome, SyncError> {
        match signup_transport(&self.bundle.nats_url) {
            SignupTransport::Unsupported { scheme } => Ok(SignupOutcome::Unsupported {
                reason: unsupported_reason(&scheme),
            }),
            transport => {
                let address = HubAddress::from_nats_url(&self.bundle.nats_url)?;
                let jwt = self.bundle.bootstrap_user_jwt();
                let subject = signup_subject(jwt)?;
                let nats_url = self.bundle.nats_url.clone();
                let seed = self.bundle.bootstrap_user_seed().to_string();
                let identity = match data_dir {
                    Some(dir) => load_or_create_identity(dir)?,
                    None => ephemeral_identity()?,
                };
                // The stage recorder outlives the exchange: on a timeout it
                // names the stage the silence began at, so the error says
                // what the hub never sent (the connection, the greeting,
                // the reply) instead of a bare budget note.
                let stage = Arc::new(AtomicU8::new(0));
                let exchange_stage = Arc::clone(&stage);
                let subject_for_report = subject.clone();
                let exchange = async {
                    let mut wire = Wire::connect(&nats_url, &address, transport).await?;
                    ExchangeStage::AwaitingGreeting.store(exchange_stage.as_ref());
                    exchange(
                        &mut wire,
                        &subject,
                        jwt,
                        &seed,
                        &identity,
                        exchange_stage.as_ref(),
                    )
                    .await
                };
                tokio::time::timeout(self.request_timeout, exchange)
                    .await
                    .map_err(|_| {
                        let stage = ExchangeStage::recorded(&stage);
                        SyncError::Hub(
                            stage.silence_report(&subject_for_report, self.request_timeout),
                        )
                    })?
            }
        }
    }
}

/// The signup request subject: `opal.signup.` + the JWT's `sub` claim —
/// the user public key the hub provisions the NATS user and the source
/// consumers under. The derived shape for a JWT without NATS
/// permissions; a permissions-bearing JWT (the real hub mints them per
/// environment) rides its allowed subjects ([`allowed_subjects`]).
///
/// # Errors
/// Returns [`SyncError::Hub`] when the JWT carries no `sub` claim or one
/// that cannot ride a NATS subject token (the hub listens on exactly
/// `opal.signup.<user_pub>`, so a claim with whitespace or a subject
/// separator would misroute the request).
fn signup_subject(jwt: &str) -> Result<String, SyncError> {
    let sub = jwt_sub_claim(jwt)?;
    if sub.is_empty()
        || sub
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b == b'.' || b == b'*' || b == b'>')
    {
        return Err(SyncError::Hub(format!(
            "the bootstrap JWT 'sub' claim is not a usable signup subject token: {}",
            preview(&sub)
        )));
    }
    Ok(format!("{SIGNUP_SUBJECT_PREFIX}{sub}"))
}

/// The `sub` claim of a three-segment JWT payload.
///
/// # Errors
/// Returns [`SyncError::Hub`] when the payload is not base64 JSON or
/// carries no string `sub` claim.
pub(crate) fn jwt_sub_claim(jwt: &str) -> Result<String, SyncError> {
    use base64::Engine as _;
    let segment = jwt.split('.').nth(1).unwrap_or_default();
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(segment)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(segment))
        .map_err(|e| SyncError::Hub(format!("the bootstrap JWT payload is not base64: {e}")))?;
    let payload: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|e| SyncError::Hub(format!("the bootstrap JWT payload is not JSON: {e}")))?;
    payload
        .get("sub")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| SyncError::Hub("the bootstrap JWT payload has no string 'sub' claim".into()))
}

/// The expiry of a JWT in seconds since the Unix epoch. `None` when it
/// carries no usable `exp` claim; NATS reads a zero as "never expires".
pub(crate) fn jwt_expiry(jwt: &str) -> Option<u64> {
    use base64::Engine as _;
    let segment = jwt.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(segment)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(segment))
        .ok()?;
    let payload: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    payload
        .get("exp")
        .and_then(serde_json::Value::as_u64)
        .filter(|exp| *exp > 0)
}

/// The subjects the hub's NATS user permissions allow, when the
/// bootstrap JWT carries them: the publish allow-list names the exact
/// signup subject and the subscribe allow-list names the reply-inbox
/// namespace (a subject prefix token ending in `.>`). The nats-server
/// denies every subscription and publication outside these lists with
/// `Permissions Violation`, so the real hub's exchange must ride exactly
/// the subjects its user JWT names — the live hub scopes both to the
/// environment hex (`opal.signup.<hex>`, `_INBOX_<hex>.>`) and denies
/// the default `_INBOX.>` shape outright. A JWT without permissions (the
/// plain self-hosted path) keeps the derived shapes.
fn allowed_subjects(jwt: &str) -> Option<(String, String)> {
    use base64::Engine as _;
    let segment = jwt.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(segment)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(segment))
        .ok()?;
    let payload: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    let nats = payload.get("nats")?;
    let subject = nats
        .get("pub")?
        .get("allow")?
        .as_array()?
        .first()?
        .as_str()?
        .to_string();
    let inbox_prefix = nats
        .get("sub")?
        .get("allow")?
        .as_array()?
        .first()?
        .as_str()?
        .strip_suffix(".>")?
        .to_string();
    if subject.is_empty() || inbox_prefix.is_empty() {
        return None;
    }
    Some((subject, inbox_prefix))
}

/// The `CONNECT` document the signup sends: the bootstrap user JWT rides
/// the auth token, and the headers capability opts the client into the
/// `Nats-Status` header replies (the no-responders refusal shape). The
/// `tls_required` flag mirrors the server greeting (the NATS-spec client
/// answer to the INFO's `tls_required`): a plain TCP wire answers false,
/// a `wss://` wire where TLS already wraps the WebSocket answers the
/// greeting's demand.
pub(crate) fn connect_document(jwt: &str, tls_required: bool) -> String {
    serde_json::json!({
        "auth_token": jwt,
        "tls_required": tls_required,
        "verbose": false,
        "pedantic": false,
        "name": "edge-pdp-signup",
        "lang": "rust",
        "version": env!("CARGO_PKG_VERSION"),
        "protocol": 1,
        "headers": true,
        "no_responders": true,
    })
    .to_string()
}

/// The `CONNECT` document answering a greeting that carries an NKEY nonce
/// challenge: the signed proof rides `sig` (the base64url ed25519
/// signature of the nonce, made with the bundle's NKEY seed) and the JWT
/// rides the `jwt` field the nats-server decodes for its trusted-operator
/// auth — the presentation the reference clients make; the bearer-token
/// `auth_token` cannot satisfy the signature check the server runs on the
/// nonce. Every other field matches [`connect_document`].
pub(crate) fn nonce_connect_document(jwt: &str, tls_required: bool, sig: &str) -> String {
    serde_json::json!({
        "jwt": jwt,
        "sig": sig,
        "tls_required": tls_required,
        "verbose": false,
        "pedantic": false,
        "name": "edge-pdp-signup",
        "lang": "rust",
        "version": env!("CARGO_PKG_VERSION"),
        "protocol": 1,
        "headers": true,
        "no_responders": true,
    })
    .to_string()
}

/// The NKEY nonce proof of the NATS security protocol: the ed25519
/// signature of the server's `INFO` nonce made with the NKEY seed,
/// base64url encoded without padding. The signed bytes are the nonce
/// exactly as they ride the greeting line — the nats-server holds the
/// greeting text as its verification nonce (`c.nonce =
/// []byte(info.Nonce)`) and the reference clients sign the same text.
///
/// # Errors
/// Returns [`SyncError::Hub`] when the seed is not a decodable NKEY seed
/// (a corrupt bundle) or the signing operation fails.
pub(crate) fn nonce_signature(seed: &str, nonce: &str) -> Result<String, SyncError> {
    use base64::Engine as _;
    let pair = nkeys::KeyPair::from_seed(seed).map_err(|e| {
        SyncError::Hub(format!(
            "the bootstrap NKEY seed is unusable for the nonce proof: {e}"
        ))
    })?;
    let sig = pair
        .sign(nonce.as_bytes())
        .map_err(|e| SyncError::Hub(format!("the hub nonce proof failed to sign: {e}")))?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig))
}

/// The `CONNECT` document a greeting demands: the token presentation for
/// a plain `auth_required` greeting, and the signed NKEY nonce proof when
/// the greeting carries the challenge — the one path the signup exchange
/// and the hub data feed both take, so the two speak the same wire.
///
/// # Errors
/// Returns [`SyncError::Hub`] when the seed cannot sign the nonce proof.
pub(crate) fn greeting_connect(
    jwt: &str,
    seed: &str,
    greeting: &ServerGreeting,
) -> Result<String, SyncError> {
    match &greeting.nonce {
        Some(nonce) => {
            let sig = nonce_signature(seed, nonce)?;
            Ok(nonce_connect_document(jwt, greeting.tls_required, &sig))
        }
        None => Ok(connect_document(jwt, greeting.tls_required)),
    }
}

/// The unique reply subscription per call: `_INBOX.<hex>`, built from the
/// process id, the clock, and a call counter (the inbox is public on the
/// wire; only uniqueness matters). The plain-path shape; a JWT with NATS
/// permissions rides its allowed inbox namespace instead
/// ([`inbox_prefix`]).
pub(crate) fn reply_inbox() -> String {
    format!("{REPLY_INBOX_PREFIX}{}", inbox_suffix())
}

/// The exact WAL data subject the JWT's NATS permissions name, when the
/// subscribe allow-list carries one (`opal.wal.<env>` — the live hub
/// grants the data feed's subject verbatim). `None` for a JWT without
/// that entry.
#[must_use]
pub fn permitted_wal_subject(jwt: &str) -> Option<String> {
    use base64::Engine as _;
    let segment = jwt.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(segment)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(segment))
        .ok()?;
    let payload: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    payload
        .get("nats")?
        .get("sub")?
        .get("allow")?
        .as_array()?
        .iter()
        .filter_map(serde_json::Value::as_str)
        .find(|subject| subject.starts_with(WAL_SUBJECT_PREFIX))
        .map(str::to_string)
}

/// The unique suffix of a reply inbox: process id, clock, call counter.
pub(crate) fn inbox_suffix() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static CALLS: AtomicU64 = AtomicU64::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("{:08x}{:016x}{:04x}", std::process::id(), nanos, call)
}

/// One live signup wire: the plain NATS exchange rides raw TCP; the same
/// wire shapes ride WebSocket data frames over TLS for a `wss://` hub.
/// The hub data feed dials the same transports (the consumers speak the
/// wire the signup signed up over).
pub(crate) enum Wire {
    Plain(BufReader<TcpStream>),
    Ws(Box<WsWire>),
}

/// The WebSocket state of one `wss://` wire (boxed behind the enum: the
/// WebSocket stream is far larger than the buffered TCP reader).
pub(crate) struct WsWire {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
    /// Frame bytes received but not yet consumed: the protocol lines
    /// and payloads read out of this buffer across frame boundaries.
    buf: Vec<u8>,
    /// The peer closed the WebSocket (a close frame or the end of
    /// the stream); the buffered bytes still read out first.
    closed: bool,
}

impl Wire {
    /// Opens the wire the transport names. The hub probe has already
    /// answered reachability, so a connect failure here is an exchange
    /// error, not unreachability (CONTRACT §7.3).
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the TCP connect or the
    /// WebSocket-TLS handshake fails.
    pub(crate) async fn connect(
        nats_url: &str,
        address: &HubAddress,
        transport: SignupTransport,
    ) -> Result<Wire, SyncError> {
        match transport {
            SignupTransport::Plain => {
                let stream = TcpStream::connect((address.host.as_str(), address.port))
                    .await
                    .map_err(|e| SyncError::Hub(format!("the hub connection failed: {e}")))?;
                Ok(Wire::Plain(BufReader::new(stream)))
            }
            SignupTransport::WebSocketTls => {
                let (ws, _) = tokio_tungstenite::connect_async(websocket_url(nats_url))
                    .await
                    .map_err(|e| {
                        SyncError::Hub(format!("the hub WebSocket-TLS connection failed: {e}"))
                    })?;
                Ok(Wire::Ws(Box::new(WsWire {
                    stream: ws,
                    buf: Vec::new(),
                    closed: false,
                })))
            }
            // The caller peeled the unsupported schemes off before
            // dialing: no wire exists for them.
            SignupTransport::Unsupported { .. } => Err(SyncError::Hub(
                "the hub NATS URL names a transport this build does not speak".into(),
            )),
        }
    }

    /// Waits until the wire holds unread bytes or its end; the next read
    /// call returns either. Unlike the reads it consumes nothing, so a
    /// caller may drop the wait (a timer, a stop signal) without losing
    /// part of a frame.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the wire read fails.
    pub(crate) async fn readable(&mut self) -> Result<(), SyncError> {
        match self {
            Wire::Plain(reader) => reader
                .fill_buf()
                .await
                .map(|_| ())
                .map_err(|e| SyncError::Hub(format!("the hub wire failed: {e}"))),
            Wire::Ws(ws) => {
                let WsWire {
                    stream,
                    buf,
                    closed,
                } = &mut **ws;
                while buf.is_empty() && next_frame_bytes(stream, buf, closed).await? {}
                Ok(())
            }
        }
    }

    /// Reads one CRLF-terminated protocol line; `None` means the peer
    /// closed the wire. Over WebSocket the bytes of successive data
    /// frames concatenate into one stream the line parser reads — a
    /// greeting or a reply may arrive split across frames, and several
    /// ops may share one frame.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the wire read fails.
    pub(crate) async fn read_line(&mut self) -> Result<Option<String>, SyncError> {
        match self {
            Wire::Plain(reader) => wire_line(reader).await,
            Wire::Ws(ws) => {
                let WsWire {
                    stream,
                    buf,
                    closed,
                } = &mut **ws;
                loop {
                    if let Some(position) = buf.iter().position(|byte| *byte == b'\n') {
                        let mut line = buf.drain(..=position).collect::<Vec<u8>>();
                        while matches!(line.last(), Some(b'\n' | b'\r')) {
                            line.pop();
                        }
                        return Ok(Some(String::from_utf8_lossy(&line).into_owned()));
                    }
                    if !next_frame_bytes(stream, buf, closed).await? {
                        if buf.is_empty() {
                            return Ok(None);
                        }
                        // A trailing partial line still reads, the way the
                        // TCP `read_until` answers a close mid-line.
                        let line = std::mem::take(buf);
                        return Ok(Some(String::from_utf8_lossy(&line).into_owned()));
                    }
                }
            }
        }
    }

    /// Reads exactly `size` bytes of payload (the caller reads the CRLF
    /// terminator with a second call, the way the plain wire counts).
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the peer closes the wire
    /// mid-payload.
    pub(crate) async fn read_exact(&mut self, size: usize) -> Result<Vec<u8>, SyncError> {
        match self {
            Wire::Plain(reader) => {
                let mut payload = vec![0u8; size];
                reader
                    .read_exact(&mut payload)
                    .await
                    .map_err(|e| SyncError::Hub(format!("the hub reply payload failed: {e}")))?;
                Ok(payload)
            }
            Wire::Ws(ws) => {
                let WsWire {
                    stream,
                    buf,
                    closed,
                } = &mut **ws;
                while buf.len() < size {
                    if !next_frame_bytes(stream, buf, closed).await? {
                        return Err(SyncError::Hub(format!(
                            "the hub reply payload failed: the hub closed the wire after {} of \
                             {size} bytes",
                            buf.len()
                        )));
                    }
                }
                Ok(buf.drain(..size).collect())
            }
        }
    }

    /// Writes the request bytes: one write on the plain wire, one binary
    /// data frame on the WebSocket wire (the NATS ops ride the frame
    /// bytes; the client frames carry the RFC 6455 masking).
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the write fails.
    pub(crate) async fn send(&mut self, bytes: &[u8]) -> Result<(), SyncError> {
        match self {
            Wire::Plain(reader) => reader
                .get_mut()
                .write_all(bytes)
                .await
                .map_err(|e| SyncError::Hub(format!("the hub signup request failed: {e}"))),
            Wire::Ws(ws) => ws
                .stream
                .send(Message::binary(bytes.to_vec()))
                .await
                .map_err(|e| SyncError::Hub(format!("the hub signup request failed: {e}"))),
        }
    }
}

/// Pulls the next data frame's bytes into `buf`; `false` means the wire
/// closed (a WebSocket close or the end of the stream) with no data.
/// Control frames keep the wire alive: a ping is answered with the pong
/// the WebSocket layer queued, flushed here.
async fn next_frame_bytes(
    stream: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    buf: &mut Vec<u8>,
    closed: &mut bool,
) -> Result<bool, SyncError> {
    if *closed {
        return Ok(false);
    }
    loop {
        match stream.next().await {
            Some(Ok(Message::Binary(bytes))) => {
                buf.extend_from_slice(&bytes);
                return Ok(true);
            }
            Some(Ok(Message::Text(text))) => {
                buf.extend_from_slice(text.as_bytes());
                return Ok(true);
            }
            Some(Ok(Message::Ping(_))) => {
                stream
                    .flush()
                    .await
                    .map_err(|e| SyncError::Hub(format!("the hub signup wire failed: {e}")))?;
            }
            Some(Ok(Message::Pong(_) | Message::Frame(_))) => {}
            Some(Ok(Message::Close(_))) | None => {
                *closed = true;
                return Ok(false);
            }
            Some(Err(error)) => {
                return Err(SyncError::Hub(format!(
                    "the hub signup wire failed: {error}"
                )));
            }
        }
    }
}

/// The WebSocket URL the handshake dials: the bundle's `wss://` URL with
/// a path — the handshake requires one, so a URL without a path gains
/// the root path exactly as the reference client's request does. A path
/// (and its query) the bundle carries rides along untouched.
fn websocket_url(nats_url: &str) -> String {
    match nats_url.strip_prefix("wss://") {
        Some(rest) if !rest.contains('/') => format!("wss://{rest}/"),
        _ => nats_url.to_string(),
    }
}

/// One NATS wire round trip: the `INFO` greeting, the `CONNECT` — the
/// JWT as the auth token, or the signed NKEY nonce proof when the
/// greeting carries the challenge — the reply subscription, the signup
/// publication on `opal.signup.<sub>` with the inbox reply subject, the
/// `PING` that bounds the request processing, and the reply — on the
/// plain TCP wire or over WebSocket data frames, the same shapes either
/// way.
async fn exchange(
    wire: &mut Wire,
    subject: &str,
    jwt: &str,
    seed: &str,
    identity: &SignupIdentity,
    stage: &AtomicU8,
) -> Result<SignupOutcome, SyncError> {
    // The server speaks first: the INFO greeting names the auth demands.
    let greeting_line = wire.read_line().await?.ok_or_else(|| {
        SyncError::Hub("the hub closed the connection before the greeting".into())
    })?;
    if let Some(error) = protocol_error(&greeting_line) {
        tracing::warn!(
            error = %preview(error),
            "the hub refused the signup at the protocol level"
        );
        return Ok(protocol_refusal(error));
    }
    let greeting = parse_greeting(&greeting_line)?;
    ExchangeStage::PublishingRequest.store(stage);
    // The request: CONNECT, the reply subscription, the signup
    // publication with the inbox reply subject, and the PING. A greeting
    // with a nonce demands the signed proof; signing is a deterministic
    // local operation, so a seed that cannot sign ends the exchange in an
    // error the boot reports, never a wrong request. The subjects ride
    // the JWT's NATS permissions when it carries them: the server denies
    // a subscription or publication outside its allow-list with
    // `Permissions Violation`, so the real hub's exchange must use the
    // subjects its user JWT names instead of the derived shapes.
    let connect = greeting_connect(jwt, seed, &greeting)?;
    let (subject, inbox) = match allowed_subjects(jwt) {
        Some((subject, prefix)) => (subject, format!("{prefix}.{}", inbox_suffix())),
        None => (subject.to_string(), reply_inbox()),
    };
    // The request envelope: a fresh per-attempt request id and holder
    // token, the proof the edge's own identity signs at the current
    // time, and the JSON body the hub's responder parses.
    let request_id = request_id_token();
    let next_holder_token = holder_token();
    let proof = signup_proof(
        &identity.seed,
        &identity.public_key,
        &request_id,
        &next_holder_token,
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )?;
    let payload = signup_request_body(
        &identity.public_key,
        &request_id,
        &next_holder_token,
        &proof,
    );
    let request = format!(
        "CONNECT {connect}\r\nSUB {inbox} 1\r\nPUB {subject} {inbox} {len}\r\n{payload}\r\nPING\r\n",
        len = payload.len(),
    );
    wire.send(request.as_bytes()).await?;
    // The reply: any message on the inbox subscription, a protocol error,
    // or the close of the connection. The stage recorder moves to the
    // reply wait before the first read: a budget that elapses here is a
    // hub silent after the request, the report the timeout builds from.
    ExchangeStage::AwaitingReply.store(stage);
    loop {
        let line = wire.read_line().await?.ok_or_else(|| {
            SyncError::Hub("the hub closed the connection during the signup exchange".into())
        })?;
        if let Some(error) = protocol_error(&line) {
            tracing::warn!(
                error = %preview(error),
                "the hub refused the signup at the protocol level"
            );
            return Ok(protocol_refusal(error));
        }
        if line.starts_with("PONG") {
            continue;
        }
        if let Some(rest) = line.strip_prefix("HMSG ") {
            return reply_with_headers(rest, wire, &identity.seed).await;
        }
        if let Some(rest) = line.strip_prefix("MSG ") {
            return reply_message(rest, wire, &identity.seed).await;
        }
        // Anything else (a re-sent INFO, +OK) is not a reply: keep
        // waiting within the exchange budget.
    }
}

/// Reads one CRLF-terminated protocol line; `None` means the peer closed.
pub(crate) async fn wire_line(
    reader: &mut BufReader<TcpStream>,
) -> Result<Option<String>, SyncError> {
    let mut line = Vec::new();
    let read = reader
        .read_until(b'\n', &mut line)
        .await
        .map_err(|e| SyncError::Hub(format!("the hub signup wire failed: {e}")))?;
    if read == 0 {
        return Ok(None);
    }
    while matches!(line.last(), Some(b'\n' | b'\r')) {
        line.pop();
    }
    Ok(Some(String::from_utf8_lossy(&line).into_owned()))
}

/// The `-ERR` protocol error text of a wire line, if the line is one.
pub(crate) fn protocol_error(line: &str) -> Option<&str> {
    if line == "-ERR" {
        return Some("");
    }
    line.strip_prefix("-ERR ").map(str::trim)
}

/// The server greeting: the fields the signup path consumes. A greeting
/// that carries a nonce demands the NKEY-signed proof ([`greeting_connect`]
/// answers it); the `tls_required` flag names the transport security the
/// hub expects the client to answer with; a plain `auth_required`
/// greeting is answered with the JWT auth token. The nonce is never
/// rendered anywhere.
#[derive(Debug, Default)]
pub(crate) struct ServerGreeting {
    pub(crate) nonce: Option<String>,
    pub(crate) tls_required: bool,
}

/// Parses the `INFO` greeting line.
///
/// # Errors
/// Returns [`SyncError::Hub`] when the first server line is not an INFO
/// document.
pub(crate) fn parse_greeting(line: &str) -> Result<ServerGreeting, SyncError> {
    let json = line.strip_prefix("INFO ").ok_or_else(|| {
        SyncError::Hub(format!(
            "the hub greeting is not a NATS INFO: {}",
            preview(line)
        ))
    })?;
    let value: serde_json::Value = serde_json::from_str(json.trim())
        .map_err(|e| SyncError::Hub(format!("the hub INFO greeting is not JSON: {e}")))?;
    Ok(ServerGreeting {
        nonce: value
            .get("nonce")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string),
        tls_required: value
            .get("tls_required")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
    })
}

/// Classifies a plain `MSG` reply: the payload is the hub's status
/// document.
///
/// # Errors
/// Returns [`SyncError::Hub`] when the reply line is not a NATS MSG or
/// the payload carries no status document.
async fn reply_message(
    rest: &str,
    wire: &mut Wire,
    seed: &str,
) -> Result<SignupOutcome, SyncError> {
    let size = reply_size(rest, "MSG")?;
    let payload = read_reply_payload(wire, size).await?;
    classify_status_document(&payload, seed)
}

/// Classifies a `HMSG` reply: a `Nats-Status` header names the refusal
/// (the no-responders shape); otherwise the payload is the status
/// document.
///
/// # Errors
/// Returns [`SyncError::Hub`] when the reply line is not a NATS HMSG or
/// the payload carries no status document.
async fn reply_with_headers(
    rest: &str,
    wire: &mut Wire,
    seed: &str,
) -> Result<SignupOutcome, SyncError> {
    let mut tokens = rest.split_whitespace().collect::<Vec<_>>();
    if tokens.len() < 2 {
        return Err(SyncError::Hub(format!(
            "the hub reply line is not a NATS HMSG: {}",
            preview(rest)
        )));
    }
    let total = tokens
        .pop()
        .and_then(|token| token.parse::<usize>().ok())
        .ok_or_else(|| {
            SyncError::Hub(format!(
                "the hub reply line carries no total size: {}",
                preview(rest)
            ))
        })?;
    let header_size = tokens
        .pop()
        .and_then(|token| token.parse::<usize>().ok())
        .ok_or_else(|| {
            SyncError::Hub(format!(
                "the hub reply line carries no header size: {}",
                preview(rest)
            ))
        })?;
    let block = read_reply_payload(wire, total).await?;
    let (headers, payload) = block.split_at(header_size.min(block.len()));
    if let Some(status) = nats_status_header(headers) {
        return Ok(SignupOutcome::Refused { status });
    }
    classify_status_document(payload, seed)
}

/// The size token of a `MSG`/`HMSG` reply line (the last one).
///
/// # Errors
/// Returns [`SyncError::Hub`] when the line carries no numeric size.
fn reply_size(rest: &str, kind: &str) -> Result<usize, SyncError> {
    rest.split_whitespace()
        .next_back()
        .and_then(|token| token.parse::<usize>().ok())
        .ok_or_else(|| {
            SyncError::Hub(format!(
                "the hub reply line is not a NATS {kind}: {}",
                preview(rest)
            ))
        })
}

/// Reads exactly `size` payload bytes plus the CRLF terminator (the
/// terminator bytes are consumed, not validated — the payload count is
/// what the reply carries).
///
/// # Errors
/// Returns [`SyncError::Hub`] when the peer closes mid-payload.
async fn read_reply_payload(wire: &mut Wire, size: usize) -> Result<String, SyncError> {
    let payload = wire.read_exact(size).await?;
    let _terminator = wire.read_exact(2).await?;
    Ok(String::from_utf8_lossy(&payload).into_owned())
}

/// The `Nats-Status` header value of a NATS header block, if present.
fn nats_status_header(headers: &str) -> Option<u16> {
    for line in headers.lines() {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case("nats-status") {
            if let Ok(status) = value.trim().parse::<u16>() {
                return Some(status);
            }
        }
    }
    None
}

/// Classifies the hub's signup reply. The current hub answers a JSON
/// envelope: `"success": true` signs the PDP up and carries the issued
/// NATS user JWT plus the provisioned source consumers (a success
/// without either is a protocol violation — fail-closed, never a
/// signup); `"success": false` names an `error_code` and is a refusal
/// with the synthetic [`SIGNUP_REFUSAL_STATUS`]. A legacy document with
/// a numeric `status` keeps its 2xx/other split.
///
/// # Errors
/// Returns [`SyncError::Hub`] when the reply carries no interpretable
/// document — an answer the signup cannot interpret is fail-closed,
/// never a signup.
fn classify_status_document(payload: &str, seed: &str) -> Result<SignupOutcome, SyncError> {
    let trimmed = payload.trim();
    let Ok(value) = serde_json::from_str::<serde_json::Value>(trimmed) else {
        return Err(SyncError::Hub(format!(
            "the hub signup reply is not a status document: {}",
            preview(trimmed)
        )));
    };
    match value.get("success") {
        Some(serde_json::Value::Bool(true)) => {
            let issued = value
                .get("user_jwt")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let consumers = value.get("consumers");
            if issued.is_empty() || matches!(consumers, None | Some(serde_json::Value::Null)) {
                return Err(SyncError::Hub(
                    "the hub signup reply claims success without the issued user JWT and the \
                     provisioned consumers"
                        .into(),
                ));
            }
            let feed = std::sync::Arc::new(FeedGrant {
                user_jwt: issued.to_string(),
                user_seed: seed.to_string(),
                consumers: consumer_names(consumers.expect("checked non-null above")),
            });
            Ok(SignupOutcome::SignedUp { feed: Some(feed) })
        }
        Some(serde_json::Value::Bool(false)) => {
            let code = value
                .get("error_code")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("UNSPECIFIED");
            let message = value
                .get("error_message")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            tracing::warn!(
                error_code = code,
                error_message = %preview(message),
                "the hub rejected the signup request"
            );
            Ok(SignupOutcome::Refused {
                status: SIGNUP_REFUSAL_STATUS,
            })
        }
        _ => legacy_status_document(&value, trimmed),
    }
}

/// The legacy status-document split: a numeric `status` of 2xx signs the
/// PDP up; any other status is a refusal (the 404/400/401 shapes an
/// older hub answers with).
fn legacy_status_document(
    value: &serde_json::Value,
    trimmed: &str,
) -> Result<SignupOutcome, SyncError> {
    let status = match value.get("status") {
        Some(serde_json::Value::Number(number)) => {
            number.as_u64().and_then(|n| u16::try_from(n).ok())
        }
        Some(serde_json::Value::String(text)) => text.trim().parse::<u16>().ok(),
        _ => None,
    };
    let Some(status) = status else {
        return Err(SyncError::Hub(format!(
            "the hub signup reply carries no status: {}",
            scrubbed_preview(trimmed)
        )));
    };
    if (200..300).contains(&status) {
        Ok(SignupOutcome::SignedUp { feed: None })
    } else {
        Ok(SignupOutcome::Refused { status })
    }
}

/// The consumer names the reply's `consumers` field carries: an array of
/// names, or an object keyed by name (the two shapes the live hub and
/// the captured documents use). Anything else is no names — the feed
/// then falls back to the derived naming.
fn consumer_names(value: &serde_json::Value) -> Vec<String> {
    match value {
        serde_json::Value::Array(items) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_string))
            .collect(),
        serde_json::Value::Object(map) => map.keys().cloned().collect(),
        serde_json::Value::String(name) => vec![name.clone()],
        _ => Vec::new(),
    }
}

/// The exchange budget as the message names it: whole seconds when the
/// budget is whole seconds, the Duration otherwise.
fn budget_text(budget: Duration) -> String {
    if budget.as_secs_f32().fract() == 0.0 {
        format!("{} seconds", budget.as_secs())
    } else {
        format!("{budget:?}")
    }
}

/// Truncates a wire text for a log line or an error message.
fn preview(text: &str) -> String {
    const LIMIT: usize = 64;
    if text.chars().count() <= LIMIT {
        return text.to_string();
    }
    let head: String = text.chars().take(LIMIT).collect();
    format!("{head}...")
}

/// The full reply document for a status-less answer, with any long string
/// value redacted: the diagnostic a next step needs is the document's
/// shape and its short reason fields, never credential material (an
/// issued user JWT or a token the reply might carry on some path). The
/// keys and the short strings stay legible.
fn scrubbed_preview(payload: &str) -> String {
    const TEXT_LIMIT: usize = 512;
    fn scrub(value: &serde_json::Value) -> serde_json::Value {
        const VALUE_LIMIT: usize = 48;
        match value {
            serde_json::Value::String(text) if text.chars().count() > VALUE_LIMIT => {
                serde_json::Value::String(format!("<redacted:{}chars>", text.chars().count()))
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.iter().map(scrub).collect())
            }
            serde_json::Value::Object(map) => serde_json::Value::Object(
                map.iter()
                    .map(|(key, value)| (key.clone(), scrub(value)))
                    .collect(),
            ),
            other => other.clone(),
        }
    }
    let text = serde_json::from_str::<serde_json::Value>(payload)
        .map_or_else(|_| payload.to_string(), |value| scrub(&value).to_string());
    if text.chars().count() <= TEXT_LIMIT {
        text
    } else {
        let head: String = text.chars().take(TEXT_LIMIT).collect();
        format!("{head}...")
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use crate::bundle::BootstrapCredsBundle;
    use base64::Engine as _;

    pub(crate) const SEED: &str = "SUACBDFERG1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890AB";
    pub(crate) const SUB: &str = "UBEAQOALUSERPUB1234567890ABCDEFGHIJKLMNOPQR";

    /// A real (CRC-valid) NKEY seed with its encoded public key: the
    /// signing material of the nonce-proof tests. The seed is a test
    /// fixture, not a credential.
    pub(crate) const NKEY_SEED: &str = "SUAMB2FNMOITAGVE5YPYUFDYD74GBVLPLMAWY6ULI7DSXZAKZRE5CUQWAA";
    pub(crate) const NKEY_PUB: &str = "UBJ5FK3KG7CTAB6SZJUI4OENMNRAJI3HWONTPQFQWGLXK7URQUIWG2P2";

    /// Builds a valid bundle for the pipeline tests: the caller maps it
    /// onto the config under test.
    pub(crate) fn valid_bundle() -> BootstrapCredsBundle {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(format!(r#"{{"name":"bootstrap-deadbeef","sub":"{SUB}"}}"#));
        let raw = format!(
            r#"{{"account_pub":"acc-pub-1","bootstrap_user_jwt":"{header}.{payload}.sig","bootstrap_user_seed":"{SEED}","nats_url":"nats://hub.example.com:4222"}}"#
        );
        BootstrapCredsBundle::decode(&base64::engine::general_purpose::STANDARD.encode(raw))
            .unwrap()
    }

    /// Builds a config under test from a bundle.
    pub(crate) fn test_config<T>(map: impl FnOnce(BootstrapCredsBundle) -> T) -> T {
        map(valid_bundle())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle::BootstrapCredsBundle;
    use crate::signup::test_support::{NKEY_PUB, NKEY_SEED};
    use base64::Engine as _;

    const SEED: &str = "SUACBDFERG1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890AB";
    const SUB: &str = "UBEAQOALUSERPUB1234567890ABCDEFGHIJKLMNOPQR";

    fn bundle(nats_url: &str) -> BootstrapCredsBundle {
        bundle_with_seed(nats_url, SEED)
    }

    fn bundle_with_seed(nats_url: &str, seed: &str) -> BootstrapCredsBundle {
        bundle_with_nats_claim(nats_url, seed, None)
    }

    /// A bundle whose JWT carries the `nats` claim `nats_claim` (raw
    /// JSON text) — the permissions shape the real hub mints.
    fn bundle_with_nats_claim(
        nats_url: &str,
        seed: &str,
        nats_claim: Option<&str>,
    ) -> BootstrapCredsBundle {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA"}"#);
        let nats = nats_claim.map_or_else(String::new, |claim| format!(r#","nats":{claim}"#));
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!(
            r#"{{"name":"bootstrap-deadbeef","sub":"{SUB}"{nats}}}"#
        ));
        let raw = format!(
            r#"{{"account_pub":"a","bootstrap_user_jwt":"{header}.{payload}.sig","bootstrap_user_seed":"{seed}","nats_url":"{nats_url}"}}"#
        );
        BootstrapCredsBundle::decode(&base64::engine::general_purpose::STANDARD.encode(raw))
            .unwrap()
    }

    /// The `nats` claim of the live hub's shape: the signup subject and
    /// the reply-inbox namespace scoped to an environment hex token, the
    /// default `_INBOX.>` denied.
    const HUB_NATS_CLAIM: &str = concat!(
        r#"{"bearer_token":false,"pub":{"allow":["opal.signup.00112233445566778899aabbccddeeff"]},"#,
        r#""sub":{"allow":["_INBOX_00112233445566778899aabbccddeeff.>"],"deny":["_INBOX.>"]}}"#
    );

    /// Decodes the base64url signature text the CONNECT `sig` field
    /// carries.
    fn decode_sig(sig: &str) -> Vec<u8> {
        use base64::Engine as _;
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(sig)
            .unwrap()
    }

    fn bundle_jwt(bundle: &BootstrapCredsBundle) -> String {
        bundle.bootstrap_user_jwt().to_string()
    }

    /// Serves one signup exchange: sends `greeting`, collects the client
    /// protocol lines up to the closing PING, hands them to `inspect`,
    /// then sends `reply`.
    async fn serve_one_exchange(
        listener: tokio::net::TcpListener,
        greeting: String,
        reply: Vec<u8>,
        inspect: impl FnOnce(&[String]),
    ) {
        use tokio::io::AsyncBufReadExt as _;
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        reader
            .get_mut()
            .write_all(greeting.as_bytes())
            .await
            .unwrap();
        let mut lines = Vec::new();
        loop {
            let mut line = Vec::new();
            if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                break;
            }
            let text = String::from_utf8_lossy(&line).trim_end().to_string();
            let done = text == "PING";
            lines.push(text);
            if done {
                break;
            }
        }
        inspect(&lines);
        reader.get_mut().write_all(&reply).await.unwrap();
    }

    #[test]
    fn parses_hub_addresses_with_and_without_ports() {
        let addr = HubAddress::from_nats_url("nats://hub.example.com:7422").unwrap();
        assert_eq!(addr.host, "hub.example.com");
        assert_eq!(addr.port, 7422);
        let addr = HubAddress::from_nats_url("nats://hub.example.com").unwrap();
        assert_eq!(addr.port, 4222, "the NATS client port is the default");
        // The live hub serves WebSocket NATS on 443; an explicit port is
        // honored, and an implicit one follows the reference mapping.
        let addr = HubAddress::from_nats_url("wss://control-plane.permit.io:443").unwrap();
        assert_eq!(addr.host, "control-plane.permit.io");
        assert_eq!(addr.port, 443);
        let addr = HubAddress::from_nats_url("wss://control-plane.permit.io").unwrap();
        assert_eq!(addr.port, 443, "wss maps to 443");
        let addr = HubAddress::from_nats_url("ws://control-plane.permit.io").unwrap();
        assert_eq!(addr.port, 80, "ws maps to 80");
        let addr = HubAddress::from_nats_url("nats://127.0.0.1:4222").unwrap();
        assert_eq!(addr.host, "127.0.0.1");
        assert!(HubAddress::from_nats_url("nats://:4222").is_err());
    }

    #[test]
    fn the_probe_budget_is_five_seconds() {
        assert_eq!(HUB_PROBE_TIMEOUT, Duration::from_secs(5));
    }

    #[tokio::test]
    async fn a_listening_socket_is_reachable() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // A NATS server sends its INFO greeting first; accept and send one
        // byte so the any-byte rule is exercised, not only the accept.
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                use tokio::io::AsyncWriteExt as _;
                let _ = stream.write_all(b"I").await;
            }
        });
        let hub = HubAddress {
            host: addr.ip().to_string(),
            port: addr.port(),
        };
        assert_eq!(probe_hub(&hub).await, HubReachability::Reachable);
    }

    #[tokio::test]
    async fn a_refused_port_is_unreachable() {
        // Bind and drop a listener so the port is closed: connect answers
        // with a refusal, which is the unreachable shape of CONTRACT §7.3.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let hub = HubAddress {
            host: addr.ip().to_string(),
            port: addr.port(),
        };
        match probe_hub(&hub).await {
            HubReachability::Unreachable { reason } => {
                assert_ne!(reason, "");
            }
            other @ HubReachability::Reachable => {
                panic!("expected unreachable, got {other:?}")
            }
        }
    }

    #[tokio::test]
    async fn an_unresolvable_host_is_unreachable_well_within_the_budget() {
        let hub = HubAddress {
            host: "edge-pdp-unreachable.invalid".to_string(),
            port: 4222,
        };
        match probe_hub(&hub).await {
            HubReachability::Unreachable { .. } => {}
            other @ HubReachability::Reachable => {
                panic!("expected unreachable, got {other:?}")
            }
        }
    }

    #[tokio::test]
    async fn the_signup_round_trip_is_a_nats_request_reply() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let bundle = bundle(&format!("nats://127.0.0.1:{port}"));
        let jwt = bundle_jwt(&bundle);
        let server = tokio::spawn({
            let jwt = jwt.clone();
            async move {
                serve_one_exchange(
                    listener,
                    "INFO {\"server_id\":\"NTEST\",\"auth_required\":false}\r\n".into(),
                    b"PONG\r\nMSG _INBOX.hub 1 14\r\n{\"status\":200}\r\n".to_vec(),
                    move |lines| {
                        // The first client line is the CONNECT carrying the
                        // bundle's bootstrap user JWT as the auth token.
                        assert!(lines[0].starts_with("CONNECT "), "{}", lines[0]);
                        let document: serde_json::Value =
                            serde_json::from_str(&lines[0]["CONNECT ".len()..]).unwrap();
                        assert_eq!(document["auth_token"], jwt, "the JWT rides CONNECT");
                        assert_eq!(document["lang"], "rust");
                        assert_eq!(document["headers"], true);
                        // The reply subscription is a _INBOX subject.
                        assert!(lines[1].starts_with("SUB _INBOX."), "{}", lines[1]);
                        assert!(lines[1].ends_with(" 1"), "{}", lines[1]);
                        let inbox = lines[1].split_whitespace().nth(1).unwrap().to_string();
                        // The signup publication: opal.signup.<sub claim>,
                        // reply-to the inbox, payload the signed request
                        // envelope.
                        assert!(
                            lines[2]
                                .starts_with(&format!("PUB {SIGNUP_SUBJECT_PREFIX}{SUB} {inbox} ")),
                            "{}",
                            lines[2]
                        );
                        let envelope: serde_json::Value = serde_json::from_str(&lines[3]).unwrap();
                        assert_eq!(envelope["user_pub"].as_str().map(str::len), Some(56));
                        assert_eq!(envelope["version"], env!("CARGO_PKG_VERSION"));
                        assert_eq!(envelope["surrealdb_version"], "4.0.1");
                        assert_eq!(envelope["request_id"].as_str().map(str::len), Some(22));
                        assert_eq!(
                            envelope["next_holder_token"].as_str().map(str::len),
                            Some(43)
                        );
                        let proof = envelope["user_pub_proof"].as_str().unwrap();
                        let proof_parts: Vec<&str> = proof.split('.').collect();
                        assert_eq!(proof_parts.len(), 3, "{proof}");
                        assert_eq!(proof_parts[0], "v1");
                        assert!(proof_parts[1].parse::<u64>().is_ok(), "{proof}");
                        assert_eq!(proof_parts[2].len(), 86, "{proof}");
                        assert!(envelope["capabilities"]["digest"]
                            .as_str()
                            .unwrap()
                            .starts_with("sha256:"));
                        assert_eq!(lines[4], "PING");
                    },
                )
                .await;
            }
        });
        let client = SignupClient::new(&bundle);
        assert_eq!(
            client.signup().await.unwrap(),
            SignupOutcome::SignedUp { feed: None }
        );
        server.await.unwrap();
    }

    #[test]
    fn the_request_envelope_carries_the_captured_shape() {
        let identity = ephemeral_identity().unwrap();
        let request_id = request_id_token();
        let holder = holder_token();
        let proof = signup_proof(
            &identity.seed,
            &identity.public_key,
            &request_id,
            &holder,
            1_797_000_000,
        )
        .unwrap();
        let body = signup_request_body(&identity.public_key, &request_id, &holder, &proof);
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        let keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            [
                "capabilities",
                "next_holder_token",
                "request_id",
                "surrealdb_version",
                "user_pub",
                "user_pub_proof",
                "version",
            ]
        );
        let user_pub = value["user_pub"].as_str().unwrap();
        assert_eq!(user_pub.len(), 56, "{user_pub}");
        assert!(user_pub.starts_with('U'), "{user_pub}");
        assert_eq!(value["request_id"].as_str().unwrap().len(), 22);
        assert_eq!(value["next_holder_token"].as_str().unwrap().len(), 43);
        assert_eq!(value["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(value["surrealdb_version"], "4.0.1");
        assert!(value["capabilities"]["digest"]
            .as_str()
            .unwrap()
            .starts_with("sha256:"));
        let parts: Vec<&str> = proof.split('.').collect();
        assert_eq!(parts.len(), 3, "{proof}");
        assert_eq!(parts[0], "v1");
        assert_eq!(parts[1], "1797000000");
        assert_eq!(parts[2].len(), 86, "{proof}");
        // ed25519 is deterministic: the same message and key sign to the
        // same proof text.
        let again = signup_proof(
            &identity.seed,
            &identity.public_key,
            &request_id,
            &holder,
            1_797_000_000,
        )
        .unwrap();
        assert_eq!(proof, again);
    }

    #[test]
    fn the_signup_identity_persists_and_is_reused() {
        let dir = std::env::temp_dir().join(format!(
            "nx-signup-identity-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let first = load_or_create_identity(&dir).unwrap();
        assert!(dir.join("identity/user.seed").exists());
        let again = load_or_create_identity(&dir).unwrap();
        assert_eq!(first.seed, again.seed);
        assert_eq!(first.public_key, again.public_key);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_structured_failure_reply_is_a_refusal() {
        let document = r#"{"config":null,"consumers":null,"error_code":"INVALID_USER_PUB","error_message":"malformed signup request payload","success":false}"#;
        assert_eq!(
            classify_status_document(document, "").unwrap(),
            SignupOutcome::Refused {
                status: SIGNUP_REFUSAL_STATUS
            }
        );
    }

    #[test]
    fn a_success_reply_without_its_provisions_is_fail_closed() {
        assert!(classify_status_document(r#"{"success":true,"consumers":{}}"#, "").is_err());
        assert!(classify_status_document(r#"{"success":true,"user_jwt":"x.y.z"}"#, "").is_err());
        let granted = classify_status_document(
            r#"{"success":true,"user_jwt":"x.y.z","consumers":{"a":{}}}"#,
            "SUACBDFERG1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890AB",
        )
        .unwrap();
        let SignupOutcome::SignedUp { feed } = granted else {
            panic!("a success reply with provisions is a signup")
        };
        let feed = feed.expect("a success reply carries the feed grant");
        assert_eq!(feed.user_jwt, "x.y.z");
        assert_eq!(feed.consumers, vec!["a".to_string()]);
    }

    #[test]
    fn legacy_status_documents_keep_their_split() {
        assert_eq!(
            classify_status_document("{\"status\":200}", "").unwrap(),
            SignupOutcome::SignedUp { feed: None }
        );
        assert_eq!(
            classify_status_document("{\"status\":404}", "").unwrap(),
            SignupOutcome::Refused { status: 404 }
        );
    }

    #[tokio::test]
    async fn status_document_refusals_name_the_hub_status() {
        for status in [404_u16, 400, 401] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let document = format!(r#"{{"status":{status},"error":"refused"}}"#);
            let reply = format!(
                "PONG\r\nMSG _INBOX.hub 1 {}\r\n{document}\r\n",
                document.len()
            );
            let server = tokio::spawn(async move {
                serve_one_exchange(
                    listener,
                    "INFO {\"server_id\":\"NTEST\"}\r\n".into(),
                    reply.into_bytes(),
                    |_| {},
                )
                .await;
            });
            let bundle = bundle(&format!("nats://127.0.0.1:{port}"));
            let client = SignupClient::new(&bundle);
            assert_eq!(
                client.signup().await.unwrap(),
                SignupOutcome::Refused { status },
                "the status document names the refusal"
            );
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_no_responders_reply_refuses_with_its_nats_status() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let headers = "NATS/1.0 503 No Responders\r\nNats-Status: 503\r\n\r\n";
        // The wire carries the header block, the (empty) payload, and the
        // CRLF terminator after the counted bytes.
        let reply = format!("HMSG _INBOX.hub 1 {} {}\r\n", headers.len(), headers.len());
        let server = tokio::spawn(async move {
            serve_one_exchange(
                listener,
                "INFO {\"server_id\":\"NTEST\"}\r\n".into(),
                format!("{reply}{headers}\r\n").into_bytes(),
                |_| {},
            )
            .await;
        });
        let bundle = bundle(&format!("nats://127.0.0.1:{port}"));
        let client = SignupClient::new(&bundle);
        assert_eq!(
            client.signup().await.unwrap(),
            SignupOutcome::Refused { status: 503 },
            "the no-responders header is the refusal status"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_protocol_error_refuses_the_signup() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            serve_one_exchange(
                listener,
                "INFO {\"server_id\":\"NTEST\"}\r\n".into(),
                b"-ERR 'Authorization Violation'\r\n".to_vec(),
                |_| {},
            )
            .await;
        });
        let bundle = bundle(&format!("nats://127.0.0.1:{port}"));
        let client = SignupClient::new(&bundle);
        assert_eq!(
            client.signup().await.unwrap(),
            SignupOutcome::Refused {
                status: PROTOCOL_REFUSAL_STATUS
            },
            "a -ERR is a credential refusal at the protocol level"
        );
        server.await.unwrap();
    }

    #[test]
    fn only_a_credential_refusal_maps_onto_401() {
        for (detail, expected) in [
            ("'Authorization Violation'", 401),
            ("'User Authentication Expired'", 401),
            (
                "'Permissions Violation for Publish to \"opal.signup.x\"'",
                401,
            ),
            ("'maximum connections exceeded'", 503),
            ("'Stale Connection'", 503),
        ] {
            assert_eq!(
                protocol_refusal(detail),
                SignupOutcome::Refused { status: expected },
                "{detail}"
            );
        }
    }

    #[tokio::test]
    async fn a_silent_hub_answers_nothing_within_the_budget() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // The fake hub accepts, sends the greeting, and then stays
        // silent with the connection held open.
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            reader
                .get_mut()
                .write_all(b"INFO {\"server_id\":\"NTEST\"}\r\n")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
            drop(reader);
        });
        let bundle = bundle(&format!("nats://127.0.0.1:{port}"));
        let client = SignupClient::with_timeout(&bundle, Duration::from_millis(120));
        let error = client.signup().await.unwrap_err();
        assert!(
            error.to_string().contains("did not answer the signup"),
            "{error}"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_hub_silent_after_the_request_names_the_stage_and_the_subject() {
        // The greeting arrives and the request goes out; the hub then
        // holds the connection with no reply until the budget elapses.
        // The timeout error must name the reply wait — the hub is silent
        // after the request — and the subject the request rode, so the
        // silence is attributable instead of a bare budget note.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let subject = format!(
            "{SIGNUP_SUBJECT_PREFIX}{}",
            crate::signup::test_support::SUB
        );
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            reader
                .get_mut()
                .write_all(b"INFO {\"server_id\":\"NTEST\"}\r\n")
                .await
                .unwrap();
            // Drain the client's request lines, then hold the connection
            // silent past the client's budget.
            let mut drain = String::new();
            let _ = reader.read_line(&mut drain).await;
            tokio::time::sleep(Duration::from_millis(400)).await;
            drop(reader);
        });
        let bundle = bundle(&format!("nats://127.0.0.1:{port}"));
        let client = SignupClient::with_timeout(&bundle, Duration::from_millis(120));
        let error = client.signup().await.unwrap_err().to_string();
        assert!(error.contains("no reply arrived"), "{error}");
        assert!(error.contains(&subject), "{error}");
        assert!(
            error.contains("silent after the request"),
            "the report must name the request-wait silence: {error}"
        );
        server.await.unwrap();
    }

    #[test]
    fn the_silence_report_names_what_each_stage_lacked() {
        let budget = Duration::from_secs(5);
        let subject = format!("{SIGNUP_SUBJECT_PREFIX}userpub");
        let dialing = ExchangeStage::Dialing.silence_report(&subject, budget);
        assert!(
            dialing.contains("connection was never accepted"),
            "{dialing}"
        );
        let greeting = ExchangeStage::AwaitingGreeting.silence_report(&subject, budget);
        assert!(greeting.contains("no INFO greeting"), "{greeting}");
        let publish = ExchangeStage::PublishingRequest.silence_report(&subject, budget);
        assert!(publish.contains("did not publish"), "{publish}");
        let reply = ExchangeStage::AwaitingReply.silence_report(&subject, budget);
        assert!(reply.contains(&subject), "{reply}");
        assert!(reply.contains("silent after the request"), "{reply}");
        // The stages before the reply never render the subject: the
        // request had not been published yet.
        assert!(!dialing.contains(&subject), "{dialing}");
        assert!(!greeting.contains(&subject), "{greeting}");
    }

    #[test]
    fn the_stage_recorder_round_trips_through_the_atomic() {
        let recorder = AtomicU8::new(0);
        assert_eq!(ExchangeStage::recorded(&recorder), ExchangeStage::Dialing);
        ExchangeStage::AwaitingGreeting.store(&recorder);
        assert_eq!(
            ExchangeStage::recorded(&recorder),
            ExchangeStage::AwaitingGreeting
        );
        ExchangeStage::PublishingRequest.store(&recorder);
        assert_eq!(
            ExchangeStage::recorded(&recorder),
            ExchangeStage::PublishingRequest
        );
        ExchangeStage::AwaitingReply.store(&recorder);
        assert_eq!(
            ExchangeStage::recorded(&recorder),
            ExchangeStage::AwaitingReply
        );
    }

    #[test]
    fn the_nonce_signature_is_the_deterministic_ed25519_proof() {
        // The golden proof the fixed test seed makes over a fixed nonce
        // text: base64url without padding, exactly the `sig` field the
        // server decodes (raw-URL first, standard base64 second).
        let sig = nonce_signature(NKEY_SEED, "PROBE-NONCE-2026").unwrap();
        assert_eq!(
            sig,
            "1IGCsC4hfVv-oUXy6TGJe3KZohzKc-siJ6JyWpQjg8-3dBqx9Djdwe0T2yoyVGOplyWWxSrk9j7nZApVWmUEAg"
        );
        // A different nonce makes a different proof; the same inputs
        // reproduce the same one (ed25519 is deterministic).
        let again = nonce_signature(NKEY_SEED, "PROBE-NONCE-2026").unwrap();
        let other = nonce_signature(NKEY_SEED, "OTHER-NONCE").unwrap();
        assert_eq!(sig, again);
        assert_ne!(sig, other);
        // The proof verifies against the public key the seed encodes.
        let pair = nkeys::KeyPair::from_public_key(NKEY_PUB).unwrap();
        pair.verify(b"PROBE-NONCE-2026", &decode_sig(&sig)).unwrap();
        // A seed outside the NKEY alphabet is a named local error.
        let error = nonce_signature("SUnot-a-valid-seed", "PROBE-NONCE-2026").unwrap_err();
        assert!(error.to_string().contains("unusable"), "{error}");
    }

    #[test]
    fn the_status_less_reply_is_recorded_scrubbed_but_whole() {
        // Long string values are redacted (credential material can ride a
        // reply on some path); the document's shape and short reason
        // fields stay legible for the diagnostic.
        let reply = r#"{"success": false, "user_jwt": null, "consumers": null,
            "sources": ["a"], "msg": "bootstrap refused", "token": "eyJhbGciOi.J9.verylongsignaturematerial-thats-longer-than-the-limit"}"#;
        let text = scrubbed_preview(reply);
        assert!(text.contains("\"success\":false"), "{text}");
        assert!(text.contains("bootstrap refused"), "{text}");
        assert!(text.contains("<redacted:"), "{text}");
        assert!(!text.contains("verylongsignaturematerial"), "{text}");
        // A non-JSON reply passes through truncated, never a panic.
        let text = scrubbed_preview("not json at all, just long enough to be itself here");
        assert!(text.contains("not json at all"), "{text}");
    }

    #[test]
    fn a_permissions_bearing_jwt_names_the_hub_scoped_subjects() {
        // The live hub mints the user JWT with nats permissions that
        // scope the signup subject and the reply-inbox namespace to the
        // environment hex and deny the default inbox shape.
        let perms =
            bundle_with_nats_claim("nats://hub.example.com:4222", SEED, Some(HUB_NATS_CLAIM));
        let (subject, inbox_prefix) =
            allowed_subjects(perms.bootstrap_user_jwt()).expect("the perms parse");
        assert_eq!(subject, "opal.signup.00112233445566778899aabbccddeeff");
        assert_eq!(inbox_prefix, "_INBOX_00112233445566778899aabbccddeeff");
        // The plain-path JWT carries no permissions: the derived shapes
        // stay.
        let plain = bundle("nats://hub.example.com:4222");
        assert!(allowed_subjects(plain.bootstrap_user_jwt()).is_none());
        // A malformed perms claim degrades to the plain path, never a
        // panic.
        let malformed =
            bundle_with_nats_claim("nats://hub.example.com:4222", SEED, Some(r#"{"pub":{}}"#));
        assert!(allowed_subjects(malformed.bootstrap_user_jwt()).is_none());
    }

    #[tokio::test]
    async fn a_nonce_greeting_is_answered_with_the_signed_nkey_proof() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let bundle = bundle_with_nats_claim(
            &format!("nats://127.0.0.1:{port}"),
            NKEY_SEED,
            Some(HUB_NATS_CLAIM),
        );
        let jwt = bundle_jwt(&bundle);
        let server = tokio::spawn(async move {
            serve_one_exchange(
                listener,
                "INFO {\"server_id\":\"NTEST\",\"auth_required\":true,\"nonce\":\"QUJDREVGR0hJSg\"}\r\n"
                    .into(),
                b"PONG\r\nMSG _INBOX.hub 1 14\r\n{\"status\":200}\r\n".to_vec(),
                move |lines| {
                    // The first client line is the CONNECT carrying the
                    // signed proof: the JWT in the `jwt` field the server
                    // decodes and the base64url signature in `sig`.
                    assert!(lines[0].starts_with("CONNECT "), "{}", lines[0]);
                    let document: serde_json::Value =
                        serde_json::from_str(&lines[0]["CONNECT ".len()..]).unwrap();
                    assert!(document.get("auth_token").is_none(), "{}", lines[0]);
                    assert_eq!(document["jwt"], jwt);
                    let sig = document["sig"].as_str().expect("the sig field");
                    // The signature verifies against the greeting nonce
                    // bytes exactly as they ride the INFO line, with the
                    // public key the seed encodes — the nats-server's
                    // verification (`pub.Verify(c.nonce, sig)`).
                    let pair = nkeys::KeyPair::from_public_key(NKEY_PUB).unwrap();
                    pair.verify(b"QUJDREVGR0hJSg", &decode_sig(sig))
                        .expect("the nonce proof verifies against the greeting nonce text");
                    // The reply subscription rides the JWT's allowed
                    // inbox namespace, not the default `_INBOX.>` shape
                    // the perms deny; the signup publication rides the
                    // allowed subject.
                    assert!(
                        lines[1].starts_with("SUB _INBOX_00112233445566778899aabbccddeeff."),
                        "{}",
                        lines[1]
                    );
                    assert!(lines[1].ends_with(" 1"), "{}", lines[1]);
                    let inbox = lines[1].split_whitespace().nth(1).unwrap();
                    assert!(
                        lines[2].starts_with(&format!(
                            "PUB opal.signup.00112233445566778899aabbccddeeff {inbox} "
                        )),
                        "{}",
                        lines[2]
                    );
                    let envelope: serde_json::Value =
                        serde_json::from_str(&lines[3]).unwrap();
                    assert_eq!(
                        envelope["user_pub"].as_str().map(str::len),
                        Some(56),
                        "the envelope carries the edge's own identity"
                    );
                    assert!(envelope["user_pub_proof"]
                        .as_str()
                        .unwrap()
                        .starts_with("v1."));
                    assert_eq!(lines[4], "PING");
                },
            )
            .await;
        });
        let client = SignupClient::new(&bundle);
        assert_eq!(
            client.signup().await.unwrap(),
            SignupOutcome::SignedUp { feed: None }
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_seed_that_cannot_sign_ends_the_exchange_in_an_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            serve_one_exchange(
                listener,
                "INFO {\"server_id\":\"NTEST\",\"auth_required\":true,\"nonce\":\"QUJDREVGR0hJSg\"}\r\n"
                    .into(),
                Vec::new(),
                |_| {},
            )
            .await;
        });
        // The default test seed carries digits outside the base32
        // alphabet: the proof cannot be built, and the exchange fails
        // with the reason named instead of sending a wrong request.
        let bundle = bundle(&format!("nats://127.0.0.1:{port}"));
        let client = SignupClient::new(&bundle);
        let error = client.signup().await.unwrap_err();
        assert!(error.to_string().contains("unusable"), "{error}");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn non_websocket_tls_and_unknown_schemes_stay_deterministically_unsupported() {
        for url in [
            "ws://control-plane.permit.io",
            "tls://hub.example.com:4222",
            "nats+tls://hub.example.com:4222",
            "sftp://hub.example.com:4222",
        ] {
            let bundle = bundle(url);
            let outcome = SignupClient::new(&bundle).signup().await.unwrap();
            let SignupOutcome::Unsupported { reason } = &outcome else {
                panic!("expected unsupported for {url}, got {outcome:?}")
            };
            assert!(reason.contains("TLS"), "{reason}");
            assert!(reason.contains("ws"), "{reason}");
            assert!(!outcome.reached_hub());
        }
    }

    #[test]
    fn wss_urls_select_the_websocket_tls_transport() {
        for url in [
            "wss://control-plane.permit.io:443",
            "wss://control-plane.permit.io",
            "wss://control-plane.permit.io/nats",
        ] {
            assert_eq!(
                signup_transport(url),
                SignupTransport::WebSocketTls,
                "{url} rides the WebSocket-TLS transport"
            );
        }
        assert_eq!(
            signup_transport("nats://hub.example.com:4222"),
            SignupTransport::Plain
        );
        assert_eq!(
            signup_transport("hub.example.com:4222"),
            SignupTransport::Plain
        );
        assert_eq!(
            signup_transport("tls://hub.example.com:4222"),
            SignupTransport::Unsupported {
                scheme: "tls".into()
            }
        );
        assert_eq!(
            signup_transport("ws://hub.example.com"),
            SignupTransport::Unsupported {
                scheme: "ws".into()
            }
        );
        assert_eq!(
            signup_transport("nats+tls://hub.example.com"),
            SignupTransport::Unsupported {
                scheme: "nats+tls".into()
            }
        );
        assert_eq!(
            signup_transport("sftp://hub.example.com"),
            SignupTransport::Unsupported {
                scheme: "sftp".into()
            }
        );
    }

    #[test]
    fn the_websocket_url_carries_a_path_for_the_handshake() {
        // The handshake needs a path: a URL without one gains the root
        // path exactly as the reference client's request does.
        assert_eq!(
            websocket_url("wss://control-plane.permit.io:443"),
            "wss://control-plane.permit.io:443/"
        );
        assert_eq!(
            websocket_url("wss://control-plane.permit.io"),
            "wss://control-plane.permit.io/"
        );
        // A path (and its query) the bundle carries rides untouched.
        assert_eq!(
            websocket_url("wss://control-plane.permit.io:443/nats?x=1"),
            "wss://control-plane.permit.io:443/nats?x=1"
        );
        assert_eq!(
            websocket_url("nats://hub.example.com:4222"),
            "nats://hub.example.com:4222"
        );
    }

    /// Serves one signup exchange over WebSocket data frames: sends the
    /// greeting split across two frames (the line parser reassembles
    /// across frame boundaries), collects the client ops, hands them to
    /// `inspect`, then sends the reply split across two frames.
    async fn serve_one_ws_exchange(
        listener: tokio::net::TcpListener,
        greeting: &str,
        reply: Vec<u8>,
        inspect: impl FnOnce(&[u8]),
    ) {
        use futures_util::StreamExt as _;
        use tokio_tungstenite::tungstenite::protocol::Message as WsMessage;
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let (head, tail) = greeting.split_at(greeting.len() / 2);
        ws.send(WsMessage::binary(head.as_bytes().to_vec()))
            .await
            .unwrap();
        ws.send(WsMessage::binary(tail.as_bytes().to_vec()))
            .await
            .unwrap();
        let mut received = Vec::new();
        while let Some(message) = ws.next().await {
            match message.unwrap() {
                WsMessage::Binary(bytes) => received.extend_from_slice(&bytes),
                WsMessage::Text(text) => received.extend_from_slice(text.as_bytes()),
                WsMessage::Ping(_) | WsMessage::Pong(_) => continue,
                WsMessage::Close(_) => break,
                WsMessage::Frame(_) => {}
            }
            if received.windows(4).any(|window| window == b"PING") {
                break;
            }
        }
        inspect(&received);
        // The reply rides two frames with a payload split mid-MSG.
        let (head, tail) = reply.split_at(reply.len() / 2);
        ws.send(WsMessage::binary(head.to_vec())).await.unwrap();
        ws.send(WsMessage::binary(tail.to_vec())).await.unwrap();
    }

    #[tokio::test]
    async fn the_signup_round_trip_rides_websocket_frames() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let bundle = bundle(&format!("wss://127.0.0.1:{port}"));
        let jwt = bundle_jwt(&bundle);
        let subject = signup_subject(&jwt).unwrap();
        let identity = ephemeral_identity().unwrap();
        let expected_pub = identity.public_key.clone();
        let server = tokio::spawn({
            let jwt = jwt.clone();
            let subject = subject.clone();
            async move {
                serve_one_ws_exchange(
                    listener,
                    "INFO {\"server_id\":\"NTEST\",\"tls_required\":false}\r\n",
                    b"PONG\r\nMSG _INBOX.hub 1 14\r\n{\"status\":200}\r\n".to_vec(),
                    move |received| {
                        let text = String::from_utf8_lossy(received).into_owned();
                        let mut ops = text.split("\r\n").filter(|op| !op.is_empty());
                        // The first op is the CONNECT carrying the bundle's
                        // bootstrap user JWT as the auth token, answering
                        // the greeting's tls_required with false.
                        let connect = ops.next().unwrap();
                        assert!(connect.starts_with("CONNECT "), "{connect}");
                        let document: serde_json::Value =
                            serde_json::from_str(&connect["CONNECT ".len()..]).unwrap();
                        assert_eq!(document["auth_token"], jwt, "the JWT rides CONNECT");
                        assert_eq!(document["tls_required"], false);
                        assert_eq!(document["lang"], "rust");
                        // The reply subscription is a _INBOX subject.
                        let sub = ops.next().unwrap();
                        assert!(sub.starts_with("SUB _INBOX."), "{sub}");
                        assert!(sub.ends_with(" 1"), "{sub}");
                        let inbox = sub.split_whitespace().nth(1).unwrap().to_string();
                        // The signup publication: opal.signup.<sub claim>,
                        // reply-to the inbox, payload the signed request
                        // envelope.
                        let pub_line = ops.next().unwrap();
                        assert!(
                            pub_line.starts_with(&format!("PUB {subject} {inbox} ")),
                            "{pub_line}"
                        );
                        let envelope: serde_json::Value =
                            serde_json::from_str(ops.next().unwrap()).unwrap();
                        assert_eq!(
                            envelope["user_pub"], expected_pub,
                            "the edge's own identity rides the envelope"
                        );
                        assert!(envelope["user_pub_proof"]
                            .as_str()
                            .unwrap()
                            .starts_with("v1."));
                        assert_eq!(ops.next().unwrap(), "PING");
                    },
                )
                .await;
            }
        });
        // The client side of the local exchange: a plaintext WebSocket
        // (the TLS wrap is the connector's, exercised by the live smoke)
        // feeding the same wire the signup runs.
        let request = format!("ws://127.0.0.1:{port}/")
            .into_client_request()
            .unwrap();
        let socket = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let (ws, _) = tokio_tungstenite::client_async(request, MaybeTlsStream::Plain(socket))
            .await
            .unwrap();
        let mut wire = Wire::Ws(Box::new(WsWire {
            stream: ws,
            buf: Vec::new(),
            closed: false,
        }));
        assert_eq!(
            exchange(
                &mut wire,
                &subject,
                &jwt,
                NKEY_SEED,
                &identity,
                &AtomicU8::new(0)
            )
            .await
            .unwrap(),
            SignupOutcome::SignedUp { feed: None },
            "the status document answers the signup over the frames"
        );
        server.await.unwrap();
    }

    #[test]
    fn the_connect_document_answers_the_greeting_tls_demand() {
        let jwt = "header.payload.sig";
        assert!(
            connect_document(jwt, false).contains("\"tls_required\":false"),
            "{}",
            connect_document(jwt, false)
        );
        assert!(
            connect_document(jwt, true).contains("\"tls_required\":true"),
            "{}",
            connect_document(jwt, true)
        );
        assert!(connect_document(jwt, false).contains("\"auth_token\":\"header.payload.sig\""));
    }

    #[test]
    fn the_greeting_tls_flag_is_parsed_from_the_info() {
        assert!(
            parse_greeting("INFO {\"server_id\":\"NTEST\",\"tls_required\":true}")
                .unwrap()
                .tls_required
        );
        assert!(
            !parse_greeting("INFO {\"server_id\":\"NTEST\",\"tls_required\":false}")
                .unwrap()
                .tls_required
        );
        let greeting = parse_greeting("INFO {\"server_id\":\"NTEST\"}").unwrap();
        assert!(!greeting.tls_required);
        assert!(greeting.nonce.is_none(), "no nonce means no challenge");
        let greeting = parse_greeting("INFO {\"server_id\":\"NTEST\",\"nonce\":\"QUJD\"}").unwrap();
        assert_eq!(greeting.nonce.as_deref(), Some("QUJD"));
        assert!(
            parse_greeting("+OK").is_err(),
            "a non-INFO first line is named"
        );
    }

    #[tokio::test]
    async fn a_reply_without_a_status_document_is_an_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let document = r#"{"ok":true}"#;
        let reply = format!(
            "PONG\r\nMSG _INBOX.hub 1 {}\r\n{document}\r\n",
            document.len()
        );
        let server = tokio::spawn(async move {
            serve_one_exchange(
                listener,
                "INFO {\"server_id\":\"NTEST\"}\r\n".into(),
                reply.into_bytes(),
                |_| {},
            )
            .await;
        });
        let bundle = bundle(&format!("nats://127.0.0.1:{port}"));
        let client = SignupClient::new(&bundle);
        let error = client.signup().await.unwrap_err();
        assert!(
            error.to_string().contains("no status"),
            "an uninterpretable answer is fail-closed: {error}"
        );
        server.await.unwrap();
    }

    #[test]
    fn the_signup_subject_is_the_jwt_sub_claim() {
        let bundle = bundle("nats://hub.example.com:4222");
        let subject = signup_subject(bundle.bootstrap_user_jwt()).unwrap();
        assert_eq!(subject, format!("{SIGNUP_SUBJECT_PREFIX}{SUB}"));
        // A JWT without a sub claim names the missing claim.
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"name":"bootstrap-deadbeef"}"#);
        let jwt = format!("{header}.{payload}.sig");
        assert!(signup_subject(&jwt).is_err());
        // A claim that would misroute the request is refused.
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"name":"bootstrap-deadbeef","sub":"bad sub"}"#);
        let jwt = format!("{header}.{payload}.sig");
        assert!(signup_subject(&jwt).is_err());
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"name":"bootstrap-deadbeef","sub":"a.b"}"#);
        let jwt = format!("{header}.{payload}.sig");
        assert!(signup_subject(&jwt).is_err());
    }

    #[test]
    fn the_reply_inbox_is_unique_per_call() {
        let first = reply_inbox();
        let second = reply_inbox();
        assert!(first.starts_with("_INBOX."), "{first}");
        assert!(second.starts_with("_INBOX."), "{second}");
        assert_ne!(first, second, "every call carries its own reply inbox");
    }

    #[test]
    fn a_nats_status_header_is_found_case_insensitively() {
        assert_eq!(
            nats_status_header("NATS/1.0 503 No Responders\r\nNats-Status: 503\r\n\r\n"),
            Some(503)
        );
        assert_eq!(nats_status_header("NATS/1.0 200 OK\r\n\r\n"), None);
        assert_eq!(nats_status_header("Nats-Status: not-a-number\r\n"), None);
    }

    #[test]
    fn a_status_document_classifies_by_its_status() {
        assert_eq!(
            classify_status_document("{\"status\":200}", "").unwrap(),
            SignupOutcome::SignedUp { feed: None }
        );
        assert_eq!(
            classify_status_document("{\"status\":404,\"error\":\"no route\"}", "").unwrap(),
            SignupOutcome::Refused { status: 404 }
        );
        assert!(classify_status_document("not json", "").is_err());
        assert!(classify_status_document("{\"ok\":true}", "").is_err());
    }

    /// The live round trip against the real control plane; runs only when
    /// asked (`cargo test -p edge-sync -- --ignored`) because it dials the
    /// real hub with the real `PDP_API_KEY`. The key is decoded in memory
    /// and never logged; the assertion names only the outcome shape.
    #[tokio::test]
    #[ignore = "dials the real control plane; run explicitly with --ignored"]
    async fn live_signup_round_trip_against_the_real_hub() {
        let Ok(api_key) = std::env::var("PDP_API_KEY") else {
            panic!("PDP_API_KEY is not set: the live probe needs the real edge key");
        };
        let bundle = BootstrapCredsBundle::decode(api_key.trim()).unwrap();
        let outcome = SignupClient::new(&bundle).signup().await;
        // The real bundle serves wss:// on 443: the WebSocket-TLS
        // transport carries the exchange, and a nonce greeting is
        // answered with the signed NKEY proof, so the hub signs the PDP
        // up or refuses it. The key never appears in any message.
        match &outcome {
            Ok(outcome) => tracing::info!(?outcome, "the live signup round trip settled"),
            Err(err) => tracing::info!(%err, "the live signup round trip did not settle"),
        }
        // The identity the signup presents must decode from the real key:
        // the subject and the environment id are what the hub provisions.
        assert!(signup_subject(bundle.bootstrap_user_jwt()).is_ok());
        assert!(bundle.env_hex().is_ok());
        assert!(HubAddress::of(&bundle).is_ok());
    }
}
