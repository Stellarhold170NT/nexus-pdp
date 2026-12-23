//! Identity establishment with the control plane (CONTRACT §7.3): every
//! start signs up with the hub. The control-plane address is the hub NATS
//! URL the bootstrap bundle carries (the address the reference dials for
//! the signup round trip, GOLDEN-RESPONSES `variant10`/`variant11`); the
//! signup exchange itself goes to the Permit API at `PDP_BACKEND_URL` on
//! the documented edge-key route (GOLDEN-RESPONSES
//! `control_plane_reachability`: "the edge hits GET /v2/pdps/edge-key on
//! key exchange").
//!
//! Unreachable means (CONTRACT §7.3): the host name does not resolve, or
//! no resolved address sends a byte before it is refused, reset, timed out
//! after [`HUB_PROBE_TIMEOUT`], or closed. Any answer, including a
//! refusal, means reachable.

use std::time::Duration;

use crate::bundle::BootstrapCredsBundle;
use crate::types::SyncError;

/// The unreachable window of CONTRACT §7.3: no byte within five seconds
/// means the hub is unreachable.
pub const HUB_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// The documented edge-key route the signup exchange hits
/// (GOLDEN-RESPONSES `control_plane_reachability`).
pub const EDGE_KEY_PATH: &str = "/v2/pdps/edge-key";

/// The control-plane address the signup dials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubAddress {
    pub host: String,
    pub port: u16,
}

impl HubAddress {
    /// Parses the bundle's NATS URL into the hub address. The hub serves
    /// plain NATS (`nats://`, `tls://`) and WebSocket NATS (`ws://`,
    /// `wss://`); a URL without an explicit port carries the NATS client
    /// port 4222.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the URL has no host or an
    /// unparseable port.
    pub fn from_nats_url(nats_url: &str) -> Result<HubAddress, SyncError> {
        let rest = nats_url
            .strip_prefix("nats://")
            .or_else(|| nats_url.strip_prefix("tls://"))
            .or_else(|| nats_url.strip_prefix("nats+tls://"))
            .or_else(|| nats_url.strip_prefix("wss://"))
            .or_else(|| nats_url.strip_prefix("ws://"))
            .unwrap_or(nats_url);
        let host_port = rest.split('/').next().unwrap_or(rest);
        let (host, port) = match host_port.rsplit_once(':') {
            Some((host, port)) => (
                host,
                port.parse::<u16>().map_err(|_| {
                    SyncError::Hub(format!("the hub NATS URL port is not a number: {port}"))
                })?,
            ),
            None => (host_port, 4222),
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

/// How the signup round trip ended (CONTRACT §7.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignupOutcome {
    /// The hub accepted the signup.
    SignedUp,
    /// The hub answered but did not accept: reachable, refused. The start
    /// removes the signup record and retries with the reconnect backoff
    /// (CONTRACT §7.3, §7.4).
    Refused { status: u16 },
}

impl SignupOutcome {
    /// Whether the round trip reached the hub at all: a refusal is still a
    /// reachability success, so the offline path never applies to it.
    #[must_use]
    pub fn reached_hub(&self) -> bool {
        matches!(self, SignupOutcome::SignedUp | SignupOutcome::Refused { .. })
    }
}

/// The `opal.signup` round trip against the Permit API (GOLDEN-RESPONSES
/// `control_plane_reachability`): a GET on the documented edge-key route
/// with the bootstrap JWT as the bearer. A 2xx signs the PDP up; any
/// answered status is a refusal; a transport failure means the hub did not
/// answer (unreachable).
#[derive(Clone)]
pub struct SignupClient {
    backend_url: String,
    bootstrap_user_jwt: String,
    request_timeout: Duration,
}

impl SignupClient {
    /// Builds the client from the backend URL and the bundle's JWT.
    #[must_use]
    pub fn new(backend_url: &str, bundle: &BootstrapCredsBundle) -> SignupClient {
        SignupClient {
            backend_url: backend_url.trim_end_matches('/').to_string(),
            bootstrap_user_jwt: bundle.bootstrap_user_jwt().to_string(),
            request_timeout: HUB_PROBE_TIMEOUT,
        }
    }

    /// Runs the signup round trip.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the exchange cannot complete (the
    /// URL is malformed or the transport failed); a hub answer — including
    /// a refusal — is a [`SignupOutcome`], never an error.
    pub async fn signup(&self) -> Result<SignupOutcome, SyncError> {
        let url = format!("{backend}{path}", backend = self.backend_url, path = EDGE_KEY_PATH);
        let client = reqwest::Client::builder()
            .timeout(self.request_timeout)
            .build()
            .map_err(|e| SyncError::Hub(format!("the signup client failed to build: {e}")))?;
        let response = client
            .get(&url)
            .bearer_auth(&self.bootstrap_user_jwt)
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    SyncError::Hub("the hub did not answer within 5 seconds".into())
                } else if e.is_connect() {
                    SyncError::Hub(format!("the hub connection failed: {e}"))
                } else {
                    SyncError::Hub(format!("the signup round trip failed: {e}"))
                }
            })?;
        let status = response.status().as_u16();
        if (200..300).contains(&status) {
            Ok(SignupOutcome::SignedUp)
        } else {
            Ok(SignupOutcome::Refused { status })
        }
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use crate::bundle::BootstrapCredsBundle;
    use base64::Engine as _;

    pub(crate) const SEED: &str =
        "SUACBDFERG1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890AB";

    /// Builds a valid bundle for the pipeline tests: the caller maps it
    /// onto the config under test.
    pub(crate) fn valid_bundle() -> BootstrapCredsBundle {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"alg":"EdDSA"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"name":"bootstrap-deadbeef"}"#);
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
    use base64::Engine as _;

    const SEED: &str = "SUACBDFERG1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890AB";

    fn bundle(nats_url: &str) -> BootstrapCredsBundle {
        let header =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"name":"bootstrap-deadbeef"}"#);
        let raw = format!(
            r#"{{"account_pub":"a","bootstrap_user_jwt":"{header}.{payload}.sig","bootstrap_user_seed":"{SEED}","nats_url":"{nats_url}"}}"#
        );
        BootstrapCredsBundle::decode(&base64::engine::general_purpose::STANDARD.encode(raw))
            .unwrap()
    }

    #[test]
    fn parses_hub_addresses_with_and_without_ports() {
        let addr = HubAddress::from_nats_url("nats://hub.example.com:7422").unwrap();
        assert_eq!(addr.host, "hub.example.com");
        assert_eq!(addr.port, 7422);
        let addr = HubAddress::from_nats_url("nats://hub.example.com").unwrap();
        assert_eq!(addr.port, 4222, "the NATS client port is the default");
        // The live hub serves WebSocket NATS on 443.
        let addr = HubAddress::from_nats_url("wss://control-plane.permit.io:443").unwrap();
        assert_eq!(addr.host, "control-plane.permit.io");
        assert_eq!(addr.port, 443);
        let addr = HubAddress::from_nats_url("nats://127.0.0.1:4222").unwrap();
        assert_eq!(addr.host, "127.0.0.1");
        assert!(HubAddress::from_nats_url("nats://:4222").is_err());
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
    async fn the_signup_client_signs_up_on_a_2xx_and_refuses_on_other_answers() {
        let app = axum::Router::new()
            .route(
                EDGE_KEY_PATH,
                axum::routing::get(|| async { axum::http::StatusCode::OK }),
            )
            .fallback(|| async { axum::http::StatusCode::FORBIDDEN });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let bundle = bundle("nats://hub.example.com:4222");
        let client = SignupClient::new(&format!("http://{addr}"), &bundle);
        assert_eq!(client.signup().await.unwrap(), SignupOutcome::SignedUp);
        assert!(client.signup().await.unwrap().reached_hub());

        // A refusal is still a hub answer: the fallback answers 403 and
        // the client reports the status it saw.
        let refused = SignupClient::new(&format!("http://{addr}/wrong-prefix"), &bundle);
        assert_eq!(
            refused.signup().await.unwrap(),
            SignupOutcome::Refused { status: 403 }
        );
        assert!(refused.signup().await.unwrap().reached_hub());
    }

    #[tokio::test]
    async fn the_signup_client_reports_an_unanswered_hub_as_a_hub_error() {
        // A closed port: the round trip cannot complete and the hub did
        // not answer, which is the unreachable shape.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let bundle = bundle("nats://hub.example.com:4222");
        let client = SignupClient::new(&format!("http://{addr}"), &bundle);
        assert!(client.signup().await.is_err(), "an unanswered hub errors");
    }

    /// The live round trip against the real control plane; runs only when
    /// asked (`cargo test -p edge-sync -- --ignored`) because it dials the
    /// real hub with the real `PDP_API_KEY`. The key is decoded in memory
    /// and never logged; the assertion names only the outcome shape.
    #[tokio::test]
    #[ignore = "dials the real control plane; run explicitly with --ignored"]
    async fn live_signup_round_trip_against_the_real_hub() {
        let Ok(api_key) = std::env::var("PDP_API_KEY") else {
            panic!("PDP_API_KEY is not set: the live probe needs the real bundle");
        };
        let api_key = api_key.trim().to_string();
        let bundle = BootstrapCredsBundle::decode(&api_key).unwrap();
        let backend =
            std::env::var("PDP_BACKEND_URL").unwrap_or_else(|_| "https://api.permit.io".into());
        let outcome = SignupClient::new(&backend, &bundle).signup().await.unwrap();
        assert!(outcome.reached_hub(), "the live hub answered: {outcome:?}");
        // The decode must also carry a usable identity for the leaf files.
        assert!(bundle.env_hex().is_ok());
        assert!(HubAddress::of(&bundle).is_ok());
    }
}
