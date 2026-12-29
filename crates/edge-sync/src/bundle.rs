//! The bootstrap credentials bundle inside `PDP_API_KEY` (CONTRACT §5.1,
//! IMAGE-FOOTPRINT §6.6): the Nexus PDP API key is
//! `permit_<tag>_<base64>`, and the base64 payload is a JSON bundle
//! carrying the account public key, the bootstrap user JWT, the NATS
//! user NKEY seed, and the hub NATS URL (the live hub serves `wss://` on
//! 443 and a `jetstream_domain`). The bundle is the leaf credential
//! material the NATS child links with and the identity the signup
//! presents.

use serde::{Deserialize, Serialize};

use crate::types::SyncError;

/// The validation rules the reference binary applies to the bundle
/// (IMAGE-FOOTPRINT §6.6, verified against a live `PDP_API_KEY`): the key
/// is `permit_<tag>_<base64>` whose payload is the JSON bundle; the
/// bootstrap JWT must carry three segments and a `bootstrap-<hex>` name
/// claim, the seed must be a 58-character NKEY seed, and the NATS URL
/// must be a single URL.
pub const JWT_SEGMENTS: usize = 3;
pub const NAME_CLAIM_PREFIX: &str = "bootstrap-";
pub const NKEY_SEED_LEN: usize = 58;
pub const NKEY_SEED_PREFIX: &str = "SU";

/// The bundle the `PDP_API_KEY` payload decodes to (IMAGE-FOOTPRINT
/// §6.6). The JWT and the seed are credential material: `Debug` never
/// renders them, so a bundle cannot leak through a log line.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BootstrapCredsBundle {
    /// The account public key the hub issued the bundle for.
    pub account_pub: String,
    /// The bootstrap user JWT the signup presents.
    bootstrap_user_jwt: String,
    /// The NATS user NKEY seed the leaf links with.
    bootstrap_user_seed: String,
    /// The hub NATS URL the leaf node links to; a single URL.
    pub nats_url: String,
    /// The `JetStream` domain the hub serves the environment under, when
    /// the bundle carries one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jetstream_domain: Option<String>,
}

impl core::fmt::Debug for BootstrapCredsBundle {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("BootstrapCredsBundle")
            .field("account_pub", &self.account_pub)
            .field("bootstrap_user_jwt", &"<redacted>")
            .field("bootstrap_user_seed", &"<redacted>")
            .field("nats_url", &self.nats_url)
            .field("jetstream_domain", &self.jetstream_domain)
            .finish()
    }
}

impl BootstrapCredsBundle {
    /// Decodes and validates the bundle (IMAGE-FOOTPRINT §6.6). Every
    /// validation failure names the first broken rule, in the order the
    /// reference binary reports them.
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the key is not base64, is not a
    /// valid bundle JSON, misses a field, carries an unusable JWT, a seed
    /// that is not a 58-character NKEY seed, or a multi-URL NATS value.
    pub fn decode(api_key: &str) -> Result<BootstrapCredsBundle, SyncError> {
        use base64::Engine as _;
        let key = api_key.trim();
        // The textual namespace (`permit_<tag>_`) names the key kind; the
        // bundle rides the tail after the last underscore. A key without
        // the namespace is the bare base64 form.
        let payload = key.rsplit_once('_').map_or(key, |(_, tail)| tail);
        // The URL_SAFE alphabet shares its underscore with the namespace
        // separator, so the split can truncate a bare URL_SAFE payload;
        // the whole key is tried last before the key is refused.
        let raw = base64::engine::general_purpose::STANDARD
            .decode(payload)
            .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload))
            .or_else(|_| base64::engine::general_purpose::STANDARD.decode(key))
            .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(key))
            .map_err(|e| SyncError::Hub(format!("PDP_API_KEY is not valid base64: {e}")))?;
        let bundle: BootstrapCredsBundle = serde_json::from_slice(&raw).map_err(|e| {
            SyncError::Hub(format!(
                "PDP_API_KEY did not decode to a valid BootstrapCredsBundle JSON: {e}"
            ))
        })?;
        bundle.validate()?;
        Ok(bundle)
    }

    /// The bootstrap user JWT the signup presents.
    #[must_use]
    pub fn bootstrap_user_jwt(&self) -> &str {
        &self.bootstrap_user_jwt
    }

    /// The NATS user NKEY seed the leaf links with.
    #[must_use]
    pub fn bootstrap_user_seed(&self) -> &str {
        &self.bootstrap_user_seed
    }

    /// Applies the reference validation rules (IMAGE-FOOTPRINT §6.6).
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] on the first broken rule.
    pub fn validate(&self) -> Result<(), SyncError> {
        let segments = self.bootstrap_user_jwt.split('.').count();
        if segments != JWT_SEGMENTS {
            return Err(SyncError::Hub(format!(
                "PDP_API_KEY bundle's bootstrap_user_jwt is unusable: expected \
                 {JWT_SEGMENTS} dot-separated JWT segments, found {segments}"
            )));
        }
        let payload = jwt_payload(&self.bootstrap_user_jwt)?;
        let Some(name) = payload.get("name").and_then(serde_json::Value::as_str) else {
            return Err(SyncError::Hub(
                "PDP_API_KEY bundle's bootstrap_user_jwt payload has no string 'name' claim"
                    .into(),
            ));
        };
        let Some(suffix) = name.strip_prefix(NAME_CLAIM_PREFIX) else {
            return Err(SyncError::Hub(format!(
                "PDP_API_KEY bundle's JWT 'name' claim {name:?} does not have the expected \
                 {NAME_CLAIM_PREFIX:?} prefix"
            )));
        };
        if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(SyncError::Hub(format!(
                "PDP_API_KEY bundle's JWT 'name' claim's env_hex suffix {suffix:?} is not a \
                 hex token"
            )));
        }
        if self.bootstrap_user_seed.len() != NKEY_SEED_LEN
            || !self.bootstrap_user_seed.starts_with(NKEY_SEED_PREFIX)
        {
            return Err(SyncError::Hub(
                "PDP_API_KEY bundle's bootstrap_user_seed is not a 58-character NATS NKEY seed"
                    .into(),
            ));
        }
        if self.nats_url.contains(',') {
            return Err(SyncError::Hub(
                "PDP_API_KEY bundle's nats_url must be a single URL, not a comma list".into(),
            ));
        }
        // The leaf config interpolates the URL between quotes, one entry
        // per line. A quote, a backslash, or a whitespace byte would break
        // out of that shape (a second field, an escaped terminator), so
        // the bundle is refused before the config is written.
        if self.nats_url.contains(['"', '\\'])
            || self.nats_url.chars().any(char::is_whitespace)
        {
            return Err(SyncError::Hub(
                "PDP_API_KEY bundle's nats_url carries a quote, a backslash, or whitespace, which the leaf node config cannot hold"
                    .into(),
            ));
        }
        Ok(())
    }

    /// The `env_hex` suffix of the bootstrap JWT name claim: the
    /// environment id the bundle was minted for. The offline five
    /// conditions compare it with the volume markers (CONTRACT §7.3).
    ///
    /// # Errors
    /// Returns [`SyncError::Hub`] when the JWT payload carries no
    /// `bootstrap-<hex>` name claim.
    pub fn env_hex(&self) -> Result<String, SyncError> {
        let payload = jwt_payload(&self.bootstrap_user_jwt)?;
        let name = payload
            .get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                SyncError::Hub("the bootstrap JWT payload has no string 'name' claim".into())
            })?;
        let suffix = name.strip_prefix(NAME_CLAIM_PREFIX).ok_or_else(|| {
            SyncError::Hub("the bootstrap JWT name claim lacks the bootstrap- prefix".into())
        })?;
        Ok(suffix.to_string())
    }
}

/// Decodes the JWT payload segment of a three-segment JWT.
///
/// # Errors
/// Returns [`SyncError::Hub`] when the payload is not valid base64 JSON.
fn jwt_payload(jwt: &str) -> Result<serde_json::Value, SyncError> {
    use base64::Engine as _;
    let segment = jwt.split('.').nth(1).unwrap_or_default();
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(segment)
        .or_else(|_| {
            base64::engine::general_purpose::URL_SAFE.decode(segment)
        })
        .map_err(|e| SyncError::Hub(format!("the bootstrap JWT payload is not base64: {e}")))?;
    serde_json::from_slice(&bytes)
        .map_err(|e| SyncError::Hub(format!("the bootstrap JWT payload is not JSON: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;

    /// A JWT payload segment builder (base64url, no padding).
    fn jwt_with_name(name: &str) -> String {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(format!(r#"{{"name":"{name}"}}"#));
        format!("{header}.{payload}.c2ln")
    }

    const SEED: &str = "SUACBDFERG1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890AB";

    fn bundle_json(name: &str, seed: &str, nats_url: &str) -> String {
        format!(
            r#"{{"account_pub":"{}","bootstrap_user_jwt":"{}","bootstrap_user_seed":"{seed}","nats_url":"{nats_url}","jetstream_domain":"edge-local"}}"#,
            "A".repeat(56),
            jwt_with_name(name)
        )
    }

    fn encode(raw: &str) -> String {
        base64::engine::general_purpose::STANDARD.encode(raw)
    }

    fn valid_bundle() -> String {
        // The live key shape: a textual namespace, then the base64 bundle.
        format!("permit_dev_{}", encode(&bundle_json(
            "bootstrap-deadbeef",
            SEED,
            "wss://control-plane.permit.io:443",
        )))
    }

    #[test]
    fn decodes_a_valid_bundle() {
        let bundle = BootstrapCredsBundle::decode(&valid_bundle()).unwrap();
        assert_eq!(bundle.env_hex().unwrap(), "deadbeef");
        assert_eq!(bundle.nats_url, "wss://control-plane.permit.io:443");
        assert_eq!(bundle.jetstream_domain.as_deref(), Some("edge-local"));
        // The bare base64 form (no textual namespace) decodes too.
        let bare = encode(&bundle_json(
            "bootstrap-deadbeef",
            SEED,
            "nats://hub.example.com:4222",
        ));
        let bundle = BootstrapCredsBundle::decode(&bare).unwrap();
        assert_eq!(bundle.nats_url, "nats://hub.example.com:4222");
        assert_eq!(bundle.jetstream_domain.as_deref(), Some("edge-local"));
        // A bundle without the field takes the serde default.
        let json = format!(
            r#"{{"account_pub":"{}","bootstrap_user_jwt":"{}","bootstrap_user_seed":"{SEED}","nats_url":"nats://hub.example.com:4222"}}"#,
            "A".repeat(56),
            jwt_with_name("bootstrap-deadbeef"),
        );
        let bundle = BootstrapCredsBundle::decode(&encode(&json)).unwrap();
        assert_eq!(bundle.jetstream_domain, None);
    }

    #[test]
    fn never_renders_the_credential_material_in_debug() {
        let rendered = format!("{:?}", BootstrapCredsBundle::decode(&valid_bundle()).unwrap());
        assert!(!rendered.contains("c2ln"), "the JWT leaked: {rendered}");
        assert!(!rendered.contains("SUACB"), "the seed leaked: {rendered}");
    }

    #[test]
    fn refuses_non_base64_keys() {
        let error = BootstrapCredsBundle::decode("%%%not-base64%%%").unwrap_err();
        assert!(error.to_string().contains("not valid base64"), "{error}");
    }

    #[test]
    fn refuses_non_json_payloads() {
        let raw = encode("[1,2,3]");
        let error = BootstrapCredsBundle::decode(&raw).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("did not decode to a valid BootstrapCredsBundle JSON"),
            "{error}"
        );
    }

    #[test]
    fn refuses_two_segment_jwts() {
        let raw = format!(
            r#"{{"account_pub":"a","bootstrap_user_jwt":"x.y","bootstrap_user_seed":"{SEED}","nats_url":"nats://h:1"}}"#
        );
        let error = BootstrapCredsBundle::decode(&encode(&raw)).unwrap_err();
        assert!(
            error.to_string().contains("expected 3 dot-separated JWT segments, found 2"),
            "{error}"
        );
    }

    #[test]
    fn refuses_jwt_without_a_name_claim() {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA"}"#);
        let payload =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"other":1}"#);
        let jwt = format!("{header}.{payload}.c2ln");
        let raw = format!(
            r#"{{"account_pub":"a","bootstrap_user_jwt":"{jwt}","bootstrap_user_seed":"{SEED}","nats_url":"nats://h:1"}}"#
        );
        let error = BootstrapCredsBundle::decode(&encode(&raw)).unwrap_err();
        assert!(error.to_string().contains("no string 'name' claim"), "{error}");
    }

    #[test]
    fn refuses_wrong_name_prefix_and_non_hex_suffix() {
        let raw = bundle_json("wrong-deadbeef", SEED, "nats://h:1");
        let error = BootstrapCredsBundle::decode(&encode(&raw)).unwrap_err();
        assert!(error.to_string().contains("bootstrap-"), "{error}");

        let raw = bundle_json("bootstrap-nothex!", SEED, "nats://h:1");
        let error = BootstrapCredsBundle::decode(&encode(&raw)).unwrap_err();
        assert!(error.to_string().contains("not a hex token"), "{error}");
    }

    #[test]
    fn refuses_seeds_that_are_not_58_char_nkey_seeds() {
        let raw = bundle_json("bootstrap-deadbeef", "SUALSHORT", "nats://h:1");
        let error = BootstrapCredsBundle::decode(&encode(&raw)).unwrap_err();
        assert!(error.to_string().contains("58-character NATS NKEY seed"), "{error}");

        let pem_seed = format!("{SEED}X"); // 59 chars
        let raw = bundle_json("bootstrap-deadbeef", &pem_seed, "nats://h:1");
        let error = BootstrapCredsBundle::decode(&encode(&raw)).unwrap_err();
        assert!(error.to_string().contains("58-character NATS NKEY seed"), "{error}");
    }

    #[test]
    fn refuses_nats_urls_that_break_out_of_the_leaf_config() {
        // The URL is interpolated into the NATS leaf config text; a quote,
        // a backslash or a control character would inject configuration.
        let offending = [
            "nats://hub.example.com:4222\"; creds: \"/tmp/evil",
            "nats://hub.example.com:4222\\\\",
            "nats://hub.example.com:4222\\n  creds: \"/tmp/evil",
        ];
        for url in offending {
            let raw = serde_json::json!({
                "account_pub": "A".repeat(56),
                "bootstrap_user_jwt": jwt_with_name("bootstrap-deadbeef"),
                "bootstrap_user_seed": SEED,
                "nats_url": url,
                "jetstream_domain": "edge-local",
            })
            .to_string();
            let error = BootstrapCredsBundle::decode(&encode(&raw)).unwrap_err();
            assert!(
                error.to_string().contains("nats_url"),
                "{url:?} must be refused: {error}"
            );
        }
    }

    #[test]
    fn refuses_multi_url_nats_values() {
        let raw = bundle_json(
            "bootstrap-deadbeef",
            SEED,
            "nats://a:1,nats://b:2",
        );
        let error = BootstrapCredsBundle::decode(&encode(&raw)).unwrap_err();
        assert!(error.to_string().contains("single URL"), "{error}");
    }

    #[test]
    fn decodes_a_bare_url_safe_key_even_when_it_carries_underscores() {
        // The URL_SAFE alphabet shares an underscore with the textual
        // namespace separator, so the namespace split cannot be the last
        // word on where the bundle starts: a bare URL_SAFE payload that
        // carries an underscore must still decode whole.
        let json = serde_json::json!({
            "account_pub": "\u{ff}\u{ff}\u{ff}",
            "bootstrap_user_jwt": jwt_with_name("bootstrap-deadbeef"),
            "bootstrap_user_seed": SEED,
            "nats_url": "nats://hub.example.com:4222",
        })
        .to_string();
        let encoded = base64::engine::general_purpose::URL_SAFE.encode(json.as_bytes());
        assert!(
            encoded.contains('_'),
            "the fixture must carry the alphabet the split breaks on: {encoded}"
        );
        let bundle = BootstrapCredsBundle::decode(&encoded).unwrap();
        assert_eq!(bundle.nats_url, "nats://hub.example.com:4222");
    }
}
