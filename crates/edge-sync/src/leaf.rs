//! The NATS leaf-node link configuration (CONTRACT §1, §7.3; IMAGE-FOOTPRINT
//! §5): the leaf child links to the hub NATS URL the bootstrap bundle
//! carries, with the bundle's JWT and NKEY seed as the leaf credentials.
//! The generated files live in the runtime directory — never under the
//! data or database directory (CONTRACT §5.2) — and are readable by the
//! leaf child only.

use std::path::{Path, PathBuf};

use crate::bundle::BootstrapCredsBundle;
use crate::types::SyncError;

/// The leaf-node configuration block the nats-server child runs with: one
/// remote pointing at the hub URL with the leaf credentials file.
///
/// The credentials ride the config by file path only (the nats-server
/// reads the creds file itself), so no credential material ever lands in
/// the process arguments, where `ps` would expose it.
#[must_use]
pub fn leaf_config(bundle: &BootstrapCredsBundle, creds_path: &Path) -> String {
    format!(
        "leafnodes {{\n  remotes = [\n    {{\n      url: \"{url}\"\n      creds: \"{creds}\"\n    }}\n  ]\n}}\n",
        url = bundle.nats_url,
        creds = creds_path.display()
    )
}

/// The NATS user credentials file format: the JWT and the NKEY seed in the
/// armored form the nats-server accepts for leaf remotes.
#[must_use]
pub fn leaf_creds_file(bundle: &BootstrapCredsBundle) -> String {
    format!(
        "-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\n\
         ************************* IMPORTANT *************************\n\
         NKEY Seed printed below can be used to sign and prove identity.\n\
         NPKs are used to verify identity. NKEYs are only known by the\n\
         holder. Do not share this file with anyone.\n\n\
         -----BEGIN USER NKEY SEED-----\n{seed}\n------END USER NKEY SEED------\n\n\
         ************************* END OF NKEY SEED *************************\n",
        jwt = bundle.bootstrap_user_jwt(),
        seed = bundle.bootstrap_user_seed()
    )
}

/// Writes the leaf credentials file under `runtime_dir/leaf` and returns
/// its path. The file is created with owner-only permissions: it carries
/// the live credential material (CONTRACT §5.2: the runtime directory
/// never sits under the data or database directory).
///
/// # Errors
/// Returns [`SyncError::Io`] when the leaf directory cannot be created or
/// the file cannot be written.
pub fn write_leaf_creds(runtime_dir: &Path, bundle: &BootstrapCredsBundle) -> Result<PathBuf, SyncError> {
    let dir = runtime_dir.join("leaf");
    std::fs::create_dir_all(&dir)
        .map_err(|e| SyncError::Io(format!("leaf directory {}: {e}", dir.display())))?;
    let path = dir.join("leaf.creds");
    std::fs::write(&path, leaf_creds_file(bundle))
        .map_err(|e| SyncError::Io(format!("leaf credentials file {}: {e}", path.display())))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .map_err(|e| SyncError::Io(format!("leaf credentials file {}: {e}", path.display())))?;
    }
    Ok(path)
}

/// Writes the leaf-node configuration file under `runtime_dir/leaf` and
/// returns its path. The config names the hub URL and the credentials
/// file path; the credential material rides the creds file only.
///
/// # Errors
/// Returns [`SyncError::Io`] when the leaf directory cannot be created or
/// the file cannot be written.
pub fn write_leaf_config(
    runtime_dir: &Path,
    bundle: &BootstrapCredsBundle,
    creds_path: &Path,
) -> Result<PathBuf, SyncError> {
    let dir = runtime_dir.join("leaf");
    std::fs::create_dir_all(&dir)
        .map_err(|e| SyncError::Io(format!("leaf directory {}: {e}", dir.display())))?;
    let path = dir.join("leaf.conf");
    std::fs::write(&path, leaf_config(bundle, creds_path))
        .map_err(|e| SyncError::Io(format!("leaf config file {}: {e}", path.display())))?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;

    const SEED: &str = "SUACBDFERG1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890AB";

    fn bundle() -> BootstrapCredsBundle {
        let header =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"name":"bootstrap-deadbeef"}"#);
        let raw = format!(
            r#"{{"account_pub":"a","bootstrap_user_jwt":"{header}.{payload}.sig","bootstrap_user_seed":"{SEED}","nats_url":"nats://hub.example.com:7422"}}"#
        );
        BootstrapCredsBundle::decode(&base64::engine::general_purpose::STANDARD.encode(raw))
            .unwrap()
    }

    #[test]
    fn the_leaf_config_points_one_remote_at_the_hub_url_with_the_creds_path() {
        let config = leaf_config(&bundle(), Path::new("/tmp/edge-pdp/leaf/leaf.creds"));
        assert!(config.contains("leafnodes {"), "{config}");
        assert!(config.contains("url: \"nats://hub.example.com:7422\""), "{config}");
        assert!(
            config.contains("creds: \"/tmp/edge-pdp/leaf/leaf.creds\""),
            "{config}"
        );
        // The credential material never rides the config text itself.
        assert!(!config.contains(SEED));
        assert!(!config.contains(".sig"));
    }

    #[test]
    fn the_creds_file_armors_the_jwt_and_the_seed() {
        let file = leaf_creds_file(&bundle());
        assert!(file.contains("-----BEGIN NATS USER JWT-----"));
        assert!(file.contains("------END NATS USER JWT------"));
        assert!(file.contains("-----BEGIN USER NKEY SEED-----"));
        assert!(file.contains("------END USER NKEY SEED------"));
        assert!(file.contains(".sig"));
        assert!(file.contains(SEED));
    }

    #[test]
    fn the_creds_file_lands_in_the_runtime_directory_with_owner_only_permissions() {
        let dir = std::env::temp_dir().join(format!("edge-sync-leaf-{}", std::process::id()));
        let path = write_leaf_creds(&dir, &bundle()).unwrap();
        assert_eq!(path, dir.join("leaf").join("leaf.creds"));
        let raw = std::fs::read_to_string(&path).unwrap();
        assert!(raw.contains(SEED));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "the creds file is owner-only");
        }
        std::fs::remove_dir_all(&dir).ok();
    }
}
