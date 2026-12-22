//! Storage wiring (CONTRACT §5.2, §6, §8; ARCH-BLUEPRINT §4): opens the
//! persistent embedded database at `EDGE_DB_PATH`, reports it into the one
//! health state, and runs the write-stall heartbeat of CONTRACT §6.
//!
//! The store is never faked (IMAGE-FOOTPRINT §6.7): it opens in both the
//! real and the development data-plane mode, and a failed open is fatal —
//! the store refuses to serve a partial data set (CONTRACT §8), so the
//! binary exits with code 1 instead of serving without its database.

use std::sync::Arc;

use tokio::sync::watch;

use edge_config::Config;
use edge_health::{Component, ComponentStatus, HealthState};
use edge_store::{EdgeStore, HeartbeatTicker, Identity};
use edge_sync::SyncError;

/// The boot of the storage layer: opens the persistent store at
/// `EDGE_DB_PATH` (CONTRACT §5.2), reports `embedded_db` up into the one
/// health state (CONTRACT §6), and spawns the write-stall heartbeat that
/// marks `ingest` down in `/health/detail` after three consecutive writes
/// over the budget (the stall never affects readiness).
///
/// # Errors
/// Returns the open error of the store — a lost active generation, a
/// malformed marker, an unwritable database root — or the error of the
/// heartbeat namespace activation; the caller treats both as fatal.
pub async fn boot_store(
    config: &Config,
    state: &Arc<HealthState>,
    shutdown: watch::Receiver<bool>,
) -> Result<(EdgeStore, tokio::task::JoinHandle<()>), SyncError> {
    let store = EdgeStore::open(config.storage.db_path.clone(), store_identity(config)).await?;
    let writer = store.heartbeat_writer().await?;
    state.set_component(Component::EmbeddedDb, ComponentStatus::Up);
    let ticker = Arc::new(HeartbeatTicker::new(writer, Some(Arc::clone(state))));
    let heartbeat = tokio::spawn(ticker.run(shutdown));
    Ok((store, heartbeat))
}

/// The marker identity (CONTRACT §7.3): the environment and account this
/// PDP is provisioned for, as carried by the active credential scope. The
/// identity only flavors the markers the store writes; the store reopens
/// whatever generation the `ACTIVE` marker names.
fn store_identity(config: &Config) -> Identity {
    Identity::new(
        config
            .credentials
            .active_env
            .clone()
            .unwrap_or_default(),
        config
            .credentials
            .active_project
            .clone()
            .unwrap_or_default(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(vars: &[(&str, &str)]) -> Config {
        let mut env = edge_config::EnvMap::default();
        env.0.insert("PDP_API_KEY".to_string(), "k".to_string());
        for (name, value) in vars {
            env.0.insert((*name).to_string(), (*value).to_string());
        }
        Config::load(&mut env, || Some(8 * 1024 * 1024 * 1024)).unwrap()
    }

    #[test]
    fn the_store_identity_follows_the_active_credential_scope() {
        let config = config(&[
            ("PDP_ACTIVE_ENV", "env-1"),
            ("PDP_ACTIVE_PROJECT", "acc-1"),
        ]);
        assert_eq!(store_identity(&config), Identity::new("env-1", "acc-1"));
    }

    #[test]
    fn the_store_identity_defaults_to_unset_scopes() {
        let config = config(&[]);
        assert_eq!(store_identity(&config), Identity::new("", ""));
    }
}
