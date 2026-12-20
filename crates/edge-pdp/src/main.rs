//! The product binary: `edge-pdp run [--dev-fake-data-plane]`.
//!
//! The binary carries wiring only — configuration, the supervised children,
//! the health surfaces, and the fixed startup and shutdown order (ADR-008).
//! Every behavior lives in the library crates.

use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use edge_config::{Config, ConfigError};
use edge_health::{Component, ComponentStatus, HealthState};
use edge_health::{health_router, public_health_router};
use edge_supervisor::{ChildSpec, Supervisor, SupervisorOptions};
use tokio::net::TcpListener;
use tokio::sync::watch;

mod wiring;

fn main() -> ExitCode {
    init_logging();

    let options = match parse_args(std::env::args().skip(1)) {
        Ok(options) => options,
        Err(msg) => {
            eprintln!("edge-pdp: {msg}");
            eprintln!("usage: edge-pdp run [--dev-fake-data-plane]");
            return ExitCode::from(2);
        }
    };

    let config = match Config::from_env() {
        Ok(config) => config,
        Err(ConfigError::MemoryFloor {
            available_bytes,
            floor_bytes,
        }) => {
            // CONTRACT §5.7: below the floor the process exits with 78.
            eprintln!(
                "edge-pdp refuses to start: embedded database memory floor is not met \
                 ({available_bytes} bytes available, {floor_bytes} bytes required)"
            );
            return ExitCode::from(78);
        }
        Err(err) => {
            eprintln!("edge-pdp refuses to start: {err}");
            return ExitCode::from(1);
        }
    };

    for warning in &config.warnings {
        tracing::warn!("{warning}");
    }
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "edge-pdp starting");

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("edge-pdp failed to build the async runtime: {err}");
            return ExitCode::from(1);
        }
    };
    runtime.block_on(run(config, options))
}

/// The development-only flag is argv-only by design (ADR-005,
/// IMAGE-FOOTPRINT §6.7): it cannot be set through the environment, so
/// enabling it is a deployment change, not a value a config map can flip.
struct RunOptions {
    dev_fake_data_plane: bool,
}

fn parse_args<I: Iterator<Item = String>>(mut args: I) -> Result<RunOptions, String> {
    let mut options = RunOptions {
        dev_fake_data_plane: false,
    };
    let Some(command) = args.next() else {
        return Err("a subcommand is required".to_string());
    };
    if command != "run" {
        return Err(format!("unknown subcommand {command:?}"));
    }
    for arg in args {
        match arg.as_str() {
            "--dev-fake-data-plane" => options.dev_fake_data_plane = true,
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    Ok(options)
}

fn init_logging() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    // The image bakes EDGE_LOG_FORMAT=json (CONTRACT §5.6); the parser
    // accepts json only, so the json emitter is the one format.
    tracing_subscriber::fmt().json().with_env_filter(filter).init();
}

fn supervisor_options(config: &Config) -> SupervisorOptions {
    let inventory = &config.inventory;
    SupervisorOptions {
        health_interval: inventory
            .child_health_interval
            .unwrap_or(Duration::from_secs(10)),
        failure_threshold: 3,
        initial_startup_delay: inventory
            .child_initial_startup_delay
            .unwrap_or(Duration::from_secs(5)),
        restart_interval: inventory
            .child_restart_interval
            .unwrap_or(Duration::from_secs(1)),
        termination_budget: config.behavior.child_termination_timeout,
        health_probe_timeout: inventory
            .child_healthy_timeout
            .unwrap_or(Duration::from_secs(3)),
    }
}

async fn run(config: Config, options: RunOptions) -> ExitCode {
    let state = Arc::new(HealthState::new(config.offline.max_stale));

    let (signal_tx, signal_rx) = watch::channel(false);
    tokio::spawn(async move {
        wait_for_termination().await;
        let _ = signal_tx.send(true);
    });

    // Port 7001 opens first and answers /health from process start (R1),
    // including during cold start. /health/detail is guarded by the
    // edge-auth bearer verifier over the configured Nexus PDP API key
    // (R5); /health and /health/ready need no authentication (CONTRACT §6).
    let detail_verifier = wiring::bearer_verifier(&config);
    let health_addr = SocketAddr::from(([0, 0, 0, 0], config.storage.health_port));
    let health_listener = match TcpListener::bind(health_addr).await {
        Ok(listener) => listener,
        Err(err) => {
            tracing::error!("failed to bind the health port {health_addr}: {err}");
            return ExitCode::from(1);
        }
    };
    let (health_close_tx, mut health_close_rx) = watch::channel(false);
    let health_state = Arc::clone(&state);
    let mut health_task = tokio::spawn(async move {
        if let Err(err) = axum::serve(
            health_listener,
            health_router(health_state, Some(detail_verifier)),
        )
            .with_graceful_shutdown(async move {
                let _ = health_close_rx.changed().await;
            })
            .await
        {
            tracing::error!("health server exited with error: {err}");
        }
    });

    // The supervised children. The development flag skips the spawn and
    // stands in the hub-dependent pipeline components so the wiring runs
    // without a control plane (IMAGE-FOOTPRINT §6.7); the embedded-db,
    // query-loopback, and bundle-server components are never faked and come
    // up only when their implementations run.
    let mut supervisor = None;
    if options.dev_fake_data_plane {
        Supervisor::fake_healthy(&state);
        for component in [
            Component::HubLink,
            Component::WalMirror,
            Component::KvSource,
            Component::PolicyFilesSource,
            Component::PolicyDataSource,
        ] {
            state.set_component(component, ComponentStatus::Up);
        }
    } else {
        let specs = vec![ChildSpec::opa(&config), ChildSpec::nats(&config)];
        supervisor = Some(Supervisor::start(
            Arc::clone(&state),
            specs,
            supervisor_options(&config),
        ));
    }

    // Port 7000 opens only after the first ready report (R2); before that,
    // connections are refused. A termination signal during cold start
    // follows the same shutdown order without ever opening the port.
    tokio::select! {
        () = signal_wait(signal_rx.clone()) => {
            return cold_start_shutdown(&state, &mut supervisor, health_close_tx, &mut health_task)
                .await;
        }
        () = wait_for_first_ready(&state) => {}
    }

    let public_addr = SocketAddr::from(([0, 0, 0, 0], config.storage.public_port));
    let public_listener = match TcpListener::bind(public_addr).await {
        Ok(listener) => listener,
        Err(err) => {
            tracing::error!("failed to bind the public port {public_addr}: {err}");
            return cold_start_shutdown(
                &state,
                &mut supervisor,
                health_close_tx,
                &mut health_task,
            )
            .await;
        }
    };
    let (public_close_tx, mut public_close_rx) = watch::channel(false);
    let public_state = Arc::clone(&state);
    let mut public_task = tokio::spawn(async move {
        if let Err(err) = axum::serve(public_listener, public_health_router(public_state))
            .with_graceful_shutdown(async move {
                let _ = public_close_rx.changed().await;
            })
            .await
        {
            tracing::error!("public server exited with error: {err}");
        }
    });
    tracing::info!(
        public_port = config.storage.public_port,
        "the public port is open after the first ready report"
    );

    // The decision endpoints and the forwarding routes land with their
    // crates; their router mounts here, and the auth layer reports served
    // decisions into the health state for the serving-stale tolerance.

    signal_wait(signal_rx).await;

    // ADR-008: stop accepting on 7000, drain, close 7000, terminate the
    // children within the budget, close 7001 last.
    state.set_shutting_down();
    let _ = public_close_tx.send(true);
    if tokio::time::timeout(config.behavior.drain_timeout, &mut public_task)
        .await
        .is_err()
    {
        tracing::warn!(
            budget_secs = config.behavior.drain_timeout.as_secs(),
            "in-flight requests exceeded the drain budget"
        );
        public_task.abort();
    }
    if let Some(supervisor) = supervisor.as_mut() {
        supervisor.terminate().await;
    }
    let _ = health_close_tx.send(true);
    if tokio::time::timeout(Duration::from_secs(5), &mut health_task)
        .await
        .is_err()
    {
        health_task.abort();
    }

    ExitCode::SUCCESS
}

async fn cold_start_shutdown(
    state: &HealthState,
    supervisor: &mut Option<Supervisor>,
    health_close_tx: watch::Sender<bool>,
    health_task: &mut tokio::task::JoinHandle<()>,
) -> ExitCode {
    state.set_shutting_down();
    if let Some(supervisor) = supervisor.as_mut() {
        supervisor.terminate().await;
    }
    let _ = health_close_tx.send(true);
    if tokio::time::timeout(Duration::from_secs(5), &mut *health_task)
        .await
        .is_err()
    {
        health_task.abort();
    }
    ExitCode::SUCCESS
}

async fn wait_for_first_ready(state: &HealthState) {
    loop {
        if state.readiness().ready {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn signal_wait(mut rx: watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn wait_for_termination() {
    #[cfg(unix)]
    {
        let Ok(mut term) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        else {
            let _ = tokio::signal::ctrl_c().await;
            return;
        };
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn the_binary_accepts_run_with_the_development_flag() {
        let options = parse_args(args(&["run"]).into_iter()).unwrap();
        assert!(!options.dev_fake_data_plane);
        let options = parse_args(args(&["run", "--dev-fake-data-plane"]).into_iter()).unwrap();
        assert!(options.dev_fake_data_plane);
    }

    #[test]
    fn the_binary_rejects_unknown_subcommands_and_arguments() {
        assert!(parse_args(args(&[]).into_iter()).is_err());
        assert!(parse_args(args(&["serve"]).into_iter()).is_err());
        assert!(parse_args(args(&["run", "--fake-data-plane"]).into_iter()).is_err());
        assert!(parse_args(args(&["run", "extra"]).into_iter()).is_err());
    }
}
