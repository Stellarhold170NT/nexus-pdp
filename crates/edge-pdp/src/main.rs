//! The product binary: `edge-pdp run [--dev-fake-data-plane]`.
//!
//! The binary carries wiring only — configuration, the supervised children,
//! the health surfaces, and the fixed startup and shutdown order (ADR-008).
//! Every behavior lives in the library crates.

// The wiring tests assert exact outcomes and panic on any other, so `unwrap`
// is the honest expression there; the workspace deny on `unwrap_used`
// targets the production paths above, not test assertions.
#![cfg_attr(test, allow(clippy::unwrap_used))]

use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use edge_config::{Config, ConfigError};
use edge_health::{Component, ComponentStatus, HealthState};
use edge_health::health_router;
use edge_supervisor::{ChildSpec, Supervisor, SupervisorOptions};
use edge_sync::GateSet;
use tokio::net::TcpListener;
use tokio::sync::watch;

mod loopback;
mod storage;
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
    let (health_close_tx, mut health_task) = match spawn_health_server(&state, &config).await {
        Ok((close_tx, task)) => (close_tx, task),
        Err(err) => {
            tracing::error!(
                health_port = config.storage.health_port,
                "failed to bind the health port: {err}"
            );
            return ExitCode::from(1);
        }
    };

    // The embedded database opens before the supervised children: it is
    // the persisted layer every other component stands on, and a failed
    // open is fatal — the store refuses to serve a partial data set
    // (CONTRACT §8), so the process shuts the health port back down and
    // exits with code 1 instead of serving without its database.
    let (store, heartbeat) = match storage::boot_store(&config, &state, signal_rx.clone()).await
    {
        Ok((store, heartbeat)) => (Arc::new(store), heartbeat),
        Err(err) => {
            tracing::error!(
                db_path = %config.storage.db_path.display(),
                "the embedded database failed to open: {err}"
            );
            state.set_shutting_down();
            shutdown_health(&health_close_tx, &mut health_task).await;
            return ExitCode::from(1);
        }
    };

    // The loopback servers behind OPA: the query loopback reads the
    // embedded database that just opened, and the bundle loopback serves
    // OPA its bundle (ARCH-BLUEPRINT §3). Both bind loopback only
    // (CONTRACT §1); a failed bind is fatal — OPA can reach neither its
    // data plane nor its bundle plane — so the close path runs and the
    // process exits with code 1 instead of serving without them.
    let loopbacks = match loopback::boot(&config, &state, Arc::clone(&store)).await {
        Ok(loopbacks) => {
            tracing::info!(
                query = %loopbacks.query_addr,
                bundle = %loopbacks.bundle_addr,
                "the loopback servers behind OPA are serving"
            );
            loopbacks
        }
        Err(err) => {
            tracing::error!("failed to bind the loopback servers: {err}");
            state.set_shutting_down();
            shutdown_storage(Arc::clone(&store), heartbeat).await;
            shutdown_health(&health_close_tx, &mut health_task).await;
            return ExitCode::from(1);
        }
    };

    // The supervised children. The development flag skips the spawn and
    // stands in the hub-dependent pipeline components so the wiring runs
    // without a control plane (IMAGE-FOOTPRINT §6.7); the embedded-db,
    // query-loopback, and bundle-server components are never faked — the
    // embedded database and the two loopback servers above run for real
    // in both modes.
    //
    // The real mode establishes the identity first (CONTRACT §7.3): the
    // bootstrap bundle inside `PDP_API_KEY` decides the leaf credentials
    // and the signup. A bundle that fails validation is a configuration
    // error — the reference refuses the boot with exit code 1. The leaf
    // credentials and the leafnodes config ride the runtime directory
    // (CONTRACT §5.2) and reach the nats child through `--config`
    // appended at this wiring site: the sync path owns the leaf
    // credentials (edge-supervisor spec.rs).
    let (hub_supervisor, hub_task, gate_rx, stop_rx) =
        match boot_hub_side(&config, &state, Arc::clone(&store), options.dev_fake_data_plane).await
        {
            Ok(handles) => handles,
            Err(err) => {
                tracing::error!("configuration error: establish identity: {err}");
                state.set_shutting_down();
                shutdown_storage(Arc::clone(&store), heartbeat).await;
                shutdown_health(&health_close_tx, &mut health_task).await;
                return ExitCode::from(1);
            }
        };

    // The close-path handles: everything the ADR-008 shutdown order
    // drives once the cold start ends. Bundled as one unit so the close
    // path is a single parameter instead of a loose handle list.
    let handles = ClosePathHandles {
        store,
        heartbeat,
        loopbacks,
        supervisor: hub_supervisor,
        hub_task,
        health_close_tx,
        health_task,
    };

    // Port 7000 opens only once every gating component this binary wires —
    // the supervised children, the hub-dependent sync-path components, the
    // embedded database, and the two loopback servers behind OPA — reports
    // up; before that, connections are refused. An offline serve (the hub
    // unreachable, the volume qualified, CONTRACT §7.3) drops the
    // hub-dependent components from the gate. A termination signal during
    // cold start follows the same shutdown order without ever opening the
    // port, a hub stop (the serve cap, CONTRACT §7.4) and a start whose
    // gate never opens exit with code 1 at the startup readiness deadline
    // (CONTRACT §7.3).
    let readiness_deadline = boot_readiness_deadline(&config);
    match wait_for_cold_start(
        &state,
        signal_rx.clone(),
        stop_rx.clone(),
        gate_rx,
        readiness_deadline,
    )
    .await
    {
        ColdStart::Terminated => {
            return cold_start_shutdown(&state, handles, ExitCode::SUCCESS).await;
        }
        ColdStart::HubStopped => {
            return cold_start_shutdown(&state, handles, ExitCode::from(1)).await;
        }
        ColdStart::DeadlineElapsed => {
            tracing::error!(
                deadline_secs = readiness_deadline.as_secs(),
                "the startup readiness deadline elapsed without the cold-start gate opening"
            );
            return cold_start_shutdown(&state, handles, ExitCode::from(1)).await;
        }
        ColdStart::Ready => {}
    }

    serve_public(state, &config, signal_rx, stop_rx, handles).await
}

/// Boots the hub-dependent path in real mode: the identity bundle, the
/// leaf-link wiring of the nats child, and the pipeline task (CONTRACT
/// §7.3). Returns the pipeline task with the watch surfaces the
/// cold-start gate and the serve loop consume. Errors here are
/// configuration errors: the boot is refused before any child runs.
async fn boot_hub(
    config: &Config,
    state: &Arc<HealthState>,
    store: Arc<edge_store::EdgeStore>,
) -> Result<
    (
        Supervisor,
        tokio::task::JoinHandle<()>,
        watch::Receiver<GateSet>,
        watch::Receiver<bool>,
    ),
    String,
> {
    let api_key = config.credentials.api_key.as_ref().ok_or_else(|| {
        "the real data plane requires the PDP_API_KEY bootstrap bundle".to_string()
    })?;
    let bundle = edge_sync::BootstrapCredsBundle::decode(api_key.expose())
        .map_err(|e| e.to_string())?;
    let environment = bundle.env_hex().map_err(|e| e.to_string())?;
    tracing::info!(
        environment = %environment,
        hub = %bundle.nats_url,
        "the bootstrap bundle establishes the served identity"
    );

    // The leaf credentials and the leafnodes config ride the runtime
    // directory; the config file names the creds path only, so no
    // credential material lands in the child's arguments (CONTRACT §5.2).
    let creds_path = edge_sync::write_leaf_creds(&config.storage.runtime_dir, &bundle)
        .map_err(|e| e.to_string())?;
    let leaf_config_path =
        edge_sync::write_leaf_config(&config.storage.runtime_dir, &bundle, &creds_path)
            .map_err(|e| e.to_string())?;

    // The served-generation state the offline verdict compares the ACTIVE
    // marker against (CONTRACT §7.3): the store just opened, so this is
    // what the volume actually serves.
    let served = match (
        edge_store::markers::read_active(&config.storage.db_path),
        store.generation().await,
        store.covered_through().await,
    ) {
        (Ok(Some(active)), Some(generation), covered_through) => {
            Some(edge_sync::ServedState {
                generation,
                marker_position: active.position,
                covered_through: covered_through.unwrap_or(0),
            })
        }
        _ => None,
    };
    let fresh_at_millis = edge_store::markers::read_fresh(&config.storage.db_path)
        .map_err(|e| e.to_string())?
        .map(|fresh| fresh.at_millis);

    let pipeline_config = edge_sync::HubPipelineConfig {
        bundle,
        backend_url: config.credentials.backend_url.clone(),
        monitor_port: config.storage.nats_monitor_port,
        leafz_poll: config
            .inventory
            .leafz_poll
            .filter(|poll| !poll.is_zero())
            .unwrap_or(edge_sync::DEFAULT_LEAFZ_POLL),
        data_dir: config.storage.data_dir.clone(),
        signup_max_age: config.offline.signup_record_max_age,
        max_stale: config.offline.max_stale,
        served,
        fresh_at_millis,
    };

    // The nats child receives the leafnodes config through `--config`
    // appended at this wiring site (the sync path owns the leaf link,
    // edge-supervisor spec.rs); the CLI flags the spec carries keep
    // precedence over the config file for the ports.
    let mut nats_spec = ChildSpec::nats(config);
    nats_spec.args.push("--config".to_string());
    nats_spec
        .args
        .push(leaf_config_path.display().to_string());
    let specs = vec![ChildSpec::opa(config), nats_spec];
    let supervisor = Supervisor::start(Arc::clone(state), specs, supervisor_options(config));

    // The pipeline: signup once, then the leafz poll loop (CONTRACT
    // §7.3). The reporter maps onto the health state, the gate watch, and
    // the stop signal (the serve cap, CONTRACT §7.4).
    let (gate_tx, gate_rx) = watch::channel(GateSet::Online);
    let (stop_tx, stop_rx) = watch::channel(false);
    let reporter = HubHealthReporter {
        state: Arc::clone(state),
        gate_tx,
        stop_tx,
        fresh_anchor: fresh_at_millis,
    };
    let task = tokio::spawn(async move {
        if let Err(err) = edge_sync::run_pipeline(&pipeline_config, &reporter).await {
            tracing::error!("the hub pipeline stopped: {err}");
        }
    });
    Ok((supervisor, task, gate_rx, stop_rx))
}

/// The supervised children: the development flag skips the spawn and
/// stands in the hub-dependent pipeline components so the wiring runs
/// without a control plane (IMAGE-FOOTPRINT §6.7); the embedded-db,
/// query-loopback, and bundle-server components are never faked — the
/// embedded database and the two loopback servers run for real in both
/// modes.
///
/// The real mode establishes the identity first (CONTRACT §7.3): the
/// bootstrap bundle inside `PDP_API_KEY` decides the leaf credentials
/// and the signup. A bundle that fails validation is a configuration
/// error — the reference refuses the boot with exit code 1. The leaf
/// credentials and the leafnodes config ride the runtime directory
/// (CONTRACT §5.2) and reach the nats child through `--config`
/// appended at the wiring site: the sync path owns the leaf
/// credentials (edge-supervisor spec.rs).
///
/// # Errors
/// Returns the identity-establishment error of [`boot_hub`] for the
/// caller's fatal close path.
async fn boot_hub_side(
    config: &Config,
    state: &Arc<HealthState>,
    store: Arc<edge_store::EdgeStore>,
    dev_fake_data_plane: bool,
) -> Result<
    (
        Option<Supervisor>,
        Option<tokio::task::JoinHandle<()>>,
        watch::Receiver<GateSet>,
        watch::Receiver<bool>,
    ),
    String,
> {
    if dev_fake_data_plane {
        Supervisor::fake_healthy(state);
        for component in edge_sync::HUB_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        Ok((
            None,
            None,
            watch::channel(GateSet::Offline).1,
            watch::channel(false).1,
        ))
    } else {
        boot_hub(config, state, store)
            .await
            .map(|(supervisor, task, gate_rx, stop_rx)| {
                (Some(supervisor), Some(task), gate_rx, stop_rx)
            })
    }
}

/// The pipeline reporter: component statuses onto the health state, the
/// gate set onto the cold-start gate, and a stop reason onto the ADR-008
/// shutdown signal (CONTRACT §7.3, §7.4).
struct HubHealthReporter {
    state: Arc<HealthState>,
    gate_tx: watch::Sender<GateSet>,
    stop_tx: watch::Sender<bool>,
    /// The `FRESH` time of the served data (CONTRACT §7.3): an offline
    /// start's stale episode begins there, not at the boot moment.
    fresh_anchor: Option<i64>,
}

/// The wall-clock moment `millis` since the Unix epoch names.
fn unix_millis_to_system_time(millis: i64) -> std::time::SystemTime {
    let Ok(millis) = u64::try_from(millis.max(0)) else {
        return std::time::UNIX_EPOCH;
    };
    std::time::UNIX_EPOCH + Duration::from_millis(millis)
}

impl edge_sync::HubReporter for HubHealthReporter {
    fn report(&self, component: Component, status: ComponentStatus) {
        self.state.set_component(component, status);
    }

    fn gate(&self, gate: GateSet) {
        match gate {
            GateSet::Offline => {
                // The offline serve is stale from the `FRESH` time of the
                // served data (CONTRACT §7.1: an offline start's episode
                // begins there), and the hub link reads down with
                // `"local_only": true` in `/health/detail` (CONTRACT
                // §7.3).
                match self.fresh_anchor {
                    Some(millis) => {
                        self.state.begin_stale_episode_at(unix_millis_to_system_time(millis));
                    }
                    None => self.state.begin_stale_episode(),
                }
                self.state.set_hub_local_only(true);
            }
            GateSet::Online => {
                // Back online: the stale episode ends (CONTRACT §7.5: INFO
                // "no longer serving stale" territory); a later link loss
                // reopens it through the component transition.
                self.state.end_stale_episode();
                self.state.set_hub_local_only(false);
            }
        }
        let _ = self.gate_tx.send(gate);
    }

    fn stop(&self, reason: &str) {
        tracing::error!("{reason}");
        let _ = self.stop_tx.send(true);
    }
}

/// Binds the health port 7001 and serves it until the close signal fires.
/// The port answers from process start (R1); a bind failure is fatal and
/// exits with code 1 before any child runs.
async fn spawn_health_server(
    state: &Arc<HealthState>,
    config: &Config,
) -> Result<(watch::Sender<bool>, tokio::task::JoinHandle<()>), std::io::Error> {
    let (health_close_tx, mut health_close_rx) = watch::channel(false);
    let detail_verifier = wiring::bearer_verifier(config);
    let health_addr = SocketAddr::from(([0, 0, 0, 0], config.storage.health_port));
    let listener = TcpListener::bind(health_addr).await?;
    let health_state = Arc::clone(state);
    let task = tokio::spawn(async move {
        if let Err(err) =
            axum::serve(listener, health_router(health_state, Some(detail_verifier)))
                .with_graceful_shutdown(async move {
                    let _ = health_close_rx.changed().await;
                })
                .await
        {
            tracing::error!("health server exited with error: {err}");
        }
    });
    Ok((health_close_tx, task))
}

/// The close-path handles the binary drives through the ADR-008 shutdown
/// order: the embedded database and its heartbeat task, the loopback
/// servers behind OPA, the supervised children, and the health port close
/// signal and server task. Passing them as one unit keeps every close
/// site in the fixed order.
struct ClosePathHandles {
    store: Arc<edge_store::EdgeStore>,
    heartbeat: tokio::task::JoinHandle<()>,
    loopbacks: loopback::LoopbackHandles,
    supervisor: Option<Supervisor>,
    /// The hub pipeline task; aborted with the close path (ADR-008: the
    /// sync path stops with the serving surface).
    hub_task: Option<tokio::task::JoinHandle<()>>,
    health_close_tx: watch::Sender<bool>,
    health_task: tokio::task::JoinHandle<()>,
}

/// Serves the decision surface on port 7000 until the termination signal,
/// then runs the ADR-008 shutdown order: stop accepting on 7000, drain,
/// close 7000, terminate the children within the budget, close the
/// loopback servers behind OPA, stop the store heartbeat and close the
/// embedded database, close 7001 last.
async fn serve_public(
    state: Arc<HealthState>,
    config: &Config,
    signal_rx: watch::Receiver<bool>,
    stop_rx: watch::Receiver<bool>,
    mut handles: ClosePathHandles,
) -> ExitCode {
    let public_addr = SocketAddr::from(([0, 0, 0, 0], config.storage.public_port));
    let public_listener = match TcpListener::bind(public_addr).await {
        Ok(listener) => listener,
        Err(err) => {
            tracing::error!("failed to bind the public port {public_addr}: {err}");
            return cold_start_shutdown(&state, handles, ExitCode::from(1)).await;
        }
    };
    let (public_close_tx, mut public_close_rx) = watch::channel(false);
    let public_router = wiring::public_router(Arc::clone(&state), config);
    let mut public_task = tokio::spawn(async move {
        if let Err(err) = axum::serve(public_listener, public_router)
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
        "the public port is open after the supervised children report up"
    );

    // The forwarding routes mount here once the forward client lands with
    // its crate; served decisions report into the health state for the
    // serving-stale tolerance.

    // The serve loop ends on the termination signal or on a hub stop (the
    // offline serve cap, CONTRACT §7.4): the hub stop runs the same
    // ADR-008 order and exits with code 1.
    let exit = tokio::select! {
        () = signal_wait(signal_rx) => ExitCode::SUCCESS,
        () = stop_wait(stop_rx) => ExitCode::from(1),
    };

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
    if let Some(supervisor) = handles.supervisor.as_mut() {
        supervisor.terminate().await;
    }
    handles.loopbacks.close().await;
    if let Some(task) = handles.hub_task {
        task.abort();
    }
    shutdown_storage(handles.store, handles.heartbeat).await;
    shutdown_health(&handles.health_close_tx, &mut handles.health_task).await;

    exit
}

/// Closes the storage layer inside the ADR-008 shutdown order: the
/// heartbeat task stops first so no write races the engine close, then
/// the store drops — which closes the engine once the loopback servers
/// that read it have already released their shares — and its engine
/// flushes and closes.
async fn shutdown_storage(store: Arc<edge_store::EdgeStore>, heartbeat: tokio::task::JoinHandle<()>) {
    heartbeat.abort();
    let _ = heartbeat.await;
    drop(store);
}

/// Closes port 7001, the last step of the ADR-008 shutdown order: the
/// close signal goes out and the health server gets the close budget to
/// finish before a straggler is dropped.
async fn shutdown_health(close_tx: &watch::Sender<bool>, task: &mut tokio::task::JoinHandle<()>) {
    let _ = close_tx.send(true);
    if tokio::time::timeout(Duration::from_secs(5), &mut *task)
        .await
        .is_err()
    {
        task.abort();
    }
}

async fn cold_start_shutdown(
    state: &HealthState,
    mut handles: ClosePathHandles,
    exit: ExitCode,
) -> ExitCode {
    state.set_shutting_down();
    if let Some(supervisor) = handles.supervisor.as_mut() {
        supervisor.terminate().await;
    }
    handles.loopbacks.close().await;
    if let Some(task) = handles.hub_task {
        task.abort();
    }
    shutdown_storage(handles.store, handles.heartbeat).await;
    shutdown_health(&handles.health_close_tx, &mut handles.health_task).await;
    exit
}

/// The startup readiness deadline (CONTRACT §7.3):
/// `EDGE_BOOT_READINESS_DEADLINE_SECS`, 120 seconds by default. A start
/// whose supervised children never come up shuts down in the ADR-008 order
/// and exits with code 1 instead of waiting forever.
fn boot_readiness_deadline(config: &Config) -> Duration {
    config
        .inventory
        .boot_readiness_deadline
        .unwrap_or(Duration::from_secs(
            edge_config::DEFAULT_BOOT_READINESS_DEADLINE_SECS,
        ))
}

/// How the cold start ended.
///
/// The gating components the cold-start gate waits for follow the hub
/// pipeline's gate set (CONTRACT §7.3): all ten in an online start, the
/// five local components in an offline serve (edge-sync
/// `GATING_COMPONENTS`/`LOCAL_COMPONENTS`).
enum ColdStart {
    /// Every gated component reports up: port 7000 may open.
    Ready,
    /// A termination signal arrived before the gate opened.
    Terminated,
    /// The hub pipeline requested the stop (the offline serve cap,
    /// CONTRACT §7.4): exit with code 1.
    HubStopped,
    /// The startup readiness deadline elapsed without the gate opening
    /// (CONTRACT §7.3): exit with code 1.
    DeadlineElapsed,
}

/// Waits for the cold-start gate to open, a termination signal, a hub
/// stop, or the startup readiness deadline, whichever comes first.
async fn wait_for_cold_start(
    state: &HealthState,
    signal_rx: watch::Receiver<bool>,
    stop_rx: watch::Receiver<bool>,
    gate_rx: watch::Receiver<GateSet>,
    deadline: Duration,
) -> ColdStart {
    tokio::select! {
        () = signal_wait(signal_rx) => ColdStart::Terminated,
        () = stop_wait(stop_rx) => ColdStart::HubStopped,
        up = wait_for_gate(state, gate_rx, deadline) => {
            if up { ColdStart::Ready } else { ColdStart::DeadlineElapsed }
        }
    }
}

async fn stop_wait(mut rx: watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            // The sender went away without a stop: never stop on that.
            std::future::pending::<()>().await;
        }
    }
}

/// Whether every component of the current gate set reports up.
fn cold_start_gate_open(state: &HealthState, gate: GateSet) -> bool {
    let report = state.health_report();
    gate.components().iter().all(|component| {
        report
            .components
            .iter()
            .any(|c| c.name == component.name() && c.status == ComponentStatus::Up)
    })
}

/// Waits for the cold-start gate to open, answering `false` at the
/// deadline. The gate set follows the pipeline: an offline serve drops
/// the hub-dependent components from the gate (CONTRACT §7.3).
async fn wait_for_gate(
    state: &HealthState,
    mut gate_rx: watch::Receiver<GateSet>,
    deadline: Duration,
) -> bool {
    let expires = tokio::time::sleep(deadline);
    tokio::pin!(expires);
    loop {
        if cold_start_gate_open(state, gate_rx.borrow().clone()) {
            return true;
        }
        tokio::select! {
            () = &mut expires => return false,
            _ = gate_rx.changed() => {}
            () = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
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
    use edge_sync::HubReporter as _;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().copied().map(str::to_string).collect()
    }

    fn config(vars: &[(&str, &str)]) -> Config {
        let mut env = edge_config::EnvMap::default();
        env.0.insert("PDP_API_KEY".to_string(), "k".to_string());
        for (name, value) in vars {
            env.0.insert((*name).to_string(), (*value).to_string());
        }
        Config::load(&mut env, || Some(8 * 1024 * 1024 * 1024)).unwrap()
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

    #[test]
    fn the_readiness_deadline_defaults_to_the_documented_120_seconds() {
        let deadline = boot_readiness_deadline(&config(&[]));
        assert_eq!(deadline, Duration::from_mins(2));
    }

    #[test]
    fn the_readiness_deadline_follows_the_environment_variable() {
        let deadline = boot_readiness_deadline(&config(&[("EDGE_BOOT_READINESS_DEADLINE_SECS", "7")]));
        assert_eq!(deadline, Duration::from_secs(7));
    }

    #[test]
    fn the_wiring_ports_follow_the_image_baked_defaults() {
        let config = config(&[]);
        assert_eq!(config.storage.public_port, 7000);
        assert_eq!(config.storage.health_port, 7001);
        assert_eq!(config.storage.query_port, 7002);
        assert_eq!(config.storage.bundle_port, 7003);
        assert_eq!(config.storage.opa_port, 8181);
        assert_eq!(config.storage.nats_client_port, 4222);
        assert_eq!(config.storage.nats_monitor_port, 8222);
    }

    #[test]
    fn the_supervised_children_are_opa_and_the_nats_leaf_on_loopback() {
        let config = config(&[]);
        let specs = [ChildSpec::opa(&config), ChildSpec::nats(&config)];
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].component, Component::Opa);
        assert!(specs[0].args.contains(&"--server".to_string()));
        assert!(specs[0]
            .args
            .windows(2)
            .any(|pair| pair[0] == "--addr" && pair[1] == "127.0.0.1:8181"));
        assert_eq!(specs[1].component, Component::NatsLeaf);
        assert!(specs[1]
            .args
            .windows(2)
            .any(|pair| pair[0] == "--addr" && pair[1] == "127.0.0.1"));
        assert!(specs[1]
            .args
            .windows(2)
            .any(|pair| pair[0] == "--port" && pair[1] == "4222"));
        assert!(specs[1]
            .args
            .windows(2)
            .any(|pair| pair[0] == "--http_port" && pair[1] == "8222"));
    }

    #[test]
    fn the_nats_leaf_carries_the_configured_creds_file() {
        let config = config(&[("EDGE_NATS_CREDS_FILE", "/run/secrets/nats-permit.json")]);
        let spec = ChildSpec::nats(&config);
        assert!(spec
            .args
            .windows(2)
            .any(|pair| pair[0] == "--creds" && pair[1] == "/run/secrets/nats-permit.json"));
    }

    #[test]
    fn the_supervisor_options_follow_the_documented_defaults() {
        let options = supervisor_options(&config(&[]));
        assert_eq!(options.health_interval, Duration::from_secs(10));
        assert_eq!(options.initial_startup_delay, Duration::from_secs(5));
        assert_eq!(options.restart_interval, Duration::from_secs(1));
        assert_eq!(options.health_probe_timeout, Duration::from_secs(3));
        assert_eq!(options.termination_budget, Duration::from_secs(30));
        assert_eq!(options.failure_threshold, 3);
    }

    #[test]
    fn the_supervisor_options_follow_the_child_environment_variables() {
        let options = supervisor_options(&config(&[
            ("EDGE_CHILD_HEALTH_INTERVAL_SECS", "13"),
            ("EDGE_CHILD_INITIAL_STARTUP_DELAY_SECS", "2"),
            ("EDGE_CHILD_RESTART_INTERVAL_SECS", "4"),
            ("EDGE_CHILD_HEALTHY_TIMEOUT_SECS", "9"),
            ("EDGE_CHILD_TERMINATION_TIMEOUT_SECS", "21"),
        ]));
        assert_eq!(options.health_interval, Duration::from_secs(13));
        assert_eq!(options.initial_startup_delay, Duration::from_secs(2));
        assert_eq!(options.restart_interval, Duration::from_secs(4));
        assert_eq!(options.health_probe_timeout, Duration::from_secs(9));
        assert_eq!(options.termination_budget, Duration::from_secs(21));
    }

    #[tokio::test]
    async fn the_cold_start_wait_reports_terminated_when_the_signal_arrives() {
        let state = HealthState::new(None);
        let (signal_tx, signal_rx) = watch::channel(false);
        let _ = signal_tx.send(true);
        assert!(matches!(
            wait_for_cold_start(
                &state,
                signal_rx,
                watch::channel(false).1,
                watch::channel(GateSet::Online).1,
                Duration::from_secs(5)
            )
            .await,
            ColdStart::Terminated
        ));
    }

    #[tokio::test]
    async fn the_cold_start_wait_reports_the_deadline_when_never_ready() {
        let state = HealthState::new(None);
        assert!(matches!(
            wait_for_cold_start(
                &state,
                watch::channel(false).1,
                watch::channel(false).1,
                watch::channel(GateSet::Online).1,
                Duration::from_millis(50)
            )
            .await,
            ColdStart::DeadlineElapsed
        ));
    }

    #[tokio::test]
    async fn the_cold_start_wait_reports_a_hub_stop_with_code_one_semantics() {
        let state = HealthState::new(None);
        let (stop_tx, stop_rx) = watch::channel(false);
        let _ = stop_tx.send(true);
        assert!(matches!(
            wait_for_cold_start(
                &state,
                watch::channel(false).1,
                stop_rx,
                watch::channel(GateSet::Online).1,
                Duration::from_secs(5)
            )
            .await,
            ColdStart::HubStopped
        ));
    }

    #[tokio::test]
    async fn the_online_gate_opens_only_when_all_ten_components_report_up() {
        let state = HealthState::new(None);
        // The five local components alone do not open the online gate.
        for component in edge_sync::LOCAL_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Online).1,
            Duration::from_millis(80)
        )
        .await);
        // The five hub-dependent components complete it.
        for component in edge_sync::HUB_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        assert!(wait_for_gate(
            &state,
            watch::channel(GateSet::Online).1,
            Duration::from_secs(5)
        )
        .await);
    }

    #[tokio::test]
    async fn the_offline_gate_opens_on_the_local_components_and_follows_the_pipeline_gate_set() {
        let state = HealthState::new(None);
        for component in edge_sync::LOCAL_COMPONENTS {
            state.set_component(component, ComponentStatus::Up);
        }
        let (gate_tx, gate_rx) = watch::channel(GateSet::Online);
        // The online gate stays closed while the hub components are down.
        assert!(!wait_for_gate(
            &state,
            gate_rx.clone(),
            Duration::from_millis(80)
        )
        .await);
        // The pipeline drops to the offline gate set: the same local five
        // now open the gate (CONTRACT §7.3).
        let _ = gate_tx.send(GateSet::Offline);
        assert!(wait_for_gate(
            &state,
            gate_rx,
            Duration::from_secs(5)
        )
        .await);
    }

    #[tokio::test]
    async fn the_cold_start_gate_stays_closed_until_every_supervised_child_is_up() {
        let state = HealthState::new(None);
        state.set_component(Component::Opa, ComponentStatus::Up);
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Offline).1,
            Duration::from_millis(50)
        )
        .await);
    }

    #[tokio::test]
    async fn the_cold_start_gate_stays_closed_while_the_store_is_down() {
        let state = HealthState::new(None);
        state.set_component(Component::Opa, ComponentStatus::Up);
        state.set_component(Component::NatsLeaf, ComponentStatus::Up);
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Offline).1,
            Duration::from_millis(50)
        )
        .await);
    }

    #[tokio::test]
    async fn the_cold_start_gate_stays_closed_while_a_loopback_server_is_missing() {
        let state = HealthState::new(None);
        for component in [
            Component::Opa,
            Component::NatsLeaf,
            Component::EmbeddedDb,
            Component::QueryLoopback,
        ] {
            state.set_component(component, ComponentStatus::Up);
        }
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Offline).1,
            Duration::from_millis(50)
        )
        .await);
    }

    #[tokio::test]
    async fn the_cold_start_gate_answers_false_at_the_deadline() {
        let state = HealthState::new(None);
        assert!(!wait_for_gate(
            &state,
            watch::channel(GateSet::Online).1,
            Duration::from_millis(50)
        )
        .await);
    }

    #[tokio::test]
    async fn the_hub_reporter_maps_onto_the_health_state_the_gate_and_the_stop_signal() {
        let state = Arc::new(HealthState::new(None));
        let (gate_tx, mut gate_rx) = watch::channel(GateSet::Online);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        // The served data went FRESH 90 seconds before this boot.
        let fresh = std::time::SystemTime::now() - Duration::from_secs(90);
        let fresh_millis = fresh
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        let reporter = HubHealthReporter {
            state: Arc::clone(&state),
            gate_tx,
            stop_tx,
            fresh_anchor: Some(fresh_millis),
        };
        reporter.report(Component::HubLink, ComponentStatus::Up);
        assert_eq!(
            state
                .health_report()
                .components
                .iter()
                .find(|c| c.name == Component::HubLink.name())
                .map(|c| c.status),
            Some(ComponentStatus::Up)
        );
        reporter.report(Component::HubLink, ComponentStatus::Down);
        reporter.gate(GateSet::Offline);
        assert!(matches!(
            gate_rx.borrow_and_update().clone(),
            GateSet::Offline
        ));
        // The offline gate set anchors the stale episode at the FRESH
        // time (CONTRACT §7.1) and marks the down hub link local-only in
        // the detail (CONTRACT §7.3).
        let detail = state.detail_report();
        assert_eq!(detail.stale_seconds, Some(90));
        let hub = detail
            .components
            .iter()
            .find(|c| c.name == Component::HubLink.name())
            .unwrap();
        assert_eq!(hub.local_only, Some(true));
        // Back online: the episode ends and the marker clears.
        reporter.gate(GateSet::Online);
        let detail = state.detail_report();
        assert!(detail.stale_on.is_none());
        let hub = detail
            .components
            .iter()
            .find(|c| c.name == Component::HubLink.name())
            .unwrap();
        assert_eq!(hub.local_only, None);
        reporter.stop("this edge booted offline and has not caught up with the hub since");
        assert!(*stop_rx.borrow_and_update());
    }
}
