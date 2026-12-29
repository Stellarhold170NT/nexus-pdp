//! Supervision of the OPA and NATS leaf child processes (CONTRACT §1):
//! spawn from the image-baked binary paths, restart a child that exits or
//! fails its health checks, and apply the SIGTERM-to-SIGKILL budget
//! (CONTRACT §5.3).

mod probe;
mod spec;

use std::process::Stdio;
use std::time::Duration;

use edge_health::{ChildDetail, Component, ComponentStatus, HealthState};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

pub use probe::HealthProbe;
pub use spec::ChildSpec;

/// Tunables of the supervision loop; every value comes from an
/// `EDGE_CHILD_*` variable with the loop default documented by the crate
/// that historically owned this loop.
#[derive(Debug, Clone)]
pub struct SupervisorOptions {
    /// `EDGE_CHILD_HEALTH_INTERVAL_SECS`.
    pub health_interval: Duration,
    /// Consecutive failed health checks before a restart.
    pub failure_threshold: u32,
    /// `EDGE_CHILD_INITIAL_STARTUP_DELAY_SECS`.
    pub initial_startup_delay: Duration,
    /// `EDGE_CHILD_RESTART_INTERVAL_SECS`.
    pub restart_interval: Duration,
    /// `EDGE_CHILD_TERMINATION_TIMEOUT_SECS`: the SIGTERM-to-SIGKILL budget.
    pub termination_budget: Duration,
    /// `EDGE_CHILD_HEALTHY_TIMEOUT_SECS`.
    pub health_probe_timeout: Duration,
}

impl Default for SupervisorOptions {
    fn default() -> Self {
        SupervisorOptions {
            health_interval: Duration::from_secs(10),
            failure_threshold: 3,
            initial_startup_delay: Duration::from_secs(5),
            restart_interval: Duration::from_secs(1),
            termination_budget: Duration::from_secs(30),
            health_probe_timeout: Duration::from_secs(3),
        }
    }
}

/// A running supervision tree for the two children.
pub struct Supervisor {
    health: std::sync::Arc<HealthState>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    restart_txs: Vec<mpsc::Sender<()>>,
}

impl Supervisor {
    /// Starts supervising one child per spec; each reports its component
    /// status into the shared health state.
    pub fn start(
        health: std::sync::Arc<HealthState>,
        specs: Vec<ChildSpec>,
        options: SupervisorOptions,
    ) -> Supervisor {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut tasks = Vec::with_capacity(specs.len());
        let mut restart_txs = Vec::with_capacity(specs.len());
        for (spec, shutdown_rx) in specs.into_iter().zip(std::iter::repeat(shutdown_rx.clone())) {
            let (restart_tx, restart_rx) = mpsc::channel::<()>(1);
            restart_txs.push(restart_tx);
            tasks.push(tokio::spawn(supervise(
                spec,
                options.clone(),
                std::sync::Arc::clone(&health),
                shutdown_rx,
                restart_rx,
            )));
        }
        Supervisor {
            health,
            shutdown_tx,
            tasks,
            restart_txs,
        }
    }

    /// Development-only stand-in for real children
    /// (IMAGE-FOOTPRINT §6.7): reports both child components up without
    /// spawning anything. Never used on the offline path.
    pub fn fake_healthy(health: &std::sync::Arc<HealthState>) {
        for component in [Component::Opa, Component::NatsLeaf] {
            health.set_component(component, ComponentStatus::Up);
            health.set_child_detail(component, ChildDetail::default());
        }
    }

    /// Terminates both children: SIGTERM, then SIGKILL past the budget
    /// (CONTRACT §5.3). Runs after port 7000 has closed and before port
    /// 7001 closes (ADR-008).
    pub async fn terminate(&mut self) {
        let _ = self.shutdown_tx.send(true);
        for tx in &self.restart_txs {
            let _ = tx.send(()).await;
        }
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        self.health_report_children_down();
    }

    fn health_report_children_down(&self) {
        for component in [Component::Opa, Component::NatsLeaf] {
            self.health.set_component(component, ComponentStatus::Down);
        }
    }
}

/// How often a started child is asked whether it is ready.
const READY_POLL: Duration = Duration::from_millis(200);

/// Whether a variable configures this process. Such a variable may be a
/// credential (`PDP_API_KEY`) and is kept from the children.
fn is_own_variable(name: &std::ffi::OsStr) -> bool {
    let name = name.to_string_lossy();
    name.starts_with("PDP_") || name.starts_with("EDGE_")
}

/// The command that starts the child of `spec`.
fn command(spec: &ChildSpec) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(&spec.program);
    for (name, _) in std::env::vars_os().filter(|(name, _)| is_own_variable(name)) {
        command.env_remove(name);
    }
    command
        .args(&spec.args)
        .envs(spec.env.iter().map(|(name, value)| (name, value)))
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    command
}

async fn supervise(
    spec: ChildSpec,
    options: SupervisorOptions,
    health: std::sync::Arc<HealthState>,
    mut shutdown_rx: watch::Receiver<bool>,
    mut restart_rx: mpsc::Receiver<()>,
) {
    let mut restarts: u64 = 0;
    let mut last_exit_code: Option<i32> = None;
    loop {
        let mut child = match command(&spec).spawn() {
            Ok(child) => child,
            Err(err) => {
                tracing::error!(
                    child = spec.component.name(),
                    program = %spec.program.display(),
                    "failed to spawn the supervised child: {err}"
                );
                health.set_component(spec.component, ComponentStatus::Down);
                health.set_child_detail(
                    spec.component,
                    ChildDetail {
                        restarts,
                        last_exit_code,
                    },
                );
                if !wait_shutdown_or_restart(&mut shutdown_rx, &mut restart_rx, options.restart_interval).await {
                    return;
                }
                continue;
            }
        };

        restarts = restarts.saturating_add(1);
        let spawned_at = std::time::Instant::now();
        let pid = child.id();
        tracing::info!(
            child = spec.component.name(),
            pid = pid.unwrap_or(0),
            "supervised child started"
        );
        // Down until the child is ready: a restarted policy engine has no
        // policy yet.
        let mut ready = spec.ready.is_none();
        if ready {
            health.set_component(spec.component, ComponentStatus::Up);
        }
        health.set_child_detail(
            spec.component,
            ChildDetail {
                restarts,
                last_exit_code,
            },
        );

        let mut health_checks = tokio::time::interval(options.health_interval);
        health_checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        health_checks.tick().await;
        let mut consecutive_failures: u32 = 0;

        let mut restart_requested = false;
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        kill_within_budget(&mut child, options.termination_budget).await;
                        health.set_component(spec.component, ComponentStatus::Down);
                        return;
                    }
                }
                _ = restart_rx.recv() => {
                    kill_within_budget(&mut child, options.termination_budget).await;
                    restart_requested = true;
                    break;
                }
                status = child.wait() => {
                    last_exit_code = status.ok().and_then(|s| s.code()).or(last_exit_code);
                    tracing::warn!(
                        child = spec.component.name(),
                        exit = last_exit_code.unwrap_or(-1),
                        "supervised child exited"
                    );
                    break;
                }
                () = until_ready(spec.ready.as_ref(), options.health_probe_timeout), if !ready => {
                    ready = true;
                    tracing::info!(child = spec.component.name(), "supervised child is ready");
                    health.set_component(spec.component, ComponentStatus::Up);
                }
                _ = health_checks.tick() => {
                    match spec.probe.as_ref() {
                        None => {}
                        Some(probe) => {
                            if probe.check(options.health_probe_timeout).await.is_ok() {
                                if consecutive_failures > 0 {
                                    tracing::info!(
                                        child = spec.component.name(),
                                        "supervised child health restored"
                                    );
                                }
                                consecutive_failures = 0;
                                if ready {
                                    health.set_component(spec.component, ComponentStatus::Up);
                                }
                            } else if spawned_at.elapsed() < options.initial_startup_delay {
                                // Startup grace (EDGE_CHILD_INITIAL_STARTUP_DELAY_SECS):
                                // a child that is still coming up has no working probe
                                // yet. Counting its failures would kill and respawn it
                                // forever, because every respawn arms the same short
                                // window again.
                                consecutive_failures = 0;
                                health.set_component(spec.component, ComponentStatus::Down);
                            } else {
                                consecutive_failures = consecutive_failures.saturating_add(1);
                                if consecutive_failures >= options.failure_threshold {
                                    tracing::warn!(
                                        child = spec.component.name(),
                                        failures = consecutive_failures,
                                        "supervised child failed its health checks, restarting"
                                    );
                                    kill_within_budget(&mut child, options.termination_budget).await;
                                    restart_requested = true;
                                    break;
                                }
                                health.set_component(spec.component, ComponentStatus::Down);
                            }
                        }
                    }
                }
            }
        }

        health.set_component(spec.component, ComponentStatus::Down);
        health.set_child_detail(
            spec.component,
            ChildDetail {
                restarts,
                last_exit_code,
            },
        );

        if !restart_requested {
            // The child exited on its own; shutdown may have arrived while
            // we were waiting for it.
            if *shutdown_rx.borrow() {
                return;
            }
        }
        if !wait_shutdown_or_restart(&mut shutdown_rx, &mut restart_rx, options.restart_interval).await {
            return;
        }
    }
}

/// Returns once the readiness probe passes.
async fn until_ready(probe: Option<&HealthProbe>, timeout: Duration) {
    let Some(probe) = probe else { return };
    while probe.check(timeout).await.is_err() {
        tokio::time::sleep(READY_POLL).await;
    }
}

/// Waits out the restart interval, answering `false` when shutdown arrived
/// in the meantime.
async fn wait_shutdown_or_restart(
    shutdown_rx: &mut watch::Receiver<bool>,
    restart_rx: &mut mpsc::Receiver<()>,
    delay: Duration,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(delay) => true,
        changed = shutdown_rx.changed() => {
            match changed {
                Ok(()) => !*shutdown_rx.borrow(),
                Err(_) => false,
            }
        }
        _ = restart_rx.recv() => true,
    }
}

/// SIGTERM now, SIGKILL once the budget elapses.
async fn kill_within_budget(child: &mut tokio::process::Child, budget: Duration) {
    if let Some(pid) = child.id() {
        send_term(pid);
    }
    match tokio::time::timeout(budget, child.wait()).await {
        Ok(_status) => {}
        Err(_elapsed) => {
            tracing::warn!(
                pid = child.id().unwrap_or(0),
                budget_secs = budget.as_secs(),
                "supervised child outlived the termination budget, killing"
            );
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
    }
}

#[cfg(unix)]
fn send_term(pid: u32) {
    // SAFETY: kill(2) with a valid pid and an in-scope signal number.
    unsafe {
        libc::kill(pid as i32, libc::SIGTERM);
    }
}

#[cfg(not(unix))]
fn send_term(_pid: u32) {
    // Non-unix supervision is not a supported deployment; the child is
    // killed outright by `kill_on_drop` instead.
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_options_carry_the_documented_budgets() {
        let options = SupervisorOptions::default();
        assert_eq!(options.termination_budget, Duration::from_secs(30));
        assert_eq!(options.health_interval, Duration::from_secs(10));
        assert_eq!(options.failure_threshold, 3);
    }

    #[test]
    fn the_configuration_of_this_process_is_kept_from_the_children() {
        for name in ["PDP_API_KEY", "PDP_CLIENT_TOKEN", "EDGE_QUERY_LOOPBACK_TOKEN"] {
            assert!(is_own_variable(name.as_ref()), "{name}");
        }
        for name in ["PATH", "SSL_CERT_FILE", "OTEL_EXPORTER_OTLP_ENDPOINT"] {
            assert!(!is_own_variable(name.as_ref()), "{name}");
        }
    }

    /// Answers `/health` with 200, and the readiness route only after
    /// `ready` turns true.
    async fn serve_probes(listener: tokio::net::TcpListener, ready: watch::Receiver<bool>) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 512];
            let n = stream.read(&mut request).await.unwrap();
            let alive_only = request[..n].starts_with(b"GET /health ");
            let status = if alive_only || *ready.borrow() { "200 OK" } else { "500 Error" };
            let reply = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_live_child_that_is_not_ready_reads_down_and_keeps_running() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (ready_tx, ready_rx) = watch::channel(false);
        let server = tokio::spawn(serve_probes(listener, ready_rx));
        let health = std::sync::Arc::new(HealthState::new(None));
        let spec = ChildSpec {
            component: Component::Opa,
            program: "/bin/sleep".into(),
            args: vec!["60".to_string()],
            env: Vec::new(),
            probe: Some(HealthProbe::loopback(port, "/health")),
            ready: Some(HealthProbe::loopback(port, "/health?bundles")),
        };
        let options = SupervisorOptions {
            health_interval: Duration::from_millis(50),
            ..SupervisorOptions::default()
        };
        let mut supervisor = Supervisor::start(std::sync::Arc::clone(&health), vec![spec], options);
        let status = || {
            let report = health.health_report();
            report.components.iter().find(|c| c.name == Component::Opa.name()).map(|c| c.status)
        };
        // Several health checks pass meanwhile; none may report it up.
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(status(), Some(ComponentStatus::Down));
        ready_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while status() != Some(ComponentStatus::Up) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(health.detail_report().children.len(), 1);
        supervisor.terminate().await;
        server.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_child_within_its_initial_startup_delay_is_not_restarted_for_failing_probes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(serve_500_until(listener, Duration::from_millis(600)));
        let health = std::sync::Arc::new(HealthState::new(None));
        let spec = ChildSpec {
            component: Component::Opa,
            program: "/bin/sleep".into(),
            args: vec!["60".to_string()],
            env: Vec::new(),
            probe: Some(HealthProbe::loopback(port, "/health")),
            ready: Some(HealthProbe::loopback(port, "/health")),
        };
        let options = SupervisorOptions {
            health_interval: Duration::from_millis(50),
            initial_startup_delay: Duration::from_secs(30),
            ..SupervisorOptions::default()
        };
        let mut supervisor = Supervisor::start(std::sync::Arc::clone(&health), vec![spec], options);
        let status = || {
            let report = health.health_report();
            report
                .components
                .iter()
                .find(|c| c.name == Component::Opa.name())
                .map(|c| c.status)
        };
        // Within the startup grace a failing probe must never cost the
        // child its life: it comes up on its own, so its first spawn is
        // also its last.
        tokio::time::timeout(Duration::from_secs(10), async {
            while status() != Some(ComponentStatus::Up) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let restarts = health
            .detail_report()
            .children
            .iter()
            .find(|c| c.name == Component::Opa.name())
            .map(|c| c.restarts)
            .unwrap_or_default();
        assert_eq!(restarts, 1);
        supervisor.terminate().await;
        server.abort();
    }

    /// Answers every probe with 500 until `failing_for` has elapsed since
    /// the server started, then with 200.
    async fn serve_500_until(listener: tokio::net::TcpListener, failing_for: Duration) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let started = tokio::time::Instant::now();
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 512];
            let _ = stream.read(&mut request).await;
            let status = if started.elapsed() < failing_for {
                "500 Error"
            } else {
                "200 OK"
            };
            let reply = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
            let _ = stream.write_all(reply.as_bytes()).await;
        }
    }
}
