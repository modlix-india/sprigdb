//! `sprigdb`: the one server binary. The role is a subcommand:
//! `sprigdb gateway`, `controller`, `worker`, `agent` or `operator`.
//!
//! Layer 4 (binaries).
//!
//! Every role starts the same way:
//! 1. read `sprigdb.toml` and `SPRIGDB_*` overrides;
//! 2. set up logging and the Prometheus recorder;
//! 3. bind the telemetry port (`/healthz` 200, `/readyz` 503, `/metrics`);
//! 4. start the OTLP trace exporter and, with `[audit] spool_dir`,
//!    the audit pipeline (spool and shipper to `[audit] sink_dir`);
//! 5. run the role, which marks itself ready;
//! 6. on SIGTERM or SIGINT, cancel the role's shutdown token, wait for it to
//!    drain, stop the telemetry server and exit 0.

mod sdnotify;

/// mimalloc as the process allocator, the default: per-thread
/// heaps instead of the platform allocator's. `--features system-alloc`
/// builds with the platform allocator (glibc on Linux) instead.
#[cfg(all(feature = "mimalloc", not(feature = "system-alloc")))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use sprig_common::telemetry::{self, Health};
use sprig_common::{CancellationToken, ProcessConfig, Result, Role, RoleContext, SprigError};

/// The default configuration file, read from the working directory when
/// present and no `--config` is given.
const DEFAULT_CONFIG: &str = "sprigdb.toml";

/// SprigDB server.
#[derive(Debug, Parser)]
#[command(name = "sprigdb", version, about)]
struct Cli {
    /// Path to `sprigdb.toml`. Without it, `./sprigdb.toml` is read if it
    /// exists; otherwise configuration comes from `SPRIGDB_*` variables only.
    #[arg(long, short, env = "SPRIGDB_CONFIG", global = true)]
    config: Option<PathBuf>,

    /// The role to run.
    #[command(subcommand)]
    role: RoleCommand,
}

#[derive(Debug, Clone, Copy, Subcommand)]
enum RoleCommand {
    /// Client listeners and sessions: every protocol clients connect to.
    Gateway,
    /// The control plane: tenants, placement, settings and failover.
    Controller,
    /// Background jobs: data moves, sinks, triggers, search and recovery.
    Worker,
    /// The node agent that manages MariaDB on a VM.
    Agent,
    /// The Kubernetes operator.
    Operator,
    /// Prints every setting this binary knows as JSON, for the generated
    /// settings reference (`docs/reference/settings.md`); not a role.
    #[command(hide = true)]
    DocsSettings,
}

impl RoleCommand {
    /// The role to run; `None` for the commands that aren't roles.
    fn role(self) -> Option<Role> {
        match self {
            RoleCommand::Gateway => Some(Role::Gateway),
            RoleCommand::Controller => Some(Role::Controller),
            RoleCommand::Worker => Some(Role::Worker),
            RoleCommand::Agent => Some(Role::Agent),
            RoleCommand::Operator => Some(Role::Operator),
            RoleCommand::DocsSettings => None,
        }
    }
}

/// `sprigdb docs-settings`: the settings registry as this binary links it.
fn docs_settings() -> ExitCode {
    let docs = match sprig_settings::Registry::global() {
        Ok(reg) => {
            let mut docs = sprig_docs::reference::settings_from_registry(reg);
            // When a change applies, as every listing names it: `restart`
            // for a key read only at start, whatever its declaration says.
            for d in &mut docs {
                if let Some(def) = reg.get(&d.key) {
                    d.apply = sprig_settings::registry::apply_name(def).replace('_', " ");
                }
            }
            docs
        }
        Err(e) => {
            eprintln!("sprigdb docs-settings: {e}");
            return ExitCode::FAILURE;
        }
    };
    match serde_json::to_string_pretty(&docs) {
        Ok(text) => {
            println!("{text}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("sprigdb docs-settings: {e}");
            ExitCode::FAILURE
        }
    }
}

/// How often the process's RSS is checked against its memory limit; the
/// platform allocator's free memory is given back only near the limit
/// ([`sprig_common::memory::start_trimmer`]).
const MEMORY_TRIM_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// The embedding model's thread pools (rayon's, and candle's element-wise
/// steps), read from these variables when the model first runs.
const MODEL_THREAD_VARS: [&str; 2] = ["RAYON_NUM_THREADS", "CANDLE_NUM_THREADS"];

/// Bounds the embedding model's threads to half the cores unless the
/// operator set the variable (AI83): measured on 8 cores, half kept the
/// embedding speed with a third less CPU and left point reads at their idle
/// latency. Returns each variable, its value and whether it was defaulted.
fn default_model_threads() -> Vec<(&'static str, String, bool)> {
    let half = std::thread::available_parallelism().map_or(1, |n| (n.get() / 2).max(1));
    MODEL_THREAD_VARS
        .into_iter()
        .map(|k| match std::env::var(k) {
            Ok(v) if !v.trim().is_empty() => (k, v, false),
            _ => {
                let v = half.to_string();
                // SAFETY: called first thing in `main`, before the tokio
                // runtime, tracing or any other thread exists, so nothing
                // reads or writes the environment at the same time.
                #[allow(unsafe_code)]
                unsafe {
                    std::env::set_var(k, &v);
                }
                (k, v, true)
            }
        })
        .collect()
}

fn main() -> ExitCode {
    // Before the heaps grow: no transparent huge pages (SE908).
    let thp_off = sprig_common::memory::disable_thp();
    let model_threads = default_model_threads();
    let cli = Cli::parse();
    let Some(role) = cli.role.role() else {
        return docs_settings();
    };
    let config = match load_config(cli.config.as_deref()) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("sprigdb {role}: {e}");
            return ExitCode::FAILURE;
        }
    };
    if let Err(e) = telemetry::init_tracing(&config.telemetry) {
        eprintln!("sprigdb {role}: {e}");
        return ExitCode::FAILURE;
    }
    tracing::debug!(%role, thp_off, "transparent huge pages turned off for the process");
    for (var, value, defaulted) in &model_threads {
        tracing::info!(%role, var, value = %value, defaulted, "embedding model threads");
    }
    // RocksDB allocates with glibc; its free memory goes back to the system
    // when the process nears its memory limit instead of staying with its
    // arenas (SE680, SE825).
    sprig_common::memory::start_trimmer(MEMORY_TRIM_EVERY, None);
    let runtime = match build_runtime(config.runtime(role).worker_threads) {
        Ok(rt) => rt,
        Err(e) => {
            tracing::error!(%role, error = %e, "can't start the tokio runtime");
            return ExitCode::FAILURE;
        }
    };
    let source = config_source(cli.config.as_deref());
    match runtime.block_on(run(role, config, source)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(%role, error = %e, source = ?std::error::Error::source(&e), "stopped with an error");
            ExitCode::FAILURE
        }
    }
}

fn load_config(path: Option<&Path>) -> Result<ProcessConfig> {
    match path {
        Some(p) => ProcessConfig::load(p),
        None if Path::new(DEFAULT_CONFIG).exists() => {
            ProcessConfig::load(Path::new(DEFAULT_CONFIG))
        }
        None => ProcessConfig::from_env(),
    }
}

/// The configuration file and its text at start, for `/readyz?verbose`'s
/// drift report.
fn config_source(path: Option<&Path>) -> Option<(PathBuf, String)> {
    let p = match path {
        Some(p) => p.to_path_buf(),
        None if Path::new(DEFAULT_CONFIG).exists() => PathBuf::from(DEFAULT_CONFIG),
        None => return None,
    };
    let text = std::fs::read_to_string(&p).ok()?;
    Some((std::path::absolute(&p).unwrap_or(p), text))
}

/// Opens, installs and starts the audit pipeline of `[audit]`, if any.
fn start_audit(
    config: &ProcessConfig,
    stop: &CancellationToken,
) -> Result<Option<tokio::task::JoinHandle<()>>> {
    use sprig_common::audit::{self, DirSink, Pipeline};
    let Some(spool) = &config.audit.spool_dir else {
        return Ok(None);
    };
    let Some(sink_dir) = &config.audit.sink_dir else {
        return Err(SprigError::new(
            sprig_common::SprigCode::ConfigInvalid,
            "[audit] spool_dir needs [audit] sink_dir",
        ));
    };
    let sink = std::sync::Arc::new(DirSink::new(sink_dir, config.node.dc.clone()));
    let sink_ret = std::sync::Arc::clone(&sink);
    let p = Pipeline::open(
        spool,
        config.node.id(),
        audit::DEFAULT_SPOOL_MAX_MB,
        sink.clone(),
        sink,
    )?;
    let task = p.spawn(stop.clone());
    // `audit.retention_days`: the sink's old days go, hourly and in
    // batches.
    let _retention = sink_ret.spawn_retention(stop.clone());
    audit::install(p)?;
    tracing::info!(spool = %spool.display(), sink = %sink_dir.display(), "audit pipeline started");
    Ok(Some(task))
}

fn build_runtime(worker_threads: usize) -> std::io::Result<tokio::runtime::Runtime> {
    let mut b = tokio::runtime::Builder::new_multi_thread();
    b.enable_all();
    // 8 MiB worker stacks (tokio's default is 2 MiB): sqlparser recurses
    // per nesting level, and a debug build overflowed 2 MiB (aborting the
    // process) on a 2.8 KB statement nested 14 deep, the MySQL persona's
    // SRID 4326 distance. Only touched pages are committed.
    b.thread_stack_size(8 << 20);
    if worker_threads > 0 {
        b.worker_threads(worker_threads);
    }
    b.build()
}

async fn run(role: Role, config: ProcessConfig, source: Option<(PathBuf, String)>) -> Result<()> {
    let metrics = telemetry::install_metrics()?;
    let addr = config.telemetry.bootstrap_addr;
    let listener = tokio::net::TcpListener::bind(addr).await.map_err(|e| {
        SprigError::internal(format!("can't bind telemetry on {addr}")).with_source(e)
    })?;
    tracing::info!(
        %role,
        dc = %config.node.dc,
        node = %config.node.id(),
        version = env!("CARGO_PKG_VERSION"),
        telemetry = %addr,
        "starting"
    );

    let health = Health::default();
    // VMs: systemd's Type=notify units.
    sdnotify::spawn(health.clone());
    if let Some((path, text)) = source {
        health.watch_config(path, text);
    }
    let stop_telemetry = CancellationToken::new();
    // Kept traces go to telemetry.otlp_endpoint once a role's
    // settings name one (sprig_settings::ops::apply_live).
    telemetry::trace::otlp::install(telemetry::trace::otlp::OtlpExporter::spawn(
        None,
        vec![
            ("service.name".to_owned(), format!("sprigdb-{role}")),
            ("sprig.dc".to_owned(), config.node.dc.to_string()),
            ("sprig.node".to_owned(), config.node.id()),
        ],
        stop_telemetry.clone(),
    ));
    let stop_audit = CancellationToken::new();
    let audit = start_audit(&config, &stop_audit)?;
    let telemetry = tokio::spawn(telemetry::serve(
        listener,
        health.clone(),
        metrics,
        stop_telemetry.clone(),
    ));
    let shutdown = CancellationToken::new();
    tokio::spawn(cancel_on_signal(shutdown.clone()));
    // The process identity for `https://` internal
    // calls (permits, peer pings, observations, the relay) to controllers
    // with `[controller] internal_tls`.
    if let Some(t) = &config.tls
        && let Err(e) = sprig_common::https::install_internal_client(&t.ca, &t.cert, &t.key)
    {
        tracing::warn!(error = %e, "[tls] doesn't load: calls to controllers serving internal TLS will fail");
    }

    // Every catalog module this build reads: each role registers their
    // formats for the controller's contract migrations.
    sprig_controller::contracts::declare_known();
    sprig_controller::contracts::declare(&sprig_gateway::registry::catalog_modules());
    let ctx = RoleContext {
        config,
        health,
        shutdown,
    };
    let outcome = match role {
        Role::Gateway => Box::pin(sprig_gateway::run(ctx)).await,
        Role::Controller => Box::pin(sprig_controller::run(ctx)).await,
        Role::Worker => Box::pin(sprig_worker::run(ctx)).await,
        Role::Agent => Box::pin(sprig_agent::run(ctx)).await,
        Role::Operator => sprig_operator::run(ctx).await,
    };

    // The audit pipeline flushes and ships once more before the process
    // exits.
    stop_audit.cancel();
    if let Some(a) = audit {
        let _ = a.await;
    }
    stop_telemetry.cancel();
    let served = telemetry
        .await
        .map_err(|e| SprigError::internal("telemetry task failed").with_source(e))
        .and_then(|r| r);
    tracing::info!(%role, "stopped");
    outcome.and(served)
}

/// Cancels `token` on SIGTERM or SIGINT.
async fn cancel_on_signal(token: CancellationToken) {
    let signal = wait_for_signal().await;
    tracing::info!(signal, "shutdown requested");
    token.cancel();
}

#[cfg(unix)]
async fn wait_for_signal() -> &'static str {
    use tokio::signal::unix::{SignalKind, signal};
    let Ok(mut term) = signal(SignalKind::terminate()) else {
        tracing::warn!("can't listen for SIGTERM; only SIGINT stops the process");
        let _ = tokio::signal::ctrl_c().await;
        return "SIGINT";
    };
    tokio::select! {
        _ = term.recv() => "SIGTERM",
        _ = tokio::signal::ctrl_c() => "SIGINT",
    }
}

#[cfg(not(unix))]
async fn wait_for_signal() -> &'static str {
    let _ = tokio::signal::ctrl_c().await;
    "ctrl-c"
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn cli_is_well_formed() {
        Cli::command().debug_assert();
        let cli = Cli::try_parse_from(["sprigdb", "--config", "x.toml", "worker"]).unwrap();
        assert_eq!(cli.role.role(), Some(Role::Worker));
        assert!(Cli::try_parse_from(["sprigdb", "router"]).is_err());
    }
}
