//! `sprig-worker`: the worker role, the job runtime.
//!
//! Layer 3 (roles).
//!
//! [`run`] connects to the DC and global tiers and runs the job runtime
//! ([`runtime::WorkerRuntime`]): sink tasks and the triggers on streams and
//! queues, which the controller's loops submit. Every job resolves its
//! settings from the worker's live mirrors of the etcd scopes when it uses
//! them ([`settings`]). The MariaDB backend's jobs (mover jobs, binlog
//! consumers, cluster recovery, search copies) were removed with it
//! (SE445, P3 slice 4).

// Triggers on queues.
pub mod msg_triggers;
pub mod permit;
pub mod runtime;
// Live settings for every job.
pub mod settings;
// Sink tasks.
pub mod sinks;

use std::sync::Arc;
use std::time::Duration;

use sprig_cluster::registry::ClusterRegistry;
use sprig_common::time::SystemClock;
use sprig_common::{Result, Role, RoleContext, SprigError};
use sprig_meta::MetaStore;
use sprig_meta::etcd::{EtcdTls, connect_tiers};

/// Runs the worker role until `ctx.shutdown` is cancelled.
///
/// The `sprigdb` binary has already bound the telemetry port, so
/// `/healthz` answers and `/readyz` reports `starting` until this marks the
/// process ready.
///
/// # Errors
/// etcd can't be reached at start.
#[allow(clippy::too_many_lines)] // one wiring sequence
pub async fn run(ctx: RoleContext) -> Result<()> {
    let role = Role::Worker;
    // As in a gateway: only bootstrap creates a tenant's catalog.
    sprig_catalog::migrate::never_create_schemas();
    let cfg = &ctx.config;
    let tls = cfg.tls.as_ref().map(EtcdTls::from_files).transpose()?;
    let tiers = connect_tiers(
        cfg.node.dc.clone(),
        &cfg.meta,
        tls,
        Duration::from_secs(5),
        true,
    )
    .await?;
    let dc: Arc<dyn MetaStore> = Arc::new(tiers.dc);
    let global: Arc<dyn MetaStore> = Arc::new(
        tiers
            .global
            .ok_or_else(|| SprigError::internal("workers connect the global tier"))?,
    );
    let registry = ClusterRegistry::new(Arc::clone(&global), dc.clone())?;
    // Live settings: the mirrors of the global, dc and
    // cluster scopes, read by every job when it uses a key.
    let Some(live) = settings::WorkerSettings::start(
        Arc::clone(&global),
        dc.clone(),
        cfg.node.dc.clone(),
        &ctx.shutdown,
    )
    .await?
    else {
        return Ok(());
    };
    // The administration agent: this worker's error counts, written to
    // the DC tier while `ai.admin.enabled` is on.
    let _intake = {
        let (l, node_dc) = (live.live().cloned(), cfg.node.dc.clone());
        sprig_ai::incidents::intake::spawn(
            dc.clone(),
            "worker",
            &cfg.node.id(),
            Arc::new(move || {
                l.as_ref().is_some_and(|l| {
                    l.get(
                        &sprig_ai::settings::ADMIN_ENABLED,
                        &sprig_settings::SettingCtx::process(&node_dc),
                    )
                })
            }),
            ctx.shutdown.clone(),
        )
    };
    // Jobs' settings from their tenant's own catalog rows too.
    let tenant_scopes = sprig_controller::tenant_scopes::TenantScopes::new(
        Arc::clone(&global),
        dc.clone(),
        Arc::new(
            sprig_controller::catalogs::RegistryPools::new(registry, None)
                .budget("tenant_settings", 2),
        ),
    )?;
    let live = live.with_tenant_scopes(Arc::clone(&tenant_scopes));
    let worker = cfg
        .node
        .id
        .clone()
        .unwrap_or_else(|| format!("worker-{}", std::process::id()));
    // The catalog formats this build reads, for the controller's
    // contract migrations.
    let _reader = tokio::spawn(sprig_catalog::readers::keep(
        dc.clone(),
        Arc::new(SystemClock),
        "worker",
        worker.clone(),
        ctx.shutdown.clone(),
    ));
    // The worker's DC permit, renewed as before; its watchdog fences it
    // when the process stalls.
    let (keeper, watchdog) = permit::keep(
        &worker,
        dc.clone(),
        Duration::from_millis(1000),
        ctx.shutdown.clone(),
    );
    // The permit loop stops with the shutdown, and its heartbeat with it:
    // the watchdog goes first, so it doesn't abort the drain.
    let sd = ctx.shutdown.clone();
    tokio::spawn(async move {
        sd.cancelled().await;
        std::thread::spawn(move || drop(watchdog));
    });
    // The auth modules' rows (sinks check row security) are catalog
    // records on the engine node, reached through its peer service. Set
    // before anything reads them.
    sinks::set_catalog_records(
        dc.clone(),
        cfg.tls
            .as_ref()
            .map(sprig_catalog::records::remote::PeerPems::from_config)
            .transpose()?,
    );
    // Jobs' tenant-scope settings (`logic.trigger_*`, `sink.*`) are the
    // same records, read through the controller crate's tenant scopes.
    if !sprig_controller::set_catalog_records(sinks::catalog_records()) {
        tracing::warn!("tenant settings records were read before the worker set them");
    }
    // Migrations run here keep each tenant's catalog format in its
    // records too (EC-90).
    sprig_catalog::migrate::mirror_formats(sinks::catalog_records());
    // Sink tasks, with the global tier (platform connections) and the
    // master key file (credentials).
    let sinks_env = sinks::SinksEnv::new(
        dc.clone(),
        live.clone(),
        Arc::clone(&global),
        cfg.gateway
            .workload_key_file
            .as_deref()
            .or(cfg.controller.workload_key_file.as_deref()),
        &worker,
    );
    // Triggers on queues, run in gateways.
    let peer_pems = cfg
        .tls
        .as_ref()
        .map(msg_triggers::PeerPems::from_config)
        .transpose()?;
    let msg_env = msg_triggers::MsgEnv {
        dc: dc.clone(),
        gateways: Arc::new(msg_triggers::Gateways::new(dc.clone(), peer_pems)),
        opts: live.run_opts(),
        settings: live.clone(),
    };
    // Sink tasks reach the gateways too.
    let sinks_env = sinks_env.with_peer(Arc::clone(&msg_env.gateways) as Arc<_>);
    let jobs = runtime::WorkerRuntime::new(dc, Arc::new(SystemClock), worker.clone())
        .with_handler(Arc::new(sinks::SinkTask(sinks_env)))
        .with_handler(Arc::new(msg_triggers::ChangeTrigger(msg_env.clone())))
        .with_handler(Arc::new(msg_triggers::QueueTrigger(msg_env)));
    ctx.health.set_ready();
    tracing::info!(%role, %worker, "ready: running sink and trigger jobs");
    // As before, a job runtime that stops early leaves the process up
    // until it is shut down.
    if let Err(e) = jobs.run(ctx.shutdown.clone()).await {
        tracing::warn!(error = %e, "the job runtime stopped");
        ctx.shutdown.cancelled().await;
    }
    drop(keeper);
    ctx.health.set_draining();
    tracing::info!(%role, "stopped");
    Ok(())
}
