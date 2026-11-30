//! `sprig-gateway`: the gateway role, listeners, sessions, front-end glue, backend pools and read routing.
//!
//! Layer 3 (roles).
//!
//! What exists:
//! - [`listener`]: the listener manager: specs from
//!   `listener.<name>.*`, accept loops, PROXY v1/v2, TLS modes with
//!   first-byte detection, live re-binding with generations and draining;
//! - [`tls`]: certificate bundles: polled PEM files, validation,
//!   atomic resolver swap, `sprig_gateway_cert_expiry_seconds`;
//! - [`frontend`]: the [`Frontend`](frontend::Frontend) trait the protocol
//!   front ends plug into, and the [`ClientConn`](frontend::ClientConn)
//!   they receive;
//! - [`session`]: sessions: `Session`, the `SessionTable`
//!   with connection ids, `SHOW PROCESSLIST` and `KILL`, the connection
//!   task wrapper with panic isolation, and disconnect detection;
//! - [`mysql`]: the MySQL 8.4 and MariaDB front ends: handshake and TLS
//!   upgrade, the auth plugins over the `LoginService` (tenant catalogs, or
//!   the accounts file with `[gateway] login_mode = "accounts_file"`),
//!   command dispatch,
//!   compression and live listener hooks;
//! - [`tenant`]: tenants: the catalog cache with the auth module, name
//!   virtualization per statement, DDL through the catalog, settings in SQL
//!   and `information_schema.SPRIG_SETTINGS`, the per-tenant backend
//!   accounts of `[gateway] backends_file`;
//! - [`pipeline`]: the `Request`, `Executor` and `ResultSink` boundary
//!   between front ends and the execution layer, a
//!   `NullExecutor` and a canned executor for tests.
//!
//! Listener settings come from the control plane: [`run`] mirrors the
//! `global`, `dc` and `cluster` settings scopes from etcd
//! ([`LiveSettings`]) and re-applies the listeners whenever their keys
//! change ([`listener::live`]). Without `[meta] dc_seeds` (development
//! without etcd) it runs on the built-in defaults, which then never change.
//! Listeners without a front end in this build (HTTP, MongoDB, Redis, ...)
//! are reported as not applied.
//!
//! - [`exec`]: the pass-through executor and the relay engine: statements
//!   to the login's cluster,
//!   prepared statements across pooled connections, multi-statements,
//!   `LOCAL INFILE`; requests reach it through the workload hook. For a
//!   catalog login it plans every statement with the name rewrite and
//!   maps results, errors and session tracking back to logical names.
//!
//! - [`amqp`]: the AMQP listeners on 5672 and 5671: `sprig-proto-amqp`'s
//!   server, both AMQP versions told apart by the protocol header, over the
//!   gateway's logins and, until
//!   `sprig-queues` exists, the in-memory queue engine.
//!
//! - [`kafka`]: the Kafka listener on 9092: `sprig-proto-kafka`'s broker
//!   over the gateway's logins, the DC's
//!   gateway records, etcd coordinator leases and the tenant's streams.
//!
//! - [`mongo`]: the MongoDB listener: `OP_MSG` and SCRAM-SHA-256 over the
//!   gateway's logins, commands run by `sprig-doc`'s
//!   document engine through the user's executor session.
//!
//! Not yet: the other front ends, limits, registration and the other
//! `MetaStore` caches.

// The compiler's `Send` check of a session's future walks the inherited-sink
// deploy path down into sqlparser's AST (`TEST SINK`); since 12 Nov the chain
// is deeper than the default limit of 128 (E0275).
#![recursion_limit = "256"]

pub mod amqp;
pub(crate) mod autoindex;
pub(crate) mod autovector;
pub mod backend;
pub mod backup;
// The Bolt listener on 7687.
pub mod bolt;
pub mod changelog;
pub mod dc;
// The two-version rule for catalog changes across nodes.
pub mod ddl_barrier;
// The in-process SQL backend (the storage engine's first prototype).
pub(crate) mod engine;
// Docs search and the sprig_docs database.
pub mod docs;
pub mod exec;
pub mod failover;
pub mod forward;
pub mod frontend;
// Native graphs in the tenant catalog.
pub mod graphs;
pub mod http;
pub mod inherited;
pub mod kafka;
pub mod lifecycle;
pub mod limits;
pub mod listener;
pub mod mongo;
pub mod mysql;
// The node's one storage engine, shared by the front ends whose data it holds.
pub mod node_engine;
// Node certificates from the internal CA for the Raft transport.
pub mod node_certs;
pub mod observe;
pub mod offload;
pub mod ops;
// The feed-driven outbox forwarder's gateway side.
pub mod outbox_feed;
pub mod peer;
pub mod pipeline;
// Reader sessions: reads served on copies of a tenant's data.
pub mod reader;
// Extra read-only copies (learners) per unit descriptor.
pub mod read_copies;
pub mod reads;
pub mod redis;
pub mod registry;
// Full-text search.
pub mod search;
pub mod session;
// Reads a session on the leader sends to a copy.
pub mod ship;
pub mod sink_peer;
pub mod stream_outbox;
pub mod stream_peer;
pub(crate) mod table_changes;
pub mod tenant;
pub mod tls;
// Workers' runs of triggers on streams and queues.
pub(crate) mod engine_schedules;
pub(crate) mod led;
pub(crate) mod sql_events;
pub mod triggers;
// Orphans across tenants and materialized copies on engine databases,
// from the change log.
pub(crate) mod inherit_copies;
pub(crate) mod inherit_hier;
pub(crate) mod inherit_lag;
pub(crate) mod inherit_orphans;
pub mod workload;

use std::sync::Arc;
use std::time::Duration;

use sprig_common::time::{Clock, SystemClock};
use sprig_common::{Result, Role, RoleContext, SprigError};
use sprig_meta::etcd::{DEFAULT_REQUEST_TIMEOUT, EtcdTls, connect_tiers};
use sprig_meta::{MemStore, MetaStore, Tier};
use sprig_settings::{LiveSettings, Registry, SettingCtx, SettingsStores};

use crate::frontend::GatewayContext;
use crate::listener::{Frontends, ListenerManager};
use crate::session::SessionTable;
use crate::tls::CertStore;

/// Runs the gateway role until `ctx.shutdown` is cancelled or a drain is
/// asked for through the Admin API.
///
/// The `sprigdb` binary has already bound the telemetry port, so
/// `/healthz` answers and `/readyz` reports `starting` until this marks the
/// process ready. Startup: load the settings mirrors,
/// register (lease, slot, record in state `starting`), apply the listeners,
/// then report ready; listener settings then apply live. Drain takes five
/// steps ([`lifecycle`]).
///
/// # Errors
/// `Internal` if the setting registry is invalid (a bug); 39998 for
/// unreadable `[tls]` files; 39500 if no etcd seed answers at start-up
/// (the gateway refuses to start without the control plane).
#[allow(clippy::too_many_lines)] // start-up and drain, step by step
pub async fn run(ctx: RoleContext) -> Result<()> {
    let role = Role::Gateway;
    // A gateway's migrations only bring catalogs bootstrap made to their
    // newest formats; a missing catalog (a tenant being deleted) is never
    // made again here, without its owner mark.
    sprig_catalog::migrate::never_create_schemas();
    // Issued node certificates: the node's key, and its certificate from
    // the controller, before Raft starts (the control plane first).
    let early_stores = if node_engine::replicated_from_env() && node_certs::issued_from_env() {
        let s = settings_stores(&ctx).await?;
        node_certs::obtain(
            Arc::clone(&s.dc),
            Arc::clone(&s.global),
            &ctx.config.node.id(),
            &ctx.shutdown,
        )
        .await?;
        Some(s)
    } else {
        None
    };
    // One replica of several takes part in replication from the start,
    // not from its first client.
    // Opening it blocks (the store, the Raft log): off the runtime's
    // threads, which the permit loop and the stall watchdog share.
    if node_engine::replicated_from_env() {
        tokio::task::spawn_blocking(node_engine::engine)
            .await
            .map_err(|e| {
                sprig_common::SprigError::internal(format!("opening the storage engine: {e}"))
            })??;
    }
    let registry = Registry::global()?;
    let dc = ctx.config.node.dc.clone();
    let sctx = SettingCtx::process(&dc);
    let gateway_id = ctx.config.node.id();
    // Components stop on this token, at the end of the drain, whether
    // SIGTERM or the Admin API started it. It is not a child of
    // `ctx.shutdown`: on SIGTERM the permit loop, the backends and the
    // registration must keep running while the gateway drains, or writes
    // that still arrive during the drain get 39501 (a stopping gateway
    // would refuse writes for 5-6 s before it closed its listeners).
    let stop = sprig_common::CancellationToken::new();
    let rctx = RoleContext {
        config: ctx.config.clone(),
        health: ctx.health.clone(),
        shutdown: stop.clone(),
    };
    let lifecycle = lifecycle::Lifecycle::new();

    let live = LiveSettings::start(
        registry,
        match early_stores {
            Some(s) => s,
            None => settings_stores(&ctx).await?,
        },
    )?;
    tokio::select! {
        () = ctx.shutdown.cancelled() => return Ok(()),
        () = live.ready() => {}
    }
    // No start with a commit-resolve window the resolver
    // could sweep under.
    sprig_txn::settings::check_live(&live, &dc)?;
    ops::set_settings(&live);
    // Trace sampling, the OTLP endpoint and the audit spool
    // limit follow their settings.
    let _telemetry_settings = sprig_settings::ops::apply_live(&live, &dc);

    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let certs = Arc::new(CertStore::new(clock.clone()));
    let watcher = certs.spawn_watcher(tls::POLL_INTERVAL, stop.clone());
    // Backend pools and read routing: clusters from the DC
    // tier's registry, settings from the live mirror.
    let stores = live.stores();
    let backends = backend::Backends::new(
        dc.clone(),
        // The DC tier also holds each cluster's writer lease.
        backend::RegistryClusters::with_leases(
            sprig_cluster::registry::ClusterRegistry::new(
                Arc::clone(&stores.global),
                Arc::clone(&stores.dc),
            )?,
            Some(Arc::clone(&stores.dc)),
            Duration::from_secs(2),
        ),
        backend::LiveBackendSettings::new(live.clone(), dc.clone()),
    );
    let _reaper = backends.start();
    let sessions = Arc::new(SessionTable::new(clock.clone()));

    // Registration: the slot first, so connection ids
    // carry it from the first session on.
    let registrar = registry::Registrar::new(registry::GatewayRecord {
        gateway_id: gateway_id.clone(),
        slot: 0,
        version: env!("CARGO_PKG_VERSION").to_owned(),
        addr: ctx
            .config
            .gateway
            .advertise_addr
            .clone()
            .unwrap_or_else(|| gethostname::gethostname().to_string_lossy().into_owned()),
        listeners: std::collections::BTreeMap::new(),
        state: registry::GatewayState::Starting,
        catalog_formats: Vec::new(),
        authorizers: sprig_auth::authz::authorizer::KNOWN
            .iter()
            .map(|s| (*s).to_owned())
            .collect(),
        load: registry::Load::default(),
        kafka_host: ctx.config.gateway.kafka_advertise_host.clone(),
        degraded: std::collections::BTreeMap::new(),
        raft_node: node_engine::raft_id_from_env(),
    });
    // One replica of several: the node registry, and the unit
    // descriptors when units are placed per tenant.
    node_engine::set_peer_pems(
        ctx.config
            .tls
            .as_ref()
            .map(sprig_catalog::records::remote::PeerPems::from_config)
            .transpose()?,
    );
    if node_engine::replicated_from_env() {
        // No start older than the cluster version (rolling upgrades).
        ops::version::check(stores.dc.as_ref()).await?;
    }
    node_engine::start_placement(
        Arc::clone(&stores.dc),
        Arc::clone(&stores.global),
        stop.clone(),
        gateway_id.clone(),
        registrar.record().addr,
    );
    if node_engine::replicated_from_env() && node_certs::issued_from_env() {
        node_certs::follow(
            Arc::clone(&stores.dc),
            Arc::clone(&stores.global),
            gateway_id.clone(),
            stop.clone(),
        );
    }
    let lease_live = live.clone();
    let lease_dc = dc.clone();
    let registration = registrar
        .start(
            Arc::clone(&stores.dc),
            clock.clone(),
            Arc::clone(&sessions),
            move || {
                Duration::from_secs(lease_live.get(
                    &registry::LEASE_TTL_SECONDS,
                    &SettingCtx::process(&lease_dc),
                ))
            },
            stop.clone(),
        )
        .await;

    // The catalog formats this build reads, for the controller's
    // contract migrations.
    let _reader = tokio::spawn(sprig_catalog::readers::keep(
        Arc::clone(&stores.dc),
        clock.clone(),
        "gateway",
        gateway_id.clone(),
        stop.clone(),
    ));

    // The DC permit, its watchdog and admission while the
    // DC returns from an outage.
    let _fence = failover::start(
        Arc::clone(&stores.dc),
        dc.clone(),
        gateway_id.clone(),
        Some(&live),
        stop.clone(),
    );

    // Sprig 2PC's holder calls to the relay writers' agents.
    backend::relay_calls::init(ctx.config.tls.as_ref())?;
    // The peer service.
    let peer_tls = ctx
        .config
        .tls
        .as_ref()
        .map(peer::PeerTls::from_config)
        .transpose()?;
    let peers = Arc::new(peer::Peers::new(Arc::clone(&stores.dc), peer_tls.clone()));
    // Admin API over TLS: how this gateway checks a
    // controller whose Admin API serves HTTPS.
    http::admin::set_controller_tls(
        ctx.config
            .gateway
            .controller_ca_file
            .as_deref()
            .or_else(|| ctx.config.tls.as_ref().map(|t| t.ca.as_path())),
        ctx.config
            .tls
            .as_ref()
            .map(|t| (t.cert.as_path(), t.key.as_path())),
    )?;

    // Logins and, for catalog logins, the tenant services.
    // Logins of tenants pinned elsewhere go to a gateway of an
    // allowed DC over the peer service.
    let handoff = Arc::new(sprig_auth::handoff::HandoffConfig {
        here: dc.clone(),
        peers: Arc::new(peer::PeerHandoff::new(Arc::clone(&peers))),
    });
    let (login, tenants, login_tasks) = logins(
        &rctx,
        &live,
        Arc::clone(&backends),
        Arc::clone(&sessions),
        clock.clone(),
        handoff,
    )?;
    if let Some(t) = &tenants {
        let _ = t.peers.set(Arc::clone(&peers));
        // Tenants' `backup.*` keys come from their catalogs (SE760).
        backup::set_tenants(t);
    }
    let mut executor = exec::PassThrough::new(
        Arc::clone(&backends),
        exec::ExecSettingsSource::Live {
            live: live.clone(),
            dc: dc.clone(),
        },
    );
    if let Some(t) = &tenants {
        executor = executor.with_tenants(Arc::clone(t));
    }
    // Sink credentials are sealed with the master key file's
    // `sink` keys.
    exec::sinks::install_keyring(rctx.config.gateway.workload_key_file.as_deref());
    // Workload capture: the hook and its flusher.
    let (workload, flusher) = workload::start(
        &rctx.config,
        &live,
        tenants.as_ref(),
        clock.clone(),
        stop.clone(),
    )?;
    // Automatic indexing: the loop over the tenants whose engine this
    // process hosts (it opens parameter samples with the workload keys).
    if let Some(t) = &tenants {
        let keyring: Arc<dyn sprig_workload::keyring::TenantKeyring> =
            match &rctx.config.gateway.workload_key_file {
                Some(p) => match sprig_workload::keyring::MasterKeyring::from_file(p) {
                    Ok(k) => Arc::new(k),
                    Err(_) => Arc::new(sprig_workload::keyring::NoKeys),
                },
                None => Arc::new(sprig_workload::keyring::NoKeys),
            };
        let _loop = autoindex::spawn(Arc::clone(t), keyring, stop.clone());
        // Automatic vector graphs and recall validation, beside it.
        let _vectors = autovector::spawn(Arc::clone(t), stop.clone());
    }
    // Every front end's requests pass the workload hook into the one
    // executor.
    // Admission in front of everything, so a statement waiting for a slot
    // holds no backend connection.
    // The `limits.*` keys per tenant, from its catalog: cached, else
    // loaded (SE760).
    let limiter = limits::Limiter::new(limits::LimitSource::Live {
        live: live.clone(),
        dc: dc.clone(),
        tenants: tenants.as_ref().map(|t| {
            let cache = t.cache.clone();
            let lookup: limits::TenantSettingsLookup =
                Arc::new(move |id| cache.cached(id).map(|c| Arc::clone(&c.settings)));
            let svc = Arc::clone(t);
            let load: limits::TenantSettingsLoad = Arc::new(move |id| {
                let svc = Arc::clone(&svc);
                futures::FutureExt::boxed(async move {
                    svc.settings_catalog(id)
                        .await
                        .map(|c| Arc::clone(&c.settings))
                })
            });
            // Reads from copies read tenants' `reads.*` and
            // `placement.read_copies` the same way.
            reader::set_tenant_settings(Arc::clone(&lookup));
            reader::set_tenant_cache(t.cache.clone());
            limits::TenantLimitSource {
                cached: lookup,
                load,
            }
        }),
    });
    // The SLIs and root trace span outermost, so admission waits
    // count in statement latency.
    let shared_exec = observe::observed(limits::limited(
        pipeline::with_workload(Arc::new(executor), workload),
        Arc::clone(&limiter),
    ));
    // The MySQL and MariaDB front ends.
    let mysql = mysql::MySqlStack::start(
        mysql::StackConfig {
            login: Arc::clone(&login),
            live: live.clone(),
            dc: dc.clone(),
            hostname: ctx.config.node.id(),
            clock: clock.clone(),
            executor: Arc::clone(&shared_exec),
        },
        stop.clone(),
    )?;
    // HTTP on 8080 and 8443.
    let engine = Arc::new(http::sql::SqlEngine {
        executor: Arc::clone(&shared_exec),
        sessions: Arc::clone(&sessions),
        api: http::settings::ApiSettingsSource::Live {
            live: live.clone(),
            dc: dc.clone(),
        },
        frontend: mysql::settings::SettingsSource::Live {
            live: live.clone(),
            dc: dc.clone(),
        },
        hostname: ctx.config.node.id(),
        dc: dc.to_string(),
        gateway_id: gateway_id.clone(),
        peers: Some(Arc::clone(&peers)),
        txns: http::sql::TxnRegistry::default(),
        draining: lifecycle.flag(),
        limiter: Some(Arc::clone(&limiter)),
        tenants: tenants.clone(),
        languages: http::lang::Languages::default(),
    });
    let txn_reaper = tokio::spawn(Arc::clone(&engine).reap(stop.clone()));
    // SQL events of engine databases, run on the tenant's leader.
    if let Some(t) = &tenants {
        let _events = sql_events::spawn(
            Arc::clone(t),
            Arc::clone(&login),
            Arc::clone(&engine),
            stop.clone(),
        );
        // Logic schedules of engine databases, run on the tenant's leader.
        let _schedules = engine_schedules::spawn(
            Arc::clone(t),
            Arc::clone(&login),
            Arc::clone(&engine),
            stop.clone(),
        );
        // Overrides in child tenants of records gone above become orphans.
        let _orphans = inherit_orphans::spawn(Arc::clone(t), stop.clone());
        // Embedded columns of engine tables, filled on the tenant's leader.
        let _embedding = exec::embed_ddl::runner::spawn(
            Arc::clone(t),
            Arc::clone(&login),
            Arc::clone(&engine),
            stop.clone(),
        );
        // Retrieval indexes of engine databases, kept on the tenant's leader.
        let _retrieval = exec::spawn_retrieval_sync(
            Arc::clone(t),
            Arc::clone(&login),
            Arc::clone(&shared_exec),
            stop.clone(),
        );
    }
    let drain_lc = lifecycle.clone();
    let core = Arc::new(http::Core {
        engine: Arc::clone(&engine),
        auth: Arc::new(http::auth::ChapterFourteen::new(Arc::clone(&login))),
        admin: Arc::new(
            http::admin::AdminApi::new(
                Arc::clone(&stores.dc),
                gateway_id.clone(),
                Some(Arc::clone(&peers)),
                Arc::new(move |reason: &str| drain_lc.request_drain(reason)),
            )
            .with_internal_token_file(ctx.config.gateway.controller_token_file.as_deref())?,
        ),
        // Studio: files, browser sessions, API additions.
        studio: Arc::new(
            http::studio::StudioState::new(
                http::studio::StudioSource::Live {
                    live: live.clone(),
                    dc: dc.clone(),
                },
                Some(Arc::clone(&login)),
                Some(Arc::clone(&stores.global)),
            )
            .with_tenants(tenants.clone())
            .with_factor_keys(ctx.config.gateway.workload_key_file.as_deref())
            .with_operator_token_file(ctx.config.gateway.operator_token_file.as_deref())
            .with_gateway(&gateway_id),
        ),
    });
    // SQL's SPRIG APPROVE|IGNORE|SNOOZE RECOMMENDATION.
    tenant::rec_sql::install(Arc::clone(&core.admin));
    // Docs search (REST and the sprig_docs database).
    if let Some(t) = &tenants {
        docs::install(Arc::new(docs::DocsService::new(
            Arc::clone(t),
            Some((live.clone(), dc.clone())),
        )?));
    }
    // The AI assistants: providers from the global tier, their keys
    // opened with the master key file.
    http::studio::ai::install(
        Arc::clone(&stores.global),
        ctx.config.gateway.workload_key_file.as_deref(),
    );
    // The administration agent: this gateway's error counts, written to
    // the DC tier while `ai.admin.enabled` is on.
    let _intake = {
        let (live, dc) = (live.clone(), dc.clone());
        sprig_ai::incidents::intake::spawn(
            Arc::clone(&stores.dc),
            "gateway",
            &gateway_id,
            Arc::new(move || {
                live.get(
                    &sprig_ai::settings::ADMIN_ENABLED,
                    &SettingCtx::process(&dc),
                )
            }),
            stop.clone(),
        )
    };
    // `ASK` in SQL runs its turn and tools through the HTTP core.
    http::studio::ai::ask::install(Arc::clone(&core));
    let http_fe = Arc::new(http::HttpFrontend::new(Arc::clone(&core)));
    // Kafka on 9092: catalog logins only, since topics are
    // a tenant's streams.
    let kafka_fe = tenants.as_ref().map(|t| {
        let cluster = Arc::new(kafka::cluster::GatewayCluster::new(
            Arc::clone(&stores.dc),
            registrar.clone(),
            live.clone(),
            dc.clone(),
        ));
        let data = Arc::new(kafka::data::GatewayData::new(Arc::clone(t)));
        Arc::new(kafka::KafkaFrontend::start(
            kafka::KafkaDeps {
                live: live.clone(),
                dc: dc.clone(),
                identity: Arc::new(kafka::identity::KafkaIdentity::new(Arc::clone(&login))),
                cluster,
                topics: Arc::new(kafka::catalog::StreamTopics::new(Arc::clone(t))),
                groups: Arc::new(kafka::catalog::CatalogGroups),
                engine_gate: Some(data),
                data: None,
            },
            stop.clone(),
        ))
    });
    // AMQP on 5672 and 5671. The queue relay to other
    // gateways' owners and the direct reply-to key the DC's gateways share
    // go over the peer service.
    let queue_relay = amqp::peer::GatewayRelay::new(Arc::clone(&stores.dc), peer_tls.clone());
    let replies = match amqp::peer::reply_key(stores.dc.as_ref()).await {
        Some(k) => {
            sprig_proto_amqp::reply_to::DirectReplyTo::with_key(u32::from(sessions.slot()), &k)
        }
        None => sprig_proto_amqp::reply_to::DirectReplyTo::new(u32::from(sessions.slot())),
    };
    replies.set_relay(Arc::new(queue_relay.clone()));
    let amqp_queues = Arc::new(match &tenants {
        // The queue engine over the catalog.
        Some(t) => amqp::GatewayQueues::with_engine(
            Arc::clone(t),
            live.clone(),
            dc.clone(),
            Arc::clone(&stores.dc),
            gateway_id.clone(),
            u32::from(sessions.slot()),
            Some(queue_relay),
            stop.clone(),
        ),
        None => amqp::GatewayQueues::new(None, live.clone(), dc.clone()),
    });
    let queue_peer = amqp_queues.engine().map(|e| {
        amqp::peer::QueuePeerService::new(
            Arc::clone(e),
            Arc::clone(&replies),
            u32::from(sessions.slot()),
        )
    });
    // Full-text search: index copies in this
    // gateway, fed by the change feed; SQL and MongoDB use it.
    if let Some(t) = &tenants
        && let Err(e) = search::SearchService::start(
            search::SearchDeps {
                tenants: Arc::clone(t),
                dc_store: Arc::clone(&stores.dc),
                login: Arc::clone(&login),
                executor: Arc::clone(&shared_exec),
                sessions: Arc::clone(&sessions),
                live: live.clone(),
                dc: dc.clone(),
                gateway_id: gateway_id.clone(),
                peer_tls: peer_tls.clone(),
            },
            stop.clone(),
        )
    {
        tracing::warn!(error = %e, "full-text search unavailable");
    }
    // MongoDB: catalog logins through SCRAM; the
    // document engine runs in the user's executor session.
    let mongo_fe = Arc::new(mongo::MongoFrontend::start(
        mongo::MongoDeps {
            login: Arc::clone(&login),
            executor: Arc::clone(&shared_exec),
            sessions: Arc::clone(&sessions),
            live: Some((live.clone(), dc.clone())),
            gateway_id: gateway_id.clone(),
            draining: lifecycle.flag(),
            tenants: tenants.clone(),
            dc_store: Some(Arc::clone(&stores.dc)),
        },
        stop.clone(),
    ));
    // Redis: catalog logins through AUTH; commands run as
    // SQL in the user's executor session.
    let redis_fe = redis::RedisFrontend::new(redis::RedisDeps {
        login: Arc::clone(&login),
        executor: Arc::clone(&shared_exec),
        sessions: Arc::clone(&sessions),
        live: live.clone(),
        dc: dc.clone(),
        gateway_id: gateway_id.clone(),
    });
    // Keyspace notifications from the change feed.
    let redis_fe = Arc::new(match &tenants {
        Some(t) => redis_fe.with_feed(Arc::clone(t)),
        None => redis_fe,
    });
    let amqp_fe = Arc::new(amqp::AmqpFrontend::with_replies(
        Arc::new(amqp::identity::AmqpIdentity::new(
            Arc::clone(&login),
            live.clone(),
            dc.clone(),
        )),
        amqp_queues,
        live.clone(),
        dc.clone(),
        gateway_id.clone(),
        replies,
    ));
    // Bolt on 7687: catalog logins only, since graphs
    // are a tenant's objects.
    let bolt_svc = Arc::new(bolt::BoltGraphService::new(
        Arc::clone(&login),
        tenants.as_ref().map(graphs::GatewayGraphs::shared),
        live.clone(),
        dc.clone(),
    ));
    // Sql.Query's `language`: Cypher and GQL through the graph
    // service, MongoDB commands through the document engine's front end.
    engine.languages.set_graphs(Arc::clone(&bolt_svc));
    engine.languages.set_mongo(Arc::clone(mongo_fe.shared()));
    let bolt_fe = Arc::new(bolt::BoltFrontend::new(bolt_svc));
    // Redis pub/sub hubs between gateways, on the peer service.
    let redis_peer = redis::hub::RedisPeerService::new(
        gateway_id.clone(),
        Arc::clone(&stores.dc),
        peer_tls.clone(),
        redis::mesh_opts(&live, &dc),
    );
    let redis_env = Arc::clone(redis_fe.env());
    let peer_host = Arc::new(PeerHost {
        login: Arc::clone(&login),
        core: Arc::clone(&core),
        sessions: Arc::clone(&sessions),
        gateway_id: gateway_id.clone(),
        lifecycle: lifecycle.clone(),
        queue_peer,
        redis_peer: Some(redis_peer.clone()),
    });
    let binds = bind_overrides(&ctx)?;
    let peer_bind = match binds.get("peer") {
        Some(a) => *a,
        None => live.get(&peer::PEER_BIND, &sctx).parse().map_err(|e| {
            SprigError::new(
                sprig_common::SprigCode::ConfigInvalid,
                format!("listener.peer.bind: {e}"),
            )
        })?,
    };
    let peer_tls_fwd = peer_tls.clone();
    let peer_server = peer::serve(peer_bind, peer_tls, peer_host, stop.clone()).await?;
    if let Some((addr, _)) = &peer_server {
        redis_peer.start(&redis_env, stop.clone());
        ctx.health
            .set_check("peer", true, format!("listening on {addr}"));
    } else {
        // Readiness reports it; workers then can't run triggers or sinks.
        tokio::spawn(peer::report_off(
            peer_bind,
            Arc::clone(&stores.dc),
            ctx.health.clone(),
            registrar.clone(),
            stop.clone(),
        ));
    }
    let peer_port = peer_server.as_ref().map(|(a, _)| a.port());

    let listeners = Arc::new(
        ListenerManager::new(
            {
                let fes = mysql
                    .register(Frontends::new())
                    .with(http_fe as Arc<dyn frontend::Frontend>)
                    .with(amqp_fe as Arc<dyn frontend::Frontend>)
                    .with(mongo_fe as Arc<dyn frontend::Frontend>)
                    .with(redis_fe as Arc<dyn frontend::Frontend>)
                    .with(bolt_fe as Arc<dyn frontend::Frontend>);
                match kafka_fe {
                    Some(k) => fes.with(k as Arc<dyn frontend::Frontend>),
                    None => fes,
                }
            },
            Arc::new(
                GatewayContext::with_sessions(clock.clone(), Arc::clone(&sessions))
                    .with_backends(Arc::clone(&backends))
                    .with_peers(Arc::clone(&peers))
                    .with_limits(Arc::clone(&limiter)),
            ),
        )
        .with_bind_overrides(binds),
    );
    // Connections of tenants served elsewhere are handed to that node, and
    // sessions of tenants this node stops leading close at a safe point.
    forward::init(forward::Host {
        listeners: Arc::clone(&listeners),
        peers: Arc::clone(&peers),
        tls: peer_tls_fwd,
    });
    forward::watch::start(Arc::clone(&sessions), stop.clone());
    // Subscribe before the first apply, so no change falls in between.
    let changes = live.subscribe(listener::live::LISTENER_KEYS);
    let report = listener::live::apply_current(&live, &dc, &certs, &listeners).await;
    tracing::info!(%role, applied = ?report.applied, not_applied = report.rejected.len(), "listeners applied");
    let follower = tokio::spawn(listener::live::follow(
        live.clone(),
        dc.clone(),
        Arc::clone(&certs),
        Arc::clone(&listeners),
        changes,
        listener::live::rejections(&report),
        stop.clone(),
    ));
    // The record's listener ports and load, kept current.
    let reporter = tokio::spawn(report_load(
        registrar.clone(),
        Arc::clone(&listeners),
        Arc::clone(&sessions),
        peer_port,
        stop.clone(),
    ));
    registrar.set_listeners(listener_ports(&listeners, peer_port).await);
    registrar.set_state(registry::GatewayState::Ready);

    metrics::gauge!("sprig_gateway_draining").set(0.0);
    ctx.health.set_ready();
    tracing::info!(%role, gateway = %gateway_id, slot = sessions.slot(), "ready");

    tokio::select! {
        () = ctx.shutdown.cancelled() => {}
        () = lifecycle.requested() => {}
    }

    // Drain.
    // 1. Draining: readiness off, the record says so; give load balancers
    //    time to notice.
    lifecycle.mark_draining();
    ctx.health.set_draining();
    registrar.set_state(registry::GatewayState::Draining);
    metrics::gauge!("sprig_gateway_draining").set(1.0);
    let drain = Duration::from_secs(live.get(&listener::settings::DRAIN_TIMEOUT_SECONDS, &sctx));
    let lb_delay = Duration::from_secs(live.get(&lifecycle::DRAIN_LB_DELAY_SECONDS, &sctx));
    // A replicated node first hands the units it leads to other voters, so
    // their clients move (39502) before this node's listeners close.
    ops::drain::shed_for_stop(drain.min(Duration::from_secs(30))).await;
    tracing::info!(event = "gateway.drain_started", %role, lb_delay_s = lb_delay.as_secs(), timeout_s = drain.as_secs(), "draining");
    tokio::time::sleep(lb_delay).await;
    // 2-4. Close the listeners; idle sessions close now, busy ones at their
    //    next safe point; open transaction handles get the same time.
    let marked = sessions.close_all_at_safe_point();
    tracing::info!(
        sessions = marked,
        "draining: listeners closed, sessions closing at safe points"
    );
    tokio::join!(listeners.shutdown(drain), engine.txns.wait_empty(drain));
    // 5. Stop everything; the registration lease is revoked as the
    //    registrar stops.
    stop.cancel();
    let _ = follower.await;
    let _ = reporter.await;
    let _ = txn_reaper.await;
    backends.shutdown();
    let _ = watcher.await;
    mysql.join().await;
    for t in login_tasks {
        let _ = t.await;
    }
    // The flusher's last flush, before the catalog pools close.
    if let Some(f) = flusher {
        let _ = f.await;
    }
    if let Some(t) = tenants {
        t.locator.close().await;
    }
    if let Some((_, t)) = peer_server {
        let _ = t.await;
    }
    let _ = registration.await;
    tracing::info!(%role, "drained");
    Ok(())
}

/// The port of every running listener, and the peer service's.
async fn listener_ports(
    listeners: &ListenerManager,
    peer: Option<u16>,
) -> std::collections::BTreeMap<String, u16> {
    let mut out = std::collections::BTreeMap::new();
    for keys in &listener::LISTENERS {
        if let Some(a) = listeners.local_addr(keys.name).await {
            out.insert(keys.name.to_owned(), a.port());
        }
    }
    if let Some(p) = peer {
        out.insert("peer".to_owned(), p);
    }
    out
}

/// Keeps the registration record's ports and load current.
async fn report_load(
    registrar: registry::Registrar,
    listeners: Arc<ListenerManager>,
    sessions: Arc<SessionTable>,
    peer: Option<u16>,
    stop: sprig_common::CancellationToken,
) {
    let mut tick = tokio::time::interval(registry::LOAD_PERIOD);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = tick.tick() => {}
        }
        let rows = sessions.list();
        let active = rows.iter().filter(|r| r.command != "Sleep").count();
        registrar.set_load(registry::Load {
            connections: rows.len() as u64,
            active: active as u64,
            cpu_pct: None,
            vectors: autovector::load(),
        });
        let ports = listener_ports(&listeners, peer).await;
        if ports != registrar.record().listeners {
            registrar.set_listeners(ports);
        }
    }
}

/// The gateway's side of the peer service.
struct PeerHost {
    login: Arc<sprig_auth::LoginService>,
    core: Arc<http::Core>,
    sessions: Arc<SessionTable>,
    gateway_id: String,
    lifecycle: lifecycle::Lifecycle,
    /// The queue relay, when the queue engine runs here.
    queue_peer: Option<amqp::peer::QueuePeerService>,
    /// The Redis pub/sub hubs.
    redis_peer: Option<redis::hub::RedisPeerService>,
}

#[async_trait::async_trait]
impl peer::PeerHost for PeerHost {
    fn queue_peer(&self) -> Option<amqp::peer::QueuePeerService> {
        self.queue_peer.clone()
    }

    fn redis_peer(&self) -> Option<redis::hub::RedisPeerService> {
        self.redis_peer.clone()
    }

    fn logic_peer(&self) -> Option<triggers::LogicPeerService> {
        Some(triggers::LogicPeerService::new(
            Arc::clone(&self.login),
            Arc::clone(&self.core.engine),
        ))
    }

    fn sessions(&self) -> &Arc<SessionTable> {
        &self.sessions
    }

    fn gateway_id(&self) -> String {
        self.gateway_id.clone()
    }

    fn drain(&self, reason: &str) -> bool {
        self.lifecycle.request_drain(reason)
    }

    async fn forwarded(
        &self,
        req: sprig_api::proto::internal::ForwardRequest,
    ) -> sprig_api::proto::internal::ForwardReply {
        http::rest::forwarded(&self.core, req).await
    }

    async fn handoff(
        &self,
        start: sprig_auth::handoff::HandoffStart,
        password: zeroize::Zeroizing<Vec<u8>>,
    ) -> sprig_auth::handoff::HandoffResult {
        sprig_auth::handoff::serve_handoff(&self.login, start, &password).await
    }

    async fn watch_changes(
        &self,
        req: sprig_api::proto::internal::WatchChangesRequest,
    ) -> tokio::sync::mpsc::Receiver<sprig_api::proto::internal::WatchChangesEvent> {
        http::changes::serve_relayed(&self.core, req).await
    }

    async fn inherited_members(
        &self,
        req: sprig_api::proto::internal::InheritedMembersRequest,
    ) -> sprig_common::Result<sprig_api::proto::internal::InheritedMembersReply> {
        let svc = self.core.engine.tenants.clone().ok_or_else(|| {
            sprig_common::SprigError::new(
                sprig_common::SprigCode::ForwardFailed,
                "this gateway serves no tenant catalogs",
            )
        })?;
        inherited::remote::serve(&svc, &req).await
    }

    async fn tail_feed(
        &self,
        req: sprig_api::proto::internal::TailFeedRequest,
    ) -> tokio::sync::mpsc::Receiver<sprig_api::proto::internal::TailFeedMessage> {
        mongo::feed_relay::serve(self.core.engine.tenants.clone(), req)
    }
}

/// `[gateway] listen_override`: this process's own listener addresses.
fn bind_overrides(
    ctx: &RoleContext,
) -> Result<std::collections::HashMap<String, std::net::SocketAddr>> {
    let mut binds = std::collections::HashMap::new();
    for (name, addr) in &ctx.config.gateway.listen_override {
        let a = addr.parse().map_err(|e| {
            SprigError::new(
                sprig_common::SprigCode::ConfigInvalid,
                format!("[gateway] listen_override.{name} = {addr:?}: {e}"),
            )
        })?;
        tracing::info!(listener = %name, bind = %a, "listener address overridden for this process");
        binds.insert(name.clone(), a);
    }
    Ok(binds)
}

/// The process's logins by `[gateway] login_mode`: tenant catalogs (the
/// default) with the tenant services, or the accounts file with its
/// watcher.
type Logins = (
    Arc<mysql::login::LoginService>,
    Option<Arc<tenant::TenantServices>>,
    Vec<tokio::task::JoinHandle<()>>,
);

fn logins(
    ctx: &RoleContext,
    live: &LiveSettings,
    backends: Arc<backend::Backends>,
    sessions: Arc<SessionTable>,
    clock: Arc<dyn Clock>,
    handoff: Arc<sprig_auth::handoff::HandoffConfig>,
) -> Result<Logins> {
    use sprig_auth::{CatalogLogins, FastCache, LoginService, LoginSource, MetaTenants};
    use sprig_common::config::LoginModeConfig;
    let fast_cache = Arc::new(FastCache::new(
        clock.clone(),
        sprig_auth::fast_cache::DEFAULT_TTL,
    ));
    let cfg = &ctx.config.gateway;
    let audit: Arc<dyn sprig_auth::audit::AuditSink> =
        Arc::new(sprig_auth::audit::LogAudit::new(ctx.config.node.id()));
    match cfg.effective_login_mode() {
        LoginModeConfig::AccountsFile => {
            let mut tasks = Vec::new();
            let accounts: Arc<dyn sprig_auth::AccountStore> = if let Some(path) = &cfg.accounts_file
            {
                let file = sprig_auth::FileAccounts::open(path)?;
                tasks.push(
                    file.spawn_watcher(sprig_auth::accounts::POLL_INTERVAL, ctx.shutdown.clone()),
                );
                file
            } else {
                tracing::warn!("no [gateway] accounts_file: every MySQL login is refused (1045)");
                Arc::new(sprig_auth::StaticAccounts::default())
            };
            tracing::info!(
                "logins from the accounts file (login_mode = accounts_file): names pass through"
            );
            let svc = LoginService::new(LoginSource::File(accounts), fast_cache)
                .with_clock(clock)
                .with_audit(audit);
            Ok((Arc::new(svc), None, tasks))
        }
        LoginModeConfig::Catalog => {
            let tenants = tenant::TenantServices::start(live, backends, sessions, clock.clone())?;
            // A replica's cached catalogs follow what replication applies.
            node_engine::follow_catalogs(tenants.cache.clone())?;
            // A replica counts the row changes it applies from the start (for
            // automatic statistics after it takes a unit's leadership).
            if node_engine::replicated_from_env() {
                crate::engine::engine()?;
            }
            let resolver = if let Some(p) = &cfg.backends_file {
                tenant::backends::TenantBackends::open(p, Arc::clone(&tenants.locator))?
            } else {
                tracing::warn!(
                    "no [gateway] backends_file: catalog logins fail with 39998 until one names a backend account"
                );
                tenant::backends::TenantBackends::none(Arc::clone(&tenants.locator))
            };
            // Per-user backend accounts, when configured.
            tenants.authz.configure(resolver.per_user());
            let catalogs = Arc::new(CatalogLogins::new(
                Arc::new(MetaTenants::new(
                    Arc::clone(&tenants.global),
                    sprig_auth::account::META_TENANTS_TTL,
                )),
                Arc::new(tenants.cache.clone()),
                Arc::new(resolver),
                Arc::new(sprig_auth::SettingsPolicy::new(
                    tenants.settings.clone(),
                    tenants.dc.clone(),
                )),
            ));
            // Tenant endpoints by TLS SNI, live.
            let sni = follow_sni_suffixes(
                Arc::clone(&catalogs),
                live.clone(),
                tenants.dc.clone(),
                ctx.shutdown.clone(),
            );
            tracing::info!("logins from tenant catalogs (login_mode = catalog)");
            // Failure counters and temporary locks in the tenants'
            // catalogs, audit events in the log (target sprig_audit).
            let state = sprig_auth::policy::CatalogLoginState::new(tenants.auth.clone());
            // External tokens: issuers' JWTs over MySQL,
            // Redis, MongoDB and HTTP, with just-in-time accounts written
            // to the tenants' catalogs.
            let tokens =
                sprig_auth::oidc::ExternalTokens::default().with_catalog(tenants.auth.clone());
            let svc = LoginService::new(LoginSource::Catalog(catalogs), fast_cache)
                .with_clock(clock)
                .with_login_state(Arc::new(state))
                .with_audit(audit)
                .with_handoff(handoff)
                .with_external_tokens(Arc::new(tokens));
            Ok((Arc::new(svc), Some(tenants), vec![sni]))
        }
    }
}

/// Applies `listener.tenant_sni_suffixes` to `logins` now and after every
/// change, until `shutdown`. A value
/// that isn't a list of DNS suffixes (only possible when it was written
/// around the controller's check) keeps the old list and raises
/// `SettingNotApplied`.
fn follow_sni_suffixes(
    logins: Arc<sprig_auth::CatalogLogins>,
    live: LiveSettings,
    dc: sprig_common::ids::DcId,
    shutdown: sprig_common::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    use sprig_auth::sni::{TENANT_SNI_SUFFIXES, parse};
    let apply = move |live: &LiveSettings| {
        let raw = live.get(
            &TENANT_SNI_SUFFIXES,
            &sprig_settings::SettingCtx::process(&dc),
        );
        match parse(&raw) {
            Ok(list) => {
                if *logins.sni_suffixes() != list {
                    tracing::info!(suffixes = ?list, "tenant endpoints by SNI changed");
                }
                logins.set_sni_suffixes(list);
            }
            Err(e) => sprig_settings::not_applied(
                "listener.tenant_sni_suffixes",
                &format!("{raw:?}: {e}"),
            ),
        }
    };
    let mut rx = live.watch(&TENANT_SNI_SUFFIXES);
    apply(&live);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                r = rx.changed() => if r.is_err() { return; },
            }
            apply(&live);
        }
    })
}

/// How often the gateway re-reads etcd's member list.
const DISCOVERY_PERIOD: Duration = Duration::from_secs(60);

/// The stores the settings mirrors read: the etcd tiers named by `[meta]`
/// (single-etcd mode when the global seeds are empty or the same), or, with
/// no seeds, an empty in-memory store, so every key keeps its default.
async fn settings_stores(ctx: &RoleContext) -> Result<SettingsStores> {
    let dc = ctx.config.node.dc.clone();
    let meta = &ctx.config.meta;
    if meta.dc_seeds.is_empty() {
        tracing::warn!(
            "no [meta] dc_seeds: settings are the built-in defaults and won't change live"
        );
        let mem = MemStore::new(Tier::Dc(dc));
        return SettingsStores::new(Arc::new(mem.with_tier(Tier::Global)), Arc::new(mem));
    }
    let tls = ctx
        .config
        .tls
        .as_ref()
        .map(EtcdTls::from_files)
        .transpose()?;
    // The gateway reads the global settings straight from the global tier,
    // not through the controllers' relay.
    let tiers = connect_tiers(dc, meta, tls, DEFAULT_REQUEST_TIMEOUT, true).await?;
    // Endpoint discovery, every 60 s (control.etcd_member_refresh_seconds'
    // default; the key is the controller's).
    let discovery = Arc::new(sprig_meta::discovery::Discovery::new(&tiers.dc));
    drop(discovery.spawn(|| DISCOVERY_PERIOD, ctx.shutdown.clone()));
    let global = tiers
        .global
        .ok_or_else(|| SprigError::internal("connect_tiers returned no global store"))?;
    let global: Arc<dyn MetaStore> = Arc::new(global);
    let dc: Arc<dyn MetaStore> = Arc::new(tiers.dc);
    // Two tiers: other DCs' shard maps and cluster records come through
    // their controllers' relay; one etcd serves them directly.
    let dc: Arc<dyn MetaStore> = if two_tier(meta) {
        Arc::new(sprig_meta::relay::RoutedStore::new(dc, Arc::clone(&global)))
    } else {
        dc
    };
    SettingsStores::new(global, dc)
}

/// Whether `[meta]` names a global tier apart from the DC's.
fn two_tier(meta: &sprig_common::config::MetaConfig) -> bool {
    let norm = |v: &[String]| {
        let mut v: Vec<String> = v
            .iter()
            .map(|s| s.trim_end_matches('/').to_owned())
            .collect();
        v.sort();
        v
    };
    !meta.global_seeds.is_empty() && norm(&meta.global_seeds) != norm(&meta.dc_seeds)
}

#[cfg(test)]
mod testutil;
