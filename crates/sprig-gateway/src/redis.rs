//! The Redis front end: the gateway answers RESP2 and
//! RESP3 on the `redis` listener, with `sprig-redis` doing the commands
//! over the key-value engine's tables.
//!
//! - **Logins**: `AUTH user pass` and `HELLO ... AUTH` run
//!   the same login as HTTP Basic and AMQP PLAIN (`ClearText`, the fast
//!   cache first). The tenant comes from the TLS server name, a dotted
//!   user name (`acme.alice`), or `listener.redis.tenant`. One-argument
//!   `AUTH` logs in as `redis.default_user`.
//! - **SQL**: a login opens the principal's own executor session, so name
//!   virtualization, privileges, the router and workload
//!   capture apply to every statement a command runs; the statements run
//!   in internal mode so the `__sprig_` element tables pass the
//!   reserved-name check.

mod cluster;
pub mod engine;
mod ftext;
pub mod hub;
mod keyspace_engine;
pub mod logic;
mod rls;
pub mod search;
pub(crate) mod sqlcall;

use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_auth::LoginSource;
use sprig_auth::account::parse_login;
use sprig_auth::mysql::{LoginRequest, LoginService};
use sprig_auth::store::LoginForm;
use sprig_common::ids::DcId;
use sprig_common::{Result, SprigError};
use sprig_kv::{Row, SqlError, SqlRunner};
use sprig_proto_mysql::auth::{AuthPath, AuthVerdict, LoginFlow, Outcome};
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::state::ProtoState;
use sprig_proto_mysql::{Caps, ColumnDef, ErrPacket, Framing, Persona};
use sprig_proto_redis::Frame;
use sprig_redis::session::{Auth, Login, wrongpass};
use sprig_settings::{Apply, HardBounds, LiveSettings, Scopes, Setting, SettingCtx};
use zeroize::Zeroizing;

use crate::frontend::{ClientConn, Frontend, GatewayContext, Protocol, TlsInfo};
use crate::pipeline::{
    EndOfRows, ExecCtx, LoginInfo, Request, ResultSink, RowFormat, RowValues, SessionExec,
    SharedExecutor, Wire,
};
use crate::session::{Session, SessionState, SessionTable};
use tokio::io::AsyncWriteExt as _;

type Text = Cow<'static, str>;

macro_rules! key {
    ($(#[$doc:meta])* $name:ident: $t:ty = $key:literal, $default:expr, $hard:expr, $text:literal) => {
        $(#[$doc])*
        pub static $name: Setting<$t> = Setting {
            key: $key,
            default: $default,
            scopes: Scopes::PROCESS,
            hard: $hard,
            apply: Apply::Live,
            operator_only: false,
            owner: 40,
            doc: $text,
        };
        sprig_settings::register!($name);
    };
}

key!(
    /// `listener.redis.tenant`: the tenant of plain user names.
    LISTENER_TENANT: Text = "listener.redis.tenant", Cow::Borrowed(""), HardBounds::NONE,
    "Tenant of plain user names on the Redis listener"
);
key!(
    /// `redis.server_version`.
    SERVER_VERSION: Text = "redis.server_version", Cow::Borrowed("7.2.0"), HardBounds::NONE,
    "HELLO and INFO version"
);
key!(
    /// `redis.databases`.
    DATABASES: u64 = "redis.databases", 16, HardBounds::range(1, 1024),
    "Highest SELECT index + 1"
);
key!(
    /// `redis.logical_database`.
    LOGICAL_DATABASE: Text = "redis.logical_database", Cow::Borrowed("redis"), HardBounds::NONE,
    "Home of the Redis databases' namespaces"
);
/// `redis.notify_keyspace_events`: Redis's flag string (`KEA`, `Kg$`, ...);
/// empty sends no keyspace notifications. A tenant's value (`CONFIG SET
/// notify-keyspace-events` writes it) turns them on for that tenant only.
pub static NOTIFY_KEYSPACE_EVENTS: Setting<Text> = Setting {
    key: "redis.notify_keyspace_events",
    default: Cow::Borrowed(""),
    // Tenant and global.
    scopes: Scopes(0b10_0100),
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: false,
    owner: 40,
    doc: "Keyspace notification classes (Redis's notify-keyspace-events), per tenant",
};
sprig_settings::register!(NOTIFY_KEYSPACE_EVENTS);
/// `redis.cluster_mode`: present the tenant's Redis databases as Redis
/// Cluster (SE1647): `CLUSTER SLOTS`, `SHARDS` and `NODES` name each slot
/// range's leader, a key whose slot another node serves is answered
/// `MOVED`, and connections stay on the node they reached. Off: every
/// connection is served for any key, on the tenant's leader.
pub static CLUSTER_MODE: Setting<bool> = Setting {
    key: "redis.cluster_mode",
    default: false,
    // Tenant and global.
    scopes: Scopes(0b10_0100),
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: false,
    owner: 40,
    doc: "Present Redis databases as Redis Cluster (MOVED, CLUSTER SLOTS), per tenant",
};
sprig_settings::register!(CLUSTER_MODE);
key!(
    /// `redis.default_user`: the login of one-argument `AUTH`.
    DEFAULT_USER: Text = "redis.default_user", Cow::Borrowed(""), HardBounds::NONE,
    "User for one-argument AUTH; empty refuses it"
);
key!(
    /// `redis.max_bulk_bytes`.
    MAX_BULK_BYTES: u64 = "redis.max_bulk_bytes", 16 << 20, HardBounds::range(1024, 512 << 20),
    "Largest bulk string"
);
key!(
    /// `redis.max_command_bytes`.
    MAX_COMMAND_BYTES: u64 = "redis.max_command_bytes", 64 << 20, HardBounds::range(1024, 1 << 30),
    "Largest command"
);
key!(
    /// `redis.max_multi_commands`.
    MAX_MULTI_COMMANDS: u64 = "redis.max_multi_commands", 10_000, HardBounds::range(1, 1_000_000),
    "Queued commands per MULTI"
);
key!(
    /// `redis.write_retries`.
    WRITE_RETRIES: u64 = "redis.write_retries", 10, HardBounds::range(0, 100),
    "Internal retries on conflicts"
);
key!(
    /// `redis.block_poll_ms`.
    BLOCK_POLL_MS: u64 = "redis.block_poll_ms", 1000, HardBounds::range(10, 60_000),
    "Safety poll for blocked clients"
);
key!(
    /// `redis.max_blocked_per_tenant`.
    MAX_BLOCKED_PER_TENANT: u64 = "redis.max_blocked_per_tenant", 10_000, HardBounds::range(1, 10_000_000),
    "Blocked clients per tenant per gateway"
);
key!(
    /// `redis.scan_small_key_elements`.
    SCAN_SMALL_KEY_ELEMENTS: u64 = "redis.scan_small_key_elements", 128, HardBounds::range(0, 100_000),
    "Element scans returned whole"
);
key!(
    /// `redis.lua_time_limit_ms`.
    LUA_TIME_LIMIT_MS: u64 = "redis.lua_time_limit_ms", 5000, HardBounds::range(10, 3_600_000),
    "Wall-time budget of one script"
);
key!(
    /// `redis.lua_memory_limit_mb`.
    LUA_MEMORY_LIMIT_MB: u64 = "redis.lua_memory_limit_mb", 32, HardBounds::range(1, 4096),
    "Lua heap of one run"
);
key!(
    /// `redis.lua_kill_after_ms`.
    LUA_KILL_AFTER_MS: u64 = "redis.lua_kill_after_ms", 1000, HardBounds::range(0, 3_600_000),
    "SCRIPT KILL stops only runs older than this"
);
key!(
    /// `redis.lua_undeclared_keys`: `refuse` or `same_shard`.
    LUA_UNDECLARED_KEYS: Text = "redis.lua_undeclared_keys", Cow::Borrowed("refuse"), HardBounds::NONE,
    "Keys a script may touch outside KEYS"
);

key!(
    /// `redis.guarded_batches`: the hottest writes as one compound
    /// statement.
    GUARDED_BATCHES: bool = "redis.guarded_batches", true, HardBounds::NONE,
    "Run SET, INCR, HSET, pushes, pops and ZADD as one guarded batch"
);

key!(
    /// `redis.sharded_pubsub_hubs`: hubs for sharded channels.
    SHARDED_PUBSUB_HUBS: u64 = "redis.sharded_pubsub_hubs", 8, HardBounds::range(1, 1024),
    "Hubs for sharded channels"
);

/// The hubs' timing from settings (read when the gateway starts).
#[must_use]
pub fn mesh_opts(live: &LiveSettings, dc: &DcId) -> sprig_redis::fabric::MeshOpts {
    let cx = SettingCtx::process(dc);
    sprig_redis::fabric::MeshOpts {
        sharded_hubs: u32::try_from(live.get(&SHARDED_PUBSUB_HUBS, &cx)).unwrap_or(8),
        ..sprig_redis::fabric::MeshOpts::default()
    }
}

fn read_config(live: &LiveSettings, dc: &DcId) -> sprig_redis::Config {
    let cx = SettingCtx::process(dc);
    let us = |x: u64| usize::try_from(x).unwrap_or(usize::MAX);
    // SQL reads the Redis databases as tables of this database.
    crate::engine::redistable::note_config(
        &live.get(&LOGICAL_DATABASE, &cx),
        u32::try_from(live.get(&DATABASES, &cx)).unwrap_or(16),
    );
    sprig_redis::Config {
        server_version: live.get(&SERVER_VERSION, &cx).into_owned(),
        databases: u32::try_from(live.get(&DATABASES, &cx)).unwrap_or(16),
        logical_database: live.get(&LOGICAL_DATABASE, &cx).into_owned(),
        max_multi_commands: us(live.get(&MAX_MULTI_COMMANDS, &cx)),
        write_retries: u32::try_from(live.get(&WRITE_RETRIES, &cx)).unwrap_or(3),
        block_poll: Duration::from_millis(live.get(&BLOCK_POLL_MS, &cx)),
        max_blocked_per_tenant: us(live.get(&MAX_BLOCKED_PER_TENANT, &cx)),
        scan_small_key_elements: us(live.get(&SCAN_SMALL_KEY_ELEMENTS, &cx)),
        lua_time_limit: Duration::from_millis(live.get(&LUA_TIME_LIMIT_MS, &cx)),
        lua_memory_bytes: us(live.get(&LUA_MEMORY_LIMIT_MB, &cx) << 20),
        lua_kill_after: Duration::from_millis(live.get(&LUA_KILL_AFTER_MS, &cx)),
        lua_undeclared_same_shard: live.get(&LUA_UNDECLARED_KEYS, &cx) == "same_shard",
        max_bulk_bytes: us(live.get(&MAX_BULK_BYTES, &cx)),
        max_command_bytes: us(live.get(&MAX_COMMAND_BYTES, &cx)),
        guarded_batches: live.get(&GUARDED_BATCHES, &cx),
        notify_keyspace_events: sprig_redis::keyspace::parse_flags(
            live.get(&NOTIFY_KEYSPACE_EVENTS, &cx).as_bytes(),
        )
        .map(sprig_redis::keyspace::flags_lossless)
        .unwrap_or_default(),
        ..sprig_redis::Config::default()
    }
}

/// Keyspace notifications' check: `SELECT` on the key
/// table and its row-level security over the row `{k: key}`, in the
/// subscriber's session (`exec::rls_images`).
#[derive(Debug)]
struct KeyImages;

impl sprig_redis::keyspace::KeyFilter for KeyImages {
    fn statement(&self, database: &str, table: &str, keys: &[Bytes]) -> String {
        use crate::exec::rls_images::{ImagesRequest, TableImages};
        let images = keys
            .iter()
            .map(|k| {
                let mut m = serde_json::Map::new();
                m.insert(
                    "k".into(),
                    serde_json::Value::String(String::from_utf8_lossy(k).into_owned()),
                );
                Some(m)
            })
            .collect();
        crate::exec::rls_images::statement(&ImagesRequest {
            tables: vec![TableImages {
                db: database.to_owned(),
                table: table.to_owned(),
                images,
            }],
            plain_binary: true,
            watch: false,
        })
    }

    fn visible(&self, rows: &[sprig_kv::sql::Row], keys: usize) -> Vec<bool> {
        use crate::exec::rls_images::{ImagesRequest, TableImages, answer};
        let req = ImagesRequest {
            tables: vec![TableImages {
                images: vec![None; keys],
                ..TableImages::default()
            }],
            plain_binary: true,
            watch: false,
        };
        let text: Vec<Vec<Option<String>>> = rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|c| c.as_ref().map(|b| String::from_utf8_lossy(b).into_owned()))
                    .collect()
            })
            .collect();
        answer(&req, &text).into_iter().next().unwrap_or_default()
    }
}

/// What the front end is built from.
pub struct RedisDeps {
    /// Logins.
    pub login: Arc<LoginService>,
    /// The shared executor.
    pub executor: SharedExecutor,
    /// The gateway's sessions.
    pub sessions: Arc<SessionTable>,
    /// Live settings.
    pub live: LiveSettings,
    /// This gateway's data center.
    pub dc: DcId,
    /// This gateway's id.
    pub gateway_id: String,
}

impl RedisFrontend {
    /// Starts keyspace notifications for the tenants of `svc`, from the
    /// change log.
    #[must_use]
    pub fn with_feed(self, svc: Arc<crate::tenant::TenantServices>) -> Self {
        self.node.install_keyspace(&self.env, svc);
        self
    }

    /// Presents tenants in `redis.cluster_mode` as Redis Cluster (SE1647),
    /// naming nodes from the gateway records in `store`.
    #[must_use]
    pub fn with_cluster(
        mut self,
        store: Arc<dyn sprig_meta::MetaStore>,
        registrar: crate::registry::Registrar,
    ) -> Self {
        let view = Arc::new(cluster::GatewayClusterView::new(
            store,
            registrar,
            Arc::clone(&self.node),
        ));
        self.env
            .set_cluster(Arc::clone(&view) as Arc<dyn sprig_redis::cluster::ClusterView>);
        self.cluster = Some(view);
        self
    }
}

/// The Redis front end.
pub struct RedisFrontend {
    d: Arc<RedisDeps>,
    env: Arc<sprig_redis::Env>,
    node: Arc<engine::NodeEngine>,
    /// The Redis Cluster presentation (SE1647), once given the registry.
    cluster: Option<Arc<cluster::GatewayClusterView>>,
}

impl std::fmt::Debug for RedisFrontend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisFrontend").finish_non_exhaustive()
    }
}

impl RedisFrontend {
    /// Builds the front end.
    #[must_use]
    pub fn new(d: RedisDeps) -> Self {
        let env = Arc::new(sprig_redis::Env::new(
            read_config(&d.live, &d.dc),
            &d.gateway_id,
        ));
        // FCALL of logic-layer functions.
        env.set_logic(Arc::new(logic::GatewayLogic));
        // FT.* on search indexes.
        env.set_search(Arc::new(search::GatewaySearch));
        // Keyspace notifications reach only subscribers who may read the
        // key.
        env.set_key_filter(Arc::new(KeyImages));
        // Tenants whose Redis databases live on the storage engine.
        let node = Arc::new(engine::NodeEngine::from_env(env.config().databases));
        env.set_engine(Arc::clone(&node) as Arc<dyn sprig_redis::engine::EngineBackend>);
        // The `KeyValue` API's namespaces on the engine share it (LLD 33).
        engine::register(&node);
        // `sprig_redis_commands_total`, from the connection loop's counts,
        // while this front end exists.
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let alive = Arc::downgrade(&env);
            rt.spawn(async move {
                let mut every = tokio::time::interval(COMMAND_COUNTS_EVERY);
                while alive.strong_count() > 0 {
                    every.tick().await;
                    publish_command_counts();
                }
            });
        }
        let d = Arc::new(d);
        // SQL's `CALL sprig.kv_*` opens its sessions with these (SE1920).
        sqlcall::register(&d);
        Self {
            d,
            env,
            node,
            cluster: None,
        }
    }

    /// The gateway's shared Redis state (the hubs join it).
    #[must_use]
    pub fn env(&self) -> &Arc<sprig_redis::Env> {
        &self.env
    }
}

/// How often the Redis commands answered are published.
const COMMAND_COUNTS_EVERY: Duration = Duration::from_secs(5);

/// Publishes `sprig_redis_commands_total` (`command`, `result`) from the
/// counts every Redis connection keeps ([`sprig_redis::stats`]).
fn publish_command_counts() {
    for (command, result, n) in sprig_redis::stats::snapshot() {
        metrics::counter!("sprig_redis_commands_total", "command" => command, "result" => result)
            .absolute(n);
    }
}

#[async_trait]
impl Frontend for RedisFrontend {
    fn protocol(&self) -> Protocol {
        Protocol::Redis
    }

    #[allow(clippy::too_many_lines)]
    async fn serve(&self, conn: ClientConn, _ctx: Arc<GatewayContext>) -> Result<()> {
        let cfg = read_config(&self.d.live, &self.d.dc);
        let limits = sprig_proto_redis::Limits {
            max_bulk: cfg.max_bulk_bytes,
            max_command: cfg.max_command_bytes,
        };
        self.env.set_config(cfg);
        let moved = sprig_common::CancellationToken::new();
        let done = sprig_common::CancellationToken::new();
        let auth = Arc::new(GatewayAuth {
            d: Arc::clone(&self.d),
            peer: conn.peer,
            listener: conn.listener.name,
            generation: conn.generation,
            tls: conn.tls_info(),
            moved: moved.clone(),
            done: done.clone(),
            reader: std::sync::atomic::AtomicBool::new(false),
            node: Arc::clone(&self.node),
            cluster: self.cluster.clone(),
            guard: std::sync::Mutex::new(None),
            identity: std::sync::Mutex::new(None),
        });
        let peer = conn.peer;
        // A reader connection handed here: its `READONLY` came before the
        // login, on the node that handed it over. A session moved here from
        // the tenant's former leader (SE1537): its identity and set-up.
        let (reader, moved_here) = resumed(&conn);
        if reader {
            auth.reader
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let mut sess = sprig_redis::Session::new(
            Arc::clone(&self.env) as Arc<sprig_redis::Env>,
            Arc::clone(&auth) as Arc<dyn Auth>,
            &peer.to_string(),
        );
        if reader {
            sess.set_reader();
        }
        if let Some(m) = &moved_here
            && !auth.resume_into(&mut sess, m).await
        {
            return Ok(());
        }
        let stop = conn.close_soon.clone();
        metrics::gauge!("sprig_redis_connections", "dc" => self.d.dc.to_string()).increment(1.0);
        let mut conn = conn;
        // Closes between commands on a drain or a listener change, or when
        // another node leads the tenant's unit now (the client reconnects).
        // Or, idle and holding nothing that lives only here, moves (SE1537).
        let served =
            sprig_redis::conn::serve_until_moved(&mut conn.stream, sess, limits, async move {
                tokio::select! {
                    () = stop.cancelled() => false,
                    () = moved.cancelled() => true,
                }
            });
        // A reader connection (`READONLY` before its login) reads the copy
        // here at most `reads.nearest_max_lag_ms` old and never older than
        // its token (`SPRIG.TOKEN`); on the leader the rules never apply.
        let r = match (
            crate::forward::enabled(),
            sprig_engine::reads::session_cell(),
        ) {
            (true, Some(token)) => {
                let k = crate::reader::knobs(0);
                let policy = sprig_engine::reads::ReadPolicy {
                    mode: sprig_engine::reads::ReadMode::Bounded { max_lag: k.nearest },
                    wait: k.wait,
                    token,
                };
                sprig_engine::reads::scope(policy, served).await
            }
            _ => served.await,
        };
        done.cancel();
        metrics::gauge!("sprig_redis_connections", "dc" => self.d.dc.to_string()).decrement(1.0);
        match r {
            Ok(sprig_redis::conn::Ended::Moved(m, rest)) => {
                move_session(&mut conn, &auth, &m, rest.freeze()).await;
            }
            Ok(sprig_redis::conn::Ended::HandOff(h, rest)) => {
                let handoff = crate::forward::Handoff {
                    listener: conn.listener.name,
                    protocol: Protocol::Redis,
                    peer,
                    tls: conn.tls_info(),
                    tenant: h.tenant,
                    // A reader connection is accepted on any replica.
                    resume: if h.reader {
                        r#"{"reader":true}"#.to_owned()
                    } else {
                        String::new()
                    },
                    prelude: rest.freeze(),
                    to: h.node,
                };
                if let Err(e) = crate::forward::splice(&mut conn.stream, handoff).await {
                    tracing::debug!(%peer, error = %e, "redis connection not handed over");
                    let msg = e.to_string().replace(['\r', '\n'], " ");
                    let _ = conn
                        .stream
                        .write_all(format!("-ERR {msg}\r\n").as_bytes())
                        .await;
                    let _ = conn.stream.flush().await;
                }
            }
            Ok(sprig_redis::conn::Ended::Closed) => {}
            Err(e) => tracing::debug!(%peer, error = %e, "redis connection ended"),
        }
        Ok(())
    }
}

/// What the node that handed this connection here said about it: a reader
/// connection (its `READONLY` came before the login, there), or a session
/// moved here from the tenant's former leader (SE1537).
fn resumed(conn: &ClientConn) -> (bool, Option<MovedResume>) {
    let resume = match &conn.stream {
        crate::frontend::MaybeTls::Forwarded(f) => f.take_resume(),
        _ => None,
    };
    let reader = resume
        .as_deref()
        .and_then(|j| serde_json::from_str::<serde_json::Value>(j).ok())
        .and_then(|v| v.get("reader").and_then(serde_json::Value::as_bool))
        .unwrap_or(false);
    let moved = resume
        .as_deref()
        .filter(|j| j.contains("\"moved\""))
        .and_then(|j| serde_json::from_str::<MovedResume>(j).ok());
    (reader, moved)
}

/// How long a moving session waits for this node to know the tenant's new
/// leader (a planned hand-off names it at once).
const MOVE_LEADER_WAIT: Duration = Duration::from_secs(2);

/// How long a node a session moved to waits for the tenant's catalog
/// before it takes the session (SE1537).
const MOVE_CATALOG_WAIT: Duration = Duration::from_secs(2);

/// Moves a Redis session that this node no longer serves to the tenant's
/// new leader (SE1537), its identity going as a login hand-off's does: a
/// forwarded connection through the node that accepted it (`moved`), a
/// connection made here through a splice from here. When neither can (no
/// leader known, an accepting node of an older build), the connection
/// closes as before and the client reconnects.
async fn move_session(
    conn: &mut ClientConn,
    auth: &GatewayAuth,
    m: &sprig_redis::Moving,
    rest: Bytes,
) {
    let peer = conn.peer;
    let Some(resume) = auth.moved_resume(m) else {
        return;
    };
    let Some(tenant) = auth
        .identity
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
        .and_then(|w| w.tenant)
    else {
        return;
    };
    let me = crate::node_engine::raft_id_from_env().unwrap_or(0);
    let deadline = std::time::Instant::now() + MOVE_LEADER_WAIT;
    let leader = loop {
        match crate::node_engine::tenant_leader(tenant) {
            crate::node_engine::UnitLeader::Node(n) if n != me => break n,
            _ if std::time::Instant::now() >= deadline => {
                tracing::info!(%peer, tenant, "redis: no new leader known for a moving session; the connection closes");
                return;
            }
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    if let crate::frontend::MaybeTls::Forwarded(f) = &mut conn.stream {
        if !f.can_move() {
            // An accepting node of an older build: close, as before.
            return;
        }
        match f.move_to(leader, resume, &rest).await {
            Ok(()) => {
                tracing::debug!(%peer, tenant, leader, "redis: a forwarded session moved to the tenant's new leader");
            }
            Err(e) => {
                tracing::info!(%peer, tenant, error = %e, "redis: a session didn't move; the connection closes");
            }
        }
    } else {
        let handoff = crate::forward::Handoff {
            listener: conn.listener.name,
            protocol: Protocol::Redis,
            peer,
            tls: conn.tls_info(),
            tenant,
            resume,
            prelude: rest,
            to: leader,
        };
        if let Err(e) = crate::forward::splice(&mut conn.stream, handoff).await {
            tracing::info!(%peer, tenant, error = %e, "redis: a session didn't move; the connection closes");
        }
    }
}

/// The login for one connection.
struct GatewayAuth {
    d: Arc<RedisDeps>,
    peer: SocketAddr,
    listener: &'static str,
    generation: u64,
    tls: Option<TlsInfo>,
    /// Cancelled when another node leads the logged-in tenant's unit.
    moved: sprig_common::CancellationToken,
    /// Cancelled when the connection ends.
    done: sprig_common::CancellationToken,
    /// A reader connection ([`Auth::serve_reader_elsewhere`]): it doesn't
    /// follow its tenant's leader.
    reader: std::sync::atomic::AtomicBool,
    /// The node's Redis databases on the engine.
    node: Arc<engine::NodeEngine>,
    /// The Redis Cluster presentation: a tenant in cluster mode stays on
    /// the node its connection reached.
    cluster: Option<Arc<cluster::GatewayClusterView>>,
    /// Row-level security per key for the last login ([`rls`], SE1191).
    guard: std::sync::Mutex<Option<Arc<rls::RedisRls>>>,
    /// The last login's identity as a login hand-off carries it (its
    /// principal and verified token), for moving the session to the
    /// tenant's new leader (SE1537). Never a credential.
    identity: std::sync::Mutex<Option<sprig_auth::handoff::PrincipalWire>>,
}

/// A Redis session moving to the tenant's new leader, as the resume JSON
/// of its hand-off (SE1537): the login's identity, taken from the mutually
/// authenticated peer as a login hand-off's principal is, and what the
/// client set up.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct MovedResume {
    moved: sprig_auth::handoff::PrincipalWire,
    #[serde(default)]
    resp3: bool,
    #[serde(default)]
    db: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lib_name: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lib_ver: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dc_hint: Option<String>,
}

impl MovedResume {
    fn session(&self) -> sprig_redis::Moving {
        sprig_redis::Moving {
            resp3: self.resp3,
            db: self.db,
            name: self.name.clone(),
            lib_name: self.lib_name.clone(),
            lib_ver: self.lib_ver.clone(),
            dc_hint: self.dc_hint.clone(),
        }
    }
}

impl GatewayAuth {
    /// The row-level security per key of a login as `principal` (SE1191).
    fn rls_of(
        &self,
        principal: &crate::session::Principal,
        claims: Option<Arc<serde_json::Value>>,
    ) -> Option<Arc<rls::RedisRls>> {
        let (t, svc) = (principal.tenant?, self.node.services()?);
        Some(Arc::new(rls::RedisRls::new(
            svc,
            t,
            rls::Opener {
                sessions: Arc::clone(&self.d.sessions),
                executor: Arc::clone(&self.d.executor),
                principal: principal.clone(),
                listener: self.listener,
                generation: self.generation,
                peer: self.peer,
                tls: self.tls.clone(),
                claims,
            },
        )))
    }

    /// The login name an `AUTH` with `user` (`None`: the default user)
    /// stands for.
    fn named(&self, user: Option<&[u8]>) -> Option<String> {
        let user = match user {
            Some(u) => String::from_utf8_lossy(u).into_owned(),
            None => self
                .d
                .live
                .get(&DEFAULT_USER, &SettingCtx::process(&self.d.dc))
                .into_owned(),
        };
        (!user.is_empty()).then(|| self.login_name(&user))
    }

    /// `user` as sent, or `<listener tenant>.<user>`.
    fn login_name(&self, user: &str) -> String {
        let bound = self
            .d
            .live
            .get(&LISTENER_TENANT, &SettingCtx::process(&self.d.dc));
        if bound.is_empty() || user.contains('.') {
            return user.to_owned();
        }
        let sni_names_tenant = match (
            self.d.login.source(),
            self.tls.as_ref().and_then(|t| t.sni.as_deref()),
        ) {
            (LoginSource::Catalog(cl), Some(sni)) => {
                parse_login(user, Some(sni), &cl.sni_suffixes(), 255)
                    .is_some_and(|p| matches!(p.form, LoginForm::Plain))
            }
            _ => false,
        };
        if sni_names_tenant {
            user.to_owned()
        } else {
            format!("{bound}.{user}")
        }
    }
}

#[async_trait]
impl Auth for GatewayAuth {
    async fn serve_elsewhere(&self, user: Option<&[u8]>) -> Option<sprig_redis::HandOff> {
        if !crate::forward::enabled() {
            return None;
        }
        let name = self.named(user)?;
        let sni = self.tls.as_ref().and_then(|t| t.sni.as_deref());
        let tenant = self
            .d
            .login
            .tenant_of(&name, sni, sprig_auth::admin::MAX_NAME)
            .await?;
        // A tenant presented as Redis Cluster is served where its client
        // connected: keys another node serves are answered MOVED (SE1647).
        if let Some(c) = &self.cluster
            && c.prime(tenant.0).await
        {
            crate::forward::count_direct(Protocol::Redis);
            return None;
        }
        match crate::forward::route(tenant.0, Protocol::Redis).await {
            crate::forward::Route::Node(node) => Some(sprig_redis::HandOff {
                node,
                tenant: tenant.0,
                reader: false,
            }),
            crate::forward::Route::Here => {
                crate::forward::count_direct(Protocol::Redis);
                None
            }
        }
    }

    async fn serve_reader_elsewhere(&self, user: Option<&[u8]>) -> Option<sprig_redis::HandOff> {
        if !crate::forward::enabled() {
            return None;
        }
        self.reader
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let name = self.named(user)?;
        let sni = self.tls.as_ref().and_then(|t| t.sni.as_deref());
        let tenant = self
            .d
            .login
            .tenant_of(&name, sni, sprig_auth::admin::MAX_NAME)
            .await?;
        match crate::forward::route_reader(tenant.0, Protocol::Redis, u64::from(self.peer.port()))
            .await
        {
            crate::forward::Route::Node(node) => Some(sprig_redis::HandOff {
                node,
                tenant: tenant.0,
                reader: true,
            }),
            crate::forward::Route::Here => {
                crate::forward::count_direct(Protocol::Redis);
                None
            }
        }
    }

    fn engine_guard(&self) -> Option<Arc<dyn sprig_redis::engine::EngineGuard>> {
        self.guard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .map(|g| g as Arc<dyn sprig_redis::engine::EngineGuard>)
    }

    async fn login(&self, user: Option<&[u8]>, pass: &[u8]) -> std::result::Result<Login, Frame> {
        let user = if let Some(u) = user {
            String::from_utf8_lossy(u).into_owned()
        } else {
            let d = self
                .d
                .live
                .get(&DEFAULT_USER, &SettingCtx::process(&self.d.dc))
                .into_owned();
            if d.is_empty() {
                return Err(Frame::err(
                    "AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
                ));
            }
            d
        };
        if self.d.login.admit(self.peer.ip()).is_err() {
            return Err(wrongpass());
        }
        let name = self.login_name(&user);
        // Decided here, handed to an allowed DC, or refused (residency).
        let mut login = self
            .d
            .login
            .begin_http(LoginRequest {
                persona: Persona::MySql84,
                login_name: name.into_bytes(),
                sni: self.tls.as_ref().and_then(|t| t.sni.clone()),
                client_ip: self.peer.ip(),
                tls: self.tls.is_some(),
                client_cert: self.tls.as_ref().is_some_and(|t| t.client_cert),
                client_dn: self.tls.as_ref().and_then(|t| t.client_dn.clone()),
                can_handle_expired_password: false,
            })
            .await;
        // The password may be an issuer's token (an external token) for
        // an account with the `token` method.
        login.allow_tokens(sprig_auth::oidc::TokenProtocol::Redis);
        let password = pass.to_vec();
        let (outcome, path) = if login.check_clear_fast(&password) {
            (Outcome::Verified, AuthPath::Fast)
        } else if login.check_password(Zeroizing::new(password)).await {
            (Outcome::Verified, AuthPath::Full)
        } else {
            (Outcome::WrongCredentials, AuthPath::Full)
        };
        let verdict = login.decide(outcome, path).await;
        let principal = match (&verdict, login.principal()) {
            (AuthVerdict::Accept, Some(p)) if p.tenant.is_some() => p.clone(),
            _ => {
                metrics::counter!("sprig_redis_auth_total", "result" => "failed").increment(1);
                // WRONGPASS for every reason, but an unfinished restore
                // (39561, SE1960) says so: the client must learn to retry
                // or cancel it.
                return Err(match &verdict {
                    AuthVerdict::Refuse(e)
                        if e.code == sprig_common::SprigCode::RestoreUnfinished.number() =>
                    {
                        Frame::err(&e.message)
                    }
                    _ => wrongpass(),
                });
            }
        };
        metrics::counter!("sprig_redis_auth_total", "result" => "ok").increment(1);
        *self
            .identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(
            sprig_auth::handoff::PrincipalWire::accepted(&principal, login.token()),
        );
        // SPRIG_CLAIM(): the claims of the issuer's token the login used.
        let claims = login.token().map(|t| std::sync::Arc::clone(&t.claims));
        self.open_login(&principal, claims)
    }
}

impl GatewayAuth {
    /// The session of a login as `principal` (decided here, or a moved
    /// session's identity): its executor session, its claims, its
    /// row-level security, and the watch that moves it when another node
    /// leads its tenant's unit.
    fn open_login(
        &self,
        principal: &crate::session::Principal,
        claims: Option<Arc<serde_json::Value>>,
    ) -> std::result::Result<Login, Frame> {
        if let Some(t) = principal.tenant
            && crate::forward::enabled()
            && !self.reader.load(std::sync::atomic::Ordering::Relaxed)
            && !self.cluster.as_ref().is_some_and(|c| {
                sprig_redis::cluster::ClusterView::cluster_mode(c.as_ref(), &t.0.to_string())
            })
        {
            let (moved, done) = (self.moved.clone(), self.done.clone());
            tokio::spawn(async move {
                let w = crate::forward::watch::Watched::new(t.0);
                tokio::select! {
                    () = w.moved() => moved.cancel(),
                    () = done.cancelled() => {}
                }
            });
        }
        let scope = principal
            .tenant
            .map_or_else(String::new, |t| t.0.to_string());
        let user_name = principal.user.clone();
        let mut sql = SqlSession::open(
            &self.d.sessions,
            &self.d.executor,
            principal,
            self.listener,
            self.generation,
            self.peer,
            self.tls.clone(),
        )
        .map_err(|e| Frame::err(&e.message))?;
        sql.exec.set_claims(claims.clone());
        // The SQL database the Redis databases read in, on a tenant that
        // has none yet (SE1970); off the login's path.
        if let (Some(t), Some(svc)) = (principal.tenant, self.node.services())
            && !self.reader.load(std::sync::atomic::Ordering::Relaxed)
        {
            tokio::spawn(async move { crate::engine::redistable::ensure_home(&svc, t).await });
        }
        // Row-level security per key on its Redis databases (SE1191).
        *self
            .guard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = self.rls_of(principal, claims);
        Ok(Login {
            sql: Box::new(sql),
            scope,
            user: user_name,
        })
    }

    /// The login of a session moved here from the tenant's former leader
    /// (SE1537): the identity it carries, as a login hand-off's (the same
    /// principal and token, so the same privileges and row-level security).
    fn moved_login(
        &self,
        wire: &sprig_auth::handoff::PrincipalWire,
    ) -> std::result::Result<Login, Frame> {
        let principal = wire.principal().map_err(|e| Frame::err(&e.to_string()))?;
        let Some(tenant) = principal.tenant else {
            return Err(wrongpass());
        };
        // No fresh login here: an unfinished restore is checked as a login
        // checks it (SE1960).
        crate::restore_guard::check(tenant).map_err(|e| Frame::err(&e.to_string()))?;
        let claims = wire
            .verified_token()
            .ok()
            .flatten()
            .map(|t| std::sync::Arc::clone(&t.claims));
        *self
            .identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(wire.clone());
        self.open_login(&principal, claims)
    }

    /// Starts `sess` as the session `m` moved here (SE1537). False when its
    /// identity is refused here: the connection closes.
    async fn resume_into(&self, sess: &mut sprig_redis::Session, m: &MovedResume) -> bool {
        // The tenant's catalog first, as a login has it read: on a node the
        // tenant just came to, every privilege check answers "can't tell",
        // which is no (NOPERM), until it is.
        // A catalog already cached here will do (the move's target loads it
        // before the leadership comes, ops/moves.rs): statements read the
        // newest one anyway; waiting for the latest held every moved
        // session up to 2 s on a new leader (SE1876).
        if let (Ok(p), Some(svc)) = (m.moved.principal(), self.node.services())
            && let Some(t) = p.tenant
            && svc.cache.cached(t).is_none()
        {
            let got = tokio::time::timeout(
                MOVE_CATALOG_WAIT,
                svc.cache.get(t, sprig_catalog::Freshness::Latest),
            )
            .await;
            if !matches!(got, Ok(Ok(_))) {
                tracing::info!(peer = %self.peer, tenant = t.0, "redis: a moved session's tenant catalog wasn't read here; the connection closes");
                return false;
            }
        }
        let Ok(login) = self.moved_login(&m.moved) else {
            tracing::info!(peer = %self.peer, "redis: a moved session's identity was refused here; the connection closes");
            return false;
        };
        sess.resume_moved(login, &m.session()).await;
        true
    }

    /// The resume of this session moving with `m` (SE1537).
    fn moved_resume(&self, m: &sprig_redis::Moving) -> Option<String> {
        let wire = self
            .identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()?;
        serde_json::to_string(&MovedResume {
            moved: wire,
            resp3: m.resp3,
            db: m.db,
            name: m.name.clone(),
            lib_name: m.lib_name.clone(),
            lib_ver: m.lib_ver.clone(),
            dc_hint: m.dc_hint.clone(),
        })
        .ok()
    }
}

/// The persona of the executor sessions the Redis front end and the
/// key-value API run their statements in. Their statements are
/// MariaDB's own (compound statements included) and their replies are
/// read as text, so the MySQL 8.4 persona's compatibility work (integer
/// result metadata, which parses every statement that returns a
/// computed integer, and the MySQL text rewrites) only costs time, as in
/// the MongoDB front end's sessions.
const PERSONA: Persona = Persona::MariaDb;

/// The capabilities the executor sees.
fn caps() -> Caps {
    let mut c = Caps::server_default(PERSONA);
    c.remove(Caps::SSL | Caps::COMPRESS | Caps::ZSTD_COMPRESSION_ALGORITHM | Caps::LOCAL_FILES);
    c
}

/// Collects one statement's result.
#[derive(Default)]
struct Collect {
    columns: usize,
    /// The columns, for binary rows (prepared statements).
    defs: Vec<ColumnDef>,
    binary: bool,
    rows: Vec<Row>,
    affected: u64,
    error: Option<SprigError>,
    done: bool,
}

#[async_trait]
impl ResultSink for Collect {
    fn wire(&self) -> Wire {
        Wire {
            persona: PERSONA,
            caps: caps(),
        }
    }

    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        self.columns = columns.len();
        self.binary = format == RowFormat::Binary;
        self.defs = columns.to_vec();
        Ok(())
    }

    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        let r = match values {
            RowValues::Text(v) => v.iter().map(|c| c.map(<[u8]>::to_vec)).collect(),
            RowValues::Binary(v) => v.iter().map(value_text).collect(),
        };
        self.rows.push(r);
        Ok(())
    }

    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        let r = if self.binary {
            sprig_proto_mysql::resultset::decode_binary_row(&payload, &self.defs)?
                .iter()
                .map(value_text)
                .collect()
        } else {
            sprig_proto_mysql::resultset::decode_text_row(&payload, self.columns)?
                .into_iter()
                .map(|c| c.map(<[u8]>::to_vec))
                .collect()
        };
        self.rows.push(r);
        Ok(())
    }

    async fn end_rows(&mut self, _end: EndOfRows) -> Result<()> {
        self.done = true;
        Ok(())
    }

    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.affected = ok.affected_rows;
        self.done = true;
        Ok(())
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        self.error = Some(SprigError {
            kind: err.kind,
            message: err.message.clone(),
            retryable: err.retryable,
            source: None,
        });
        self.done = true;
        Ok(())
    }

    async fn column_list(&mut self, _c: &[ColumnDef], _e: EndOfRows) -> Result<()> {
        Err(SprigError::internal(
            "COM_FIELD_LIST from the Redis front end",
        ))
    }

    async fn local_infile_request(&mut self, _f: &[u8]) -> Result<()> {
        Err(SprigError::standard(
            3948,
            *b"42000",
            "Loading local data is disabled",
        ))
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    fn finished(&self) -> bool {
        self.done
    }
}

/// A binary protocol value as the text protocol carries it (the Redis
/// front end's prepared reads return integers and byte strings).
fn value_text(v: &sprig_proto_mysql::Value) -> Option<Vec<u8>> {
    use std::fmt::Write as _;

    use sprig_proto_mysql::Value;
    Some(match v {
        Value::Null => return None,
        Value::Int(i) => i.to_string().into_bytes(),
        Value::UInt(u) => u.to_string().into_bytes(),
        Value::Float(f) => f.to_string().into_bytes(),
        Value::Double(f) => f.to_string().into_bytes(),
        Value::Bytes(b) => b.to_vec(),
        Value::DateTime(d) => {
            let mut t = format!("{:04}-{:02}-{:02}", d.year, d.month, d.day);
            if d.hour > 0 || d.minute > 0 || d.second > 0 || d.micro > 0 {
                let _ = write!(t, " {:02}:{:02}:{:02}", d.hour, d.minute, d.second);
            }
            if d.micro > 0 {
                let _ = write!(t, ".{:06}", d.micro);
            }
            t.into_bytes()
        }
        Value::Time(t) => format!(
            "{}{:02}:{:02}:{:02}",
            if t.negative { "-" } else { "" },
            u64::from(t.days) * 24 + u64::from(t.hour),
            t.minute,
            t.second
        )
        .into_bytes(),
    })
}

/// Whether reads run as prepared statements: on unless the process has
/// `SPRIGDB_REDIS_PREPARED_READS=off` (for comparisons), read once.
fn prepared_reads_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("SPRIGDB_REDIS_PREPARED_READS").map_or(true, |v| v != "off"))
}

/// Statements a session keeps prepared; past this many the oldest are
/// closed.
const MAX_PREPARED: usize = 32;

fn sql_error(e: &SprigError) -> SqlError {
    let p = ErrPacket::from_error(PERSONA, e);
    SqlError {
        errno: Some(p.code),
        message: p.message,
    }
}

/// One executor session of a Redis login (also the API's key-value calls).
pub(crate) struct SqlSession {
    session: Session,
    exec: Box<dyn SessionExec>,
    proto: ProtoState,
    /// Statements prepared in this session, by text, in order of
    /// preparing.
    prepared: Vec<(String, crate::pipeline::StmtRef)>,
}

impl SqlSession {
    /// Whether the session's user holds `action` on `name` of database
    /// `db` (a grant on the name or on the database): the `KeyValue` API's
    /// check on a namespace stored on the engine, where no statement runs.
    pub(crate) fn may(&self, action: sprig_auth::authz::Action, db: &str, name: &str) -> bool {
        self.exec.holds_privilege_on(action, db, Some(name)) == Some(true)
    }

    /// The session's row-level security predicate on relation `db`.`name`
    /// (`SessionExec::row_policy_predicate`): the `KeyValue` API's guard on
    /// a namespace stored on the engine (`http::kv::guard`).
    pub(crate) async fn row_policy_predicate(
        &mut self,
        db: &str,
        name: &str,
        qual: &str,
        using: &[sprig_sql::rls::Cmd],
        check: Option<u8>,
    ) -> Option<Result<Option<String>>> {
        let id = self.session.id;
        self.exec
            .row_policy_predicate(id, db, name, qual, using, check)
            .await
    }

    /// The session's row-level security conditions on key table
    /// `db`.`name` for the key filter (`SessionExec::row_policy_texts`,
    /// SE1430).
    pub(crate) async fn row_policy_texts(
        &mut self,
        db: &str,
        name: &str,
        qual: &str,
    ) -> Option<Result<Option<crate::tenant::rls::PolicyTexts>>> {
        let id = self.session.id;
        let collation = self.proto.collation;
        self.exec
            .row_policy_texts(id, db, name, qual, collation)
            .await
    }

    /// Opens the principal's own executor session.
    pub(crate) fn open(
        sessions: &Arc<SessionTable>,
        executor: &SharedExecutor,
        principal: &crate::session::Principal,
        listener: &'static str,
        generation: u64,
        peer: SocketAddr,
        tls: Option<TlsInfo>,
    ) -> Result<Self> {
        let mut session =
            sessions.open_parts(Protocol::Redis, listener, generation, peer, tls.clone())?;
        session.set_principal(principal.clone());
        session.set_state(SessionState::Ready);
        let proto = ProtoState {
            persona: PERSONA,
            caps: caps(),
            collation: u16::from(PERSONA.greeting_collation()),
            multi_statements: false,
            framing: Framing::Plain,
            max_packet: 64 * 1024 * 1024,
            tls: tls.map(|t| sprig_proto_mysql::state::TlsInfo {
                version: t.version,
                cipher: t.cipher,
                sni: t.sni,
            }),
            nonce: [0; 20],
        };
        let exec = executor.open(&LoginInfo {
            principal: principal.clone(),
            persona: PERSONA,
        });
        Ok(Self {
            session,
            exec,
            proto,
            prepared: Vec::new(),
        })
    }

    /// Runs one request in internal mode: its collected result.
    async fn request(
        &mut self,
        req: Request,
        what: &'static str,
    ) -> std::result::Result<(Collect, crate::pipeline::ExecSummary), SqlError> {
        let mut sink = Collect::default();
        self.session.begin_command(what, None);
        self.exec.set_internal(true);
        let r = {
            let mut cx = ExecCtx {
                session: &mut self.session,
                proto: &self.proto,
                db: None,
            };
            self.exec.execute(&mut cx, req, &mut sink).await
        };
        self.exec.set_internal(false);
        self.session.end_command();
        let summary = r.map_err(|e| sql_error(&e))?;
        if let Some(e) = sink.error.take() {
            return Err(sql_error(&e));
        }
        Ok((sink, summary))
    }

    /// The statement `sql` prepared in this session (prepared now when it
    /// isn't yet).
    async fn statement(
        &mut self,
        sql: &str,
    ) -> std::result::Result<crate::pipeline::StmtRef, SqlError> {
        if let Some((_, s)) = self.prepared.iter().find(|(t, _)| t == sql) {
            return Ok(*s);
        }
        if self.prepared.len() >= MAX_PREPARED {
            let (_, old) = self.prepared.remove(0);
            let _ = self
                .request(Request::CloseStmt { stmt: old }, "Close stmt")
                .await;
        }
        let (_, summary) = self
            .request(
                Request::Prepare {
                    sql: Bytes::copy_from_slice(sql.as_bytes()),
                },
                "Prepare",
            )
            .await?;
        let stmt = summary
            .prepared
            .map(|m| m.stmt)
            .ok_or_else(|| sql_error(&SprigError::internal("a prepare without a statement")))?;
        self.prepared.push((sql.to_owned(), stmt));
        Ok(stmt)
    }

    /// Runs `sql` prepared, with `params` bound as binary strings (`BLOB`,
    /// compared byte for byte); an execute the statement no longer fits
    /// (1243 unknown handler, 1615 re-prepare, a table changed under it)
    /// is prepared once more and run again.
    async fn run_bound(
        &mut self,
        sql: &str,
        params: &[&[u8]],
    ) -> std::result::Result<Collect, SqlError> {
        use sprig_proto_mysql::command::{BoundParam, ParamValue};
        use sprig_proto_mysql::resultset::column_type as ct;
        let mut again = false;
        loop {
            let stmt = self.statement(sql).await?;
            let req = Request::Execute {
                stmt,
                raw: sprig_proto_mysql::command::StmtExecute {
                    stmt_id: 0,
                    flags: 0,
                    iterations: 1,
                    raw_params: Bytes::new(),
                    params: None,
                },
                params: sprig_proto_mysql::command::ExecuteParams {
                    new_params_bound: true,
                    params: params
                        .iter()
                        .map(|p| BoundParam {
                            param_type: u16::from(ct::BLOB),
                            name: Bytes::new(),
                            value: ParamValue::Value(sprig_proto_mysql::Value::Bytes(
                                Bytes::copy_from_slice(p),
                            )),
                        })
                        .collect(),
                },
            };
            match self.request(req, "Execute").await {
                Ok((sink, _)) => return Ok(sink),
                Err(e) if !again && matches!(e.errno, Some(1243 | 1615 | 1146 | 1054)) => {
                    again = true;
                    self.prepared.retain(|(t, _)| t != sql);
                    let _ = self
                        .request(Request::CloseStmt { stmt }, "Close stmt")
                        .await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn run(&mut self, sql: &str) -> std::result::Result<Collect, SqlError> {
        self.run_as(sql, true).await
    }

    /// `sql` as the session's own statement (`internal`: SprigDB's, which
    /// may name internal objects) or as the client's (`SPRIG.QUERY`).
    async fn run_as(
        &mut self,
        sql: &str,
        internal: bool,
    ) -> std::result::Result<Collect, SqlError> {
        let mut sink = Collect::default();
        // The processlist's text: the first 1,024 characters.
        let end = sql.char_indices().nth(1024).map_or(sql.len(), |(i, _)| i);
        self.session
            .begin_command("Query", Some(sql[..end].to_owned()));
        self.exec.set_internal(internal);
        let r = {
            let mut cx = ExecCtx {
                session: &mut self.session,
                proto: &self.proto,
                db: None,
            };
            let req = Request::Query {
                sql: Bytes::copy_from_slice(sql.as_bytes()),
                attrs: QueryAttrs::default(),
            };
            self.exec.execute(&mut cx, req, &mut sink).await
        };
        self.exec.set_internal(false);
        self.session.end_command();
        if let Err(e) = r {
            return Err(sql_error(&e));
        }
        if let Some(e) = sink.error.take() {
            return Err(sql_error(&e));
        }
        Ok(sink)
    }
}

impl Drop for SqlSession {
    fn drop(&mut self) {
        self.session.set_state(SessionState::Closing);
    }
}

#[async_trait]
impl SqlRunner for SqlSession {
    async fn query(&mut self, sql: &str) -> std::result::Result<Vec<Row>, SqlError> {
        Ok(self.run(sql).await?.rows)
    }

    async fn exec(&mut self, sql: &str) -> std::result::Result<u64, SqlError> {
        Ok(self.run(sql).await?.affected)
    }

    fn client_dc(&mut self, raw: Option<&str>) {
        // The session's statements count as traffic from this
        // DC (an unknown or missing id as none), as MySQL's `sprig_dc`.
        self.session.client_dc = crate::dc::hint("redis", raw).known();
    }

    fn row_policy_binds(&self, object: u64) -> Option<bool> {
        self.exec.row_policy_binds(object)
    }

    fn engine_placed(&self, database: &str) -> bool {
        self.exec.engine_database(database)
    }

    fn holds_on_database(&self, rights: &[sprig_kv::sql::DbRight], database: &str) -> Option<bool> {
        use sprig_auth::authz::Action;
        use sprig_kv::sql::DbRight;
        // A client's session: always an answer, and "can't tell" is no.
        Some(rights.iter().all(|r| {
            let action = match r {
                DbRight::Select => Action::Select,
                DbRight::Insert => Action::Insert,
                DbRight::Update => Action::Update,
                DbRight::Delete => Action::Delete,
                DbRight::Drop => Action::Drop,
                DbRight::Execute => Action::Execute,
                DbRight::CreateRoutine => Action::CreateRoutine,
                DbRight::AlterRoutine => Action::AlterRoutine,
            };
            self.exec.holds_privilege_on(action, database, None) == Some(true)
        }))
    }

    fn multi_results(&self) -> bool {
        // `Collect` keeps the rows of every result set.
        true
    }

    fn prepares(&self) -> bool {
        prepared_reads_on()
    }

    async fn query_bound(
        &mut self,
        sql: &str,
        params: &[&[u8]],
    ) -> std::result::Result<Vec<Row>, SqlError> {
        Ok(self.run_bound(sql, params).await?.rows)
    }

    async fn query_columns(
        &mut self,
        sql: &str,
    ) -> std::result::Result<sprig_kv::sql::Table, SqlError> {
        let c = self.run_as(sql, false).await?;
        let columns = c
            .defs
            .iter()
            .map(|d| sprig_kv::sql::Column {
                name: String::from_utf8_lossy(&d.name).into_owned(),
                ty: d.col_type,
                unsigned: d.is_unsigned(),
            })
            .collect();
        Ok(sprig_kv::sql::Table {
            columns,
            rows: c.rows,
        })
    }
}
