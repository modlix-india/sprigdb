//! Redis databases stored on SprigDB's own storage engine.
//!
//! Every tenant's Redis databases live on the engine: their data commands
//! run there (`sprig-redis-engine`), never on MariaDB.
//!
//! They run on the node's one engine ([`crate::node_engine`]), opened on
//! first use. If it can't open, those tenants' data commands are refused
//! with an error: their keys are never read from or written to MariaDB
//! instead.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_proto_redis::Frame;
use sprig_redis::engine::{EngineBackend, EngineDatabase, session_command};
use sprig_redis_engine::{Backend, EngineUnit, Tenants};

/// The node's [`NodeEngine`], for the `KeyValue` API's namespaces stored
/// on the engine (the last one the Redis front end made).
fn node() -> &'static std::sync::Mutex<std::sync::Weak<NodeEngine>> {
    static N: OnceLock<std::sync::Mutex<std::sync::Weak<NodeEngine>>> = OnceLock::new();
    N.get_or_init(|| std::sync::Mutex::new(std::sync::Weak::new()))
}

/// Makes `n` the node's engine backend for the `KeyValue` API.
pub(crate) fn register(n: &Arc<NodeEngine>) {
    *node()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::downgrade(n);
}

/// The node's Redis-layout backend on the engine (opened on first use),
/// for the `KeyValue` API's namespaces (LLD 33 step 1); `None` when the
/// engine didn't open.
pub(crate) fn node_backend() -> Option<Arc<Backend<EngineUnit>>> {
    let n = node()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .upgrade()?;
    n.backend().cloned()
}

/// Redis database `db` of `tenant` for SQL's `CALL sprig.kv_*` (SE1920):
/// the database the Redis listener's commands reach (with the tenant's
/// keyspace notification flags, as a login's `SELECT` gets it), and that
/// database's engine object, for a command run inside an SQL transaction.
/// `None` when the node's engine didn't open.
pub(crate) fn sql_database(
    tenant: u64,
    db: u32,
    placed: bool,
) -> Option<(Arc<dyn EngineDatabase>, crate::http::kv::guard::NsDb)> {
    let n = node()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .upgrade()?;
    let listener = n.database(&tenant.to_string(), db, placed)?;
    let object = n.backend()?.placed_db(tenant, db, true)?;
    Some((listener, object))
}

/// The node's Redis databases on the engine, started on first use.
#[derive(Debug)]
pub struct NodeEngine {
    tenants: Tenants,
    databases: u32,
    open: OnceLock<Option<Arc<Backend<EngineUnit>>>>,
    /// Keyspace notifications (installed with the tenants' services).
    keyspace: OnceLock<KeyspaceSetup>,
}

/// What keyspace notifications start from, once the engine opens.
struct KeyspaceSetup {
    env: std::sync::Weak<sprig_redis::Env>,
    svc: Arc<crate::tenant::TenantServices>,
    on: OnceLock<Arc<super::keyspace_engine::EngineKeyspace>>,
}

impl std::fmt::Debug for KeyspaceSetup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyspaceSetup").finish_non_exhaustive()
    }
}

impl NodeEngine {
    /// From the environment; `databases` is `redis.databases`.
    #[must_use]
    pub fn from_env(databases: u32) -> Self {
        // Every tenant: the engine is the only key-value store.
        let tenants = Tenants::All;
        Self {
            tenants,
            databases,
            open: OnceLock::new(),
            keyspace: OnceLock::new(),
        }
    }

    /// Keyspace notifications of the engine's databases, for the tenants
    /// of `svc` (they start with the engine).
    pub(crate) fn install_keyspace(
        &self,
        env: &Arc<sprig_redis::Env>,
        svc: Arc<crate::tenant::TenantServices>,
    ) {
        let _ = self.keyspace.set(KeyspaceSetup {
            env: Arc::downgrade(env),
            svc,
            on: OnceLock::new(),
        });
    }

    /// The tenants' services (installed with keyspace notifications):
    /// row-level security per key reads their catalogs (`redis::rls`).
    pub(crate) fn services(&self) -> Option<Arc<crate::tenant::TenantServices>> {
        self.keyspace.get().map(|k| Arc::clone(&k.svc))
    }

    /// The running notifications, started on first use.
    fn keyspace(&self) -> Option<&Arc<super::keyspace_engine::EngineKeyspace>> {
        let k = self.keyspace.get()?;
        if let Some(on) = k.on.get() {
            return Some(on);
        }
        let backend = Arc::clone(self.backend()?);
        let env = k.env.upgrade()?;
        Some(k.on.get_or_init(|| {
            super::keyspace_engine::EngineKeyspace::start(&env, backend, Arc::clone(&k.svc))
        }))
    }

    fn backend(&self) -> Option<&Arc<Backend<EngineUnit>>> {
        self.open.get_or_init(|| self.start()).as_ref()
    }

    /// Takes the node's engine and starts the sweeper.
    fn start(&self) -> Option<Arc<Backend<EngineUnit>>> {
        // FT.SEARCH's full-text terms: words, query language, scores.
        sprig_redis_engine::db::set_text_host(Arc::new(super::ftext::RedisText));
        match crate::node_engine::engine() {
            Ok(engine) => {
                // On a replicated node, a batch refused after the unit's
                // leadership moved to another node, or while this node hands
                // it over, is answered at once (SE831, SE1878): retried here
                // it can't succeed.
                let probe: sprig_redis_engine::LeaderProbe =
                    Arc::new(crate::node_engine::retry_elsewhere);
                let b = Arc::new(Backend::new(
                    Arc::new(EngineUnit::on_engine(engine).with_leader_probe(probe)),
                    self.tenants.clone(),
                    self.databases,
                ));
                // Expired keys nobody touches again: Redis's 10 passes a
                // second.
                drop(b.spawn_sweeper(Duration::from_millis(100)));
                tracing::info!("redis databases on the storage engine");
                Some(b)
            }
            Err(e) => {
                tracing::error!(error = %e, "redis on the storage engine not started");
                None
            }
        }
    }
}

impl EngineBackend for NodeEngine {
    fn read_token(&self, raise: Option<u64>) -> u64 {
        match raise {
            Some(t) => crate::reader::raise_session_token(t),
            // Writes commit in rounds shared by connections (one commit per
            // batch, led by whichever connection's task runs the round), so
            // the connection's own cell may miss its last commit: what this
            // node made visible covers it.
            None => crate::reader::session_token().max(crate::reader::node_token()),
        }
    }

    fn database(&self, scope: &str, db: u32, placed: bool) -> Option<Arc<dyn EngineDatabase>> {
        let tenant: u64 = scope.parse().ok()?;
        if !placed && !self.tenants.has(tenant) {
            return None;
        }
        match self.backend() {
            Some(b) => {
                // The tenant's keyspace notification flags.
                if let Some(k) = self.keyspace() {
                    k.touch(tenant);
                }
                b.placed_db(tenant, db, true).map(|d| {
                    Arc::new(Searching::new(d as Arc<dyn EngineDatabase>, scope, db)) as Arc<_>
                })
            }
            // The tenant's keys belong on the engine and it didn't open:
            // refuse, rather than let the session use the key-value tables.
            None => Some(Arc::new(Unavailable)),
        }
    }

    fn set_keyspace_flags(&self, scope: &str, flags: u16) {
        let Ok(tenant) = scope.parse::<u64>() else {
            return;
        };
        match self.keyspace() {
            Some(k) => k.config_set(tenant, flags),
            None => {
                if let Some(b) = self.backend() {
                    b.set_flags(tenant, flags);
                }
            }
        }
    }
}

/// A database on the engine with `FT.AGGREGATE` (SE1784): the engine
/// finds the matches (`FT.SEARCH`, every field of every match, inside the
/// login's row-level security scope when one binds it), and the gateway
/// runs the pipeline over them (`sprig_search::ft_agg`, as for the
/// earlier key-value tables). It reads every match, so past
/// `search.max_window` it is refused (39827). Its `WITHCURSOR` keeps the
/// rest of the rows for `FT.CURSOR` of this connection only (the cursor
/// table the key-value tables' path uses). Every other command goes to the
/// engine as it is.
#[derive(Debug)]
struct Searching {
    inner: Arc<dyn EngineDatabase>,
    tenant: String,
    db: u32,
    /// Who reads this connection's cursors: unique per connection.
    holder: String,
}

/// The most matches an `FT.AGGREGATE` reads without a window.
const AGG_ALL: usize = 1_000_000;

impl Searching {
    fn new(inner: Arc<dyn EngineDatabase>, tenant: &str, db: u32) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            inner,
            tenant: tenant.to_owned(),
            db,
            holder: format!("\0engine-connection-{n}"),
        }
    }

    fn owner(&self, index: &[u8]) -> super::search::cursors::Owner {
        super::search::cursors::Owner::of_parts(
            &self.tenant,
            &self.holder,
            self.db,
            &String::from_utf8_lossy(index),
        )
    }

    /// `FT.CURSOR READ idx id [COUNT n]`, `FT.CURSOR DEL idx id`,
    /// `FT.CURSOR GC idx`, of this connection's cursors.
    fn cursor(&self, a: &[Bytes], resp3: bool) -> Frame {
        use super::search::cursors;
        let sub = a
            .get(1)
            .map(|x| String::from_utf8_lossy(x).to_ascii_uppercase())
            .unwrap_or_default();
        let (Some(index), true) = (a.get(2), matches!(sub.as_str(), "READ" | "DEL" | "GC")) else {
            return Frame::error(format!(
                "SEARCH_UNKNOWN_SUBCOMMAND unknown subcommand '{sub}'. Try FT.CURSOR HELP."
            ));
        };
        if sub == "GC" {
            cursors::sweep();
            return Frame::Integer(0);
        }
        let Some(id) = a
            .get(3)
            .and_then(|x| std::str::from_utf8(x).ok())
            .and_then(|x| x.parse::<i64>().ok())
            .filter(|n| *n > 0)
        else {
            return Frame::error("SEARCH_BAD_CURSOR Bad cursor ID");
        };
        let owner = self.owner(index);
        if sub == "DEL" {
            return if cursors::remove(&owner, id) {
                Frame::ok()
            } else {
                Frame::error("SEARCH_CURSOR_NOT_FOUND Cursor does not exist")
            };
        }
        let count = match (a.get(4), a.get(5)) {
            (None, _) => None,
            (Some(k), Some(n)) if k.eq_ignore_ascii_case(b"COUNT") && a.len() == 6 => {
                match sprig_search::ft_agg::cursor_number(Some(n), "COUNT") {
                    Ok(n) => Some(usize::try_from(n).unwrap_or(usize::MAX)),
                    Err(e) => return super::search::error_frame(&e),
                }
            }
            _ => {
                return Frame::error(
                    "SEARCH_WRONG_ARGS wrong number of arguments for 'FT.CURSOR|READ' command",
                );
            }
        };
        match cursors::read(&owner, id, count) {
            Some((rows, next)) => Frame::Array(vec![
                super::search::rows_reply(resp3, 0, &rows),
                Frame::Integer(next),
            ]),
            None => Frame::error(format!(
                "SEARCH_CURSOR_NOT_FOUND Cursor not found, id: {id}"
            )),
        }
    }

    async fn aggregate(&self, a: &[Bytes], resp3: bool) -> Frame {
        use sprig_search::ft_agg::{self, AggVal, Row};
        if a.len() < 3 {
            return Frame::err("wrong number of arguments for 'FT.AGGREGATE' command");
        }
        let rest: Vec<&[u8]> = a[3..].iter().map(|x| &x[..]).collect();
        let plan = match ft_agg::parse_plan(&rest) {
            Ok(p) => p,
            Err(e) => return super::search::error_frame(&e),
        };
        let window = crate::search::service().map(|s| s.knobs().max_window);
        let mut q: Vec<Bytes> = vec![
            Bytes::from_static(b"FT.SEARCH"),
            a[1].clone(),
            a[2].clone(),
            Bytes::from_static(b"LIMIT"),
            Bytes::from_static(b"0"),
            Bytes::from(window.map_or(AGG_ALL, |w| w.saturating_add(1)).to_string()),
            Bytes::from_static(b"DIALECT"),
            Bytes::from(plan.dialect.to_string()),
        ];
        if !plan.params.is_empty() {
            q.push(Bytes::from_static(b"PARAMS"));
            q.push(Bytes::from((plan.params.len() * 2).to_string()));
            for (k, v) in &plan.params {
                q.push(Bytes::from(k.clone()));
                q.push(Bytes::from(v.clone()));
            }
        }
        let reply = self.inner.run(&[&q[..]], false).await.into_iter().next();
        let Some(Frame::Array(items)) = reply else {
            return reply.unwrap_or_else(|| Frame::err("no reply from the search"));
        };
        let mut it = items.into_iter();
        let total = match it.next() {
            Some(Frame::Integer(n)) => usize::try_from(n).unwrap_or(0),
            _ => 0,
        };
        if let Some(w) = window
            && total > w
        {
            metrics::counter!("sprig_search_window_exceeded_total").increment(1);
            return super::search::error_frame(&crate::search::visible::too_many(w));
        }
        let needed = plan.fields_needed();
        let text = |b: &Bytes| String::from_utf8_lossy(b).into_owned();
        let mut rows: Vec<Row> = Vec::new();
        while let Some(_key) = it.next() {
            let Some(Frame::Array(fields)) = it.next() else {
                continue;
            };
            let mut pairs: Vec<(String, String)> = Vec::new();
            let mut f = fields.into_iter();
            while let (Some(k), Some(v)) = (f.next(), f.next()) {
                if let (Frame::Bulk(k), Frame::Bulk(v)) = (k, v) {
                    pairs.push((text(&k), text(&v)));
                }
            }
            let row: Row = match &needed {
                None => pairs
                    .into_iter()
                    .map(|(k, v)| (k, AggVal::Str(v)))
                    .collect(),
                Some(names) => names
                    .iter()
                    .filter_map(|n| {
                        pairs
                            .iter()
                            .find(|(k, _)| k == n)
                            .map(|(_, v)| (n.clone(), AggVal::Str(v.clone())))
                    })
                    .collect(),
            };
            rows.push(row);
        }
        let (count, rows) = match plan.run(rows) {
            Ok(x) => x,
            Err(e) => return super::search::error_frame(&e),
        };
        let count = i64::try_from(count).unwrap_or(i64::MAX);
        let Some(c) = plan.cursor else {
            return super::search::rows_reply(resp3, count, &rows);
        };
        // WITHCURSOR: the first COUNT rows now, the rest kept for this
        // connection's FT.CURSOR READ.
        let mut rest: std::collections::VecDeque<Row> = rows.into();
        let first: Vec<Row> = rest.drain(..c.count.min(rest.len())).collect();
        let id = if rest.is_empty() {
            0
        } else {
            match super::search::cursors::open(self.owner(&a[1]), rest, c) {
                Ok(id) => id,
                Err(e) => return super::search::error_frame(&e),
            }
        };
        Frame::Array(vec![
            super::search::rows_reply(resp3, count, &first),
            Frame::Integer(id),
        ])
    }
}

/// `FT.AGGREGATE` and `FT.CURSOR`: the gateway's.
fn is_aggregate(c: &[Bytes]) -> bool {
    c.first().is_some_and(|n| {
        n.eq_ignore_ascii_case(b"ft.aggregate") || n.eq_ignore_ascii_case(b"ft.cursor")
    })
}

#[async_trait]
impl EngineDatabase for Searching {
    fn runs(&self, name: &str) -> bool {
        name == "ft.aggregate" || name == "ft.cursor" || self.inner.runs(name)
    }

    fn led_elsewhere(&self) -> bool {
        self.inner.led_elsewhere()
    }

    async fn run(&self, cmds: &[&[Bytes]], resp3: bool) -> Vec<Frame> {
        if !cmds.iter().any(|c| is_aggregate(c)) {
            return self.inner.run(cmds, resp3).await;
        }
        // Each FT.AGGREGATE on its own, the others in batches between.
        let mut out = Vec::with_capacity(cmds.len());
        let mut start = 0;
        for (i, c) in cmds.iter().enumerate() {
            if !is_aggregate(c) {
                continue;
            }
            if start < i {
                out.extend(self.inner.run(&cmds[start..i], resp3).await);
            }
            out.push(if c[0].eq_ignore_ascii_case(b"ft.cursor") {
                self.cursor(c, resp3)
            } else {
                self.aggregate(c, resp3).await
            });
            start = i + 1;
        }
        if start < cmds.len() {
            out.extend(self.inner.run(&cmds[start..], resp3).await);
        }
        out
    }

    async fn watch(&self, keys: &[Bytes]) -> Vec<sprig_redis::engine::Watched> {
        self.inner.watch(keys).await
    }

    async fn exec(
        &self,
        cmds: &[&[Bytes]],
        watched: &[sprig_redis::engine::Watched],
        resp3: bool,
    ) -> Option<Vec<Frame>> {
        // Inside MULTI the engine refuses FT.* as it refuses its own.
        self.inner.exec(cmds, watched, resp3).await
    }

    async fn script(
        &self,
        watched: &[sprig_redis::engine::Watched],
    ) -> Result<Option<Box<dyn sprig_redis::engine::EngineScript>>, Frame> {
        self.inner.script(watched).await
    }

    async fn lua_get(
        &self,
        store: sprig_redis::engine::LuaStore,
        name: &[u8],
    ) -> Result<Option<Bytes>, Frame> {
        self.inner.lua_get(store, name).await
    }

    async fn lua_swap(
        &self,
        store: sprig_redis::engine::LuaStore,
        name: &[u8],
        expect: Option<Option<Bytes>>,
        new: Option<Bytes>,
    ) -> Result<bool, Frame> {
        self.inner.lua_swap(store, name, expect, new).await
    }

    async fn lua_clear(&self, store: sprig_redis::engine::LuaStore) -> Result<(), Frame> {
        self.inner.lua_clear(store).await
    }
}

/// A database of a tenant on the engine, on a node whose engine failed to
/// open: every data command is refused. The session still answers
/// connection, server and pub/sub commands.
#[derive(Debug)]
struct Unavailable;

#[async_trait]
impl EngineDatabase for Unavailable {
    fn runs(&self, name: &str) -> bool {
        !session_command(name)
    }

    async fn run(&self, cmds: &[&[Bytes]], _resp3: bool) -> Vec<Frame> {
        cmds.iter()
            .map(|_| {
                Frame::err(
                    "this database is stored on the SprigDB engine, which failed to start on this node; see the node's log",
                )
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_node_without_its_engine_refuses_data_commands() {
        let d = Unavailable;
        assert!(d.runs("get") && d.runs("zadd") && d.runs("eval"));
        assert!(!d.runs("ping") && !d.runs("select") && !d.runs("subscribe"));
        let get = [Bytes::from_static(b"GET"), Bytes::from_static(b"k")];
        let replies = d.run(&[&get[..], &get[..]], false).await;
        assert_eq!(replies.len(), 2);
        for r in replies {
            assert!(
                matches!(&r, Frame::Error(e) if e.starts_with(b"ERR this database is stored on the SprigDB engine")),
                "{r:?}"
            );
        }
    }
}
