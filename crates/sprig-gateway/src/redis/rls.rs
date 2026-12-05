//! Row-level security per key on Redis databases stored on the engine
//! (SE1191): the policies on `redis.db<n>` (its catalog object,
//! `engine::kvcat`, SE1190) bind the Redis listener's commands as they bind
//! `SELECT ... FROM redis.db<n>` and the `KeyValue` API on a namespace
//! (`http::kv::guard`, whose checks this runs).
//!
//! ```text
//! each login                     a RedisRls (the session's EngineGuard); every
//!                                engine database the session selects is
//!                                wrapped in a GuardedDb
//! a command, no database of the  straight to the engine (the cached catalog
//!   tenant with security on        is read again only after a load published)
//! a database with security on    the login's own SQL session (opened then)
//!   that binds the login           asks about the keys, as the API's guard:
//!                                  hidden keys read as absent, writes 39363,
//!                                  KEYS/SCAN filtered, DBSIZE counted in SQL,
//!                                  FT.* searches inside the engine's search
//!                                  scope (visible documents only, SE1784),
//!                                  SORT BY/GET, RANDOMKEY, FLUSHDB 39366
//! a pipeline                     checked first, then run as one batch, when
//!                                  no check reads a key (a policy on k alone,
//!                                  the key filter); else one by one, each
//!                                  check seeing the last command's effect
//! MULTI/EXEC                     each command checked before the transaction;
//!                                a refused one answers its error in EXEC's
//!                                reply and the others run (Redis's runtime
//!                                errors); keys an earlier command of it wrote
//!                                count as the login's
//! WATCH                          an existing hidden key is watched as a key
//!                                that never changes
//! EVAL, FCALL (and EXEC with     39366 while any database of the tenant binds
//!   them)                          the login (a script may SELECT any)
//! FLUSHALL, SWAPDB, MOVE, COPY   39366 when another database they reach binds
//!   ... DB                         the login
//! keyspace notifications,        a key's name reaches the login only when the
//!   PUBSUB CHANNELS                row (k) passes its SELECT policies or the
//!                                  key is visible to it
//! ```
//!
//! The checks are the API's guard's, through its key filter (SE1430): the
//! login's policies on each database compiled once per catalog change,
//! evaluated in memory per key (`http::kv::keyfilter`); a policy that
//! doesn't compile runs the guard's statements.
//!
//! As for the API's guard, the checks and the command are separate steps:
//! a concurrent change of a key between them, by a session a policy lets
//! write it, is not re-checked.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use sprig_auth::authz::rls::RlsState;
use sprig_catalog::cache::CatalogFollow;
use sprig_catalog::{Freshness, TenantCatalog};
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_redis::Frame;
use sprig_redis::engine::{EngineDatabase, EngineGuard, EngineScript, LuaStore, Watched};

use super::SqlSession;
use crate::engine::kvcat;
use crate::frontend::TlsInfo;
use crate::http::kv::guard::{After, Built, Guard, HIDDEN, NsDb};
use crate::http::kv::keyfilter::{self, KeyFilter};
use crate::pipeline::SharedExecutor;
use crate::session::{Principal, SessionTable};

/// What opens the login's SQL session for the guard.
pub(super) struct Opener {
    pub(super) sessions: Arc<SessionTable>,
    pub(super) executor: SharedExecutor,
    pub(super) principal: Principal,
    pub(super) listener: &'static str,
    pub(super) generation: u64,
    pub(super) peer: SocketAddr,
    pub(super) tls: Option<TlsInfo>,
    /// `SPRIG_CLAIM()`'s claims.
    pub(super) claims: Option<Arc<serde_json::Value>>,
}

/// Row-level security per key for one login on its tenant's Redis
/// databases (see the module docs).
#[derive(Debug, Clone)]
pub(crate) struct RedisRls(Arc<Core>);

struct Core {
    svc: Arc<crate::tenant::TenantServices>,
    tenant: TenantId,
    open: Opener,
    /// What the cached catalog says, read again after a load published.
    fast: Mutex<Fast>,
    /// The guard and its SQL session, opened when a policy first applies.
    guard: tokio::sync::Mutex<Option<Guard>>,
}

impl std::fmt::Debug for Core {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisRls")
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct Fast {
    follow: Option<CatalogFollow>,
    /// The Redis databases whose key table has row-level security on.
    on: Vec<u32>,
    known: bool,
    /// Whether their policies bind the login, as asked since the catalog
    /// last changed (a user they don't bind, the owner, asks no more).
    binds: HashMap<u32, bool>,
    /// The login's policies on each database that binds it, compiled since
    /// the catalog last changed (`None`: they don't compile).
    filters: HashMap<u32, Option<Arc<KeyFilter>>>,
    /// `rls.key_filter`, as read at most [`SETTING_LIFE`] ago.
    filter_on: Option<(bool, Instant)>,
}

/// How long the login keeps its reading of `rls.key_filter`.
const SETTING_LIFE: Duration = Duration::from_secs(1);

/// Which Redis databases have row-level security on.
#[derive(Debug, Clone, PartialEq, Eq)]
enum On {
    /// None of the tenant's.
    None,
    /// These.
    Some(Vec<u32>),
}

impl On {
    fn has(&self, n: u32) -> bool {
        matches!(self, On::Some(v) if v.contains(&n))
    }
}

/// The Redis databases of `cat` whose key table has row-level security on.
fn enabled(cat: &TenantCatalog) -> Vec<u32> {
    let mut v: Vec<u32> = RlsState::of(cat)
        .map(|s| {
            s.rows()
                .security
                .iter()
                .filter(|r| r.enabled)
                .filter_map(|r| kvcat::redis_of(r.object_id))
                .filter(|(_, rel)| *rel == 0)
                .map(|(n, _)| n)
                .collect()
        })
        .unwrap_or_default();
    v.sort_unstable();
    v.dedup();
    v
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A command's error as Redis replies it.
fn frame_of(e: &SprigError) -> Frame {
    match e.code() {
        Some(c) => sprig_redis::reply::sprig(c, &e.message),
        None => Frame::err(&e.message),
    }
}

fn unsupported(what: &str) -> SprigError {
    sprig_sql::rls::unsupported(&format!(
        "{what} on Redis databases with row-level security"
    ))
}

/// The Redis database index `a`, when it is one.
fn db_index(a: &[u8]) -> Option<u32> {
    std::str::from_utf8(a).ok()?.parse().ok()
}

/// The other Redis databases command `cmd` (name first, lower case in
/// `name`) reaches from database `here`; `None` for `FLUSHALL` (all).
fn reaches(name: &str, cmd: &[Bytes], here: u32) -> Option<Vec<u32>> {
    Some(match name {
        "flushall" => return None,
        "swapdb" => cmd
            .iter()
            .skip(1)
            .take(2)
            .filter_map(|a| db_index(a))
            .collect(),
        "move" => cmd.get(2).and_then(|a| db_index(a)).into_iter().collect(),
        "copy" => {
            let mut v = Vec::new();
            let mut i = 3;
            while i + 1 < cmd.len() {
                if cmd[i].eq_ignore_ascii_case(b"db")
                    && let Some(d) = db_index(&cmd[i + 1])
                    && d != here
                {
                    v.push(d);
                }
                i += 1;
            }
            v
        }
        _ => Vec::new(),
    })
}

/// Whether `cmd` may reach another database than the selected one.
fn cross_db(cmd: &[Bytes]) -> bool {
    cmd.first().is_some_and(|n| {
        [&b"flushall"[..], b"swapdb", b"move", b"copy"]
            .iter()
            .any(|c| n.eq_ignore_ascii_case(c))
    })
}

impl RedisRls {
    pub(super) fn new(
        svc: Arc<crate::tenant::TenantServices>,
        tenant: TenantId,
        open: Opener,
    ) -> Self {
        Self(Arc::new(Core {
            svc,
            tenant,
            open,
            fast: Mutex::new(Fast::default()),
            guard: tokio::sync::Mutex::new(None),
        }))
    }
}

impl Core {
    /// Which databases have security on: the cached answer until the
    /// tenant's catalog cache publishes a load.
    async fn on(&self) -> Result<On> {
        {
            let f = lock(&self.fast);
            if f.known && f.follow.as_ref().is_some_and(|w| !w.changed()) {
                return Ok(if f.on.is_empty() {
                    On::None
                } else {
                    On::Some(f.on.clone())
                });
            }
        }
        // A new follow first, so a load published after the read below
        // marks this stale again.
        let mut follow = self.svc.cache.follow(self.tenant);
        if let Some(w) = follow.as_mut() {
            w.mark_seen();
        }
        let cat = match self.svc.cache.cached(self.tenant) {
            Some(c) => c,
            None => self.svc.cache.get(self.tenant, Freshness::ANY).await?,
        };
        let on = enabled(&cat);
        let mut f = lock(&self.fast);
        f.known = follow.is_some();
        f.follow = follow;
        f.on.clone_from(&on);
        f.binds.clear();
        f.filters.clear();
        Ok(if on.is_empty() {
            On::None
        } else {
            On::Some(on)
        })
    }

    /// The guard, its SQL session opened on first use.
    async fn guard(&self) -> Result<tokio::sync::MutexGuard<'_, Option<Guard>>> {
        let mut g = self.guard.lock().await;
        if g.is_none() {
            let o = &self.open;
            let mut sql = SqlSession::open(
                &o.sessions,
                &o.executor,
                &o.principal,
                o.listener,
                o.generation,
                o.peer,
                o.tls.clone(),
            )?;
            sql.exec.set_claims(o.claims.clone());
            let (home, _) = crate::engine::redistable::home();
            *g = Some(Guard::new(sql, &sprig_kv::Namespace::redis(&home, 0)));
        }
        Ok(g)
    }

    /// Whether policies on Redis database `n` bind the login now (`on`:
    /// which have security on).
    async fn binds(&self, g: &mut Guard, on: &On, n: u32) -> Result<bool> {
        if !on.has(n) {
            return Ok(false);
        }
        let (home, _) = crate::engine::redistable::home();
        g.target(&sprig_kv::Namespace::redis(&home, n));
        if let Some(b) = lock(&self.fast).binds.get(&n) {
            return Ok(*b);
        }
        let b = g.binds().await?;
        lock(&self.fast).binds.insert(n, b);
        Ok(b)
    }

    /// Whether the key filter is on for the tenant (`rls.key_filter`).
    fn filter_on(&self) -> bool {
        if let Some((on, at)) = lock(&self.fast).filter_on
            && at.elapsed() < SETTING_LIFE
        {
            return on;
        }
        let on = self
            .svc
            .cache
            .cached(self.tenant)
            .is_some_and(|cat| keyfilter::enabled(&self.svc, &cat));
        lock(&self.fast).filter_on = Some((on, Instant::now()));
        on
    }

    /// Sets the guard's key filter for database `n` (whose policies bind
    /// the login): compiled on its first use since the catalog changed.
    ///
    /// # Errors
    /// The policy's (39364).
    async fn use_filter(&self, g: &mut Guard, n: u32) -> Result<()> {
        let (home, _) = crate::engine::redistable::home();
        g.target(&sprig_kv::Namespace::redis(&home, n));
        if !self.filter_on() {
            g.set_filter(None);
            return Ok(());
        }
        let slot = lock(&self.fast).filters.get(&n).cloned();
        let f = match slot {
            Some(Some(f)) if f.live() => Some(f),
            Some(None) => None,
            _ => {
                let f = match g.build_filter().await? {
                    Built::Filter(f) => Some(f),
                    Built::Unbound | Built::Sql => None,
                };
                lock(&self.fast).filters.insert(n, f.clone());
                f
            }
        };
        g.set_filter(f);
        Ok(())
    }

    /// Whether any Redis database of the tenant binds the login.
    async fn binds_any(&self, g: &mut Guard, on: &On) -> Result<bool> {
        if let On::Some(v) = on {
            for n in v {
                if self.binds(g, on, *n).await? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Redis database `n`'s keys on the engine.
    fn db(&self, n: u32) -> Result<NsDb> {
        crate::redis::engine::node_backend()
            .and_then(|b| b.placed_db(self.tenant.0, n, true))
            .ok_or_else(|| {
                SprigError::new(
                    SprigCode::BackendUnavailable,
                    "the storage engine isn't running on this node; see the node's log",
                )
            })
    }

    /// Command `cmd` of database `n` as it runs for the login: `None` when
    /// it runs as sent; else the arguments it runs with and what to do with
    /// its reply. `written`: keys earlier commands of its transaction wrote
    /// in `n`. With whether the check read the database (keys or rows).
    async fn check(
        &self,
        on: &On,
        n: u32,
        cmd: &[Bytes],
        written: &mut HashSet<Vec<u8>>,
    ) -> (Result<Option<(Vec<Bytes>, After)>>, bool) {
        let mut slot = match self.guard().await {
            Ok(s) => s,
            Err(e) => return (Err(e), true),
        };
        let Some(g) = slot.as_mut() else {
            return (Err(SprigError::internal("no guard")), true);
        };
        g.read = false;
        let r = self.check_in(g, on, n, cmd, written).await;
        (r, g.read)
    }

    async fn check_in(
        &self,
        g: &mut Guard,
        on: &On,
        n: u32,
        cmd: &[Bytes],
        written: &mut HashSet<Vec<u8>>,
    ) -> Result<Option<(Vec<Bytes>, After)>> {
        let name = cmd
            .first()
            .map(|f| String::from_utf8_lossy(f).to_ascii_lowercase())
            .unwrap_or_default();
        if cross_db(cmd) {
            let refused = match reaches(&name, cmd, n) {
                None => self.binds_any(g, on).await?,
                Some(others) => {
                    let mut any = false;
                    for d in &others {
                        any |= self.binds(g, on, *d).await?;
                    }
                    // COPY ... DB: its keys can't be checked in another
                    // database, so the selected one counts too.
                    any || (name == "copy" && !others.is_empty() && self.binds(g, on, n).await?)
                }
            };
            if refused {
                return Err(unsupported(&format!("'{}'", name.to_ascii_uppercase())));
            }
        }
        if !self.binds(g, on, n).await? {
            return Ok(None);
        }
        self.use_filter(g, n).await?;
        let db = self.db(n)?;
        g.exec_in(&db, cmd.to_vec(), written).await.map(Some)
    }

    /// `frames` (a command's reply) with `after` done, keys of `written`
    /// counting as visible.
    async fn after(
        &self,
        n: u32,
        after: After,
        frames: Vec<Frame>,
        written: &HashSet<Vec<u8>>,
    ) -> Vec<Frame> {
        if matches!(after, After::Nothing) {
            return frames;
        }
        let r = async {
            let mut slot = self.guard().await?;
            let g = slot
                .as_mut()
                .ok_or_else(|| SprigError::internal("no guard"))?;
            // Bound: the command ran under a check.
            self.use_filter(g, n).await?;
            let db = self.db(n)?;
            g.after_in(&db, after, frames, written).await
        }
        .await;
        r.unwrap_or_else(|e| vec![frame_of(&e)])
    }

    /// `keys` (to `WATCH` in database `n`) with each existing key hidden
    /// from the login replaced by one that never changes.
    async fn watch_keys(&self, on: &On, n: u32, keys: &[Bytes]) -> Result<Vec<Bytes>> {
        let mut slot = self.guard().await?;
        let g = slot
            .as_mut()
            .ok_or_else(|| SprigError::internal("no guard"))?;
        if !self.binds(g, on, n).await? {
            return Ok(keys.to_vec());
        }
        self.use_filter(g, n).await?;
        let list: Vec<Vec<u8>> = keys.iter().map(|k| k.to_vec()).collect();
        let db = self.db(n)?;
        let vis = g.visible(&db, &list).await?;
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            let hidden = !vis.contains(&k[..])
                && match db.kv_get(k).await {
                    Ok(e) => e.is_some(),
                    Err(e) if e.code() == Some(SprigCode::KvWrongType) => true,
                    Err(e) => return Err(e),
                };
            out.push(if hidden {
                Bytes::from_static(HIDDEN)
            } else {
                k.clone()
            });
        }
        Ok(out)
    }

    /// Whether a notification naming `key` of database `n` reaches the
    /// login.
    async fn notify(&self, n: u32, key: &[u8]) -> Result<bool> {
        let on = self.on().await?;
        if !on.has(n) {
            return Ok(true);
        }
        let mut slot = self.guard().await?;
        let g = slot
            .as_mut()
            .ok_or_else(|| SprigError::internal("no guard"))?;
        if !self.binds(g, &on, n).await? {
            return Ok(true);
        }
        self.use_filter(g, n).await?;
        let db = self.db(n)?;
        g.notify(&db, key).await
    }
}

impl RedisRls {
    /// The row-level security per key of an SQL session's principal on
    /// its tenant's Redis databases, for `CALL sprig.kv_*` (SE1923): the
    /// same checks as a Redis login's, its guard statements in a session
    /// of that principal opened on first use.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn for_sql(
        svc: Arc<crate::tenant::TenantServices>,
        tenant: TenantId,
        sessions: Arc<SessionTable>,
        executor: SharedExecutor,
        principal: Principal,
        listener: &'static str,
        generation: u64,
        peer: SocketAddr,
        tls: Option<TlsInfo>,
        claims: Option<Arc<serde_json::Value>>,
    ) -> Self {
        Self::new(
            svc,
            tenant,
            Opener {
                sessions,
                executor,
                principal,
                listener,
                generation,
                peer,
                tls,
                claims,
            },
        )
    }

    /// Command `cmd` of Redis database `n` under the login's row-level
    /// security, as the Redis listener runs one command of a selected
    /// database (`GuardedDb::run` of one command): straight to `run` when
    /// no policy can apply; else checked first, `run` given the command as
    /// the guard leaves it, and its reply handled after. `run` may run it
    /// inside the caller's own transaction (`CALL sprig.kv_*` in an SQL
    /// transaction, SE1922).
    pub(crate) async fn guarded<F, Fut>(&self, n: u32, cmd: &[Bytes], run: F) -> Vec<Frame>
    where
        F: FnOnce(Vec<Bytes>) -> Fut,
        Fut: std::future::Future<Output = Vec<Frame>>,
    {
        let core = &self.0;
        let on = match core.on().await {
            Ok(on) => on,
            Err(e) => return vec![frame_of(&e)],
        };
        let straight = match &on {
            On::None => true,
            On::Some(_) if on.has(n) => false,
            On::Some(_) => !cross_db(cmd),
        };
        if straight {
            return run(cmd.to_vec()).await;
        }
        let mut written = HashSet::new();
        match core.check(&on, n, cmd, &mut written).await.0 {
            Err(e) => vec![frame_of(&e)],
            Ok(None) => run(cmd.to_vec()).await,
            Ok(Some((_, After::Answer(f)))) => vec![f],
            // No search goes through here (SQL's calls are writes).
            Ok(Some((_, After::Search(_)))) => {
                vec![frame_of(&unsupported("FT.* through CALL sprig.kv_*"))]
            }
            Ok(Some((args, after))) => {
                let frames = run(args).await;
                core.after(n, after, frames, &written).await
            }
        }
    }
}

#[async_trait]
impl EngineGuard for RedisRls {
    fn database(&self, db: u32, inner: Arc<dyn EngineDatabase>) -> Arc<dyn EngineDatabase> {
        Arc::new(GuardedDb {
            core: Arc::clone(&self.0),
            n: db,
            inner,
        })
    }

    async fn notify(&self, db: u32, key: &Bytes) -> bool {
        match self.0.notify(db, key).await {
            Ok(v) => v,
            Err(e) => {
                tracing::debug!(error = %e, "keyspace notification check failed; not delivered");
                false
            }
        }
    }
}

/// A Redis database on the engine behind a login's row-level security.
#[derive(Debug)]
struct GuardedDb {
    core: Arc<Core>,
    n: u32,
    inner: Arc<dyn EngineDatabase>,
}

impl GuardedDb {
    /// Whether `cmds` run as sent without asking anything: no database
    /// with security on, or none they reach. `Err`: the catalog's.
    async fn straight(&self, cmds: &[&[Bytes]]) -> Result<(bool, On)> {
        let on = self.core.on().await?;
        let straight = match &on {
            On::None => true,
            On::Some(_) if on.has(self.n) => false,
            On::Some(_) => !cmds.iter().any(|c| cross_db(c)),
        };
        Ok((straight, on))
    }

    /// `EXEC`'s commands as the guard leaves them, each checked in the
    /// database it runs in (`SELECT` moves the commands after it), before
    /// the transaction; with the keys each database's commands wrote.
    async fn steps(&self, on: &On, cmds: &[&[Bytes]]) -> (Vec<Step>, Written) {
        let (_, databases) = crate::engine::redistable::home();
        let mut cur = self.n;
        let mut written = Written::new();
        let mut steps = Vec::with_capacity(cmds.len());
        for c in cmds {
            if c.first().is_some_and(|n| n.eq_ignore_ascii_case(b"select")) {
                if let Some(d) = c
                    .get(1)
                    .and_then(|a| db_index(a))
                    .filter(|d| *d < databases)
                {
                    cur = d;
                }
                steps.push(Step::Runs(c.to_vec(), After::Nothing, cur));
                continue;
            }
            let w = written.entry(cur).or_default();
            steps.push(match self.core.check(on, cur, c, w).await.0 {
                Err(e) => Step::Answered(frame_of(&e)),
                Ok(None) => Step::Runs(c.to_vec(), After::Nothing, cur),
                Ok(Some((_, After::Answer(f)))) => Step::Answered(f),
                // A search runs only on its own, inside its scope.
                Ok(Some((_, After::Search(_)))) => Step::Answered(frame_of(&unsupported(
                    "FT.* inside MULTI on a database with row-level security",
                ))),
                Ok(Some((args, after))) => Step::Runs(args, after, cur),
            });
        }
        (steps, written)
    }

    /// A pipeline's commands checked first, then run as one batch (one
    /// commit, as without a policy), when no check reads the database: the
    /// checks of a policy on `k` alone, or of a database that doesn't bind
    /// the login. `None` when one reads: the commands run one at a time.
    async fn batch(&self, on: &On, cmds: &[&[Bytes]], resp3: bool) -> Option<Vec<Frame>> {
        let mut steps = Vec::with_capacity(cmds.len());
        for c in cmds {
            let mut written = HashSet::new();
            let (r, read) = self.core.check(on, self.n, c, &mut written).await;
            if read {
                return None;
            }
            steps.push(match r {
                Err(e) => Step::Answered(frame_of(&e)),
                Ok(None) => Step::Runs(c.to_vec(), After::Nothing, self.n),
                Ok(Some((_, After::Answer(f)))) => Step::Answered(f),
                // A search runs on its own, inside its scope.
                Ok(Some((_, After::Search(_)))) => return None,
                Ok(Some((args, after))) => Step::Runs(args, after, self.n),
            });
        }
        let run: Vec<&[Bytes]> = steps
            .iter()
            .filter_map(|s| match s {
                Step::Runs(a, _, _) => Some(&a[..]),
                Step::Answered(_) => None,
            })
            .collect();
        let mut replies = if run.is_empty() {
            Vec::new()
        } else {
            self.inner.run(&run, resp3).await
        }
        .into_iter();
        let none = HashSet::new();
        let mut out = Vec::with_capacity(steps.len());
        for s in steps {
            match s {
                Step::Answered(f) => out.push(f),
                Step::Runs(_, after, _) => {
                    let f = replies
                        .next()
                        .unwrap_or_else(|| Frame::err("ERR no reply for a pipelined command"));
                    out.extend(self.core.after(self.n, after, vec![f], &none).await);
                }
            }
        }
        Some(out)
    }

    /// One command under the guard (a pipeline's, one at a time).
    async fn one(&self, on: &On, cmd: &[Bytes], resp3: bool) -> Vec<Frame> {
        let mut written = HashSet::new();
        match self.core.check(on, self.n, cmd, &mut written).await.0 {
            Err(e) => vec![frame_of(&e)],
            Ok(None) => self.inner.run(&[cmd], resp3).await,
            Ok(Some((_, After::Answer(f)))) => vec![f],
            // A search: the engine sees only the documents the scope shows.
            Ok(Some((args, After::Search(scope)))) => {
                sprig_redis_engine::db::with_scope(scope, self.inner.run(&[&args[..]], resp3)).await
            }
            Ok(Some((args, after))) => {
                let frames = self.inner.run(&[&args[..]], resp3).await;
                self.core.after(self.n, after, frames, &written).await
            }
        }
    }
}

/// The keys a transaction's commands wrote, per database.
type Written = HashMap<u32, HashSet<Vec<u8>>>;

/// A command of `EXEC` as the guard left it.
enum Step {
    /// Answered without running (an error, `DBSIZE`).
    Answered(Frame),
    /// Runs as these arguments; then `After` in database `n`.
    Runs(Vec<Bytes>, After, u32),
}

#[async_trait]
impl EngineDatabase for GuardedDb {
    fn runs(&self, name: &str) -> bool {
        self.inner.runs(name)
    }

    fn led_elsewhere(&self) -> bool {
        self.inner.led_elsewhere()
    }

    async fn run(&self, cmds: &[&[Bytes]], resp3: bool) -> Vec<Frame> {
        let on = match self.straight(cmds).await {
            Ok((true, _)) => return self.inner.run(cmds, resp3).await,
            Ok((false, on)) => on,
            Err(e) => return cmds.iter().map(|_| frame_of(&e)).collect(),
        };
        if cmds.len() > 1
            && let Some(out) = self.batch(&on, cmds, resp3).await
        {
            return out;
        }
        let mut out = Vec::with_capacity(cmds.len());
        for c in cmds {
            out.extend(self.one(&on, c, resp3).await);
        }
        out
    }

    async fn watch(&self, keys: &[Bytes]) -> Vec<Watched> {
        let checked = match self.core.on().await {
            Ok(On::None) => return self.inner.watch(keys).await,
            Ok(on) => self.core.watch_keys(&on, self.n, keys).await,
            Err(e) => Err(e),
        };
        match checked {
            Ok(k) => self.inner.watch(&k).await,
            // Can't tell: no key's changes are watched (none can leak).
            Err(e) => {
                tracing::debug!(error = %e, "WATCH under row-level security: keys not checked");
                self.inner
                    .watch(&vec![Bytes::from_static(HIDDEN); keys.len()])
                    .await
            }
        }
    }

    async fn exec(
        &self,
        cmds: &[&[Bytes]],
        watched: &[Watched],
        resp3: bool,
    ) -> Option<Vec<Frame>> {
        let on = match self.core.on().await {
            Ok(on) => on,
            Err(e) => return Some(cmds.iter().map(|_| frame_of(&e)).collect()),
        };
        // SELECT moves the commands after it to another database.
        let straight = match &on {
            On::None => true,
            On::Some(_) => {
                !on.has(self.n)
                    && !cmds.iter().any(|c| {
                        cross_db(c) || c.first().is_some_and(|n| n.eq_ignore_ascii_case(b"select"))
                    })
            }
        };
        if straight {
            return self.inner.exec(cmds, watched, resp3).await;
        }
        let (steps, written) = self.steps(&on, cmds).await;
        let run: Vec<&[Bytes]> = steps
            .iter()
            .filter_map(|s| match s {
                Step::Runs(a, _, _) => Some(&a[..]),
                Step::Answered(_) => None,
            })
            .collect();
        let replies = self.inner.exec(&run, watched, resp3).await?;
        let mut it = replies.into_iter();
        let mut out = Vec::with_capacity(steps.len());
        for s in steps {
            out.push(match s {
                Step::Answered(f) => f,
                Step::Runs(_, after, d) => {
                    let f = it.next().unwrap_or_else(Frame::null);
                    let w = written.get(&d).cloned().unwrap_or_default();
                    self.core
                        .after(d, after, vec![f], &w)
                        .await
                        .into_iter()
                        .next()
                        .unwrap_or_else(Frame::null)
                }
            });
        }
        Some(out)
    }

    async fn script(&self, watched: &[Watched]) -> Result<Option<Box<dyn EngineScript>>, Frame> {
        // A script may SELECT any database: refused while any binds.
        let refused = match self.core.on().await {
            Ok(On::None) => false,
            Ok(on) => match self.core.guard().await {
                Ok(mut slot) => match slot.as_mut() {
                    Some(g) => self
                        .core
                        .binds_any(g, &on)
                        .await
                        .map_err(|e| frame_of(&e))?,
                    None => true,
                },
                Err(e) => return Err(frame_of(&e)),
            },
            Err(e) => return Err(frame_of(&e)),
        };
        if refused {
            return Err(frame_of(&unsupported("a script")));
        }
        self.inner.script(watched).await
    }

    async fn lua_get(&self, store: LuaStore, name: &[u8]) -> Result<Option<Bytes>, Frame> {
        self.inner.lua_get(store, name).await
    }

    async fn lua_swap(
        &self,
        store: LuaStore,
        name: &[u8],
        expect: Option<Option<Bytes>>,
        new: Option<Bytes>,
    ) -> Result<bool, Frame> {
        self.inner.lua_swap(store, name, expect, new).await
    }

    async fn lua_clear(&self, store: LuaStore) -> Result<(), Frame> {
        self.inner.lua_clear(store).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(v: &[&str]) -> Vec<Bytes> {
        v.iter().map(|s| Bytes::from(s.to_string())).collect()
    }

    #[test]
    fn commands_that_reach_other_databases() {
        assert!(cross_db(&a(&["FLUSHALL"])) && cross_db(&a(&["swapdb", "0", "1"])));
        assert!(cross_db(&a(&["MOVE", "k", "3"])) && cross_db(&a(&["Copy", "a", "b"])));
        assert!(!cross_db(&a(&["GET", "k"])) && !cross_db(&a(&["FLUSHDB"])));
        assert_eq!(reaches("flushall", &a(&["FLUSHALL", "ASYNC"]), 0), None);
        assert_eq!(
            reaches("swapdb", &a(&["SWAPDB", "0", "2"]), 0),
            Some(vec![0, 2])
        );
        assert_eq!(reaches("move", &a(&["MOVE", "k", "5"]), 0), Some(vec![5]));
        assert_eq!(
            reaches("copy", &a(&["COPY", "a", "b", "DB", "4", "REPLACE"]), 0),
            Some(vec![4])
        );
        // COPY into the selected database reaches no other.
        assert_eq!(
            reaches("copy", &a(&["COPY", "a", "b", "DB", "0"]), 0),
            Some(vec![])
        );
        assert_eq!(reaches("copy", &a(&["COPY", "a", "b"]), 2), Some(vec![]));
    }

    #[test]
    fn errors_reply_with_their_code() {
        let f = frame_of(&unsupported("a script"));
        assert!(
            matches!(&f, Frame::Error(e) if String::from_utf8_lossy(e).contains("39366")),
            "{f:?}"
        );
        assert!(On::Some(vec![0, 3]).has(3) && !On::Some(vec![0]).has(1) && !On::None.has(0));
    }
}
