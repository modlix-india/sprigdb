//! `KeyValue` calls on a namespace of a database stored on the engine
//! (LLD 33 build step 1): the namespace is an engine object of its own on
//! the Redis layout (`sprig_redis_engine::kvdir`, SE950), and the verbs
//! run on it as one engine batch each (`EngineDb::kv_get` and the rest);
//! `Exec` runs the Redis command on it through `sprig-redis`'s session.
//!
//! ```text
//! rights   Get, Scan: SELECT; Put: INSERT; Delete: DELETE, on the
//!          namespace's name or its database (no statement checks them
//!          here); a new namespace also needs CREATE; Exec: per command,
//!          as on port 6379, on the namespace's database (SE953)
//! find     the catalog's database id (a database made again is new) and
//!          the directory record; a namespace nobody wrote has none, and
//!          reads of it answer as empty
//! move     a namespace whose SQL-era tables (`<ns>`, `__sprig_ke_<ns>`,
//!          `__sprig_kz_<ns>`) exist is copied once, key by key, into a
//!          fresh object, then the tables are dropped (SE952); callers
//!          meanwhile get 39131 (retryable)
//! geo      a location on Put, and GeoSearch: 39960 (SE954)
//! ```

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use base64::Engine as _;
use bytes::Bytes;
use serde_json::{Map, Value, json};
use sprig_auth::authz::Action;
use sprig_catalog::ddl::{database_key, object_key};
use sprig_catalog::store::{DbState, Namespace as Rel, ObjectKind, ObjectState};
use sprig_catalog::{Freshness, TenantCatalog};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_kv::SqlRunner as _;
use sprig_kv::api::Pre;
use sprig_kv::layout::Namespace;
use sprig_kv::sql::{cell_i64, cell_u64, ident, lit};
use sprig_redis::session::Login;
use sprig_redis_engine::kvdir::{self, Claimed, Phase};
use sprig_redis_engine::store::{StoreError, Unit};
use sprig_redis_engine::{EngineDb, EngineUnit, KvEntry, KvPre, Walled};

use super::super::sql::{Caller, SqlEngine};
use crate::redis::SqlSession;

type NsDb = Arc<EngineDb<Walled<EngineUnit>>>;

/// Rows read from an SQL-era table per statement while copying.
const COPY_PAGE: usize = 500;

/// String keys copied per engine batch, and their bytes at most.
const STRING_BATCH_KEYS: usize = 200;
const STRING_BATCH_BYTES: usize = 4 << 20;

/// Active namespaces this gateway has found: (tenant, database id, name
/// key) → object. A record never changes once active.
type FoundMap = Mutex<HashMap<(u64, u64, String), u32>>;

fn found() -> &'static FoundMap {
    static F: OnceLock<FoundMap> = OnceLock::new();
    F.get_or_init(|| Mutex::new(HashMap::new()))
}

fn store(e: &StoreError) -> SprigError {
    sprig_redis_engine::db::store_error(e, false)
}

fn sql_err(e: &sprig_kv::SqlError) -> SprigError {
    SprigError::standard(e.errno.unwrap_or(1105), *b"HY000", &e.message)
}

fn busy() -> SprigError {
    SprigError::new(
        SprigCode::ShardLocked,
        "this key-value namespace is being moved onto the storage engine; try again in a moment",
    )
}

fn denied(verb: &str, caller: &Caller, ns: &Namespace) -> SprigError {
    SprigError::standard(
        1142,
        *b"42000",
        format!(
            "{verb} command denied to user '{}' for table `{}`.`{}`",
            caller.principal.user, ns.database, ns.table
        ),
    )
}

fn no_geo() -> SprigError {
    SprigError::new(
        SprigCode::NotOnEngine,
        "key locations and GeoSearch aren't on the storage engine yet (LLD 33 build step 4)",
    )
}

fn active_db(cat: &TenantCatalog, name: &str, lctn: bool) -> Option<u64> {
    cat.database(&database_key(name, lctn))
        .filter(|d| d.state == DbState::Active)
        .map(|d| u64::from(d.db_id.0))
}

/// Whether namespace `ns`'s SQL-era tables exist (its key table and its
/// element table).
fn old_tables(cat: &TenantCatalog, db: u64, ns: &Namespace, lctn: bool) -> bool {
    let has = |name: &str| {
        cat.object(
            sprig_common::ids::DbId(u32::try_from(db).unwrap_or(u32::MAX)),
            Rel::Relation,
            &object_key(ObjectKind::Table, name, lctn),
        )
        .is_some_and(|o| o.state == ObjectState::Active && o.kind == ObjectKind::Table)
    };
    has(&ns.table) && has(&format!("__sprig_ke_{}", ns.table))
}

fn entry_json(e: &KvEntry) -> Value {
    let mut m = Map::new();
    m.insert(
        "key".into(),
        Value::String(String::from_utf8_lossy(&e.key).into_owned()),
    );
    m.insert("type".into(), Value::String(e.kind.into()));
    if e.kind == "string" {
        m.insert(
            "value".into(),
            Value::String(base64::engine::general_purpose::STANDARD.encode(&e.value)),
        );
        if let Ok(t) = std::str::from_utf8(&e.value) {
            m.insert("text".into(), Value::String(t.to_owned()));
        }
    }
    m.insert("version".into(), Value::String(e.version.to_string()));
    m.insert(
        "expires_at_ms".into(),
        Value::String(e.expires_at_ms.unwrap_or(0).to_string()),
    );
    Value::Object(m)
}

/// The answer of a read of a namespace that doesn't exist.
fn empty(rpc: &str) -> Value {
    match rpc {
        "KeyValue.Get" => json!({"found": false}),
        "KeyValue.Scan" => json!({"entries": [], "next_page_token": ""}),
        _ => json!({"deleted": false}),
    }
}

/// What the namespace path needs of the gateway it runs in: the API's
/// [`SqlEngine`], or an SQL session's `CALL sprig.kv_*` (SE1920).
pub(crate) struct KvHost {
    /// The gateway's sessions.
    pub(crate) sessions: Arc<crate::session::SessionTable>,
    /// The shared executor.
    pub(crate) executor: crate::pipeline::SharedExecutor,
    /// The tenant catalogs.
    pub(crate) tenants: Option<Arc<crate::tenant::TenantServices>>,
}

impl KvHost {
    fn of(engine: &SqlEngine) -> Self {
        Self {
            sessions: Arc::clone(&engine.sessions),
            executor: Arc::clone(&engine.executor),
            tenants: engine.tenants.clone(),
        }
    }
}

/// Runs `KeyValue.<rpc>` on namespace `ns` of a database stored on the
/// engine, for `caller` (whose SQL session is `sql`).
///
/// # Errors
/// The verb's (39720-39730), 1142, 39131 while the namespace moves,
/// 39960 for locations, the engine's.
#[allow(clippy::too_many_lines)] // one arm per verb
pub(super) async fn call(
    engine: &Arc<SqlEngine>,
    caller: &Caller,
    rpc: &str,
    body: &Value,
    ns: &Namespace,
    mut sql: SqlSession,
) -> Result<Value> {
    if caller.principal.tenant.is_none() {
        return Err(SprigError::new(
            SprigCode::KvNamespaceNotFound,
            "key-value namespaces belong to a tenant",
        ));
    }
    let (right, verb) = match rpc {
        "KeyValue.Get" | "KeyValue.Scan" => (Some(Action::Select), "SELECT"),
        "KeyValue.Put" => (Some(Action::Insert), "INSERT"),
        "KeyValue.Delete" => (Some(Action::Delete), "DELETE"),
        "KeyValue.Exec" | "KeyValue.GeoSearch" => (None, ""),
        other => {
            return Err(SprigError::new(
                SprigCode::AdminRequestInvalid,
                format!("no key-value call {other}"),
            ));
        }
    };
    if let Some(a) = right
        && !sql.may(a, &ns.database, &ns.table)
    {
        return Err(denied(verb, caller, ns));
    }
    if rpc == "KeyValue.GeoSearch"
        || (rpc == "KeyValue.Put" && body.get("location").is_some_and(Value::is_object))
    {
        return Err(no_geo());
    }
    let host = KvHost::of(engine);
    let writes = matches!(rpc, "KeyValue.Put" | "KeyValue.Exec");
    let Some((db, mut guard)) = open_target(&host, caller, ns, &mut sql, writes).await? else {
        return Ok(empty(rpc));
    };
    let t = caller.principal.tenant.map_or(0, |t| t.0);
    let key = super::s(body, "key").into_bytes();
    match rpc {
        "KeyValue.Get" => {
            if let Some(g) = guard.as_mut()
                && !g
                    .visible(&db, std::slice::from_ref(&key))
                    .await?
                    .contains(&key)
            {
                return Ok(json!({"found": false}));
            }
            Ok(match db.kv_get(&key).await? {
                Some(e) => json!({"entry": entry_json(&e), "found": true}),
                None => json!({"found": false}),
            })
        }
        "KeyValue.Put" => {
            let value = super::put_value(body)?;
            if value.len() > ns.max_value_bytes {
                return Err(SprigError::new(
                    SprigCode::KvValueInvalid,
                    format!(
                        "values are at most {} bytes in this namespace",
                        ns.max_value_bytes
                    ),
                ));
            }
            let pre = match super::put_pre(body) {
                Pre::None => KvPre::None,
                Pre::Version(v) => KvPre::Version(v),
                Pre::Absent => KvPre::Absent,
                Pre::Exists => KvPre::Exists,
            };
            let ttl = super::int_of(body, "ttl_ms");
            if let Some(g) = guard.as_mut() {
                g.check_write(&db, std::slice::from_ref(&key), Some(&value))
                    .await?;
            }
            let v = db
                .kv_put(&key, &value, pre, (ttl > 0).then_some(ttl))
                .await?;
            Ok(json!({"version": v.to_string()}))
        }
        "KeyValue.Delete" => {
            if let Some(g) = guard.as_mut()
                && !g
                    .deletable(&db, std::slice::from_ref(&key))
                    .await?
                    .contains(&key)
            {
                return Ok(json!({"deleted": false}));
            }
            let d = db
                .kv_delete(&key, super::version_of(body, "if_version"))
                .await?;
            Ok(json!({"deleted": d}))
        }
        "KeyValue.Scan" => {
            let limit = usize::try_from(super::int_of(body, "limit"))
                .ok()
                .filter(|l| *l > 0)
                .unwrap_or(100);
            let prefix = super::s(body, "prefix");
            let token = super::s(body, "page_token");
            let (entries, next) = if let Some(g) = guard.as_mut() {
                g.scan(&db, prefix.as_bytes(), token.into_bytes(), limit)
                    .await?
            } else {
                let (e, n) = db
                    .kv_scan(prefix.as_bytes(), token.as_bytes(), limit)
                    .await?;
                (e, n.map(|n| n.to_vec()))
            };
            Ok(json!({
                "entries": entries.iter().map(entry_json).collect::<Vec<_>>(),
                "next_page_token": next.map(|n| String::from_utf8_lossy(&n).into_owned()).unwrap_or_default(),
            }))
        }
        _ => {
            // Exec.
            let mut cmd = super::command_of(body)?;
            let mut after = super::guard::After::Nothing;
            if let Some(g) = guard.as_mut() {
                (cmd, after) = g.exec(&db, cmd).await?;
                if let super::guard::After::Answer(f) = after {
                    return Ok(super::exec_reply(vec![f]));
                }
            }
            let guarded_db = Arc::clone(&db);
            let login = Login {
                sql: Box::new(sql),
                scope: t.to_string(),
                user: caller.principal.user.clone(),
            };
            let mut sess = sprig_redis::Session::with_engine_namespace(
                Arc::clone(super::env()),
                Arc::new(super::NoAuth),
                login,
                ns.clone(),
                db as Arc<dyn sprig_redis::engine::EngineDatabase>,
            );
            sess.proto = sprig_proto_redis::Proto::Resp3;
            let mut frames = sess
                .handle(sprig_proto_redis::Command::from_parts(cmd.iter()))
                .await;
            sess.close().await;
            if let Some(g) = guard.as_mut() {
                frames = g.after(&guarded_db, after, frames).await?;
            }
            Ok(super::exec_reply(frames))
        }
    }
}

/// Namespace `ns`'s engine database for `caller` (whose SQL session is
/// `sql`): found, moved from its SQL-era tables, or (when the call
/// `writes`) made, as `Put` makes it, its database too; its catalog
/// objects added when missing; with its row-level security guard when
/// policies bind the caller. `None`: it doesn't exist and the call only
/// reads. The API's verbs and SQL's `CALL sprig.kv_*` (SE1920) open their
/// namespace here.
///
/// # Errors
/// 1142 without `CREATE` for a new namespace, 1050 for a name another
/// relation has, 39131 while it moves, the policy's (39364), the engine's.
pub(crate) async fn open_target(
    host: &KvHost,
    caller: &Caller,
    ns: &Namespace,
    sql: &mut SqlSession,
    writes: bool,
) -> Result<Option<(NsDb, Option<super::guard::Guard>)>> {
    let tenant = caller.principal.tenant.ok_or_else(|| {
        SprigError::new(
            SprigCode::KvNamespaceNotFound,
            "key-value namespaces belong to a tenant",
        )
    })?;
    let t = tenant.0;
    let svc = host
        .tenants
        .clone()
        .ok_or_else(|| SprigError::internal("this gateway has no tenant catalog"))?;
    let backend = crate::redis::engine::node_backend().ok_or_else(|| {
        SprigError::new(
            SprigCode::BackendUnavailable,
            "the storage engine isn't running on this node; see the node's log",
        )
    })?;
    let mut cat = svc.cache.get(tenant, Freshness::Latest).await?;
    let lctn = crate::mongo::collcat::lctn(&svc, &cat);
    let name_key = if lctn {
        ns.table.to_ascii_lowercase()
    } else {
        ns.table.clone()
    };
    let db_id = match active_db(&cat, &ns.database, lctn) {
        Some(id) => id,
        None if writes => {
            // As the tables' first use did.
            sql.exec(&format!(
                "CREATE DATABASE IF NOT EXISTS {}",
                ident(&ns.database)
            ))
            .await
            .map_err(|e| sql_err(&e))?;
            cat = svc.cache.get(tenant, Freshness::Latest).await?;
            active_db(&cat, &ns.database, lctn)
                .ok_or_else(|| SprigError::internal("the namespace's database wasn't created"))?
        }
        None => return Ok(None),
    };
    let found = Found {
        tenant: t,
        db: db_id,
        name: name_key,
    };
    let Some(object) = resolve(host, sql, caller, &backend, &cat, lctn, &found, ns, writes).await?
    else {
        return Ok(None);
    };
    // Its catalog objects (P8 slice 2b): made with it, or added now for
    // one made before them; a failure leaves the namespace usable.
    let catalog_db = sprig_common::ids::DbId(u32::try_from(db_id).unwrap_or(u32::MAX));
    if !crate::engine::kvcat::has_objects(&cat, object)
        && !crate::engine::kvcat::plan(&cat, catalog_db, &ns.table, object, lctn).is_empty()
        && let Err(e) =
            crate::engine::kvcat::ensure(&svc, tenant, catalog_db, &ns.table, object).await
    {
        tracing::warn!(tenant = t, database = %ns.database, namespace = %ns.table, error = %e,
            "a key-value namespace's catalog objects not added; the next call tries again");
    }
    let db = backend
        .namespace_db(t, object)
        .ok_or_else(|| SprigError::internal("a key-value namespace's object is out of range"))?;
    // Row-level security per key (P8 slice 3), when policies bind the
    // caller.
    let guard = super::guard::Guard::of(host, caller, &cat, ns, object).await?;
    Ok(Some((db, guard)))
}

/// A namespace as the directory keys it.
#[derive(Clone)]
struct Found {
    tenant: u64,
    db: u64,
    name: String,
}

impl Found {
    fn cached(&self) -> Option<u32> {
        found()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(self.tenant, self.db, self.name.clone()))
            .copied()
    }

    fn remember(&self, object: u32) {
        let mut m = found().lock().unwrap_or_else(PoisonError::into_inner);
        // A bound on what one gateway keeps; the directory has the rest.
        if m.len() >= 100_000 {
            m.clear();
        }
        m.insert((self.tenant, self.db, self.name.clone()), object);
    }
}

/// The namespace's object: found, moved from its SQL-era tables, or (for
/// a write) made. `None`: it doesn't exist and the call only reads.
#[allow(clippy::too_many_arguments)]
async fn resolve(
    host: &KvHost,
    sql: &mut SqlSession,
    caller: &Caller,
    backend: &Arc<sprig_redis_engine::Backend<EngineUnit>>,
    cat: &TenantCatalog,
    lctn: bool,
    f: &Found,
    ns: &Namespace,
    writes: bool,
) -> Result<Option<u32>> {
    if let Some(o) = f.cached() {
        return Ok(Some(o));
    }
    let unit = backend.walled(f.tenant);
    let rec = kvdir::get(&*unit, f.tenant, f.db, &f.name)
        .await
        .map_err(|e| store(&e))?;
    let old = old_tables(cat, f.db, ns, lctn);
    let object = match rec {
        Some(r) if r.phase == Phase::Active => {
            if old {
                // Copied, but the tables' drop didn't pass then.
                drop_old(sql, ns).await;
            }
            r.object
        }
        Some(_) => migrate(host, sql, caller, backend, &unit, f, ns).await?,
        None if old => migrate(host, sql, caller, backend, &unit, f, ns).await?,
        None if writes => {
            if !sql.may(Action::Create, &ns.database, &ns.table) {
                return Err(denied("CREATE", caller, ns));
            }
            // The name is a relation's (a table, view, sequence,
            // collection...): as CREATE TABLE of it answers (P8 slice 2b).
            let db = sprig_common::ids::DbId(u32::try_from(f.db).unwrap_or(u32::MAX));
            if crate::engine::kvcat::name_taken(cat, db, &ns.table, lctn) {
                return Err(SprigError::standard(
                    1050,
                    *b"42S01",
                    format!("Table '{}' already exists", ns.table),
                ));
            }
            let r = kvdir::create(&*unit, f.tenant, f.db, &f.name)
                .await
                .map_err(|e| store(&e))?;
            if r.phase == Phase::Active {
                r.object
            } else {
                migrate(host, sql, caller, backend, &unit, f, ns).await?
            }
        }
        None => return Ok(None),
    };
    f.remember(object);
    Ok(Some(object))
}

/// Moves namespace `ns` from its SQL-era tables into an object of its own
/// (SE952), or finishes a move another caller copied; its object.
///
/// The copy runs as a task of its own, on a session of its own for the
/// caller: a call that waits longer than [`COPY_WAIT`] answers 39131 and
/// the copy goes on (a client that gives up doesn't cut it short).
#[allow(clippy::too_many_arguments)]
async fn migrate(
    host: &KvHost,
    sql: &mut SqlSession,
    caller: &Caller,
    backend: &Arc<sprig_redis_engine::Backend<EngineUnit>>,
    unit: &Arc<Walled<EngineUnit>>,
    f: &Found,
    ns: &Namespace,
) -> Result<u32> {
    let token = sprig_kv::api::version();
    let claimed = kvdir::claim(&**unit, f.tenant, f.db, &f.name, unit.now_ms(), token)
        .await
        .map_err(|e| store(&e))?;
    match claimed {
        Claimed::Active(o) => Ok(o),
        Claimed::Busy => Err(busy()),
        Claimed::Copied(o) => {
            finish(sql, unit, f, ns).await?;
            Ok(o)
        }
        Claimed::Mine { object, token } => {
            let mut own = SqlSession::open(
                &host.sessions,
                &host.executor,
                &caller.principal,
                caller.listener,
                caller.generation,
                caller.peer,
                caller.tls.clone(),
            )?;
            let (backend, unit, f2, ns2) =
                (Arc::clone(backend), Arc::clone(unit), f.clone(), ns.clone());
            let task = tokio::spawn(async move {
                let r = move_keys(&mut own, &backend, &unit, &f2, &ns2, object, token).await;
                if let Err(e) = &r {
                    tracing::warn!(tenant = f2.tenant, database = %ns2.database, namespace = %ns2.table, error = %e, "a key-value namespace's move onto the engine stopped; the next call takes it over");
                }
                r
            });
            match tokio::time::timeout(COPY_WAIT, task).await {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => Err(SprigError::internal(format!(
                    "a key-value namespace's move failed: {e}"
                ))),
                Err(_) => Err(busy()),
            }
        }
    }
}

/// How long a call waits for the copy it started.
const COPY_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// Copies the keys under the claim, then drops the tables and makes the
/// namespace active; its object.
async fn move_keys(
    sql: &mut SqlSession,
    backend: &Arc<sprig_redis_engine::Backend<EngineUnit>>,
    unit: &Arc<Walled<EngineUnit>>,
    f: &Found,
    ns: &Namespace,
    object: u32,
    token: u64,
) -> Result<u32> {
    let db = backend
        .namespace_db(f.tenant, object)
        .ok_or_else(|| SprigError::internal("a namespace object out of range"))?;
    let started = std::time::Instant::now();
    let keys = copy(sql, &db, unit, f, ns, token).await?;
    if !kvdir::advance(&**unit, f.tenant, f.db, &f.name, token, None)
        .await
        .map_err(|e| store(&e))?
    {
        return Err(busy());
    }
    tracing::info!(
        tenant = f.tenant,
        database = %ns.database,
        namespace = %ns.table,
        keys,
        ms = started.elapsed().as_millis(),
        "a key-value namespace's tables were copied into its engine object"
    );
    finish(sql, unit, f, ns).await?;
    Ok(object)
}

/// After the copy: the old tables dropped, the namespace active.
async fn finish(
    sql: &mut SqlSession,
    unit: &Arc<Walled<EngineUnit>>,
    f: &Found,
    ns: &Namespace,
) -> Result<()> {
    drop_old(sql, ns).await;
    kvdir::activate(&**unit, f.tenant, f.db, &f.name)
        .await
        .map_err(|e| store(&e))?;
    Ok(())
}

/// Drops namespace `ns`'s SQL-era tables and views (each keeps its data
/// until then). A failure is logged: the namespace's keys are already
/// in its object, and the next gateway to find the tables tries again.
async fn drop_old(sql: &mut SqlSession, ns: &Namespace) {
    for suffix in ["hash", "list", "set", "zset"] {
        let v = format!(
            "{}.{}",
            ident(&ns.database),
            ident(&format!("{}__{suffix}", ns.table))
        );
        let _ = sql.exec(&format!("DROP VIEW IF EXISTS {v}")).await;
    }
    for st in ns.drop_ddl() {
        if let Err(e) = sql.exec(&st).await {
            tracing::warn!(error = %e, statement = %st, "a moved key-value namespace's old table not dropped");
        }
    }
}

fn b(v: &[u8]) -> Bytes {
    Bytes::copy_from_slice(v)
}

fn cell(r: &[Option<Vec<u8>>], i: usize) -> Vec<u8> {
    r.get(i).cloned().flatten().unwrap_or_default()
}

/// A score as `ZADD` takes it: `c` -1 and 1 are the infinities.
fn score_arg(c: i64, score: &[u8]) -> Bytes {
    match c {
        -1 => Bytes::from_static(b"-inf"),
        1 => Bytes::from_static(b"+inf"),
        _ => b(score),
    }
}

/// Copies every live key of `ns`'s SQL-era tables into `db`, renewing the
/// claim `token` after each page; the number of keys copied.
async fn copy(
    sql: &mut SqlSession,
    db: &NsDb,
    unit: &Arc<Walled<EngineUnit>>,
    f: &Found,
    ns: &Namespace,
    token: u64,
) -> Result<usize> {
    let mut after: Option<Vec<u8>> = None;
    let mut copied = 0;
    loop {
        let cond = after
            .as_ref()
            .map(|a| format!(" AND k > {}", lit(a)))
            .unwrap_or_default();
        let rows = sql
            .query(&format!(
                "SELECT k, type, v, g, _v, {} FROM {} WHERE {}{cond} ORDER BY k LIMIT {COPY_PAGE}",
                sprig_kv::time::ms_sql("expires_at"),
                ns.keys(),
                sprig_kv::layout::live("")
            ))
            .await
            .map_err(|e| sql_err(&e))?;
        let Some(last) = rows.last() else {
            break;
        };
        after = Some(cell(last, 0));
        // Strings go in batches of keys; a collection key by key.
        let mut strings: Vec<(Bytes, Vec<Vec<Bytes>>, u64)> = Vec::new();
        let mut bytes = 0usize;
        for r in &rows {
            let key = cell(r, 0);
            let ver = cell_u64(r.get(4).and_then(Option::as_ref));
            let generation = cell_u64(r.get(3).and_then(Option::as_ref));
            let exp = r.get(5).and_then(Option::as_ref).map(|c| cell_i64(Some(c)));
            let kind = cell(r, 1);
            if kind == b"string" {
                let kb = b(&key);
                let value = cell(r, 2);
                bytes += key.len() + value.len();
                let mut cmds = vec![vec![b(b"SET"), kb.clone(), b(&value)]];
                cmds.extend(
                    exp.map(|ms| vec![b(b"PEXPIREAT"), kb.clone(), Bytes::from(ms.to_string())]),
                );
                strings.push((kb, cmds, ver));
                copied += 1;
                if strings.len() >= STRING_BATCH_KEYS || bytes >= STRING_BATCH_BYTES {
                    db.kv_load_many(&strings).await?;
                    strings.clear();
                    bytes = 0;
                }
            } else if copy_key(sql, db, ns, &key, &kind, generation, ver, exp).await? {
                copied += 1;
            }
        }
        db.kv_load_many(&strings).await?;
        if !kvdir::advance(&**unit, f.tenant, f.db, &f.name, token, Some(unit.now_ms()))
            .await
            .map_err(|e| store(&e))?
        {
            return Err(busy());
        }
        if rows.len() < COPY_PAGE {
            break;
        }
    }
    Ok(copied)
}

/// Copies one collection key; `false` when it had nothing to copy (no
/// elements, an unknown type).
#[allow(clippy::too_many_arguments)]
async fn copy_key(
    sql: &mut SqlSession,
    db: &NsDb,
    ns: &Namespace,
    key: &[u8],
    kind: &[u8],
    g: u64,
    ver: u64,
    exp: Option<i64>,
) -> Result<bool> {
    let k = b(key);
    let expire = exp.map(|ms| vec![b(b"PEXPIREAT"), k.clone(), Bytes::from(ms.to_string())]);
    // (columns, table, keyset columns, the command, elements per row)
    let (cols, table, verb) = match kind {
        b"hash" => ("o, e, v", ns.elems(), "HSET"),
        b"list" => ("o, e, v", ns.elems(), "RPUSH"),
        b"set" => ("o, e, v", ns.elems(), "SADD"),
        b"zset" => ("o, m, score, c", ns.zset(), "ZADD"),
        _ => return Ok(false),
    };
    let member = if kind == b"zset" { "m" } else { "e" };
    let mut last: Option<(i64, Vec<u8>)> = None;
    let mut first = true;
    loop {
        let cond = last
            .as_ref()
            .map(|(o, e)| format!(" AND (o > {o} OR (o = {o} AND {member} > {}))", lit(e)))
            .unwrap_or_default();
        let rows = sql
            .query(&format!(
                "SELECT {cols} FROM {table} WHERE k = {} AND g = {g}{cond} ORDER BY o, {member} LIMIT {COPY_PAGE}",
                lit(key)
            ))
            .await
            .map_err(|e| sql_err(&e))?;
        let Some(end) = rows.last() else {
            break;
        };
        last = Some((cell_i64(end.first().and_then(Option::as_ref)), cell(end, 1)));
        let mut c = vec![b(verb.as_bytes()), k.clone()];
        for r in &rows {
            match kind {
                b"hash" => {
                    c.push(b(&cell(r, 1)));
                    c.push(b(&cell(r, 2)));
                }
                b"list" => c.push(b(&cell(r, 2))),
                b"set" => c.push(b(&cell(r, 1))),
                _ => {
                    c.push(score_arg(
                        cell_i64(r.get(3).and_then(Option::as_ref)),
                        &cell(r, 2),
                    ));
                    c.push(b(&cell(r, 1)));
                }
            }
        }
        let mut cmds = Vec::with_capacity(2);
        if first {
            cmds.push(vec![b(b"DEL"), k.clone()]);
        }
        cmds.push(c);
        db.kv_load(key, &cmds, ver).await?;
        first = false;
        if rows.len() < COPY_PAGE {
            break;
        }
    }
    if first {
        return Ok(false);
    }
    if let Some(e) = expire {
        db.kv_load(key, &[e], ver).await?;
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scores_copy_with_their_infinities() {
        assert_eq!(score_arg(-1, b"0"), Bytes::from_static(b"-inf"));
        assert_eq!(score_arg(1, b"0"), Bytes::from_static(b"+inf"));
        assert_eq!(score_arg(0, b"2.5"), Bytes::from_static(b"2.5"));
    }

    #[test]
    fn reads_of_a_missing_namespace_are_empty() {
        assert_eq!(empty("KeyValue.Get"), json!({"found": false}));
        assert_eq!(
            empty("KeyValue.Scan"),
            json!({"entries": [], "next_page_token": ""})
        );
        assert_eq!(empty("KeyValue.Delete"), json!({"deleted": false}));
    }
}
