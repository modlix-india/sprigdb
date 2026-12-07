//! One Redis command for SQL's `CALL sprig.kv_*` (SE1920–SE1923): the
//! procedures (`exec::engine_seam::kv_call`) build the command, and it runs
//! here on a Redis database (`redis.db<n>`) or a `KeyValue` namespace
//! through the code the Redis listener and the `KeyValue` API run it with.
//!
//! ```text
//! Redis database n     the database a Redis login's SELECT n reaches, behind
//!                      the same row-level security per key (redis::rls, the
//!                      key filter of SE1430)
//! namespace db.ns      found, moved or made as the API's Put and Exec find,
//!                      move or make it (http::kv::engine::open_target), behind
//!                      the API's guard
//! no SQL transaction   the command runs as the Redis listener runs it: its
//!                      own batch, committed and durable before the reply
//! an SQL transaction   the command runs inside the session's engine
//!                      transaction (EngineDb::run_in): it waits for its keys
//!                      as the session's statements wait, holds them until
//!                      the transaction ends, and its writes, keyspace events
//!                      and versions commit or roll back with it
//! ```
//!
//! The command code, encodings, element counts, expiry, versions and
//! events are the engine's own in both cases, so a key written here reads
//! back over port 6379 exactly as if a Redis client had written it.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use bytes::Bytes;
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::txn::{LockRequest, Txn};
use sprig_kv::layout::Namespace;
use sprig_proto_redis::Frame;
use sprig_redis_engine::{InTxn, SessionBatch};

use super::rls::RedisRls;
use super::{RedisDeps, SqlSession};
use crate::frontend::TlsInfo;
use crate::session::Principal;

/// The Redis front end's dependencies, for SQL sessions' calls.
fn deps() -> &'static Mutex<Weak<RedisDeps>> {
    static D: OnceLock<Mutex<Weak<RedisDeps>>> = OnceLock::new();
    D.get_or_init(|| Mutex::new(Weak::new()))
}

/// Makes `d` what SQL's calls open their sessions with (the last Redis
/// front end made).
pub(super) fn register(d: &Arc<RedisDeps>) {
    *deps().lock().unwrap_or_else(PoisonError::into_inner) = Arc::downgrade(d);
}

fn no_front_end() -> SprigError {
    SprigError::new(
        SprigCode::BackendUnavailable,
        "key-value calls need the gateway's Redis front end, which isn't running in this process",
    )
}

fn no_engine() -> SprigError {
    SprigError::new(
        SprigCode::BackendUnavailable,
        "the storage engine isn't running on this node; see the node's log",
    )
}

/// What a call writes: a Redis database or a namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Target {
    /// Redis database `n` (`redis.db<n>`).
    Redis(u32),
    /// A `KeyValue` namespace.
    Namespace(Namespace),
}

/// Who calls: the SQL session's principal and connection.
#[derive(Debug, Clone)]
pub(crate) struct SqlCaller {
    /// The tenant's services.
    pub(crate) svc: Arc<crate::tenant::TenantServices>,
    /// The session's principal.
    pub(crate) principal: Principal,
    /// Its listener.
    pub(crate) listener: &'static str,
    /// The listener's generation at accept.
    pub(crate) generation: u64,
    /// The client's address.
    pub(crate) peer: SocketAddr,
    /// The connection's TLS.
    pub(crate) tls: Option<TlsInfo>,
    /// `SPRIG_CLAIM()`'s claims.
    pub(crate) claims: Option<Arc<serde_json::Value>>,
}

/// The session's engine transaction a command joins, and how it waits for
/// a key another transaction holds.
pub(crate) struct InSession<'a> {
    /// The transaction.
    pub(crate) txn: &'a mut Txn,
    /// Its lock request for a key.
    pub(crate) lock: LockRequest,
}

/// What a command answered.
#[derive(Debug)]
pub(crate) struct Ran {
    /// Its reply (RESP2, as a Redis client that didn't say `HELLO 3` gets
    /// it).
    pub(crate) reply: Frame,
    /// What its transaction releases when it ends, when it ran inside one.
    pub(crate) held: Option<InTxn>,
}

/// Runs command `cmd` on `target` for `caller`, inside `txn` when given
/// (see the module docs).
///
/// # Errors
/// The engine's failure inside a transaction (a lock wait timeout, a
/// deadlock), whose writes the caller undoes; the namespace's (1142 for a
/// new one without `CREATE`, 39131 while it moves); the guard's (39364).
/// A command's own error (a wrong type, a refused key) is its reply.
pub(crate) async fn run(
    caller: &SqlCaller,
    target: &Target,
    cmd: Vec<Bytes>,
    txn: Option<InSession<'_>>,
) -> Result<Ran> {
    let d = deps()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .upgrade()
        .ok_or_else(no_front_end)?;
    let tenant = caller
        .principal
        .tenant
        .ok_or_else(|| SprigError::internal("a key-value call without a tenant"))?;
    match target {
        Target::Redis(n) => redis_db(&d, caller, tenant, *n, cmd, txn).await,
        Target::Namespace(ns) => namespace(&d, caller, ns, cmd, txn).await,
    }
}

/// Runs `cmd` on `db` inside `s`: its one reply and what it leaves, or the
/// engine's error (with its number when the transaction's lock refused).
async fn in_txn(
    db: &crate::http::kv::guard::NsDb,
    tenant: u64,
    s: InSession<'_>,
    args: &[Bytes],
) -> std::result::Result<(Frame, InTxn), SprigError> {
    let mut b = SessionBatch::new(s.txn, tenant, s.lock);
    match db.run_in(&mut b, args, false).await {
        Ok(r) => Ok(r),
        Err(e) => Err(b
            .failure
            .take()
            .unwrap_or_else(|| sprig_redis_engine::db::store_error(&e, false))),
    }
}

#[allow(clippy::many_single_char_names)] // n: the database, as Redis names it
async fn redis_db(
    d: &RedisDeps,
    caller: &SqlCaller,
    tenant: TenantId,
    n: u32,
    cmd: Vec<Bytes>,
    txn: Option<InSession<'_>>,
) -> Result<Ran> {
    // The SQL database they read in, on a new tenant (SE1970).
    crate::engine::redistable::ensure_home(&caller.svc, tenant).await;
    // Every tenant's Redis databases are on the engine.
    let (listener_db, object_db) =
        super::engine::sql_database(tenant.0, n, true).ok_or_else(no_engine)?;
    let rls = RedisRls::for_sql(
        Arc::clone(&caller.svc),
        tenant,
        Arc::clone(&d.sessions),
        Arc::clone(&d.executor),
        caller.principal.clone(),
        caller.listener,
        caller.generation,
        caller.peer,
        caller.tls.clone(),
        caller.claims.clone(),
    );
    match txn {
        None => {
            let frames = rls
                .guarded(n, &cmd, |args| async move {
                    listener_db.run(&[&args[..]], false).await
                })
                .await;
            Ok(Ran {
                reply: one(frames),
                held: None,
            })
        }
        Some(s) => {
            let mut held = None;
            let mut failed = None;
            let (held_at, failed_at, db) = (&mut held, &mut failed, &object_db);
            let frames = rls
                .guarded(n, &cmd, move |args| async move {
                    match in_txn(db, tenant.0, s, &args).await {
                        Ok((f, h)) => {
                            *held_at = Some(h);
                            vec![f]
                        }
                        Err(e) => {
                            *failed_at = Some(e);
                            Vec::new()
                        }
                    }
                })
                .await;
            if let Some(e) = failed {
                return Err(e);
            }
            Ok(Ran {
                reply: one(frames),
                held,
            })
        }
    }
}

async fn namespace(
    d: &RedisDeps,
    caller: &SqlCaller,
    ns: &Namespace,
    cmd: Vec<Bytes>,
    txn: Option<InSession<'_>>,
) -> Result<Ran> {
    let host = crate::http::kv::engine::KvHost {
        sessions: Arc::clone(&d.sessions),
        executor: Arc::clone(&d.executor),
        tenants: Some(Arc::clone(&caller.svc)),
    };
    let api_caller = crate::http::sql::Caller {
        principal: caller.principal.clone(),
        peer: caller.peer,
        tls: caller.tls.clone(),
        listener: caller.listener,
        generation: caller.generation,
        authorization: None,
        client_dc: None,
    };
    let mut sql = SqlSession::open(
        &d.sessions,
        &d.executor,
        &caller.principal,
        caller.listener,
        caller.generation,
        caller.peer,
        caller.tls.clone(),
    )?;
    sql.exec.set_claims(caller.claims.clone());
    let Some((db, mut guard)) =
        crate::http::kv::engine::open_target(&host, &api_caller, ns, &mut sql, true).await?
    else {
        return Err(SprigError::internal("a key-value namespace wasn't made"));
    };
    let tenant = caller.principal.tenant.map_or(0, |t| t.0);
    let mut args = cmd;
    let mut after = crate::http::kv::guard::After::Nothing;
    if let Some(g) = guard.as_mut() {
        (args, after) = g.exec(&db, args).await?;
        if let crate::http::kv::guard::After::Answer(f) = after {
            return Ok(Ran {
                reply: f,
                held: None,
            });
        }
    }
    let (frames, held) = match txn {
        None => (db.run_batch_as(&[&args[..]], false).await, None),
        Some(s) => {
            let (f, h) = in_txn(&db, tenant, s, &args).await?;
            (vec![f], Some(h))
        }
    };
    let frames = match guard.as_mut() {
        Some(g) => g.after(&db, after, frames).await?,
        None => frames,
    };
    Ok(Ran {
        reply: one(frames),
        held,
    })
}

/// A command's one reply.
fn one(mut frames: Vec<Frame>) -> Frame {
    if frames.len() == 1 {
        frames.remove(0)
    } else {
        Frame::Array(frames)
    }
}
