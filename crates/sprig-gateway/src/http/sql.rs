//! `Sql` and `Transactions`: statements from HTTP run through the gateway's
//! executor exactly as statements from the MySQL wire do.
//!
//! **Same path as the wire.** Each request opens a gateway [`Session`] (it
//! shows in `SHOW PROCESSLIST` and answers `KILL`), opens the executor's
//! session for the authenticated principal (`Executor::open`, as a MySQL
//! login does), runs `USE <database>` through [`SessionExec::init_db`],
//! then hands each request to [`SessionExec::execute`] as a `COM_QUERY`. So
//! name virtualization, privileges, workload capture and error mapping are
//! the wire's. Statements the gateway answers itself (persona variables,
//! `KILL`, `SHOW PROCESSLIST`) go through the same answers as the MySQL
//! front end ([`crate::mysql::answer`]).
//!
//! **Transactions.** `Begin` keeps the session and its executor in the
//! [`TxnRegistry`] under a handle; calls naming the handle run in it.
//!
//! ```text
//! call with `transaction`:
//!   1. handle names another gateway: forward the call with the caller's
//!      credentials (owner unreachable: 39788; forwarded but not ours: 39781)
//!   2. unknown session: 39781; another principal or tenant: 39783
//!   3. run the call in the session; reset the idle deadline
//! reaper, every second: roll back sessions past either deadline; later use
//! gets 39782
//! ```

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use sprig_api::handle::TxnHandle;
use sprig_api::proto::v1::{ExecuteResponse, QueryResponse, Transaction};
use sprig_auth::Principal;
use sprig_common::ids::TenantId;
use sprig_common::{CancellationToken, Result, SprigCode, SprigError};
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::state::{ProtoState, TlsInfo as ProtoTls};
use sprig_proto_mysql::{Framing, Persona};
use tokio::sync::mpsc;

use super::settings::{ApiSettings, ApiSettingsSource};
use super::sink::{ChannelSink, Item, http_caps};
use crate::frontend::{Protocol, TlsInfo};
use crate::mysql::answer::{LocalEnv, answer};
use crate::mysql::local;
use crate::pipeline::{
    Abandon, ExecCtx, LoginInfo, Request, ResultSink, SessionExec, SharedExecutor,
};
use crate::session::{Session, SessionState, SessionTable};

/// Whether the session holds `CONNECTION_ADMIN`, for `KILL`.
fn connection_admin(exec: &dyn SessionExec) -> bool {
    exec.holds_tenant_privilege(sprig_auth::authz::Action::ConnectionAdmin)
        .unwrap_or(false)
}

tokio::task_local! {
    /// The space a REST or gRPC call names (the `Sprig-Space` header,
    /// gRPC metadata `sprig-space`): a session the call opens acts there,
    /// as after `USE SPACE`. Set around the call's work.
    pub static SPACE: Option<String>;
}

/// The space the running call names ([`SPACE`]), if any.
#[must_use]
pub fn call_space() -> Option<String> {
    SPACE.try_with(Clone::clone).ok().flatten()
}

/// Messages buffered between the executor and the HTTP response.
pub const CHANNEL_DEPTH: usize = 4;
/// How long an expired handle is remembered, so its use gets 39782.
const EXPIRED_MEMORY: Duration = Duration::from_secs(600);
/// Expired handles remembered at most.
const EXPIRED_MAX: usize = 10_000;

/// Who sent a request, and over what.
#[derive(Debug, Clone)]
pub struct Caller {
    /// The authenticated principal.
    pub principal: Principal,
    /// The client address.
    pub peer: SocketAddr,
    /// TLS of the client connection.
    pub tls: Option<TlsInfo>,
    /// The listener (`http` or `https`).
    pub listener: &'static str,
    /// Its generation at accept.
    pub generation: u64,
    /// The `authorization` header, for forwarding.
    pub authorization: Option<String>,
    /// The client's DC, from the `Sprig-DC` header (gRPC metadata
    /// `sprig-dc`), when it names a registered DC.
    pub client_dc: Option<sprig_common::ids::DcId>,
}

/// Caps on one call's results: 0 for none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Caps {
    /// Rows kept per result.
    pub max_rows: u64,
    /// Cell bytes kept per result.
    pub max_bytes: u64,
    /// The statement timeout.
    pub timeout: Option<Duration>,
}

impl Caps {
    /// `asked` (0: none) clamped to `limit` (0: none).
    #[must_use]
    pub fn clamp(asked: u64, limit: u64) -> u64 {
        match (asked, limit) {
            (0, l) => l,
            (a, 0) => a,
            (a, l) => a.min(l),
        }
    }
}

/// One statement text to run.
#[derive(Debug, Clone)]
pub struct SqlCall {
    /// The logical database; `-` or empty for none.
    pub database: String,
    /// The text.
    pub sql: String,
    /// `CLIENT_MULTI_STATEMENTS`.
    pub multi: bool,
}

fn no_database(db: &str) -> bool {
    db.is_empty() || db == "-"
}

/// What one session needs between calls.
struct Live {
    session: Session,
    exec: Box<dyn SessionExec>,
    proto: ProtoState,
    db: Option<String>,
    /// A transaction handle holds the session: a statement whose client
    /// went away is stopped (`KILL QUERY`) and the backend connection, with
    /// the transaction, kept for the handle's next call.
    held: bool,
}

/// An open transaction handle.
struct TxnEntry {
    handle: TxnHandle,
    tenant: Option<TenantId>,
    user: String,
    deadline: Instant,
    idle_timeout: Duration,
    idle_deadline: Mutex<Instant>,
    expired: AtomicBool,
    /// The session's shared half, to stop a call running past the lifetime.
    session: Arc<crate::session::SessionHandle>,
    live: tokio::sync::Mutex<Option<Live>>,
}

impl TxnEntry {
    fn touch(&self) {
        *self
            .idle_deadline
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Instant::now() + self.idle_timeout;
    }

    fn overdue(&self, now: Instant) -> bool {
        now >= self.deadline
            || now
                >= *self
                    .idle_deadline
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
    }
}

/// The open transaction handles of this gateway (the `TxnRegistry`).
#[derive(Default)]
pub struct TxnRegistry {
    next: AtomicU64,
    open: Mutex<HashMap<u64, Arc<TxnEntry>>>,
    expired: Mutex<VecDeque<(u64, Instant)>>,
}

impl std::fmt::Debug for TxnRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxnRegistry")
            .field("open", &self.len())
            .finish_non_exhaustive()
    }
}

impl TxnRegistry {
    /// Open handles.
    #[must_use]
    pub fn len(&self) -> usize {
        self.open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// No open handles.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn tenant_open(&self, tenant: Option<TenantId>) -> usize {
        self.open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|e| e.tenant == tenant)
            .count()
    }

    fn get(&self, id: u64) -> Option<Arc<TxnEntry>> {
        self.open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .cloned()
    }

    fn remove(&self, id: u64) -> Option<Arc<TxnEntry>> {
        let e = self
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
        metrics::gauge!("sprig_api_open_transactions").set(gauge(self.len()));
        e
    }

    fn remember_expired(&self, id: u64) {
        let now = Instant::now();
        let mut q = self.expired.lock().unwrap_or_else(PoisonError::into_inner);
        while q
            .front()
            .is_some_and(|(_, t)| now.duration_since(*t) > EXPIRED_MEMORY)
            || q.len() >= EXPIRED_MAX
        {
            q.pop_front();
        }
        q.push_back((id, now));
    }

    fn was_expired(&self, id: u64) -> bool {
        self.expired
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|(i, _)| *i == id)
    }

    /// Waits until no handle is open or `timeout` passes (drain).
    pub async fn wait_empty(&self, timeout: Duration) {
        let end = Instant::now() + timeout;
        while !self.is_empty() && Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// A count as a gauge value.
fn gauge(n: usize) -> f64 {
    f64::from(u32::try_from(n).unwrap_or(u32::MAX))
}

/// Unix milliseconds of an `Instant` in the future.
fn unix_ms(at: Instant) -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let ahead = at.saturating_duration_since(Instant::now()).as_millis();
    i64::try_from(now + ahead).unwrap_or(i64::MAX)
}

/// Runs SQL for the HTTP services.
pub struct SqlEngine {
    pub(crate) executor: SharedExecutor,
    pub(crate) sessions: Arc<SessionTable>,
    pub(crate) api: ApiSettingsSource,
    pub(crate) frontend: crate::mysql::settings::SettingsSource,
    pub(crate) hostname: String,
    pub(crate) dc: String,
    pub(crate) gateway_id: String,
    pub(crate) peers: Option<Arc<crate::peer::Peers>>,
    pub(crate) txns: TxnRegistry,
    pub(crate) draining: Arc<AtomicBool>,
    /// Memory charges for buffered results.
    pub(crate) limiter: Option<Arc<crate::limits::Limiter>>,
    /// The tenant catalogs, for settings at tenant and database scope
    /// (`vector.*`, `analytics.*`).
    pub(crate) tenants: Option<Arc<crate::tenant::TenantServices>>,
    /// The front ends `Sql.Query`'s other languages run through.
    pub(crate) languages: super::lang::Languages,
}

impl std::fmt::Debug for SqlEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlEngine")
            .field("gateway_id", &self.gateway_id)
            .field("txns", &self.txns)
            .finish_non_exhaustive()
    }
}

fn interrupted() -> SprigError {
    SprigError::standard(1317, *b"70100", "Query execution was interrupted")
}

impl SqlEngine {
    /// A memory charge for what `caller`'s buffered reply holds.
    #[must_use]
    pub fn charge(&self, caller: &Caller) -> Option<crate::limits::MemCharge> {
        self.limiter
            .as_ref()
            .map(|l| l.charge(caller.principal.tenant, &caller.principal.user))
    }

    /// The values requests use now.
    #[must_use]
    pub fn settings(&self) -> ApiSettings {
        self.api.current()
    }

    fn proto(&self, caller: &Caller, multi: bool) -> ProtoState {
        let fs = self.frontend.current();
        ProtoState {
            persona: Persona::MySql84,
            caps: http_caps(),
            collation: u16::from(Persona::MySql84.greeting_collation()),
            multi_statements: multi,
            framing: Framing::Plain,
            max_packet: fs.max_allowed_packet,
            tls: caller.tls.as_ref().map(|t| ProtoTls {
                version: t.version,
                cipher: t.cipher,
                sni: t.sni.clone(),
            }),
            nonce: [0; 20],
        }
    }

    /// Opens a session for `caller` with `database` as its default.
    async fn open(&self, caller: &Caller, database: &str, multi: bool) -> Result<Live> {
        let mut session = self.sessions.open_parts(
            Protocol::Http,
            caller.listener,
            caller.generation,
            caller.peer,
            caller.tls.clone(),
        )?;
        session.set_principal(caller.principal.clone());
        session.client_dc = caller.client_dc.clone();
        session.set_state(SessionState::Ready);
        let proto = self.proto(caller, multi);
        let mut exec = self.executor.open(&LoginInfo {
            principal: caller.principal.clone(),
            backend: caller.principal.backend.clone(),
            persona: Persona::MySql84,
        });
        // `SPRIG_CLAIM()` reads the verified session token's claims; Basic
        // and API keys have none.
        exec.set_claims(
            super::studio::session_claims(caller.authorization.as_deref()).map(Arc::new),
        );
        let mut db = None;
        if !no_database(database) {
            let mut cx = ExecCtx {
                session: &mut session,
                proto: &proto,
                db: None,
            };
            if let Err(e) = exec.init_db(&mut cx, database).await {
                exec.close().await;
                return Err(super::sink::as_wire(&e));
            }
            db = Some(database.to_owned());
            session.set_db(db.clone());
        }
        let mut live = Live {
            session,
            exec,
            proto,
            db,
            held: false,
        };
        // The call's space: the session acts there, as after `USE SPACE`
        // (an unknown space or one outside the user's home subtree fails
        // the call as that statement does).
        if let Some(space) = call_space() {
            let sql = format!("USE SPACE `{}`", space.replace('`', "``"));
            if let Err(e) = self.internal(&mut live, sql).await {
                live.exec.close().await;
                return Err(e);
            }
        }
        Ok(live)
    }

    /// What `text`, run by `caller` with `database` as the default, reads
    /// and writes, as the SQL engine binds it (tables, views, sequences,
    /// stored functions and procedures, with what their definitions read):
    /// [`crate::pipeline::SessionExec::relations_of`] in a session of the
    /// caller's own, opened for it and closed after. `Ok(None)` when it
    /// can't be told; the AI features then take data sharing as off.
    ///
    /// # Errors
    /// The session can't be opened (an unknown database, ...), or the
    /// statement doesn't parse or bind.
    pub async fn relations_of(
        &self,
        caller: &Caller,
        database: &str,
        text: &str,
    ) -> Result<Option<crate::pipeline::Relations>> {
        let mut live = self.open(caller, database, false).await?;
        // A statement loads the session's catalog.
        let r = match self.internal(&mut live, "DO 0".to_owned()).await {
            Ok(()) => live.exec.relations_of(text.as_bytes()),
            Err(e) => Err(e),
        };
        live.exec.close().await;
        r
    }

    /// Runs `sql` in `live` for the gateway itself: its rows are dropped,
    /// its error returned.
    async fn internal(&self, live: &mut Live, sql: String) -> Result<()> {
        let (tx, mut rx) = mpsc::channel(CHANNEL_DEPTH);
        let mut sink = ChannelSink::new(tx, self.settings().batch_rows);
        let r = self.statement(live, sql, &mut sink).await;
        drop(sink);
        let mut failed = r.err();
        while let Some(item) = rx.recv().await {
            if let Item::Error(e) = item {
                failed = Some(e);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Runs one text in `live`, writing to `sink`.
    async fn statement(&self, live: &mut Live, sql: String, sink: &mut ChannelSink) -> Result<()> {
        let Live {
            session,
            exec,
            proto,
            db,
            held,
        } = live;
        // The client went away mid-statement: an autocommit session ends
        // (KILL QUERY, connection closed); a transaction's only stops the
        // statement.
        let left = if *held {
            Abandon::Killed
        } else {
            Abandon::ClientGone
        };
        session.begin_command("Query", Some(sql.chars().take(1024).collect()));
        let r = self
            .statement_inner(session, exec, proto, db, sql, sink, left)
            .await;
        session.end_command();
        r
    }

    #[allow(clippy::too_many_arguments)] // the session's parts, split for borrows
    async fn statement_inner(
        &self,
        session: &mut Session,
        exec: &mut Box<dyn SessionExec>,
        proto: &ProtoState,
        db: &mut Option<String>,
        sql: String,
        sink: &mut ChannelSink,
        left: Abandon,
    ) -> Result<()> {
        enum End {
            Done(Result<crate::pipeline::ExecSummary>),
            Killed,
            TimedOut,
            ReaderGone,
        }
        let bytes = Bytes::from(sql);
        if let Some(l) = local::classify(&bytes) {
            let fs = self.frontend.current();
            let env = LocalEnv {
                sessions: &self.sessions,
                persona: Persona::MySql84,
                version: fs.version(Persona::MySql84),
                max_allowed_packet: fs.max_allowed_packet,
                hostname: &self.hostname,
                status: sink
                    .last_status
                    .unwrap_or(sprig_proto_mysql::StatusFlags::AUTOCOMMIT),
                peers: self.peers.as_deref(),
                connection_admin: connection_admin(&**exec),
            };
            return answer(&l, session, &env, sink).await;
        }
        let handle = Arc::clone(session.handle());
        let mut cx = ExecCtx {
            session,
            proto,
            db: db.as_deref(),
        };
        let req = Request::Query {
            sql: bytes,
            attrs: QueryAttrs::default(),
        };
        // A large statement runs on a blocking thread.
        let (size, threshold) = (req.size(), self.frontend.current().large_statement);
        // Sql.Query's timeout_ms (clamped for Studio).
        let timeout = sink.timeout();
        let gone = sink.reader_gone();
        let end = crate::offload::run_for(&handle, size, threshold, async {
            let deadline = async {
                match timeout {
                    Some(t) => tokio::time::sleep(t).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                r = exec.execute(&mut cx, req, &mut *sink) => End::Done(r),
                () = handle.flags().query_killed() => End::Killed,
                () = deadline => End::TimedOut,
                // The reader left (client gone, cursor closed) while the
                // backend was still working.
                () = gone => End::ReaderGone,
            }
        })
        .await;
        match end {
            End::ReaderGone => {
                exec.abandoned(&mut cx, left).await;
                Ok(())
            }
            End::Done(Ok(summary)) => {
                if sink.closed() {
                    exec.abandoned(&mut cx, left).await;
                } else if !sink.finished() {
                    sink.error(&SprigError::new(
                        SprigCode::BackendProtocol,
                        "the executor finished without a response",
                    ))
                    .await?;
                }
                if let Some(d) = summary.db {
                    cx.session.set_db(d.clone());
                    *db = d;
                }
                Ok(())
            }
            End::Done(Err(e)) => {
                if sink.closed() || sink.capped() {
                    exec.abandoned(&mut cx, left).await;
                    return Ok(());
                }
                if !sink.finished() {
                    sink.error(&e).await?;
                }
                Ok(())
            }
            End::Killed => {
                exec.abandoned(&mut cx, Abandon::Killed).await;
                handle.flags().take_kill_query();
                sink.error(&interrupted()).await
            }
            End::TimedOut => {
                exec.abandoned(&mut cx, Abandon::Killed).await;
                sink.error(&SprigError::standard(
                    3024,
                    *b"HY000",
                    "Query execution was interrupted, maximum statement execution time exceeded",
                ))
                .await
            }
        }
    }

    /// Runs `call` for `caller`, autocommit in a fresh session, or in the
    /// transaction `txn` names. Results and the final error go to `tx`.
    pub async fn run(
        &self,
        caller: &Caller,
        call: SqlCall,
        txn: Option<&str>,
        tx: mpsc::Sender<Item>,
    ) {
        self.run_capped(caller, call, txn, Caps::default(), tx)
            .await;
    }

    /// [`SqlEngine::run`] with caps per result and a statement timeout
    /// (`Sql.Query`'s `max_rows`, `max_bytes`, `timeout_ms`).
    pub async fn run_capped(
        &self,
        caller: &Caller,
        call: SqlCall,
        txn: Option<&str>,
        caps: Caps,
        tx: mpsc::Sender<Item>,
    ) {
        let batch = self.settings().batch_rows;
        let mut sink = ChannelSink::new(tx.clone(), batch).with_caps(
            caps.max_rows,
            caps.max_bytes,
            caps.timeout,
        );
        // Studio's statements are recorded with `caller = studio`.
        let wl_caller = (super::studio::session_client(caller.authorization.as_deref()).as_deref()
            == Some("studio"))
        .then(sprig_workload::fingerprint::Caller::studio);
        let r = crate::workload::CALLER
            .scope(wl_caller, async {
                match txn.filter(|t| !t.is_empty()) {
                    None => self.autocommit(caller, call, &mut sink).await,
                    Some(name) => self.in_txn(caller, name, call, &mut sink).await,
                }
            })
            .await;
        if let Err(e) = r
            && !sink.finished()
        {
            let _ = tx.send(Item::Error(e)).await;
        }
    }

    async fn autocommit(
        &self,
        caller: &Caller,
        call: SqlCall,
        sink: &mut ChannelSink,
    ) -> Result<()> {
        let mut live = self.open(caller, &call.database, call.multi).await?;
        let r = self.statement(&mut live, call.sql, sink).await;
        live.session.set_state(SessionState::Closing);
        live.exec.close().await;
        r
    }

    /// The local entry for `name`, checked against `caller`.
    fn entry(&self, caller: &Caller, h: &TxnHandle) -> Result<Arc<TxnEntry>> {
        let Some(e) = self.txns.get(h.session).filter(|e| e.handle == *h) else {
            if self.txns.was_expired(h.session) {
                return Err(SprigError::new(
                    SprigCode::TxnHandleExpired,
                    "the transaction expired and was rolled back",
                ));
            }
            return Err(SprigError::new(
                SprigCode::TxnHandleUnknown,
                "no open transaction has this handle",
            ));
        };
        if e.tenant != caller.principal.tenant || e.user != caller.principal.user {
            return Err(SprigError::new(
                SprigCode::TxnHandleForbidden,
                "the transaction belongs to another user",
            ));
        }
        Ok(e)
    }

    async fn in_txn(
        &self,
        caller: &Caller,
        name: &str,
        call: SqlCall,
        sink: &mut ChannelSink,
    ) -> Result<()> {
        let h = TxnHandle::parse(name)?;
        let e = self.entry(caller, &h)?;
        let mut guard = e.live.lock().await;
        let Some(live) = guard.as_mut() else {
            return Err(SprigError::new(
                SprigCode::TxnHandleExpired,
                "the transaction expired and was rolled back",
            ));
        };
        if live.session.flags().conn_killed() {
            let live = guard.take();
            drop(guard);
            self.close_entry(&e, live).await;
            return Err(SprigError::new(
                SprigCode::TxnHandleUnknown,
                "the transaction's session was killed",
            ));
        }
        live.proto.multi_statements = call.multi;
        let r = self.statement(live, call.sql, sink).await;
        e.touch();
        if e.expired.load(Ordering::SeqCst) {
            let live = guard.take();
            drop(guard);
            self.close_entry(&e, live).await;
        }
        r
    }

    async fn close_entry(&self, e: &TxnEntry, live: Option<Live>) {
        self.txns.remove(e.handle.session);
        if let Some(mut live) = live {
            live.session.set_state(SessionState::Closing);
            live.exec.close().await;
        }
    }

    /// `Transactions.Begin`.
    ///
    /// # Errors
    /// 39000 while draining; 39001 at `api.txn.max_open_per_tenant`; the
    /// errors of `USE` and `START TRANSACTION`.
    pub async fn begin(
        &self,
        caller: &Caller,
        database: &str,
        read_only: bool,
    ) -> Result<Transaction> {
        if self.draining.load(Ordering::SeqCst) {
            return Err(SprigError::new(
                SprigCode::GatewayDraining,
                "the gateway is draining: begin the transaction on another gateway",
            ));
        }
        let api = self.settings();
        if self.txns.tenant_open(caller.principal.tenant) >= api.txn_max_open {
            return Err(SprigError::new(
                SprigCode::TenantConnectionLimit,
                format!(
                    "the tenant has {} open transactions on this gateway (api.txn.max_open_per_tenant)",
                    api.txn_max_open
                ),
            ));
        }
        let mut live = self.open(caller, database, false).await?;
        let start = if read_only {
            "START TRANSACTION READ ONLY"
        } else {
            "START TRANSACTION"
        };
        let (tx, mut rx) = mpsc::channel(CHANNEL_DEPTH);
        let mut sink = ChannelSink::new(tx, api.batch_rows);
        let r = self.statement(&mut live, start.to_owned(), &mut sink).await;
        drop(sink);
        let mut failed = r.err();
        while let Some(item) = rx.recv().await {
            if let Item::Error(e) = item {
                failed = Some(e);
            }
        }
        if let Some(e) = failed {
            live.exec.close().await;
            return Err(e);
        }
        live.held = true;
        let id = self.txns.next.fetch_add(1, Ordering::SeqCst) + 1;
        let handle = TxnHandle::new(&self.dc, &self.gateway_id, id)?;
        let now = Instant::now();
        let entry = Arc::new(TxnEntry {
            handle: handle.clone(),
            tenant: caller.principal.tenant,
            user: caller.principal.user.clone(),
            deadline: now + api.txn_lifetime,
            idle_timeout: api.txn_idle,
            idle_deadline: Mutex::new(now + api.txn_idle),
            expired: AtomicBool::new(false),
            session: Arc::clone(live.session.handle()),
            live: tokio::sync::Mutex::new(Some(live)),
        });
        let reply = Transaction {
            name: handle.name(),
            idle_deadline_ms: unix_ms(now + api.txn_idle),
            deadline_ms: unix_ms(entry.deadline),
        };
        self.txns
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, entry);
        metrics::gauge!("sprig_api_open_transactions").set(gauge(self.txns.len()));
        Ok(reply)
    }

    /// `Transactions.Commit` (`commit`) or `Transactions.Rollback`.
    ///
    /// # Errors
    /// 39781, 39782, 39783 as in the module notes; the `COMMIT`'s error.
    pub async fn end(&self, caller: &Caller, name: &str, commit: bool) -> Result<()> {
        let h = TxnHandle::parse(name)?;
        let e = self.entry(caller, &h)?;
        let mut guard = e.live.lock().await;
        let live = guard.take();
        drop(guard);
        self.txns.remove(h.session);
        let Some(mut live) = live else {
            return Err(SprigError::new(
                SprigCode::TxnHandleExpired,
                "the transaction expired and was rolled back",
            ));
        };
        let (tx, mut rx) = mpsc::channel(CHANNEL_DEPTH);
        let mut sink = ChannelSink::new(tx, 1);
        let stmt = if commit { "COMMIT" } else { "ROLLBACK" };
        let r = self.statement(&mut live, stmt.to_owned(), &mut sink).await;
        drop(sink);
        let mut failed = r.err();
        while let Some(item) = rx.recv().await {
            if let Item::Error(e) = item {
                failed = Some(e);
            }
        }
        live.session.set_state(SessionState::Closing);
        live.exec.close().await;
        failed.map_or(Ok(()), Err)
    }

    /// Rolls back handles past their deadlines, every second until `stop`.
    pub async fn reap(self: Arc<Self>, stop: CancellationToken) {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                () = stop.cancelled() => break,
                _ = tick.tick() => {}
            }
            let now = Instant::now();
            let overdue: Vec<Arc<TxnEntry>> = self
                .txns
                .open
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .values()
                .filter(|e| e.overdue(now))
                .cloned()
                .collect();
            for e in overdue {
                // The idle deadline doesn't run while a call does: a busy
                // handle expires only at its lifetime.
                if let Ok(mut guard) = e.live.try_lock() {
                    e.expired.store(true, Ordering::SeqCst);
                    self.txns.remember_expired(e.handle.session);
                    let live = guard.take();
                    drop(guard);
                    self.close_entry(&e, live).await;
                    metrics::counter!("sprig_api_transactions_expired_total").increment(1);
                } else if now >= e.deadline {
                    // A call is running past the lifetime: stop it; the
                    // call closes the handle when it returns.
                    e.expired.store(true, Ordering::SeqCst);
                    self.txns.remember_expired(e.handle.session);
                    e.session.flags().kill_query();
                }
            }
        }
        // Shutting down: roll back whatever is left.
        let all: Vec<Arc<TxnEntry>> = self
            .txns
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for e in all {
            let live = e.live.lock().await.take();
            self.close_entry(&e, live).await;
        }
    }
}

/// Collects a run into `Sql.Execute`'s reply, up to `max_bytes` of cells.
///
/// # Errors
/// The run's error; 39785 past `max_bytes`.
pub async fn collect(
    mut rx: mpsc::Receiver<Item>,
    max_bytes: usize,
    mut charge: Option<crate::limits::MemCharge>,
) -> Result<ExecuteResponse> {
    let mut parts: Vec<QueryResponse> = Vec::new();
    let mut size = 0usize;
    while let Some(item) = rx.recv().await {
        match item {
            Item::Part(p) => {
                let n = prost::Message::encoded_len(&p);
                size += n;
                if let Some(c) = charge.as_mut() {
                    c.grow(n)?;
                }
                if size > max_bytes {
                    return Err(SprigError::new(
                        SprigCode::ResultTooLarge,
                        format!(
                            "the result is over api.rest.max_buffered_bytes ({max_bytes}); stream it with sql:query and Accept: application/x-ndjson"
                        ),
                    ));
                }
                parts.push(p);
            }
            Item::Error(e) => return Err(e),
        }
    }
    Ok(sprig_api::results::collect(parts))
}

/// Shared handle on the draining flag.
pub type DrainFlag = Arc<AtomicBool>;

/// A fresh, not-draining flag.
#[must_use]
pub fn drain_flag() -> DrainFlag {
    Arc::new(AtomicBool::new(false))
}
