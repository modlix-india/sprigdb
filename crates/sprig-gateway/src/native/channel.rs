//! One channel: a gateway session and its requests, run in order.
//!
//! ```text
//! open    Request{open_channel} on 0 -> a session as a MySQL login opens one
//!         (it shows in SHOW PROCESSLIST as `native`, KILL reaches it), then
//!         USE <database> and USE SPACE <space>; Done or Error on 0
//! request taken from the channel's queue (native.max_pipelined deep):
//!         cancelled while queued       -> Done{cancelled}
//!         sql.query                    -> COM_QUERY (with parameters: prepare,
//!                                         execute, close)
//!         sql.prepare / execute / close-> COM_STMT_*; the client's statement
//!                                         ids are the channel's own
//!         Cancel while it runs         -> KILL QUERY; Done{cancelled}
//!         KILL QUERY from elsewhere    -> 1317; deadline_ms passed -> 3024
//! end     Request{close_channel} (Done on 0), the connection closing, KILL
//!         (1927 with request 0), or a safe-point close outside a
//!         transaction (its error, with request 0): the session closes and
//!         an open transaction rolls back
//! ```

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mysql::command::{ExecuteParams, QueryAttrs, StmtExecute};
use sprig_proto_mysql::state::{ProtoState, TlsInfo as ProtoTls};
use sprig_proto_mysql::{Framing, Persona, StatusFlags};
use sprig_proto_native::frame::{Frame, Kind};
use sprig_proto_native::messages::{
    Done, OpenChannel, ReadOptions, Request as NativeRequest, ResultHeader, SqlRequest, request,
    sql_request,
};
use tokio::sync::mpsc;

use super::Limits;
use super::convert;
use super::sink::{NativeSink, Out, SentHeader, Window, gone};
use crate::frontend::{Protocol, TlsInfo};
use crate::http::sink::{ChannelSink, Item, http_caps};
use crate::http::sql::SqlEngine;
use crate::mysql::answer::{LocalEnv, answer};
use crate::mysql::local;
use crate::mysql::settings::FrontendSettings;
use crate::pipeline::{
    Abandon, ExecCtx, ExecSummary, LoginInfo, Request, ResultSink, SessionExec, StmtRef,
};
use crate::session::{Principal, Session, SessionHandle, SessionState};

/// Statements a channel keeps prepared at most.
const MAX_STATEMENTS: usize = 1024;

/// A request the connection hands a channel's task.
#[derive(Debug)]
pub(super) struct Job {
    /// The header's request id.
    pub(super) id: u32,
    /// The request.
    pub(super) req: NativeRequest,
}

/// Why a request was not queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    /// Its id is already queued or running on the channel.
    Duplicate,
    /// `native.max_pipelined` requests are already in flight.
    Full,
}

/// What the connection and a channel's task share.
#[derive(Debug, Default)]
pub(super) struct Ctl {
    /// The running request's byte window.
    pub(super) window: Arc<Window>,
    /// The running request; 0 for none.
    running: AtomicU32,
    /// The client cancelled the running request.
    cancel_running: AtomicBool,
    /// Queued requests the client cancelled.
    cancelled: Mutex<HashSet<u32>>,
    /// Requests queued or running.
    in_flight: Mutex<HashSet<u32>>,
    /// The channel's session, once open.
    session: OnceLock<Arc<SessionHandle>>,
    /// `Request{close_channel}`'s id on channel 0, answered when the
    /// channel's queue has run out.
    close_id: Mutex<Option<u32>>,
}

impl Ctl {
    /// Takes `id` into the channel's queue.
    ///
    /// # Errors
    /// Its id is in flight already, or the queue is full.
    pub(super) fn admit(&self, id: u32, max: usize) -> std::result::Result<(), Refusal> {
        let mut f = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if f.contains(&id) {
            return Err(Refusal::Duplicate);
        }
        if f.len() >= max {
            return Err(Refusal::Full);
        }
        f.insert(id);
        Ok(())
    }

    /// Requests queued or running.
    pub(super) fn in_flight(&self) -> usize {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Drops `id`, which was admitted but never queued.
    pub(super) fn forget(&self, id: u32) {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
    }

    /// The client closed the channel with request `id` on channel 0.
    pub(super) fn closing(&self, id: u32) {
        *self.close_id.lock().unwrap_or_else(PoisonError::into_inner) = Some(id);
    }

    /// The client's `Cancel` for `id`.
    pub(super) fn cancel(&self, id: u32) {
        if id != 0 && self.running.load(Ordering::Acquire) == id {
            self.cancel_running.store(true, Ordering::Release);
            if let Some(h) = self.session.get() {
                h.flags().kill_query();
            }
        } else if self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&id)
        {
            self.cancelled
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(id);
        }
    }

    fn start(&self, id: u32) -> bool {
        self.cancel_running.store(false, Ordering::Release);
        self.running.store(id, Ordering::Release);
        self.cancelled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id)
    }

    fn finish(&self, id: u32) {
        self.window.end();
        self.running.store(0, Ordering::Release);
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
    }
}

/// What every channel of a connection shares.
pub(super) struct ChannelEnv {
    pub(super) engine: Arc<SqlEngine>,
    pub(super) out: Out,
    /// Where a channel reports a session close that holds for the whole
    /// connection: it ends with `Goaway`.
    pub(super) closing: mpsc::UnboundedSender<SprigError>,
    pub(super) limits: Limits,
    pub(super) principal: Principal,
    pub(super) listener: &'static str,
    pub(super) generation: u64,
    pub(super) peer: SocketAddr,
    pub(super) tls: Option<TlsInfo>,
    /// The connection attributes from the client's `Hello`.
    pub(super) connect_attrs: Vec<(String, String)>,
}

impl std::fmt::Debug for ChannelEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelEnv")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

fn protocol_error(m: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::NativeProtocol, m)
}

/// Applies a request's read options to the running session: a
/// read-your-writes token raises the session's token, so its reads (on a
/// copy too) see at least the writes the token names.
///
/// # Errors
/// 1235 for `as_of`, which this version doesn't serve; 39150 for a token
/// this server didn't issue.
fn read_options(read: Option<&ReadOptions>) -> Result<()> {
    let Some(read) = read else {
        return Ok(());
    };
    if read.as_of != 0 {
        return Err(SprigError::standard(
            1235,
            *b"42000",
            "This version of SprigDB doesn't yet support 'reads AS OF a timestamp (Request.read.as_of)'",
        ));
    }
    let t = sprig_proto_native::messages::ryw_ts(&read.ryw_token)?;
    if t > 0 {
        let _ = crate::reader::raise_session_token(t);
    }
    Ok(())
}

fn interrupted() -> SprigError {
    SprigError::standard(1317, *b"70100", "Query execution was interrupted")
}

/// A prepared statement of the channel.
#[derive(Debug, Clone)]
#[allow(clippy::struct_field_names)] // `stmt`: the executor's statement
struct Stmt {
    stmt: StmtRef,
    params: usize,
    /// The result header its last execute sent (SE2485 c).
    header: Option<Arc<SentHeader>>,
}

/// A wait kept armed on the channel from one request to the next, instead
/// of made again for each (SE2485 c).
type Armed = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// Resolves once a `KILL QUERY` (or `KILL`) is pending on `handle`.
fn query_killed(handle: &Arc<SessionHandle>) -> Armed {
    let h = Arc::clone(handle);
    Box::pin(async move { h.flags().query_killed().await })
}

/// Resolves once the connection's writer is gone.
fn writer_gone(out: &Out) -> Armed {
    Box::pin(out.closed())
}

/// The session parts a statement runs with.
struct Chan {
    session: Session,
    exec: Box<dyn SessionExec>,
    proto: ProtoState,
    db: Option<String>,
    in_txn: bool,
    stmts: HashMap<u32, Stmt>,
    next_stmt: u32,
    /// The session's read-your-writes token: its last commit, or a token
    /// a request gave it.
    token: Arc<AtomicU64>,
    /// The front end's settings, read when the channel opened (as a MySQL
    /// connection reads them when it connects): a request reads none.
    fs: FrontendSettings,
    /// `sprig_native_requests_total` by operation and result.
    counters: Counters,
    /// The running statement's `KILL QUERY`, and the connection's end,
    /// waited for while a statement runs; made again only once they fire.
    kill_wait: Armed,
    gone_wait: Armed,
}

/// The request counters of one channel, registered on first use.
#[derive(Default)]
struct Counters(HashMap<(&'static str, &'static str), metrics::Counter>);

impl Counters {
    fn count(&mut self, op: &'static str, result: &'static str) {
        self.0
            .entry((op, result))
            .or_insert_with(
                || metrics::counter!("sprig_native_requests_total", "op" => op, "result" => result),
            )
            .increment(1);
    }
}

/// Which channel ended, and the generation of its entry.
pub(super) type Ended = (u16, u64);

/// Runs channel `channel` until it ends: opens its session (answering
/// `open` on channel 0 as request `open_id`), then its requests in order.
/// Tells `ended` when it is over. The channel is one session, with its own
/// read-your-writes token: the commits it makes raise it.
#[allow(clippy::too_many_arguments)] // the channel's identity, its queue and its reports
pub(super) async fn run(
    env: Arc<ChannelEnv>,
    channel: u16,
    generation: u64,
    open: OpenChannel,
    open_id: u32,
    ctl: Arc<Ctl>,
    jobs: mpsc::Receiver<Job>,
    ended: mpsc::UnboundedSender<Ended>,
) {
    let token = Arc::new(AtomicU64::new(0));
    sprig_engine::reads::session_scope(
        Arc::clone(&token),
        run_in(
            env, channel, generation, open, open_id, ctl, jobs, ended, token,
        ),
    )
    .await;
}

#[allow(clippy::too_many_arguments)] // as `run`, and the session's token
async fn run_in(
    env: Arc<ChannelEnv>,
    channel: u16,
    generation: u64,
    open: OpenChannel,
    open_id: u32,
    ctl: Arc<Ctl>,
    mut jobs: mpsc::Receiver<Job>,
    ended: mpsc::UnboundedSender<Ended>,
    token: Arc<AtomicU64>,
) {
    let mut chan = match Chan::open(&env, &open, token).await {
        Ok(c) => c,
        Err(e) => {
            let msg = convert::error_message(&e);
            let _ = env
                .out
                .send(Frame::message(Kind::Error, 0, open_id, &msg).last())
                .await;
            // Requests sent before the answer: refused, in order.
            jobs.close();
            let not_open = protocol_error(format!("channel {channel} didn't open"));
            while let Ok(job) = jobs.try_recv() {
                let msg = convert::error_message(&not_open);
                let _ = env
                    .out
                    .send(Frame::message(Kind::Error, channel, job.id, &msg).last())
                    .await;
                ctl.finish(job.id);
            }
            let _ = ended.send((channel, generation));
            return;
        }
    };
    let handle = Arc::clone(chan.session.handle());
    let _ = ctl.session.set(Arc::clone(&handle));
    let _open = super::conn::Open::channel();
    if env
        .out
        .send(Frame::message(Kind::Done, 0, open_id, &Done::default()).last())
        .await
        .is_err()
    {
        chan.close().await;
        let _ = ended.send((channel, generation));
        return;
    }
    // Armed once for the channel's life, not once per request (SE2485 c);
    // the loop ends when either fires.
    let killed = handle.flags().killed();
    let close_wanted = handle.flags().close_wanted();
    tokio::pin!(killed, close_wanted);
    loop {
        let in_txn = chan.in_txn;
        let job = tokio::select! {
            biased;
            () = &mut killed => {
                end_with(&env, channel, &SprigError::standard(1927, *b"70100", "Connection was killed")).await;
                break;
            }
            () = &mut close_wanted, if !in_txn => {
                let reason = handle.flags().close_reason();
                let e = reason.map_or_else(
                    || SprigError::standard(1927, *b"70100", "Connection was killed"),
                    crate::session::CloseReason::error,
                );
                end_with(&env, channel, &e).await;
                if reason.is_some_and(connection_wide) {
                    let _ = env.closing.send(e);
                }
                break;
            }
            j = jobs.recv() => j,
        };
        let Some(Job { id, req }) = job else {
            break;
        };
        chan.request(&env, &ctl, channel, id, req).await;
    }
    chan.close().await;
    let close_id = *ctl.close_id.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(id) = close_id {
        let _ = env
            .out
            .send(Frame::message(Kind::Done, 0, id, &Done::default()).last())
            .await;
    }
    let _ = ended.send((channel, generation));
}

/// Whether a session close holds for the whole connection, whose channels
/// share one login and tenant: all but a `COMMIT` of unknown outcome,
/// which is the session's own.
fn connection_wide(reason: crate::session::CloseReason) -> bool {
    !matches!(reason, crate::session::CloseReason::OutcomeUnknown)
}

/// Ends a channel with `e` as its last frame (request 0).
async fn end_with(env: &ChannelEnv, channel: u16, e: &SprigError) {
    let msg = convert::error_message(e);
    let _ = env
        .out
        .send(Frame::message(Kind::Error, channel, 0, &msg).last())
        .await;
}

/// How a statement's run ended.
enum End {
    Done(Result<ExecSummary>),
    Killed,
    TimedOut,
    ReaderGone,
}

impl Chan {
    async fn open(env: &ChannelEnv, open: &OpenChannel, token: Arc<AtomicU64>) -> Result<Self> {
        let engine = &env.engine;
        let mut session = engine.sessions.open_parts(
            Protocol::Native,
            env.listener,
            env.generation,
            env.peer,
            env.tls.clone(),
        )?;
        session.set_principal(env.principal.clone());
        session.set_state(SessionState::Ready);
        // performance_schema.session_connect_attrs, as on 3306.
        session.connect_attrs.clone_from(&env.connect_attrs);
        // A reader login's channels read from this node's copy, read-only,
        // as a 3306 reader session does (SE2498).
        if let Some(from) = super::conn::reader_login(&env.connect_attrs) {
            session.handle().set_reader();
            session.reader = Some(Arc::new(crate::reader::Reader::new(
                from,
                env.principal.tenant.map_or(0, |t| t.0),
            )));
        }
        let fs = engine.frontend.current();
        let proto = ProtoState {
            persona: Persona::MySql84,
            caps: http_caps(),
            collation: u16::from(Persona::MySql84.greeting_collation()),
            multi_statements: false,
            framing: Framing::Plain,
            max_packet: fs.max_allowed_packet,
            tls: env.tls.as_ref().map(|t| ProtoTls {
                version: t.version,
                cipher: t.cipher,
                sni: t.sni.clone(),
            }),
            nonce: [0; 20],
        };
        let exec = engine.executor.open(&LoginInfo {
            principal: env.principal.clone(),
            persona: Persona::MySql84,
        });
        let kill_wait = query_killed(session.handle());
        let gone_wait = writer_gone(&env.out);
        let mut chan = Self {
            session,
            exec,
            proto,
            db: None,
            in_txn: false,
            stmts: HashMap::new(),
            next_stmt: 0,
            token,
            fs,
            counters: Counters::default(),
            kill_wait,
            gone_wait,
        };
        if !open.database.is_empty() {
            let mut cx = ExecCtx {
                session: &mut chan.session,
                proto: &chan.proto,
                db: None,
            };
            if let Err(e) = chan.exec.init_db(&mut cx, &open.database).await {
                chan.close().await;
                return Err(e);
            }
            chan.db = Some(open.database.clone());
            chan.session.set_db(chan.db.clone());
        }
        if !open.space.is_empty() {
            let sql = format!("USE SPACE `{}`", open.space.replace('`', "``"));
            if let Err(e) = chan.internal(sql).await {
                chan.close().await;
                return Err(e);
            }
        }
        Ok(chan)
    }

    async fn close(&mut self) {
        self.session.set_state(SessionState::Closing);
        self.exec.close().await;
    }

    /// Runs `sql` for the gateway itself: rows dropped, its error returned.
    async fn internal(&mut self, sql: String) -> Result<()> {
        let (tx, mut rx) = mpsc::channel(4);
        let mut sink = ChannelSink::new(tx, 64);
        let req = Request::Query {
            sql: Bytes::from(sql),
            attrs: QueryAttrs::default(),
        };
        let r = {
            let mut cx = ExecCtx {
                session: &mut self.session,
                proto: &self.proto,
                db: self.db.as_deref(),
            };
            self.exec.execute(&mut cx, req, &mut sink).await
        };
        drop(sink);
        let mut failed = r.err();
        while let Some(item) = rx.recv().await {
            if let Item::Error(e) = item {
                failed = Some(e);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Runs one request and answers it.
    async fn request(
        &mut self,
        env: &ChannelEnv,
        ctl: &Ctl,
        channel: u16,
        id: u32,
        req: NativeRequest,
    ) {
        // A cancel that arrived as the previous request ended mustn't stop
        // this one.
        if let Some(h) = ctl.session.get() {
            h.flags().take_kill_query();
        }
        let cancelled = ctl.start(id);
        let op = match &req.body {
            Some(request::Body::Sql(sql)) => match &sql.op {
                Some(sql_request::Op::Query(_)) if !sql.params.is_empty() => "query_params",
                Some(sql_request::Op::Query(_)) => "query",
                Some(sql_request::Op::Prepare(_)) => "prepare",
                Some(sql_request::Op::Execute(_)) => "execute",
                Some(sql_request::Op::Close(_)) => "close",
                None => "other",
            },
            _ => "other",
        };
        let read = read_options(req.read.as_ref());
        let sets_token = matches!(
            &req.body,
            Some(request::Body::Sql(SqlRequest { op: Some(sql_request::Op::Query(q)), .. }))
                if crate::reader::parse_set_token(q.as_bytes()).is_some()
        );
        let mut sink = NativeSink::new(
            env.out.clone(),
            channel,
            id,
            Arc::clone(&ctl.window),
            env.limits.batch_rows,
        )
        .with_caps(req.max_rows, req.max_bytes)
        .with_max_frame(env.limits.max_frame_bytes)
        .with_token(Arc::clone(&self.token), sets_token)
        .with_tenant(env.principal.tenant.map(|t| t.0));
        let r = if cancelled {
            sink.done(Done {
                cancelled: true,
                ..Done::default()
            })
            .await
        } else if let Err(e) = read {
            Err(e)
        } else {
            ctl.window.start(id, env.limits.initial_window_bytes);
            let deadline =
                (req.deadline_ms > 0).then(|| Duration::from_millis(req.deadline_ms.into()));
            match req.body {
                Some(request::Body::Sql(sql)) => self.sql(env, ctl, sql, deadline, &mut sink).await,
                Some(request::Body::OpenChannel(_) | request::Body::CloseChannel(_)) => Err(
                    protocol_error("channels are opened and closed on channel 0"),
                ),
                Some(request::Body::Layout(_)) => {
                    Err(protocol_error("the layout is asked for on channel 0"))
                }
                None => Err(protocol_error("a request without a body")),
            }
        };
        let result = match &r {
            _ if cancelled => "cancelled",
            Ok(()) => "ok",
            Err(_) => "error",
        };
        self.counters.count(op, result);
        if let Err(e) = r
            && !sink.finished()
        {
            let _ = sink.error(&e).await;
        }
        let _ = sink.flush_pending().await;
        if let Some(s) = sink.last_status {
            self.in_txn = s.contains(StatusFlags::IN_TRANS);
        }
        ctl.finish(id);
    }

    async fn sql(
        &mut self,
        env: &ChannelEnv,
        ctl: &Ctl,
        sql: SqlRequest,
        deadline: Option<Duration>,
        sink: &mut NativeSink,
    ) -> Result<()> {
        let with_params = !sql.param_types.is_empty() || !sql.params.is_empty();
        match sql.op {
            None => Err(protocol_error("an SQL request without an operation")),
            Some(sql_request::Op::Query(text)) if with_params => {
                let params =
                    convert::bind_params(&sql.param_types, &sql.param_scales, &sql.params)?;
                self.one_shot(env, ctl, text, params, deadline, sink).await
            }
            Some(sql_request::Op::Query(text)) => {
                let req = Request::Query {
                    sql: Bytes::from(text),
                    attrs: QueryAttrs::default(),
                };
                self.run(env, ctl, req, deadline, sink).await.map(|_| ())
            }
            Some(sql_request::Op::Prepare(text)) => self.prepare(env, ctl, text, sink).await,
            Some(sql_request::Op::Execute(id)) => {
                let s = self.stmts.get(&id).ok_or_else(unknown_statement)?;
                let (stmt, want) = (s.stmt, s.params);
                sink.set_header(s.header.clone());
                let params =
                    convert::bind_params(&sql.param_types, &sql.param_scales, &sql.params)?;
                if params.len() != want {
                    return Err(wrong_arguments(want, params.len()));
                }
                let r = self
                    .run(env, ctl, execute(stmt, params), deadline, sink)
                    .await
                    .map(|_| ());
                // Kept for the next execute: the header this one built.
                if let Some(h) = sink.built.take()
                    && let Some(s) = self.stmts.get_mut(&id)
                {
                    s.header = Some(h);
                }
                r
            }
            Some(sql_request::Op::Close(id)) => {
                let s = self.stmts.remove(&id).ok_or_else(unknown_statement)?;
                self.close_stmt(s.stmt).await;
                sink.done(Done {
                    in_transaction: self.in_txn,
                    ..Done::default()
                })
                .await
            }
        }
    }

    /// Prepares `text`: a `ResultHeader` with its parameters and columns,
    /// then a `Done` with the channel's id for it.
    async fn prepare(
        &mut self,
        env: &ChannelEnv,
        ctl: &Ctl,
        text: String,
        sink: &mut NativeSink,
    ) -> Result<()> {
        if self.stmts.len() >= MAX_STATEMENTS {
            return Err(SprigError::standard(
                1461,
                *b"42000",
                format!(
                    "Can't create more than max_prepared_stmt_count statements (current value: {MAX_STATEMENTS})"
                ),
            ));
        }
        let req = Request::Prepare {
            sql: Bytes::from(text),
        };
        let Some(summary) = self.run(env, ctl, req, None, sink).await? else {
            return Ok(());
        };
        let meta = summary.prepared.ok_or_else(|| {
            SprigError::new(
                SprigCode::BackendProtocol,
                "the executor prepared no statement",
            )
        })?;
        self.next_stmt = self.next_stmt.wrapping_add(1).max(1);
        while self.stmts.contains_key(&self.next_stmt) {
            self.next_stmt = self.next_stmt.wrapping_add(1).max(1);
        }
        let id = self.next_stmt;
        self.stmts.insert(
            id,
            Stmt {
                stmt: meta.stmt,
                params: meta.params.len(),
                header: None,
            },
        );
        sink.header(&ResultHeader {
            columns: meta.columns.iter().map(convert::column).collect(),
            params: meta.params.iter().map(convert::column).collect(),
        })
        .await?;
        let in_transaction = summary
            .status
            .map_or(self.in_txn, |s| s.contains(StatusFlags::IN_TRANS));
        sink.done(Done {
            statement_id: id,
            warnings: u32::from(meta.warnings),
            in_transaction,
            ..Done::default()
        })
        .await
    }

    /// A query with parameters: prepared, run once and closed.
    async fn one_shot(
        &mut self,
        env: &ChannelEnv,
        ctl: &Ctl,
        text: String,
        params: Vec<sprig_proto_mysql::command::BoundParam>,
        deadline: Option<Duration>,
        sink: &mut NativeSink,
    ) -> Result<()> {
        let req = Request::Prepare {
            sql: Bytes::from(text),
        };
        let Some(summary) = self.run(env, ctl, req, None, sink).await? else {
            return Ok(());
        };
        let meta = summary.prepared.ok_or_else(|| {
            SprigError::new(
                SprigCode::BackendProtocol,
                "the executor prepared no statement",
            )
        })?;
        let r = if params.len() == meta.params.len() {
            self.run(env, ctl, execute(meta.stmt, params), deadline, sink)
                .await
                .map(|_| ())
        } else {
            Err(wrong_arguments(meta.params.len(), params.len()))
        };
        self.close_stmt(meta.stmt).await;
        r
    }

    async fn close_stmt(&mut self, stmt: StmtRef) {
        let mut discard = NativeSink::new(
            Out(mpsc::channel(1).0),
            0,
            0,
            Arc::new(Window::default()),
            1,
        );
        let mut cx = ExecCtx {
            session: &mut self.session,
            proto: &self.proto,
            db: self.db.as_deref(),
        };
        let _ = self
            .exec
            .execute(&mut cx, Request::CloseStmt { stmt }, &mut discard)
            .await;
    }

    /// Runs `req` into `sink`. `Ok(None)`: the request was answered (or
    /// ended) already; `Ok(Some)`: the executor's summary, the response not
    /// yet ended for a prepare.
    async fn run(
        &mut self,
        env: &ChannelEnv,
        ctl: &Ctl,
        req: Request,
        deadline: Option<Duration>,
        sink: &mut NativeSink,
    ) -> Result<Option<ExecSummary>> {
        let (name, info) = match &req {
            Request::Query { sql, .. } => (
                "Query",
                Some(String::from_utf8_lossy(sql).chars().take(1024).collect()),
            ),
            Request::Prepare { sql } => (
                "Prepare",
                Some(String::from_utf8_lossy(sql).chars().take(1024).collect()),
            ),
            _ => ("Execute", None),
        };
        self.session.begin_command(name, info);
        let r = self.run_inner(env, ctl, req, deadline, sink).await;
        self.session.end_command();
        r
    }

    #[allow(clippy::too_many_lines)] // one arm per way a statement ends
    async fn run_inner(
        &mut self,
        env: &ChannelEnv,
        ctl: &Ctl,
        req: Request,
        deadline: Option<Duration>,
        sink: &mut NativeSink,
    ) -> Result<Option<ExecSummary>> {
        let engine = &env.engine;
        let fs = &self.fs;
        if let Request::Query { sql, .. } = &req
            && let Some(l) = local::classify(sql)
        {
            let connection_admin = self
                .exec
                .holds_tenant_privilege(sprig_auth::authz::Action::ConnectionAdmin)
                .unwrap_or(false);
            let status = sink.last_status.unwrap_or_else(|| {
                let mut s = StatusFlags::AUTOCOMMIT;
                s.set(StatusFlags::IN_TRANS, self.in_txn);
                s
            });
            let local_env = LocalEnv {
                sessions: &engine.sessions,
                persona: Persona::MySql84,
                version: fs.version(Persona::MySql84),
                max_allowed_packet: fs.max_allowed_packet,
                hostname: &engine.hostname,
                status,
                peers: engine.peers.as_deref(),
                connection_admin,
            };
            answer(&l, &self.session, &local_env, sink).await?;
            return Ok(None);
        }
        let prepare = matches!(req, Request::Prepare { .. });
        let large_statement = self.fs.large_statement;
        let Chan {
            session,
            exec,
            proto,
            db,
            in_txn,
            kill_wait,
            gone_wait,
            ..
        } = self;
        let handle = Arc::clone(session.handle());
        let (size, threshold) = (req.size(), large_statement);
        let mut cx = ExecCtx {
            session,
            proto,
            db: db.as_deref(),
        };
        let end = crate::offload::run_for(&handle, size, threshold, async {
            let deadline = async {
                match deadline {
                    Some(t) => tokio::time::sleep(t).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                r = exec.execute(&mut cx, req, &mut *sink) => End::Done(r),
                () = kill_wait.as_mut() => End::Killed,
                () = deadline => End::TimedOut,
                () = gone_wait.as_mut() => End::ReaderGone,
            }
        })
        .await;
        // A wait that fired is spent: armed again for the next statement.
        match end {
            End::Killed => *kill_wait = query_killed(&handle),
            End::ReaderGone => *gone_wait = writer_gone(&env.out),
            End::Done(_) | End::TimedOut => {}
        }
        match end {
            End::ReaderGone => {
                exec.abandoned(&mut cx, Abandon::ClientGone).await;
                Err(gone())
            }
            End::Done(Ok(summary)) => {
                if let Some(d) = summary.db.clone() {
                    cx.session.set_db(d.clone());
                    *db = d;
                }
                if let Some(s) = summary.status {
                    *in_txn = s.contains(StatusFlags::IN_TRANS);
                }
                if prepare && !sink.finished() {
                    return Ok(Some(summary));
                }
                if !sink.finished() {
                    sink.error(&SprigError::new(
                        SprigCode::BackendProtocol,
                        "the executor finished without a response",
                    ))
                    .await?;
                }
                Ok(None)
            }
            End::Done(Err(e)) => {
                if sink.capped() {
                    exec.abandoned(&mut cx, Abandon::Killed).await;
                    return Ok(None);
                }
                if sink.finished() {
                    return Ok(None);
                }
                Err(e)
            }
            End::Killed => {
                exec.abandoned(&mut cx, Abandon::Killed).await;
                handle.flags().take_kill_query();
                if ctl.cancel_running.load(Ordering::Acquire) {
                    if !sink.finished() {
                        sink.done(Done {
                            cancelled: true,
                            in_transaction: *in_txn,
                            ..Done::default()
                        })
                        .await?;
                    }
                    return Ok(None);
                }
                Err(interrupted())
            }
            End::TimedOut => {
                exec.abandoned(&mut cx, Abandon::Killed).await;
                Err(SprigError::standard(
                    3024,
                    *b"HY000",
                    "Query execution was interrupted, maximum statement execution time exceeded",
                ))
            }
        }
    }
}

fn execute(stmt: StmtRef, params: Vec<sprig_proto_mysql::command::BoundParam>) -> Request {
    Request::Execute {
        stmt,
        raw: StmtExecute {
            stmt_id: 0,
            flags: 0,
            iterations: 1,
            raw_params: Bytes::new(),
            params: None,
        },
        params: ExecuteParams {
            new_params_bound: true,
            params,
        },
    }
}

fn unknown_statement() -> SprigError {
    SprigError::standard(1243, *b"HY000", "Unknown prepared statement handler")
}

fn wrong_arguments(want: usize, got: usize) -> SprigError {
    SprigError::standard(
        1210,
        *b"HY000",
        format!("Incorrect arguments to EXECUTE: the statement takes {want} parameters, not {got}"),
    )
}
