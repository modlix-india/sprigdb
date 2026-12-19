//! Dispatch into the layers: the [`Request`] a front end produces, the
//! [`Executor`] that runs it, and the [`ResultSink`] results stream into.
//!
//! ```text
//! front end (sprig-gateway::mysql)            executor (pass-through, with
//!   COM_* ──► Request ──► SessionExec::execute     the router for shards)
//!                              │
//!            ResultSink ◄──────┘  begin_rows / raw_row / end_rows / ok / error
//!   (encodes for the client's capabilities, streams with backpressure)
//! ```
//!
//! **One executor per session.** [`Executor::open`] runs once a login
//! succeeds and returns the session's [`SessionExec`], which holds whatever
//! the executor keeps per session: in the pass-through executor the leased
//! backend connection, the backend statement ids and the router's
//! transaction state. The lease lives here, not on `Session`, and is
//! dropped with the connection.
//!
//! **Streaming.** Results never collect in memory: an executor calls the
//! sink as packets arrive, and each sink call awaits until the client
//! connection has room (the sink buffers at most `gateway.relay_buffer_kb`
//! before it waits on the socket), so a slow client's TCP backpressure
//! reaches the backend.
//!
//! **Relay mode.** [`ResultSink::raw_row`] passes a backend row packet's
//! payload through unchanged (zero copy). Column definitions, OK, ERR and
//! terminators go through the typed calls, so the sink re-encodes them for
//! the client's capabilities (`DEPRECATE_EOF`, `SESSION_TRACK`, MariaDB
//! extended metadata) after the executor has rewritten names. Rewrite and
//! synthesized results use
//! [`ResultSink::row`].
//!
//! **Cancellation.** `KILL QUERY`, `KILL CONNECTION` and a client hang-up
//! drop the `execute` future at its next await. The front end then calls
//! [`SessionExec::abandoned`] (except after `KILL CONNECTION`, which drops
//! the whole session), where a pass-through executor sends `KILL QUERY` for
//! its backend connection and discards that connection.
//!
//! **Errors.** An executor returns `Err` for a failure it hasn't reported;
//! the front end sends it as an ERR packet (ending an open resultset). A
//! backend ERR packet is relayed with [`ResultSink::error`] and `Ok`.
//!
//! **Workload hook.** [`with_workload`] puts a [`WorkloadHook`] between the
//! front end and the executor, so every request is seen before and after
//! it runs ([`crate::workload`] fills it).
//!
//! The gateway runs the pass-through executor ([`crate::exec`]).
//! [`NullExecutor`] refuses every statement; [`canned::CannedExecutor`]
//! answers a few statements in-process, for tests without a backend.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::command::{BulkExecute, ExecuteParams, QueryAttrs, StmtExecute};
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::state::ProtoState;
use sprig_proto_mysql::{Caps, ColumnDef, Persona, StatusFlags, Value};

use crate::session::{Principal, Session};

pub mod canned;
pub mod relations;

pub use relations::{Relation, RelationKind, Relations};

/// A prepared statement as the executor knows it: an id the executor
/// assigned in its [`PreparedMeta`]. The front end maps the client's
/// statement ids to these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct StmtRef(pub u64);

/// What a front end asks the executor to do. Every MySQL `COM_*` that
/// reaches the data is one of these; commands the gateway answers itself
/// (ping, statistics, `KILL`, `SHOW PROCESSLIST`, the persona's version
/// variables) never become a request.
///
/// There is no protocol-neutral form (`Sql(BoundStatement)`,
/// `Plan(LogicalPlan)`, `Call(FunctionCall)`) yet: the pass-through
/// executor takes text.
#[derive(Debug, Clone)]
pub enum Request {
    /// `COM_QUERY`: the SQL text, query attributes stripped (3306). With
    /// multi-statements on ([`ProtoState::multi_statements`]) the text may
    /// hold several statements; the executor streams each result, setting
    /// `MORE_RESULTS_EXISTS` on all but the last.
    Query {
        /// The SQL text.
        sql: Bytes,
        /// Query attributes (`traceparent`, ...); empty on 3307.
        attrs: QueryAttrs,
    },
    /// `COM_STMT_PREPARE`. Answered with [`ExecSummary::prepared`], not
    /// through the sink: the front end assigns the client's id and sends
    /// `PREPARE_OK`.
    Prepare {
        /// The SQL text.
        sql: Bytes,
    },
    /// `COM_STMT_EXECUTE`: a binary resultset or an OK through the sink.
    Execute {
        /// The statement.
        stmt: StmtRef,
        /// The packet as the client sent it (cursor flags, iteration
        /// count, raw parameters).
        raw: StmtExecute,
        /// The parameters decoded with the statement's types; on 3306,
        /// query attributes follow as named parameters.
        params: ExecuteParams,
    },
    /// `COM_STMT_FETCH`: more rows of an open cursor.
    Fetch {
        /// The statement.
        stmt: StmtRef,
        /// Rows wanted.
        rows: u32,
    },
    /// `COM_STMT_SEND_LONG_DATA`: no response, whatever happens; a failure
    /// is reported by the next execute.
    LongData {
        /// The statement.
        stmt: StmtRef,
        /// Parameter index.
        param: u16,
        /// The piece.
        data: Bytes,
    },
    /// `COM_STMT_RESET`: an OK through the sink.
    ResetStmt {
        /// The statement.
        stmt: StmtRef,
    },
    /// `COM_STMT_CLOSE`: no response.
    CloseStmt {
        /// The statement.
        stmt: StmtRef,
    },
    /// `COM_STMT_BULK_EXECUTE` (3307 only).
    BulkExecute {
        /// The statement.
        stmt: StmtRef,
        /// The packet as the client sent it.
        raw: BulkExecute,
    },
    /// `COM_FIELD_LIST`: column definitions and a terminator through
    /// [`ResultSink::column_list`].
    FieldList {
        /// The table.
        table: Bytes,
        /// A `LIKE` pattern for the columns, possibly empty.
        wildcard: Bytes,
    },
}

impl Request {
    /// The `COM_*` name, for logs and metrics.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Request::Query { .. } => "query",
            Request::Prepare { .. } => "stmt_prepare",
            Request::Execute { .. } => "stmt_execute",
            Request::Fetch { .. } => "stmt_fetch",
            Request::LongData { .. } => "stmt_send_long_data",
            Request::ResetStmt { .. } => "stmt_reset",
            Request::CloseStmt { .. } => "stmt_close",
            Request::BulkExecute { .. } => "stmt_bulk_execute",
            Request::FieldList { .. } => "field_list",
        }
    }

    /// The bytes the request carries (statement text, parameters, long
    /// data), which decides whether it runs off the worker threads
    /// ([`crate::offload`]).
    #[must_use]
    pub fn size(&self) -> usize {
        match self {
            Request::Query { sql, .. } | Request::Prepare { sql } => sql.len(),
            // Long data was buffered before, size unknown here: counted as
            // large.
            Request::Execute { raw, params, .. } => {
                if params
                    .params
                    .iter()
                    .any(|p| matches!(p.value, sprig_proto_mysql::command::ParamValue::LongData))
                {
                    usize::MAX
                } else {
                    raw.raw_params.len()
                }
            }
            Request::LongData { data, .. } => data.len(),
            Request::BulkExecute { raw, .. } => raw.raw.len(),
            Request::Fetch { .. }
            | Request::ResetStmt { .. }
            | Request::CloseStmt { .. }
            | Request::FieldList { .. } => 0,
        }
    }

    /// Whether the client expects no response at all.
    #[must_use]
    pub fn is_silent(&self) -> bool {
        matches!(self, Request::LongData { .. } | Request::CloseStmt { .. })
    }
}

/// A prepared statement's metadata, as `PREPARE_OK` reports it. Column
/// definitions are the logical ones the client sees.
#[derive(Debug, Clone, Default)]
pub struct PreparedMeta {
    /// The executor's id for the statement.
    pub stmt: StmtRef,
    /// One definition per parameter.
    pub params: Vec<ColumnDef>,
    /// The resultset's columns; empty for a statement without rows.
    pub columns: Vec<ColumnDef>,
    /// Warnings from the prepare.
    pub warnings: u16,
}

/// What a request did, beyond what went through the sink.
#[derive(Debug, Clone, Default)]
pub struct ExecSummary {
    /// The server status after the request (the backend's
    /// `SERVER_STATUS_IN_TRANS` and friends), when the executor knows it;
    /// the front end tracks the session's transaction state from it.
    pub status: Option<StatusFlags>,
    /// `Request::Prepare`'s answer.
    pub prepared: Option<PreparedMeta>,
    /// The session's default database after the request, when the executor
    /// tracks it (tenant sessions: the logical name; `Some(None)` when the
    /// session has none). The front end shows it in `SHOW PROCESSLIST` and
    /// passes it back in [`ExecCtx::db`].
    pub db: Option<Option<String>>,
}

/// Who logged in, as [`Executor::open`] needs it.
#[derive(Debug, Clone)]
pub struct LoginInfo {
    /// The session's principal.
    pub principal: Principal,
    /// The listener's persona.
    pub persona: Persona,
}

/// What an executor sees of the session while it runs a request.
pub struct ExecCtx<'a> {
    /// The gateway session: id, principal, TLS, kill flags.
    pub session: &'a mut Session,
    /// The client's negotiated protocol state (persona, capabilities,
    /// multi-statements, collation).
    pub proto: &'a ProtoState,
    /// The default database, as the client named it.
    pub db: Option<&'a str>,
}

impl fmt::Debug for ExecCtx<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecCtx")
            .field("session", &self.session.id)
            .field("db", &self.db)
            .finish_non_exhaustive()
    }
}

/// Why a statement was abandoned mid-way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Abandon {
    /// `KILL QUERY` (or `KILL` on another gateway task): the session goes
    /// on; the front end answers 1317.
    Killed,
    /// The client hung up; the session ends after this call.
    ClientGone,
}

/// Runs requests. Shared by every session.
pub trait Executor: Send + Sync + 'static {
    /// The executor's side of a session that just logged in.
    fn open(&self, login: &LoginInfo) -> Box<dyn SessionExec>;
}

/// An engine transaction lent to a session and taken back
/// ([`SessionExec::lend_engine_txn`]), with the definition check its
/// commit owes for the tables the session's statements used (SE2633).
pub type LentBack = (
    sprig_engine::txn::Txn,
    Option<Box<dyn sprig_doc::docstore::CommitCheck>>,
);

/// One session's executor state. The front end calls it from the session's
/// own task, one request at a time.
#[async_trait]
pub trait SessionExec: Send {
    /// Runs `req`, streaming its response into `out`. See the module notes
    /// for errors and cancellation.
    async fn execute(
        &mut self,
        cx: &mut ExecCtx<'_>,
        req: Request,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary>;

    /// `USE schema`: at login (`CONNECT_WITH_DB`) and for `COM_INIT_DB`.
    /// The front end sends the OK, with the schema in session tracking.
    async fn init_db(&mut self, cx: &mut ExecCtx<'_>, schema: &str) -> Result<()>;

    /// `COM_RESET_CONNECTION` and `COM_CHANGE_USER`: roll back, drop
    /// session variables, temporary tables, locks and prepared statements;
    /// a pass-through executor resets and releases its backend connection
    /// as well.
    async fn reset(&mut self, cx: &mut ExecCtx<'_>) -> Result<()>;

    /// The current request's future was dropped (see [`Abandon`]): stop
    /// the backend's work and discard whatever state it left.
    async fn abandoned(&mut self, _cx: &mut ExecCtx<'_>, _why: Abandon) {}

    /// After [`Self::abandoned`] with [`Abandon::Killed`]: when the killed
    /// statement was a `COMMIT` whose distributed commit was then finished,
    /// how it ended (`Ok`: committed; `Err`: the rollback's error), which
    /// the front end answers in place of 1317. `None` (the default): no
    /// such commit, or its outcome is still unknown.
    fn take_cut_commit(&mut self) -> Option<Result<()>> {
        None
    }

    /// The session ends (quit, error, drain): roll back and release.
    async fn close(&mut self) {}

    /// Statement capture for this session ([`WorkloadHook::capture`]): an
    /// executor that sees statements fingerprints and records them through
    /// it. Executors that don't ignore it.
    fn attach_capture(&mut self, _capture: crate::workload::SessionCapture) {}

    /// The gateway's workload capture attached to this session, if any
    /// (front ends that fingerprint their own requests, such
    /// as MongoDB's `Fingerprinter::mongo`, record through it), and whether
    /// the tenant captures parameter samples (`workload.capture_samples`).
    fn workload(&self, _db: &str, _table: &str) -> Option<crate::workload::FrontCapture> {
        None
    }

    /// The `wait_timeout` the client set for its session, if it set one:
    /// the front end closes the session after that long without a command,
    /// as MySQL and MariaDB do. `None`: no limit from the client.
    fn idle_timeout(&self) -> Option<std::time::Duration> {
        None
    }

    /// The client's `net_read_timeout` and `net_write_timeout` (SE1570):
    /// how long the front end waits for the rest of a packet (or a running
    /// command's data) and for the client to take what it writes, before it
    /// ends the connection. `None`: no limit.
    fn net_timeouts(&self) -> (Option<std::time::Duration>, Option<std::time::Duration>) {
        (None, None)
    }

    /// Internal mode for the statements of a gateway layer that names its
    /// own reserved objects: the document engine runs its SQL (`_sprig_p_`
    /// field columns, `__sprig_doc_meta`) through the user's session this
    /// way, as the typed-table layer does. Privileges still apply; only the
    /// name layer's reserved-name check is lifted. Executors
    /// without tenant sessions ignore it.
    fn set_internal(&mut self, _on: bool) {}

    /// Whether row-level security policies on table `object` bind this
    /// session now: search counts and facets are then taken over the rows
    /// it may see only. `None` when the
    /// executor can't tell (no tenant session, no catalog yet): callers
    /// treat that as bound.
    fn row_policy_binds(&self, _object: u64) -> Option<bool> {
        None
    }

    /// The session's row-level security predicate on relation `db`.`name`
    /// (a key-value namespace's, for the `KeyValue` API's guard), its
    /// columns qualified with `qual` and the session's values bound:
    /// `check` some command bit (`sprig_auth::authz::rls::cmd`), the
    /// `WITH CHECK` condition on the new rows it writes; else the `USING`
    /// condition of `using` (AND-ed). `Some(Ok(None))`: no policy binds the
    /// session there. `None` when the executor can't tell: callers refuse.
    async fn row_policy_predicate(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        name: &str,
        qual: &str,
        using: &[sprig_sql::rls::Cmd],
        check: Option<u8>,
    ) -> Option<Result<Option<String>>> {
        let _ = (session, db, name, qual, using, check);
        None
    }

    /// The session's five row-level security conditions on key table
    /// `db`.`name` for the key filter (`http::kv::keyfilter`, SE1430), its
    /// columns qualified with `qual`, rendered as
    /// [`SessionExec::row_policy_predicate`] renders each, from one
    /// snapshot (`collation`: the session's handshake collation).
    /// `Some(Ok(None))`: no policy binds the session there. `None` when the
    /// executor can't tell: callers take the SQL path.
    async fn row_policy_texts(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        name: &str,
        qual: &str,
        collation: u16,
    ) -> Option<Result<Option<crate::tenant::rls::PolicyTexts>>> {
        let _ = (session, db, name, qual, collation);
        None
    }

    /// Whether the tenant's logical database `name` is placed on the
    /// storage engine (`storage.placement = 'engine'`), or doesn't exist yet
    /// (a new database is the engine's). The Redis and MongoDB front ends
    /// ask it.
    fn engine_database(&self, _name: &str) -> bool {
        false
    }

    /// The tables whose policies bind this session, with those policies as
    /// MongoDB filters with its values bound:
    /// what a change stream shows. `None` when the executor can't tell:
    /// callers show nothing then.
    fn row_policy_docs(&self) -> Option<std::sync::Arc<crate::tenant::rls::DocViews>> {
        None
    }

    /// Whether the session holds `action` on the whole tenant, as
    /// `$currentOp` with `allUsers` asks for `PROCESS`.
    /// `None` when the executor can't tell: callers refuse then.
    fn holds_tenant_privilege(&self, action: sprig_auth::authz::Action) -> Option<bool> {
        let _ = action;
        None
    }

    /// Whether the session holds `action` on database `db`, or on its
    /// object `name` by name (a MongoDB collection on the engine, which
    /// grants name rather than number). Defaults to the tenant-wide
    /// answer. `None` when the executor can't tell.
    fn holds_privilege_on(
        &self,
        action: sprig_auth::authz::Action,
        db: &str,
        name: Option<&str>,
    ) -> Option<bool> {
        let _ = (db, name);
        self.holds_tenant_privilege(action)
    }

    /// The document store's row guard for this session: the collections
    /// whose row-level security policies bind it (`None`: none does, or
    /// the executor has no policies).
    fn row_guard(&self) -> Option<std::sync::Arc<sprig_doc::docstore::guard::RowGuard>> {
        None
    }

    /// The verified claims of the token the session's caller presented,
    /// for `SPRIG_CLAIM()`; executors without row-level
    /// security ignore them.
    fn set_claims(&mut self, claims: Option<std::sync::Arc<serde_json::Value>>) {
        let _ = claims;
    }

    /// What `text`, run in this session now, reads and writes, as the SQL
    /// engine binds it: tables, views, sequences, and the stored functions
    /// and procedures it calls, with what their definitions read, each by
    /// its database's logical name ([`Relations`]). `Ok(None)` when it
    /// can't be told (not the engine's statement, a body that prepares
    /// statements, ...); an error is the statement's own. Executors
    /// without the engine always answer `Ok(None)`.
    ///
    /// # Errors
    /// The statement's error (it doesn't parse or bind).
    fn relations_of(&self, text: &[u8]) -> Result<Option<Relations>> {
        let _ = text;
        Ok(None)
    }

    /// Lends the session an engine transaction another front end holds, or
    /// takes it back. `Some(txn)` opens the session's transaction over
    /// `txn` (a MongoDB transaction's, for SQL statements on tables) and
    /// returns `None`, or returns `txn` untouched when the session can't
    /// take it (a transaction of its own is open, no engine). `None` takes
    /// the lent transaction back, with the definition check its commit
    /// owes for the tables the statements used (SE2633): `None` when the
    /// engine rolled it back meanwhile. Executors without the engine never
    /// take one.
    fn lend_engine_txn(&mut self, txn: Option<sprig_engine::txn::Txn>) -> Option<LentBack> {
        txn.map(|t| (t, None))
    }

    /// A prepared single-row read for a protocol engine (MongoDB's `_id`
    /// finds): statement `stmt` executed with `params` on the
    /// session's backend connection, without a [`ResultSink`]. The
    /// statement's privileges, row-level security and placement are checked
    /// as [`Self::execute`] checks them; [`PointRead::Fallback`] whenever
    /// the short way doesn't apply or meets anything but a row (an error, a
    /// fence, a transaction): the caller then runs the statement with
    /// [`Self::execute`]. Executors without it always fall back.
    async fn point_read(
        &mut self,
        _cx: &mut ExecCtx<'_>,
        _stmt: StmtRef,
        _params: &ExecuteParams,
    ) -> Result<PointRead> {
        Ok(PointRead::Fallback)
    }

    /// Whether the session keeps a backend connection between statements
    /// (after [`Self::point_read`]); the front end returns it with
    /// [`Self::release_idle`] when its client goes quiet.
    fn holds_idle(&self) -> bool {
        false
    }

    /// Returns a backend connection kept between statements to its pool.
    fn release_idle(&mut self) {}

    /// Keeps the session's backend connection from one statement to the
    /// next (`on`) instead of returning it to the pool after each. The front
    /// end that turns it on calls [`Self::release_idle`] when its client
    /// goes quiet.
    fn keep_idle(&mut self, _on: bool) {}
}

/// What [`SessionExec::point_read`] found.
#[derive(Debug, Clone)]
pub enum PointRead {
    /// Not answered: run the statement with [`SessionExec::execute`].
    Fallback,
    /// The statement's first row (binary protocol values, by column), or
    /// `None` when it returned none.
    Row(Option<Vec<Value>>),
}

/// The client side of a response, as an executor sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Wire {
    /// The listener's persona.
    pub persona: Persona,
    /// The negotiated capabilities, which decide whether a backend packet
    /// can pass unchanged.
    pub caps: Caps,
}

/// The rows of a resultset are text (`COM_QUERY`) or binary
/// (`COM_STMT_EXECUTE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowFormat {
    /// Text protocol rows.
    Text,
    /// Binary protocol rows.
    Binary,
}

/// One row for the sink to encode.
#[derive(Debug, Clone, Copy)]
pub enum RowValues<'a> {
    /// Text: one value per column, `None` for NULL.
    Text(&'a [Option<&'a [u8]>]),
    /// Binary: one value per column, encoded by the resultset's column
    /// types.
    Binary(&'a [Value]),
}

/// The end of a resultset's rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EndOfRows {
    /// Status flags; `MORE_RESULTS_EXISTS` when another result follows.
    pub status: StatusFlags,
    /// Warnings.
    pub warnings: u16,
}

/// Where a response goes. Calls follow the
/// response grammar:
///
/// ```text
/// response  = { result MORE_RESULTS } result
/// result    = ok | error | begin_rows { row | raw_row } (end_rows | error)
///           | column_list | local_infile_request { local_infile_read } (ok | error)
/// ```
///
/// Every call may wait for the client to drain (backpressure) and fails if
/// the client is gone.
#[async_trait]
pub trait ResultSink: Send {
    /// The client's persona and capabilities.
    fn wire(&self) -> Wire;

    /// Starts a resultset: the column count, the column definitions (as
    /// the client should see them), and an EOF unless the client has
    /// `DEPRECATE_EOF`.
    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()>;

    /// Relay mode: starts a resultset with the backend's column definition
    /// packets unchanged. The executor calls it only when the client's
    /// capabilities encode column definitions exactly as the backend
    /// connection's do (MariaDB extended metadata on both or neither); by
    /// default the definitions are decoded and re-encoded.
    async fn begin_rows_raw(&mut self, defs: &[Bytes], format: RowFormat) -> Result<()> {
        let caps = self.wire().caps;
        let mut columns = Vec::with_capacity(defs.len());
        for d in defs {
            columns.push(ColumnDef::decode(d, caps)?);
        }
        self.begin_rows(&columns, format).await
    }

    /// A `COM_STMT_EXECUTE` that opened a server-side cursor: the column
    /// count and definitions, then one EOF (or OK-form terminator under
    /// `DEPRECATE_EOF`) carrying `end.status` with `CURSOR_EXISTS`. The
    /// rows follow with `COM_STMT_FETCH`. Ends the response.
    async fn cursor_opened(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()> {
        self.begin_rows(columns, RowFormat::Binary).await?;
        self.end_rows(end).await
    }

    /// One row, encoded by the sink (synthesized and rewrite modes).
    async fn row(&mut self, values: RowValues<'_>) -> Result<()>;

    /// One row packet's payload exactly as the backend sent it (relay
    /// mode). Never re-encoded.
    async fn raw_row(&mut self, payload: Bytes) -> Result<()>;

    /// [`Self::raw_row`] when the sink can take the row without waiting
    /// (the client isn't behind): no future per row. `Err(payload)` hands
    /// the row back unsent, for [`Self::raw_row`]; a sink that changes rows
    /// hands back the row as it came.
    ///
    /// # Errors
    /// `Ok(Err(..))`: the row was taken and sending it failed, as
    /// [`Self::raw_row`] fails.
    fn try_raw_row(&mut self, payload: Bytes) -> std::result::Result<Result<()>, Bytes> {
        Err(payload)
    }

    /// Ends the rows with an EOF or an OK terminator, whichever the client
    /// expects.
    async fn end_rows(&mut self, end: EndOfRows) -> Result<()>;

    /// An OK packet, re-encoded for the client (session tracking dropped
    /// without `SESSION_TRACK`).
    async fn ok(&mut self, ok: OkPacket) -> Result<()>;

    /// An ERR packet in the persona's numbering; ends the response (and an
    /// open resultset).
    async fn error(&mut self, err: &SprigError) -> Result<()>;

    /// `COM_FIELD_LIST`'s answer: column definitions, then the terminator.
    async fn column_list(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()>;

    /// `LOAD DATA LOCAL INFILE`: asks the client for `file_name` (0xFB).
    /// The executor must have checked the name against the statement.
    async fn local_infile_request(&mut self, file_name: &[u8]) -> Result<()>;

    /// The next packet of the client's file; empty at the end.
    async fn local_infile_read(&mut self) -> Result<Bytes>;

    /// Sends what is buffered.
    async fn flush(&mut self) -> Result<()>;

    /// Whether the response is complete (a final OK, ERR or terminator was
    /// sent).
    fn finished(&self) -> bool;
}

/// Statement capture's view of one request. The front end's request passes through
/// [`WorkloadHook::begin`] before the executor runs it and
/// [`WorkloadHook::end`] after; [`with_workload`] puts a hook in front of
/// any executor. [`NoWorkload`] records nothing;
/// [`crate::workload::GatewayWorkload`] hands each session a
/// [`crate::workload::SessionCapture`] ([`WorkloadHook::capture`]), which
/// the executor calls per statement, where it knows the statement's
/// logical text, its backend connection and its rows.
pub trait WorkloadHook: Send + Sync + 'static {
    /// A request is about to run.
    fn begin(&self, session: &Session, req: &Request) -> WorkloadToken;

    /// The request finished. A request whose future was dropped (`KILL
    /// QUERY`, a client hang-up) never reaches `end`.
    fn end(&self, token: WorkloadToken, outcome: &WorkloadOutcome<'_>);

    /// A new session's statement capture, attached to its executor
    /// ([`SessionExec::attach_capture`]); `None` captures nothing.
    fn capture(&self) -> Option<crate::workload::SessionCapture> {
        None
    }
}

/// What [`WorkloadHook::begin`] hands to [`WorkloadHook::end`].
#[derive(Debug, Clone)]
pub struct WorkloadToken {
    /// When the request started.
    pub started: std::time::Instant,
    /// [`Request::name`].
    pub request: &'static str,
}

/// How a request ended, for [`WorkloadHook::end`].
#[derive(Debug, Clone, Copy)]
pub struct WorkloadOutcome<'a> {
    /// The executor's summary, when it succeeded.
    pub summary: Option<&'a ExecSummary>,
    /// The error it returned (a backend ERR relayed through the sink is a
    /// success here).
    pub error: Option<&'a SprigError>,
}

/// The workload hook that records nothing.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoWorkload;

impl WorkloadHook for NoWorkload {
    fn begin(&self, _session: &Session, req: &Request) -> WorkloadToken {
        WorkloadToken {
            started: sprig_common::time::poll::now(),
            request: req.name(),
        }
    }

    fn end(&self, _token: WorkloadToken, _outcome: &WorkloadOutcome<'_>) {}
}

/// `exec` with `hook` in front: front end → `Request` → workload hook →
/// executor.
#[must_use]
pub fn with_workload(exec: SharedExecutor, hook: Arc<dyn WorkloadHook>) -> SharedExecutor {
    Arc::new(Hooked { exec, hook })
}

struct Hooked {
    exec: SharedExecutor,
    hook: Arc<dyn WorkloadHook>,
}

impl Executor for Hooked {
    fn open(&self, login: &LoginInfo) -> Box<dyn SessionExec> {
        let mut inner = self.exec.open(login);
        if let Some(c) = self.hook.capture() {
            inner.attach_capture(c);
        }
        Box::new(HookedSession {
            inner,
            hook: Arc::clone(&self.hook),
        })
    }
}

struct HookedSession {
    inner: Box<dyn SessionExec>,
    hook: Arc<dyn WorkloadHook>,
}

#[async_trait]
impl SessionExec for HookedSession {
    // The hooks' `begin` and `end` see requests; a point read
    // is a statement inside one (MongoDB's command), recorded by
    // the session's capture as every statement is.
    async fn point_read(
        &mut self,
        cx: &mut ExecCtx<'_>,
        stmt: StmtRef,
        params: &ExecuteParams,
    ) -> Result<PointRead> {
        self.inner.point_read(cx, stmt, params).await
    }

    fn holds_idle(&self) -> bool {
        self.inner.holds_idle()
    }

    fn release_idle(&mut self) {
        self.inner.release_idle();
    }

    fn keep_idle(&mut self, on: bool) {
        self.inner.keep_idle(on);
    }

    async fn execute(
        &mut self,
        cx: &mut ExecCtx<'_>,
        req: Request,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        let token = self.hook.begin(cx.session, &req);
        let r = self.inner.execute(cx, req, out).await;
        let outcome = WorkloadOutcome {
            summary: r.as_ref().ok(),
            error: r.as_ref().err(),
        };
        self.hook.end(token, &outcome);
        r
    }

    async fn init_db(&mut self, cx: &mut ExecCtx<'_>, schema: &str) -> Result<()> {
        self.inner.init_db(cx, schema).await
    }

    async fn reset(&mut self, cx: &mut ExecCtx<'_>) -> Result<()> {
        self.inner.reset(cx).await
    }

    async fn abandoned(&mut self, cx: &mut ExecCtx<'_>, why: Abandon) {
        self.inner.abandoned(cx, why).await;
    }

    fn take_cut_commit(&mut self) -> Option<Result<()>> {
        self.inner.take_cut_commit()
    }

    async fn close(&mut self) {
        self.inner.close().await;
    }

    fn attach_capture(&mut self, capture: crate::workload::SessionCapture) {
        self.inner.attach_capture(capture);
    }

    fn workload(&self, db: &str, table: &str) -> Option<crate::workload::FrontCapture> {
        self.inner.workload(db, table)
    }

    fn idle_timeout(&self) -> Option<std::time::Duration> {
        self.inner.idle_timeout()
    }

    fn net_timeouts(&self) -> (Option<std::time::Duration>, Option<std::time::Duration>) {
        self.inner.net_timeouts()
    }

    fn set_internal(&mut self, on: bool) {
        self.inner.set_internal(on);
    }

    fn relations_of(&self, text: &[u8]) -> Result<Option<Relations>> {
        self.inner.relations_of(text)
    }

    fn row_policy_binds(&self, object: u64) -> Option<bool> {
        self.inner.row_policy_binds(object)
    }

    async fn row_policy_predicate(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        name: &str,
        qual: &str,
        using: &[sprig_sql::rls::Cmd],
        check: Option<u8>,
    ) -> Option<Result<Option<String>>> {
        self.inner
            .row_policy_predicate(session, db, name, qual, using, check)
            .await
    }

    async fn row_policy_texts(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        name: &str,
        qual: &str,
        collation: u16,
    ) -> Option<Result<Option<crate::tenant::rls::PolicyTexts>>> {
        self.inner
            .row_policy_texts(session, db, name, qual, collation)
            .await
    }

    fn engine_database(&self, name: &str) -> bool {
        self.inner.engine_database(name)
    }

    fn row_policy_docs(&self) -> Option<std::sync::Arc<crate::tenant::rls::DocViews>> {
        self.inner.row_policy_docs()
    }

    fn holds_tenant_privilege(&self, action: sprig_auth::authz::Action) -> Option<bool> {
        self.inner.holds_tenant_privilege(action)
    }

    fn holds_privilege_on(
        &self,
        action: sprig_auth::authz::Action,
        db: &str,
        name: Option<&str>,
    ) -> Option<bool> {
        self.inner.holds_privilege_on(action, db, name)
    }

    fn row_guard(&self) -> Option<std::sync::Arc<sprig_doc::docstore::guard::RowGuard>> {
        self.inner.row_guard()
    }

    fn set_claims(&mut self, claims: Option<std::sync::Arc<serde_json::Value>>) {
        self.inner.set_claims(claims);
    }

    fn lend_engine_txn(&mut self, txn: Option<sprig_engine::txn::Txn>) -> Option<LentBack> {
        self.inner.lend_engine_txn(txn)
    }
}

/// Refuses every request (a gateway built without backends).
#[derive(Debug, Clone, Copy, Default)]
pub struct NullExecutor;

/// The error [`NullExecutor`] returns.
#[must_use]
pub fn no_executor() -> SprigError {
    SprigError::new(
        sprig_common::SprigCode::ClusterUnavailable,
        "this gateway has no executor yet: statements can't reach a cluster",
    )
}

impl Executor for NullExecutor {
    fn open(&self, _login: &LoginInfo) -> Box<dyn SessionExec> {
        Box::new(NullExecutor)
    }
}

#[async_trait]
impl SessionExec for NullExecutor {
    async fn execute(
        &mut self,
        _cx: &mut ExecCtx<'_>,
        _req: Request,
        _out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        Err(no_executor())
    }

    async fn init_db(&mut self, _cx: &mut ExecCtx<'_>, _schema: &str) -> Result<()> {
        Err(no_executor())
    }

    async fn reset(&mut self, _cx: &mut ExecCtx<'_>) -> Result<()> {
        Ok(())
    }
}

/// A shared executor.
pub type SharedExecutor = Arc<dyn Executor>;

/// The binary collation id, for numeric columns.
pub const BINARY_COLLATION: u16 = 63;

/// A synthesized `VARCHAR` column named `name` in collation `charset`.
#[must_use]
pub fn text_column(name: &str, charset: u16) -> ColumnDef {
    ColumnDef {
        name: Bytes::copy_from_slice(name.as_bytes()),
        charset,
        length: 1024,
        col_type: sprig_proto_mysql::resultset::column_type::VAR_STRING,
        ..ColumnDef::default()
    }
}

/// A synthesized `BIGINT` column named `name` (`UNSIGNED` when asked).
#[must_use]
pub fn int_column(name: &str, unsigned: bool) -> ColumnDef {
    use sprig_proto_mysql::resultset::ColumnFlags;
    let mut flags = ColumnFlags::NOT_NULL | ColumnFlags::NUM | ColumnFlags::BINARY;
    if unsigned {
        flags |= ColumnFlags::UNSIGNED;
    }
    ColumnDef {
        name: Bytes::copy_from_slice(name.as_bytes()),
        charset: BINARY_COLLATION,
        length: 21,
        col_type: sprig_proto_mysql::resultset::column_type::LONGLONG,
        flags: flags.bits(),
        ..ColumnDef::default()
    }
}
