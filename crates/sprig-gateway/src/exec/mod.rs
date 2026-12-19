//! The executor of tenant sessions: every request of a catalog login runs
//! through the name rewrite and the storage engine (see `exec::tenant` and
//! `exec::engine_seam`); the session's client-visible state lives here
//! ([`PassSession`]). MariaDB is gone (SE445): a statement only MariaDB
//! could run answers 39960, and no backend session or connection opens.
//!
//! `LOAD DATA LOCAL INFILE` needs the client's `LOCAL_FILES` and
//! `sql.local_infile = on`, else 3948 (MariaDB persona: 4166).

// `ASK '<question>'`: an assistant's proposed query, never run.
mod ask;
// AI functions in statements (`AI_CLASSIFY(...)` and the others).
mod ai_fn;
// `ALTER TABLE ..., RENAME TO ...` of an engine table as two steps.
mod alter_rename;
mod capture;
mod compat_sink;
mod dc;
// Reads from copies: `SET @sprig_read_token`, `SET sprig.read_from`.
mod read_from;
// A dropped database's sinks and logic modules go with it.
mod dropdb;
// Embedded columns in table DDL.
pub(crate) mod embed_ddl;
// The read-only `sprig_docs` database.
mod docs;
// Retrieval indexes: their DDL and `RETRIEVE()`.
mod retrieval;
pub(crate) use inherit_msg::bcast as inherited_bcast;
pub(crate) use inherit_msg::bcast::start as start_inherited_broadcasts;
pub(crate) use inherit_msg::stream_peer_check;
pub(crate) use inherit_msg::stream_peer_ensure_instance;
pub(crate) use retrieval::KEY_JSON_HINT as RETRIEVE_KEY_JSON_HINT;
pub(crate) use retrieval::sync::spawn as spawn_retrieval_sync;
pub(crate) mod binary_text;
mod fence;
pub mod relay;
pub mod settings;
pub mod split;
pub mod stmt;
// Bound values written into a statement's text (SE776).
pub(crate) mod literal;
// Logic declarations.
mod logic;
// Validations, triggers, schedules, computed fields.
mod logic_bound;
// DROP of logic modules and their dependents.
mod logic_drop;
// `EXPLAIN FUNCTION | PROCEDURE` (placement of stored versions).
mod logic_explain;
// Staged rollouts of logic modules at call time.
mod logic_rollout;
// `Logic.TestRun`.
mod logic_test;
// Row-level security.
mod rls;
mod tenant;
// Hierarchical data inheritance.
pub(crate) mod inherit;
// Tree id sequences, the
// reference index, children receiving their parent's tables.
pub(crate) mod inherit_tree;
// Children receive the types of the
// type trees they inherit.
mod inherit_types;
// Inherited messaging objects (`FOR EACH TENANT`).
mod inherit_msg;
// FOR EACH TENANT connections and sinks.
mod inherit_sinks;
// Change streams: was an inherited record visible before a change.
pub(crate) mod inherit_probe;
pub(crate) mod types;
// Event streams.
pub(crate) mod streams;
// `sprig.mq_*` calls.
mod queues;
// Sinks and connections.
pub mod sinks;
// CREATE GRAPH and DROP GRAPH.
mod graph_ddl;
// Triggers on streams and queues, and `sprig.commit_offset`.
pub(crate) mod msg_trigger;
// After-commit triggers on engine tables, run from the change log.
mod change_trigger;
mod offsets;
mod stream_trigger;
// Row images checked against a subscriber's
// privileges and row-level security (gRPC, SSE and WebSocket change
// streams, Redis keyspace notifications).
pub(crate) mod rls_images;
// ONLY_FULL_GROUP_BY on 3306.
mod groupby;
// Nearest neighbours with a growing radius on 3306.
// LATERAL's gateway apply on 3306.
mod lateral;
// Functional key parts typed from the catalog.
mod fxindex;
// MySQL's DDL answers that need a lookup.
mod mysql_ddl;
// Storage engines other than InnoDB.
pub(crate) mod engine;
// `SET GLOBAL` server-wide assignments as tenant defaults.
mod set_global;
// A `DEFINER` naming another account.
mod definer;
// Per-session status counters.
pub(crate) mod status;
// Search DDL, MATCH ... AGAINST, sprig_search().
pub(crate) mod search;
// The in-process SQL backend's hooks (engine databases).
pub(crate) mod engine_seam;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::{Persona, StatusFlags};

pub use self::settings::{ExecSettings, ExecSettingsSource};
use self::stmt::Stmts;
use crate::pipeline::{
    Abandon, ExecCtx, ExecSummary, Executor, LoginInfo, Request, ResultSink, RowFormat,
    SessionExec, StmtRef,
};
use crate::tenant::TenantServices;
use crate::tenant::names::Accounts;
use crate::tenant::session::TenantSession;

/// The executor: one per gateway.
#[derive(Debug, Clone)]
pub struct PassThrough {
    settings: ExecSettingsSource,
    tenants: Option<Arc<TenantServices>>,
}

impl PassThrough {
    /// An executor reading its settings from `settings`.
    #[must_use]
    pub fn new(settings: ExecSettingsSource) -> Self {
        Self {
            settings,
            tenants: None,
        }
    }

    /// The same executor with tenant sessions: catalog logins get names
    /// virtualized, DDL through the catalog and settings in SQL (see
    /// `exec::tenant`). Without them a session answers every request with
    /// an error ([`no_tenant`]).
    #[must_use]
    pub fn with_tenants(mut self, tenants: Arc<TenantServices>) -> Self {
        self.tenants = Some(tenants);
        self
    }
}

/// A session with no tenant: only the accounts file's logins had none, and
/// that login mode is gone with the MariaDB pass-through (SE1214).
fn no_tenant() -> SprigError {
    SprigError::internal("a session without a tenant")
}

impl Executor for PassThrough {
    fn open(&self, login: &LoginInfo) -> Box<dyn SessionExec> {
        let tenant = match (&self.tenants, login.principal.tenant) {
            (Some(svc), Some(_)) => {
                match TenantSession::new(Arc::clone(svc), login.principal.clone()) {
                    Ok(t) => Some(Box::new(t)),
                    Err(e) => {
                        tracing::error!(error = %e, "tenant session failed to open");
                        None
                    }
                }
            }
            _ => None,
        };
        Box::new(PassSession {
            persona: login.persona,
            settings: self.settings.clone(),
            vars: None,
            stmts: Stmts::default(),
            tenant,
            wl: None,
            wl_multi: false,
            wl_text: None,
            packet_limit: None,
            traffic: None,
            status: status::SessionStatus::default(),
            globals_applied: false,
            lex_memo: std::sync::Mutex::new(None),
            eng: engine_seam::EngineState::default(),
            explain_remote: false,
        })
    }
}

/// One session's side of the executor.
#[allow(clippy::struct_excessive_bools)] // independent flags of one session
pub struct PassSession {
    persona: Persona,
    settings: ExecSettingsSource,
    /// The session's client-visible state (variables, the current schema,
    /// user variables), made at its first use with the login's persona and
    /// collation; the second field is that collation, for
    /// `COM_RESET_CONNECTION` (SE1213).
    vars: Option<(crate::session::vars::SessionVars, u16)>,
    stmts: Stmts,
    /// A catalog login's tenant state; `None` only when the executor has
    /// no tenant services ([`no_tenant`]).
    tenant: Option<Box<TenantSession>>,
    /// Workload capture, for tenant sessions.
    wl: Option<crate::workload::SessionCapture>,
    /// The current `COM_QUERY` holds several statements: none is probed.
    wl_multi: bool,
    /// The client's own text of the current statement when a rewrite put
    /// data into it (`performance_schema` and `sys` tables): workload
    /// capture fingerprints this, as MySQL's digests show the client's
    /// statement.
    wl_text: Option<Vec<u8>>,
    /// The session's packet limit, answered
    /// for `max_allowed_packet` in mixed selects and `SHOW VARIABLES`.
    packet_limit: Option<u64>,
    /// The session's own status counters, for `SHOW STATUS`.
    status: status::SessionStatus,
    /// The session's own traffic counter (`count_traffic`).
    traffic: Option<crate::dc::SessionTraffic>,
    /// The tenant's `compat.global.*` defaults were given to the session:
    /// at its first request, and again after a reset.
    globals_applied: bool,
    /// The lexer's options last worked out, with the `sql_mode` and version
    /// they came from (`lex_opts`, asked several times per statement).
    lex_memo: std::sync::Mutex<Option<tenant::LexMemo>>,
    /// The session's state on the storage engine: its transaction there,
    /// and its variables as the engine path last read them.
    eng: engine_seam::EngineState,
    /// `SET @sprig_explain_remote = ON`: 3306's tree forms of `EXPLAIN`
    /// note the shards read on other nodes (MariaDB has no tree form, so
    /// on 3307 it changes nothing). Off again after a reset.
    explain_remote: bool,
}

impl std::fmt::Debug for PassSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PassSession")
            .field("persona", &self.persona)
            .finish_non_exhaustive()
    }
}

/// 1064, as the servers answer several statements without
/// multi-statements, in the persona's wording ("your MySQL server
/// version", "your MariaDB server version").
fn multi_statements_off(rest: &[u8], persona: Persona) -> SprigError {
    let near: String = String::from_utf8_lossy(rest).chars().take(80).collect();
    let server = match persona {
        Persona::MySql84 => "MySQL",
        Persona::MariaDb => "MariaDB",
    };
    SprigError::standard(
        1064,
        *b"42000",
        format!(
            "You have an error in your SQL syntax; check the manual that corresponds to your {server} server version for the right syntax to use near '{}' at line 1",
            near.trim_start()
        ),
    )
}

/// `LOCAL INFILE` without the client's `LOCAL_FILES` or with
/// `sql.local_infile = off`, refused before the backend is asked, with
/// each persona's own error: MySQL's 3948, MariaDB's 4166.
fn local_infile_disabled(persona: Persona) -> SprigError {
    match persona {
        Persona::MySql84 => SprigError::standard(
            3948,
            *b"42000",
            "Loading local data is disabled; this must be enabled on both the client and server sides",
        ),
        Persona::MariaDb => SprigError::standard(
            4166,
            *b"HY000",
            "The used command is not allowed because the MariaDB server or client has disabled the local infile capability",
        ),
    }
}

/// What a statement only MariaDB could run answers: the 39960 a tenant
/// with no MariaDB cluster got from its placeholder cluster (SE1214).
pub(crate) fn no_backend() -> SprigError {
    SprigError::new(
        sprig_common::SprigCode::NotOnEngine,
        "this statement needs MariaDB, and the tenant has no MariaDB cluster",
    )
}

/// 1421.
fn no_open_cursor(stmt: StmtRef) -> SprigError {
    SprigError::standard(
        1421,
        *b"HY000",
        format!("The statement ({}) has no open cursor.", stmt.0),
    )
}

impl PassSession {
    /// The session's client-visible state, if made yet.
    fn sv(&self) -> Option<&crate::session::vars::SessionVars> {
        self.vars.as_ref().map(|(v, _)| v)
    }

    /// [`Self::sv`], to change it.
    fn sv_mut(&mut self) -> Option<&mut crate::session::vars::SessionVars> {
        self.vars.as_mut().map(|(v, _)| v)
    }

    /// [`Self::sv_mut`], made first when the session has none: the login's
    /// state, in the schema of the current logical database (none for an
    /// engine database).
    fn sv_init(&mut self, cx: &ExecCtx<'_>) -> &mut crate::session::vars::SessionVars {
        if self.vars.is_none() {
            let ts = self.tenant.as_deref();
            let engine_current = ts.is_some_and(|ts| {
                ts.current
                    .as_deref()
                    .or(cx.db)
                    .is_some_and(|d| self.engine_database_named(d))
            });
            let schema = match ts {
                Some(_) if engine_current => None,
                Some(ts) => ts.schema_of(ts.current.as_deref().or(cx.db)),
                None => None,
            };
            let collation = cx.proto.collation;
            self.vars = Some((
                crate::session::vars::SessionVars::login(self.persona, collation, schema),
                collation,
            ));
        }
        let persona = self.persona;
        &mut self
            .vars
            .get_or_insert_with(|| {
                (
                    crate::session::vars::SessionVars::login(persona, 45, None),
                    45,
                )
            })
            .0
    }

    /// The status flags the session has now, for answers the executor
    /// makes itself.
    fn status(&self) -> StatusFlags {
        let mut s = StatusFlags::empty();
        let autocommit_off = self.sv().is_some_and(|v| {
            v.vars
                .get("autocommit")
                .is_some_and(|v| v.eq_ignore_ascii_case("off") || v == "0")
        });
        if !autocommit_off {
            s |= StatusFlags::AUTOCOMMIT;
        }
        // A transaction on the storage engine, which the session holds.
        s |= self.engine_txn_flags();
        // As the servers do in every OK and EOF: clients pick their string
        // escaping by this bit (go-sql-driver's interpolateParams, the
        // `mysql` and `mariadb` clients' parsers), so an answer the gateway
        // makes itself (DDL, account statements) must carry it too.
        if self.lex_opts().0.no_backslash_escapes {
            s |= StatusFlags::NO_BACKSLASH_ESCAPES;
        }
        s
    }

    /// An execute: a prepared `SET STATEMENT`'s variables set around it,
    /// and `sql_select_limit`, `sql_notes` and session tracking on its
    /// answer (SE1560, SE1561, SE1563).
    async fn execute(
        &mut self,
        cx: &mut ExecCtx<'_>,
        stmt: StmtRef,
        raw: &sprig_proto_mysql::command::StmtExecute,
        params: &sprig_proto_mysql::command::ExecuteParams,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        let (scoped, text) = match self.stmts.get_mut(stmt) {
            Ok(s) => (
                s.scoped.clone(),
                s.logical.clone().or_else(|| s.deferred.clone()),
            ),
            Err(_) => (None, None),
        };
        let saved = match scoped {
            Some(set) => match Box::pin(self.scoped_enter(cx, &set, out)).await? {
                Ok(saved) => Some(saved),
                Err(step) => {
                    return Ok(ExecSummary {
                        status: step.status,
                        ..ExecSummary::default()
                    });
                }
            },
            None => None,
        };
        let lex = self.lex_opts().0;
        let limit = self.select_limit().filter(|_| {
            text.as_deref()
                .is_some_and(|t| engine_seam::scoped::limited(t, lex))
        });
        let notes_off = self.notes_off();
        let track = self.tracking();
        let r = if limit.is_some() || notes_off || track.is_some() {
            let mut cs =
                engine_seam::scoped::ClientSink::new(out, limit, notes_off).with_track(track);
            let r = Box::pin(self.execute_one(cx, stmt, raw, params, &mut cs)).await;
            let notes = if notes_off { self.drop_notes() } else { 0 };
            match cs.release(notes).await {
                Ok(()) => r,
                Err(e) => Err(e),
            }
        } else {
            Box::pin(self.execute_one(cx, stmt, raw, params, out)).await
        };
        if let Some(saved) = saved {
            self.scoped_leave(cx, saved);
        }
        r
    }

    #[allow(clippy::too_many_lines)] // the execute path, deferred and on the engine
    async fn execute_one(
        &mut self,
        cx: &mut ExecCtx<'_>,
        stmt: StmtRef,
        raw: &sprig_proto_mysql::command::StmtExecute,
        params: &sprig_proto_mysql::command::ExecuteParams,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        let persona = self.persona;
        // One statement per execute: probes allowed.
        self.wl_multi = false;
        self.wl_text = None;
        // A latin1 client's text values as UTF-8, as the engine reads them
        // (SE1012).
        let converted;
        let params = match literal::client_params(params, &self.client_charset()) {
            Some(p) if self.converts_client_text() => {
                converted = p;
                &converted
            }
            _ => params,
        };
        // The bound values of a statement run as text are written in for
        // the client's character set, as no `sql_mode` reads them as SQL
        // (`literal`, SE776).
        let client = self.text_client();
        let s = self.stmts.get_mut(stmt)?;
        if let Some(text) = s.deferred.clone() {
            // A search text: the bound values as literals.
            let search_text = s.deferred_params;
            let text = if s.graph_params {
                // GRAPH_TABLE with `?`.
                let values = s.bound_params(params, persona)?;
                let sql_l: Vec<String> = values.iter().map(|p| literal::sql(p, &client)).collect();
                let cy_l = values
                    .iter()
                    .map(|p| literal::cypher(p, &client))
                    .collect::<Result<Vec<String>>>()?;
                std::str::from_utf8(&text)
                    .ok()
                    .and_then(|t| {
                        // A graph write (SE1930), else `GRAPH_TABLE`.
                        sprig_graph::sqldml::bind_params(t, &sql_l, &cy_l)
                            .or_else(|| sprig_graph::graph_table::bind_params(t, &sql_l, &cy_l))
                    })
                    .map(Bytes::from)
                    .ok_or_else(|| {
                        SprigError::standard(
                            1210,
                            *b"HY000",
                            "Incorrect arguments to EXECUTE: a GRAPH_TABLE statement's parameters",
                        )
                    })?
            } else if s.deferred_params {
                let values: Vec<String> = s
                    .bound_params(params, persona)?
                    .iter()
                    .map(|p| literal::sql(p, &client))
                    .collect();
                std::str::from_utf8(&text)
                    .ok()
                    .and_then(|t| sprig_search::sqlscan::interpolate(t, &values))
                    .map(Bytes::from)
                    .ok_or_else(|| SprigError::internal("a prepared search's parameters"))?
            } else {
                text
            };
            // A statement the gateway answers itself, planned again now.
            let step = if search_text {
                // Its rows come as text from MariaDB: binary for the client.
                let mut bin = search::ToBinary::new(out);
                Box::pin(self.tenant_text(
                    cx,
                    &text,
                    &QueryAttrs::default(),
                    false,
                    RowFormat::Text,
                    &mut bin,
                ))
                .await?
            } else {
                Box::pin(self.tenant_text(
                    cx,
                    &text,
                    &QueryAttrs::default(),
                    false,
                    RowFormat::Binary,
                    out,
                ))
                .await?
            };
            return Ok(ExecSummary {
                status: step.status,
                prepared: None,
                db: Some(self.current_logical()),
            });
        }
        // An engine database's statement: the prepared fast path.
        if s.engine.is_some() {
            if let Some(summary) = Box::pin(self.engine_execute(cx, stmt, raw, params, out)).await?
            {
                return Ok(summary);
            }
            return Err(SprigError::internal("an engine statement without its plan"));
        }
        // Only MariaDB could have run it (no prepare makes one now).
        Err(no_backend())
    }

    /// `COM_STMT_FETCH`: no statement keeps a cursor (the engine sends a
    /// cursor's rows at its execute), so 1421.
    fn fetch(&mut self, stmt: StmtRef) -> Result<ExecSummary> {
        self.stmts.get_mut(stmt)?;
        Err(no_open_cursor(stmt))
    }

    /// `COM_STMT_RESET`: the statement's long data goes.
    async fn reset_stmt(&mut self, stmt: StmtRef, out: &mut dyn ResultSink) -> Result<ExecSummary> {
        self.stmts.get_mut(stmt)?.clear_long_data();
        out.ok(OkPacket::new(self.status())).await?;
        Ok(ExecSummary::default())
    }

    /// `COM_STMT_BULK_EXECUTE`: an engine statement once per row, as one
    /// statement (`engine_seam/bulk.rs`, SE1486).
    async fn bulk(
        &mut self,
        cx: &mut ExecCtx<'_>,
        stmt: StmtRef,
        raw: &sprig_proto_mysql::command::BulkExecute,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        if self.stmts.get_mut(stmt)?.engine.is_some() {
            return Box::pin(self.engine_bulk(cx, stmt, raw, out)).await;
        }
        Err(no_backend())
    }
}

#[async_trait]
impl SessionExec for PassSession {
    fn idle_timeout(&self) -> Option<Duration> {
        // The client's own value (a gateway-owned variable):
        // backend connections keep the gateway's.
        let v = self.sv()?.gateway_vars.get("wait_timeout")?;
        let secs: u64 = v.trim().parse().ok()?;
        (secs > 0).then(|| Duration::from_secs(secs))
    }

    fn net_timeouts(&self) -> (Option<Duration>, Option<Duration>) {
        // The client's own values, else both servers' defaults (30 s to
        // read, 60 s to write), enforced on the connection (SE1570).
        let get = |name: &str, default: u64| {
            let secs = self
                .sv()
                .and_then(|v| v.gateway_vars.get(name))
                .and_then(|v| v.trim().parse::<u64>().ok())
                .unwrap_or(default);
            (secs > 0).then(|| Duration::from_secs(secs))
        };
        (get("net_read_timeout", 30), get("net_write_timeout", 60))
    }

    async fn execute(
        &mut self,
        cx: &mut ExecCtx<'_>,
        req: Request,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        self.packet_limit = u64::try_from(cx.proto.max_packet).ok();
        // `SET @sprig_dc` is the gateway's, never MariaDB's.
        if let Some(r) = self.sprig_dc_set(cx, &req, out).await {
            return r;
        }
        // So are `SET @sprig_read_token` and `SET sprig.read_from`, and a
        // statement reading the token sees the session's current one.
        if let Some(r) = self.read_token_set(cx, &req, out).await {
            return r;
        }
        // A reader session's statement reads its copy under the session's
        // rules (or its `READ_FROM` hint): the request runs again inside
        // them.
        if let Some(reader) = cx.session.reader.clone()
            && sprig_engine::reads::current().is_none()
        {
            let (hint, req) = match req {
                // A statement a leader's session shipped here carries the
                // session's token in a leading comment.
                Request::Query { sql, attrs } => {
                    let sql = match crate::ship::take_token(&sql) {
                        Some((t, rest)) => {
                            reader.raise(t);
                            sql.slice_ref(rest)
                        }
                        None => sql,
                    };
                    (crate::reader::hint(&sql), Request::Query { sql, attrs })
                }
                r => (None, r),
            };
            return Box::pin(sprig_engine::reads::scope(
                reader.policy(hint),
                <Self as SessionExec>::execute(self, cx, req, out),
            ))
            .await;
        }
        // A read a session on the leader asked a copy for goes there.
        if let Some(r) = self.ship_read(cx, &req, out).await {
            return r;
        }
        // Queue acknowledgements held for this transaction learn how
        // it ended (the commit hook, after the request).
        let txn_word = queues::txn_word(&req);
        // The tenant's `SET GLOBAL` defaults, before the session's first
        // statement.
        if !self.globals_applied && self.tenant.is_some() {
            self.globals_applied = true;
            Box::pin(self.apply_tenant_globals(cx)).await;
        }
        // The DC's write gate (`fence`).
        let r = match Box::pin(self.run_gated(cx, req, out)).await {
            Ok(r) => r,
            Err(e) => return Err(self.map_error(e)),
        };
        self.mq_after_request(u64::from(cx.session.id.0), txn_word, r.is_ok());
        // Tenant sessions: no error the gateway returns carries a physical
        // name (the relay maps the ones it sends itself).
        r.map_err(|e| self.map_error(e))
    }

    async fn init_db(&mut self, _cx: &mut ExecCtx<'_>, schema: &str) -> Result<()> {
        // The current database changes: the engine path reads it again.
        self.eng.stale();
        if self.tenant.is_none() {
            return Err(no_tenant());
        }
        let r = self.tenant_init_db(schema).await;
        r.map_err(|e| self.map_error(e))
    }

    async fn reset(&mut self, _cx: &mut ExecCtx<'_>) -> Result<()> {
        let n = self.stmts_len();
        self.stmts.clear();
        metrics::gauge!("sprig_mysql_prepared_statements", "persona" => self.persona.as_str())
            .decrement(n);
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.reset();
        }
        self.explain_remote = false;
        // A reset session starts from the tenant's defaults again.
        self.globals_applied = false;
        // Its transaction on the storage engine is rolled back.
        self.engine_end();
        if let Some(wl) = self.wl.as_mut() {
            wl.reset();
        }
        // The session's own state starts from the login's again, in the
        // same schema.
        if let Some((v, collation)) = self.vars.as_mut() {
            let schema = v.schema.clone();
            *v = crate::session::vars::SessionVars::login(self.persona, *collation, schema);
        }
        Ok(())
    }

    async fn abandoned(&mut self, _cx: &mut ExecCtx<'_>, why: Abandon) {
        // On the storage engine: a killed statement is undone and its
        // transaction stays open; a lost client's transaction is rolled back.
        match why {
            Abandon::Killed => self.engine_abandon_statement(),
            Abandon::ClientGone => self.engine_end(),
        }
    }

    fn relations_of(&self, text: &[u8]) -> Result<Option<crate::pipeline::Relations>> {
        self.engine_relations(text)
    }

    fn set_internal(&mut self, on: bool) {
        // The document engine's own statements (see the trait); the same
        // flag typed-table plans set.
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.types.internal = on;
        }
    }

    fn row_policy_binds(&self, object: u64) -> Option<bool> {
        // The session's compiled policies at its catalog.
        let ts = self.tenant.as_deref()?;
        let cat = ts.catalog()?;
        let p = crate::tenant::authz::privileges(ts, cat);
        Some(
            p.row_policies()
                .is_some_and(|r| r.tables.contains_key(&sprig_common::ids::ObjectId(object))),
        )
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
        // The KeyValue API's guard on a namespace (`http::kv::guard`), at
        // the snapshot the session's next statement reads.
        let ts = self.tenant.as_deref_mut()?;
        if let Err(e) = ts.refresh().await {
            return Some(Err(e));
        }
        Some(Box::pin(self.rls_row_predicate(session, db, name, qual, using, check)).await)
    }

    async fn row_policy_texts(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        name: &str,
        qual: &str,
        collation: u16,
    ) -> Option<Result<Option<crate::tenant::rls::PolicyTexts>>> {
        // The key filter's conditions, at the snapshot the session's next
        // statement reads (as `row_policy_predicate`).
        let ts = self.tenant.as_deref_mut()?;
        if let Err(e) = ts.refresh().await {
            return Some(Err(e));
        }
        Some(Box::pin(self.rls_policy_texts(session, db, name, qual, collation)).await)
    }

    fn engine_database(&self, name: &str) -> bool {
        // Every new database is an engine database (SE79): one the catalog
        // doesn't have yet (a MongoDB or Redis front end's first use makes
        // it) is the engine's too; only a database made earlier on
        // MariaDB stays there.
        self.engine_database_named(name) || self.unknown_database(name)
    }

    fn row_policy_docs(&self) -> Option<std::sync::Arc<crate::tenant::rls::DocViews>> {
        // The change stream's view of the tenant's documents.
        let ts = self.tenant.as_deref()?;
        let cat = ts.catalog()?;
        let p = crate::tenant::authz::privileges(ts, cat);
        Some(std::sync::Arc::new(crate::tenant::rls::doc_views(
            ts,
            cat,
            p.row_policies().as_deref(),
        )))
    }

    fn set_claims(&mut self, claims: Option<std::sync::Arc<serde_json::Value>>) {
        // SPRIG_CLAIM() reads the caller's verified token.
        // Its role mappings give the session's token roles.
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.rls.claims = claims;
            ts.authz.forget_token_roles();
        }
    }

    fn lend_engine_txn(
        &mut self,
        txn: Option<sprig_engine::txn::Txn>,
    ) -> Option<crate::pipeline::LentBack> {
        // A MongoDB transaction's, for its SQL statements on tables.
        self.engine_txn_loan(txn)
    }

    fn holds_tenant_privilege(&self, action: sprig_auth::authz::Action) -> Option<bool> {
        // `$currentOp` with `allUsers` needs `PROCESS`.
        let ts = self.tenant.as_deref()?;
        let cat = Self::session_catalog(ts)?;
        let p = crate::tenant::authz::privileges(ts, &cat);
        Some(p.unrestricted() || p.allows(action, sprig_auth::authz::Target::Tenant))
    }

    fn holds_privilege_on(
        &self,
        action: sprig_auth::authz::Action,
        db: &str,
        name: Option<&str>,
    ) -> Option<bool> {
        // A MongoDB command on an engine collection: the database's grant,
        // or one on the collection: its catalog object's, or one held by
        // its name.
        use sprig_auth::authz::Target;
        use sprig_catalog::store::{DbState, Namespace, ObjectKind, ObjectState};
        let ts = self.tenant.as_deref()?;
        let cat = Self::newest_catalog(ts)?;
        let p = crate::tenant::authz::privileges(ts, &cat);
        if p.unrestricted() {
            return Some(true);
        }
        let lctn = ts.lower_case_table_names();
        let db_key = sprig_catalog::ddl::database_key(db, lctn);
        if p.allows(action, Target::Database { db_key: &db_key }) {
            return Some(true);
        }
        Some(name.is_some_and(|n| {
            let name_key = sprig_catalog::ddl::object_key(ObjectKind::Collection, n, lctn);
            let object = cat
                .database(&db_key)
                .filter(|d| d.state == DbState::Active)
                .and_then(|d| {
                    cat.object(d.db_id, Namespace::Relation, &name_key)
                        .filter(|o| o.state == ObjectState::Active)
                        .map(|o| (d.db_id, o.object_id))
                });
            match object {
                Some((db, object)) => p.allows(
                    action,
                    Target::Object {
                        db_key: &db_key,
                        db,
                        object,
                    },
                ),
                None => p.allows(
                    action,
                    Target::Named {
                        db_key: &db_key,
                        name_key: &name_key,
                    },
                ),
            }
        }))
    }

    fn row_guard(&self) -> Option<std::sync::Arc<sprig_doc::docstore::guard::RowGuard>> {
        // The session's policies on collections, at the newest catalog
        // this node has (a MongoDB session runs no statement that would
        // refresh its own).
        let ts = self.tenant.as_deref()?;
        let cat = Self::newest_catalog(ts)?;
        let p = crate::tenant::authz::privileges(ts, &cat);
        let rls = p.row_policies()?;
        if rls.tables.is_empty() {
            return None;
        }
        crate::tenant::rls::doc_guard(ts, &cat, &rls)
    }

    fn attach_capture(&mut self, capture: crate::workload::SessionCapture) {
        // Tenant sessions only.
        if self.tenant.is_some() {
            self.wl = Some(capture);
        }
    }

    fn workload(&self, db: &str, table: &str) -> Option<crate::workload::FrontCapture> {
        use sprig_workload::shape::TableResolver as _;
        let wl = self.wl.as_ref()?.workload().clone();
        let ts = self.tenant.as_deref()?;
        let cat = ts.catalog().cloned();
        let samples = self.wl_capture_allowed(ts, cat.as_deref());
        let map = ts.map();
        let resolver = crate::workload::CatalogResolver::new(
            cat.as_deref(),
            &*map,
            ts.lower_case_table_names(),
        );
        Some(crate::workload::FrontCapture {
            workload: wl,
            samples,
            table: resolver.resolve(Some(db), table),
        })
    }

    async fn close(&mut self) {
        let n = self.stmts_len();
        self.stmts.clear();
        metrics::gauge!("sprig_mysql_prepared_statements", "persona" => self.persona.as_str())
            .decrement(n);
        self.engine_end();
    }
}

impl PassSession {
    /// The variables the persona answers: its version
    /// string, `version_comment`, and on 3306 `gtid_mode`.
    fn persona_vars(&self) -> sprig_sql::compat::vars::PersonaVars {
        let vars = self.sv();
        // Before the session's state is made there are no session variables
        // yet: 3306 answers MySQL's default `sql_mode`.
        let login_mode = (vars.is_none() && self.persona == Persona::MySql84)
            .then(|| sprig_sql::compat::sqlmode::MYSQL84_DEFAULT.render());
        // 3306 keeps MySQL's own `max_execution_time` (milliseconds; SE1562),
        // read here as the seconds `with_session` takes.
        let mysql_limit = (self.persona == Persona::MySql84)
            .then(|| {
                vars.and_then(|v| v.vars.get("max_execution_time"))
                    .and_then(|ms| ms.trim().parse::<u64>().ok())
                    .map(|ms| format!("{}.{:03}", ms / 1000, ms % 1000))
            })
            .flatten();
        sprig_sql::compat::vars::PersonaVars::new(
            self.persona,
            self.settings.persona_version(self.persona),
        )
        .with_session(
            vars.and_then(|v| v.client_sql_mode.as_deref())
                .or(login_mode.as_deref()),
            mysql_limit.as_deref().or_else(|| {
                vars.and_then(|v| v.vars.get("max_statement_time").map(String::as_str))
            }),
        )
        .with_max_allowed_packet(self.packet_limit)
        .with_max_connections(self.tenant_max_connections())
    }

    /// A tenant session's `@@max_connections`: the tenant's own limit
    /// (`limits.tenant_connections`), not the backend's.
    /// MySQL Connector/J's suite raises it with `SET GLOBAL` when it reads
    /// less than 200 free.
    fn tenant_max_connections(&self) -> Option<u64> {
        let ts = self.tenant.as_deref()?;
        let cat = ts.catalog()?;
        let svc = ts.services();
        let ctx = cat.setting_ctx(&svc.dc);
        Some(svc.settings.get(
            &crate::limits::TENANT_CONNECTIONS,
            &ctx,
            Some(&cat.settings),
        ))
    }

    /// The client's own values of gateway-owned variables (`SET
    /// wait_timeout = ...`), which `@@` reads already answer.
    fn owned_var_rows(&self) -> Vec<(&'static str, String)> {
        const OWNED: &[&str] = &[
            "wait_timeout",
            "interactive_timeout",
            "net_read_timeout",
            "net_write_timeout",
            "session_track_schema",
            "session_track_state_change",
            "session_track_system_variables",
            "session_track_transaction_info",
            "wsrep_sync_wait",
        ];
        let mut rows = Vec::new();
        if let Some(sv) = self.sv() {
            for (k, v) in &sv.gateway_vars {
                if let Some(name) = OWNED.iter().find(|n| n.eq_ignore_ascii_case(k)) {
                    rows.push((*name, v.clone()));
                }
            }
        }
        rows
    }

    /// 3306: `performance_schema` and `sys` as derived tables over the
    /// session and the tenant's sessions (`compat::perfschema`); 3307 of an
    /// engine-only tenant: its empty tables. `None` when nothing changes.
    pub(super) fn ps_rewrite(&self, cx: &ExecCtx<'_>, sql: &[u8]) -> Option<Result<Vec<u8>>> {
        if self.persona != Persona::MySql84 {
            // 3307 of a tenant without MariaDB: `performance_schema` is
            // MariaDB's with `performance_schema = OFF`, every table empty
            // (SE1186). With MariaDB, its own answers.
            if !self.engine_only() {
                return None;
            }
            let (lex, _) = self.lex_opts();
            let current = self.current_logical();
            return sprig_sql::compat::perfschema::rewrite_mariadb_empty(
                sql,
                &lex,
                current.as_deref(),
            )
            .map(|r| r.map_err(|e| SprigError::standard(e.code, e.sqlstate, e.message)));
        }
        let current = self.current_logical();
        if !sprig_sql::compat::perfschema::wanted(sql, current.as_deref()) {
            return None;
        }
        let (lex, _) = self.lex_opts();
        // `TRUNCATE` of the digest summary starts the
        // tenant's digests again; the backend answers a no-op.
        if sprig_sql::compat::perfschema::is_truncate_digests(sql, current.as_deref()) {
            if let (Some(wl), Some(ts)) = (self.wl.as_ref(), self.tenant.as_deref()) {
                wl.workload().recorder().reset_digests(ts.tenant);
            }
            return Some(Ok(b"DO 0".to_vec()));
        }
        let vars = self.persona_vars();
        let owned = self.owned_var_rows();
        let mut status = relay::conn_rows(cx.proto);
        status.extend(self.status_rows());
        let digests = if sprig_sql::compat::perfschema::wants_digests(sql) {
            self.ps_digests()
        } else {
            Vec::new()
        };
        let s = sprig_sql::compat::perfschema::PsSession {
            vars: &vars,
            owned_vars: &owned,
            status: &status,
            uptime: status::uptime_secs(),
            connection_id: u64::from(cx.session.id.0),
            connect_attrs: &cx.session.connect_attrs,
            current_db: current.as_deref(),
            digests: &digests,
        };
        sprig_sql::compat::perfschema::rewrite(sql, &lex, &s)
            .map(|r| r.map_err(|e| SprigError::standard(e.code, e.sqlstate, e.message)))
    }

    /// The tenant's statement digests on this gateway (the workload
    /// recorder's) in the databases the user may see; statements
    /// run with no current database are listed for every user.
    fn ps_digests(&self) -> Vec<sprig_sql::compat::perfschema::PsDigest> {
        let (Some(wl), Some(ts)) = (self.wl.as_ref(), self.tenant.as_deref()) else {
            return Vec::new();
        };
        let Some(cat) = ts.catalog().cloned() else {
            return Vec::new();
        };
        let p = crate::tenant::authz::privileges(ts, &cat);
        let lctn = ts.lower_case_table_names();
        let us = |t: Option<std::time::SystemTime>| {
            t.and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
        };
        wl.workload()
            .recorder()
            .digests(ts.tenant)
            .into_iter()
            .filter_map(|r| {
                let schema = cat.databases.get(r.db_id).map(|d| d.name.clone());
                if let Some(name) = &schema
                    && !p
                        .sees_database(&sprig_catalog::ddl::database_key(name, lctn), Some(r.db_id))
                {
                    return None;
                }
                let d = &r.digest;
                let q = |x: f64| d.latency_hist.quantile_us(x).unwrap_or(d.max_us);
                Some(sprig_sql::compat::perfschema::PsDigest {
                    schema,
                    digest: format!("{:016x}", r.id.0),
                    text: r.text.to_string(),
                    count: d.exec_count,
                    errors: d.error_count,
                    sum_us: d.total_us,
                    min_us: d.min_us,
                    max_us: d.max_us,
                    rows_affected: d.rows_affected,
                    rows_sent: d.rows_returned,
                    rows_examined: d.rows_examined,
                    first_seen_us: us(d.first_seen),
                    last_seen_us: us(d.last_seen),
                    p95_us: q(0.95),
                    p99_us: q(0.99),
                    p999_us: q(0.999),
                })
            })
            .collect()
    }

    /// The gateway's rewrites of a statement's text for this session: the
    /// client's own values of gateway-owned variables, the persona's
    /// variables (`@@version`, `VERSION()`) and
    /// `CONNECTION_ID()`. The renames give the columns back their names.
    fn session_rewrites(&self, sql: Bytes, conn_id: u32) -> (Bytes, Vec<split::Renamed>) {
        let mut renames = Vec::new();
        let (lex, _) = self.lex_opts();
        let mut vars = self.persona_vars();
        // `@@global.<v>` of the tenant's own defaults.
        if sql.windows(7).any(|w| w.eq_ignore_ascii_case(b"@global")) {
            vars = vars.with_tenant_globals(self.tenant_globals());
        }
        // CURRENT_ROLE(): the gateway's active roles.
        if sql
            .windows(12)
            .any(|w| w.eq_ignore_ascii_case(b"current_role"))
        {
            vars = vars.with_current_role(
                self.tenant
                    .as_deref()
                    .map(|ts| crate::tenant::authz::current_role(ts, self.persona)),
            );
        }
        let sql = match sprig_sql::compat::vars::rewrite_reads(&sql, &lex, &vars) {
            Some((s, r)) => {
                renames.extend(r.into_iter().map(|r| split::Renamed {
                    from: Bytes::from(r.column),
                    to: Bytes::from(r.written),
                }));
                Bytes::from(s)
            }
            None => sql,
        };
        let sql = match self
            .sv()
            .and_then(|b| split::rewrite_gateway_vars(&sql, &b.gateway_vars))
        {
            Some((s, r)) => {
                renames.extend(r);
                s
            }
            None => sql,
        };
        match split::rewrite_connection_id(&sql, conn_id) {
            Some((s, r)) => {
                renames.extend(r);
                (s, renames)
            }
            None => (sql, renames),
        }
    }

    /// The session's `character_set_client`: what the client's text and
    /// bound values are written in.
    fn client_charset(&self) -> literal::Client {
        literal::Client::of(
            self.sv()
                .and_then(|b| b.vars.get("character_set_client").cloned())
                .as_deref(),
        )
    }

    /// Whether the client's text and bound values are converted to UTF-8
    /// before anything here reads them (SE1012): a `latin1` client of a
    /// tenant without MariaDB, whose engine reads UTF-8. (MariaDB converts
    /// for itself what is relayed to it.)
    fn converts_client_text(&self) -> bool {
        self.engine_only()
            && matches!(
                self.client_charset(),
                literal::Client::Latin1 | literal::Client::Table(_)
            )
    }

    /// Whether the client's statement text is read as the engine needs it
    /// first (SE1012): a `latin1` client's converted, a `binary` client's
    /// strings (`SET NAMES binary`) written as their bytes, or a UTF-8
    /// client's introduced strings of bytes that aren't UTF-8 (SE1023).
    fn rewrites_client_text(&self) -> bool {
        self.engine_only()
            && match self.client_charset() {
                literal::Client::Latin1 | literal::Client::Utf8 | literal::Client::Table(_) => true,
                literal::Client::Binary => self
                    .sv()
                    .and_then(|b| b.vars.get("character_set_connection"))
                    .is_some_and(|c| c.eq_ignore_ascii_case("binary")),
                literal::Client::Other(_) => false,
            }
    }

    /// The character set of bound values when they are written into a
    /// statement's text (`literal::sql`, SE776): UTF-8 once they were
    /// converted (SE1012).
    pub(super) fn text_client(&self) -> literal::Client {
        if self.converts_client_text() {
            literal::Client::Utf8
        } else {
            self.client_charset()
        }
    }

    /// A client's statement text as this session reads it (SE1012).
    fn client_text(&self, sql: &Bytes) -> Bytes {
        if !self.rewrites_client_text() {
            return sql.clone();
        }
        let (lex, _) = self.lex_opts();
        literal::client_text(sql, &self.client_charset(), lex)
            .map_or_else(|| sql.clone(), Bytes::from)
    }

    /// One request, dispatched (see `SessionExec::execute`).
    async fn run_request(
        &mut self,
        cx: &mut ExecCtx<'_>,
        req: &Request,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        // Borrowed: a fence may make the request run again, and an execute's
        // parameters are not copied for that.
        match req {
            // Each kind's work boxed: this future stays small, and the
            // engine's prepared execute doesn't carry the text path's state.
            _ if self.tenant.is_none() => Err(no_tenant()),
            Request::Query { sql, attrs } => {
                let sql = self.client_text(sql);
                Box::pin(self.tenant_query(cx, sql, attrs, out)).await
            }
            Request::Prepare { sql } => {
                let sql = self.client_text(sql);
                Box::pin(self.tenant_prepare(cx, sql)).await
            }
            Request::Execute { stmt, raw, params } => {
                let stmt = *stmt;
                // 3306: MySQL's `'table.key'` in 1062 for prepared
                // statements too (MySQL Connector/J's suite checks it).
                let dup_table = if self.persona == Persona::MySql84 {
                    let lex = self.engine_lex().unwrap_or_else(|| self.lex_opts().0);
                    self.stmts
                        .get_mut(stmt)
                        .ok()
                        .and_then(|s| match &s.dup_table {
                            Some((l, t)) if *l == lex => t.clone(),
                            _ => {
                                let t = s.logical.as_deref().and_then(|l| {
                                    sprig_sql::compat::errmap::dup_key_table(l, &lex)
                                });
                                s.dup_table = Some((lex, t.clone()));
                                t
                            }
                        })
                } else {
                    None
                };
                // 3306: MySQL's integer result types.
                let logical = (self.persona == Persona::MySql84 && dup_table.is_none())
                    .then(|| {
                        self.stmts
                            .get_mut(stmt)
                            .ok()
                            .and_then(|s| s.logical.clone())
                    })
                    .flatten()
                    .filter(|l| compat_sink::IntMetaSink::wanted(l));
                match (dup_table.as_deref(), logical) {
                    (Some(table), _) => {
                        let mut wrapped = compat_sink::DupKeySink::new(&mut *out, table);
                        let r = self.execute(cx, stmt, raw, params, &mut wrapped).await;
                        // A value that doesn't fit a functional index:
                        // MySQL's 3752 or 3751 naming the index.
                        let r = match (wrapped.take_held(), r) {
                            (Some(e), Ok(summary)) => {
                                let e = self.fx_dml_error(e);
                                out.error(&e).await.map(|()| summary)
                            }
                            (_, r) => r,
                        };
                        r.map_err(|e| compat_sink::map(e, Some(table)))
                    }
                    (None, Some(l)) => {
                        let lex = self.engine_lex().unwrap_or_else(|| self.lex_opts().0);
                        let mut wrapped = compat_sink::IntMetaSink::new(out, &l, lex)
                            .explain_remote(self.explain_remote);
                        self.execute(cx, stmt, raw, params, &mut wrapped).await
                    }
                    (None, None) => self.execute(cx, stmt, raw, params, out).await,
                }
            }
            Request::Fetch { stmt, .. } => self.fetch(*stmt),
            Request::LongData { stmt, param, data } => {
                let limit = match self.tenant.as_deref() {
                    // Followed live (a resolved-setting watch).
                    Some(ts) => ts.long_data_max(),
                    None => self.settings.current().long_data_max,
                };
                // An unknown statement is reported by nothing: long data
                // has no response.
                if let Ok(s) = self.stmts.get_mut(*stmt) {
                    s.add_long_data(*param, data, limit);
                }
                Ok(ExecSummary::default())
            }
            Request::ResetStmt { stmt } => Box::pin(self.reset_stmt(*stmt, out)).await,
            Request::CloseStmt { stmt } => {
                if self.stmts.remove(*stmt).is_some() {
                    metrics::gauge!("sprig_mysql_prepared_statements", "persona" => self.persona.as_str()).decrement(1.0);
                }
                Ok(ExecSummary::default())
            }
            Request::BulkExecute { stmt, raw } => Box::pin(self.bulk(cx, *stmt, raw, out)).await,
            // `COM_FIELD_LIST` (deprecated): only MariaDB answered it.
            Request::FieldList { .. } => Err(no_backend()),
        }
    }

    /// A tenant session's error with physical names mapped to logical ones
    /// (another tenant's as `?`).
    fn map_error(&self, e: SprigError) -> SprigError {
        let Some(ts) = self.tenant.as_deref() else {
            return e;
        };
        let map = ts.map();
        let accounts = Accounts(ts.auth());
        let mut e = relay::map_error(
            e,
            &sprig_sql::names::OutputCtx::new(&*map).accounts(&accounts),
        );
        if let Some(m) = ts.aliases().apply(e.message.as_bytes()) {
            e.message = String::from_utf8_lossy(&m).into_owned();
        }
        // A validation's CHECK failure is 39863 with its message.
        logic_bound::map_validation(ts, e)
    }

    #[allow(clippy::cast_precision_loss)] // a gauge
    fn stmts_len(&self) -> f64 {
        self.stmts.len() as f64
    }
}
