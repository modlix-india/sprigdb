//! Tenant sessions in the executor: every client text goes through the
//! name layer's plan before it reaches MariaDB, DDL goes through the
//! catalog, settings statements through the catalog's writer.
//!
//! Per statement of a `COM_QUERY` text:
//!
//! ```text
//! sandbox (password expired)? only SET and password changes, else 1820
//! SPRIG SET / RESET / BOUNDS / SHOW SPRIG SETTINGS?  → the catalog writer, answered here
//! snapshot = cache.get(Cached { min_version: last_change })
//! plan = names::plan(text)                      1049: one writer reload, plan again
//! per statement:
//!   SHOW WARNINGS after a gateway answer        → the gateway's warnings
//!   account statement                           → own password change, else 1227
//!   DDL with a target                           → DdlEngine (temporary objects: forwarded)
//!   DDL without one (not nested)                → 39051, never forwarded
//!   Local                                       → the answer, in the session's charset
//!   Forward                                     → rewritten SQL; ResultMapper; messages mapped
//! ```
//!
//! Prepared statements are planned at prepare time: a forwarded statement
//! is prepared with its rewritten text and its result metadata mapped; one
//! the gateway answers itself (DDL, settings, local answers) is kept as
//! text and planned again at execute time, and may not take parameters
//! (39051).
//!
//! `USE` and `COM_INIT_DB` map the logical name to its schema (1049 for a
//! name the tenant doesn't have, a physical name included); the session's
//! current logical database follows the backend session's tracked schema,
//! and goes back to the front end in [`ExecSummary::db`] and to clients in
//! `OK` session tracking (mapped by the relay).

use std::sync::Arc;

use bytes::Bytes;
use sprig_catalog::ddl::{DdlRequest, DdlStatement, MariaExecutor};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::packets::{OkPacket, SessionChange};
use sprig_proto_mysql::{ColumnDef, Persona, StatusFlags, Value};
use sprig_sql::lex::{LexOptions, TokenKind};
use sprig_sql::names::{
    AccountInfo, Action, DdlKind, DdlName, DdlTarget, EditKind, Engine, LocalAnswer, NameError,
    NameMap, OutputCtx, PlanCtx, Purpose, ResultMapper, RewriteCtx, ShowKind, StmtKind, StmtPlan,
    SystemSchema, create_like_sql, plan,
};
use sprig_sql::settings_stmt;

use super::relay::{Infile, NamesOut, Relay, map_error, relay};
use super::stmt::Stmt;
use super::{PassSession, local_infile_disabled, multi_statements_off, split};
use crate::backend::StmtInfo;
use crate::exec::settings::LOCAL_INFILE;
use crate::pipeline::{
    EndOfRows, ExecCtx, ExecSummary, PreparedMeta, ResultSink, RowFormat, RowValues,
};
use crate::tenant::BACKEND_VERSION;
use crate::tenant::autoindex;
use crate::tenant::ddl::GatewayDdl;
use crate::tenant::names::{Accounts, TenantSessions};
use crate::tenant::password;
use crate::tenant::pins_sql;
use crate::tenant::session::LocalWarning;
use crate::tenant::settings_sql::{self, SettingsAnswer};

/// How one statement ended.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Step {
    /// An ERR went to the client: the rest of the text is skipped.
    pub errored: bool,
    /// The final packet's status.
    pub status: Option<StatusFlags>,
}

/// 1820: the password expired and must be changed first (sandbox mode).
/// `sql.local_infile` in `cat` at database `logical` (the tenant's value
/// when the database isn't known).
fn local_infile_in(
    svc: &crate::tenant::TenantServices,
    cat: &sprig_catalog::TenantCatalog,
    logical: Option<&str>,
) -> bool {
    let mut ctx = cat.setting_ctx(&svc.dc);
    if let Some(db) = logical.and_then(|d| cat.database(d).map(|r| r.db_id)) {
        ctx = ctx.with_db(db);
    }
    svc.settings.get(&LOCAL_INFILE, &ctx, Some(&cat.settings))
}

fn must_reset() -> SprigError {
    SprigError::standard(
        1820,
        *b"HY000",
        "You must reset your password using ALTER USER statement before executing this statement.",
    )
}

/// Account statements other than one's own password change that the
/// gateway doesn't handle: never forwarded (MariaDB's accounts are backend
/// accounts).
fn account_refused() -> SprigError {
    SprigError::standard(
        1227,
        *b"42000",
        "Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation",
    )
}

/// 39051 for DDL the catalog can't route: never forwarded.
fn ddl_unsupported() -> SprigError {
    SprigError::new(
        SprigCode::NameRewriteUnsupported,
        "name rewrite unsupported: a DDL statement of a shape the catalog doesn't handle",
    )
}

/// A text row as binary values for `columns` (a local answer to a
/// prepared statement).
fn binary_row(columns: &[ColumnDef], row: &[Option<Bytes>]) -> Vec<Value> {
    use sprig_proto_mysql::resultset::column_type as ct;
    row.iter()
        .zip(columns)
        .map(|(v, c)| match v {
            None => Value::Null,
            Some(b) => match c.col_type {
                ct::LONGLONG | ct::LONG | ct::INT24 | ct::SHORT | ct::TINY => {
                    let s = String::from_utf8_lossy(b);
                    s.parse::<i64>()
                        .map(Value::Int)
                        .or_else(|_| s.parse::<u64>().map(Value::UInt))
                        .unwrap_or_else(|_| Value::Bytes(b.clone()))
                }
                _ => Value::Bytes(b.clone()),
            },
        })
        .collect()
}

/// Sends a local answer.
pub(super) async fn send_local(
    out: &mut dyn ResultSink,
    ans: &LocalAnswer,
    format: RowFormat,
    status: StatusFlags,
) -> Result<()> {
    out.begin_rows(&ans.columns, format).await?;
    for r in &ans.rows {
        match format {
            RowFormat::Text => {
                let vals: Vec<Option<&[u8]>> = r.iter().map(Option::as_deref).collect();
                out.row(RowValues::Text(&vals)).await?;
            }
            RowFormat::Binary => {
                let vals = binary_row(&ans.columns, r);
                out.row(RowValues::Binary(&vals)).await?;
            }
        }
    }
    out.end_rows(EndOfRows {
        status,
        warnings: 0,
    })
    .await
}

/// The query attributes as the rewrite takes them.
fn attr_pairs(attrs: &QueryAttrs) -> Vec<(String, Option<String>)> {
    use sprig_proto_mysql::command::ParamValue;
    attrs
        .attrs
        .iter()
        .map(|a| {
            let name = String::from_utf8_lossy(&a.name).into_owned();
            let v = match &a.value {
                ParamValue::Value(Value::Null) | ParamValue::LongData => None,
                ParamValue::Value(Value::Bytes(b)) => Some(String::from_utf8_lossy(b).into_owned()),
                ParamValue::Value(Value::Int(i)) => Some(i.to_string()),
                ParamValue::Value(Value::UInt(u)) => Some(u.to_string()),
                ParamValue::Value(v) => Some(format!("{v:?}")),
            };
            (name, v)
        })
        .collect()
}

/// The names a DDL statement's temporary-table check looks at: a plain
/// `ALTER TABLE`, `DROP TABLE`, `TRUNCATE` or `RENAME TABLE` naming one of
/// the session's temporary tables runs on the backend (MariaDB resolves a
/// temporary table first).
fn temp_candidates(t: &DdlTarget) -> Vec<&DdlName> {
    match t {
        DdlTarget::AlterObject {
            kind: DdlKind::Table,
            name,
            ..
        }
        | DdlTarget::Truncate { name } => vec![name],
        DdlTarget::DropObjects {
            kind: DdlKind::Table,
            names,
            ..
        } => names.iter().collect(),
        DdlTarget::RenameTables { pairs, .. } => pairs.iter().map(|(a, _)| a).collect(),
        _ => Vec::new(),
    }
}

/// A gateway-made error with every physical name in it as `?`: such a
/// name can only be one the client typed (an unknown database `t1_d2_g2_s2`
/// is 1049 like any unknown name), and the reply must not echo it.
pub(super) fn scrub_typed(mut e: SprigError) -> SprigError {
    let none = sprig_sql::names::MemoryNameMap::new(sprig_common::ids::TenantId(0));
    if let std::borrow::Cow::Owned(m) =
        sprig_sql::names::map_message(&e.message, &OutputCtx::new(&none))
    {
        e.message = m;
    }
    e
}

/// `DEFINER = <account>` in a view, routine, trigger or event as
/// `DEFINER = CURRENT_USER`: the account a tenant names is its own user (as
/// output shows it, and as a dump restores it), which is no MariaDB
/// account; without per-user backend accounts, every definer is the account
/// the statement runs as (stored programs, which run as `sprig_ctl`, get the
/// session's account explicitly: `tenant::ddl`).
fn definer_as_current_user(sql: &[u8], lex: LexOptions) -> Vec<u8> {
    crate::tenant::ddl::replace_definers(sql, lex, b"DEFINER=CURRENT_USER").0
}

/// MySQL 8.4 session variables MariaDB lacks, which tools set and that
/// change nothing SprigDB serves.
const MYSQL_ONLY_VARS: &[&str] = &[
    "information_schema_stats_expiry",
    // mysqldump 8.4 sets it around events (reads answer `NONE`).
    "terminology_use_previous",
    // GTID tracking needs gtid_mode = ON, which 3306 reports OFF; MySQL
    // Connector/J sets it.
    "session_track_gtids",
];

/// Whether `text` is `SET [SESSION] v = literal [, ...]` of
/// [`MYSQL_ONLY_VARS`] only.
fn mysql_only_set(text: &[u8], lex: LexOptions) -> bool {
    let Ok(tokens) = sprig_sql::lex::lex(text, &lex) else {
        return false;
    };
    let t: Vec<_> = tokens.iter().filter(|t| !t.kind.is_trivia()).collect();
    let word = |i: usize, w: &str| {
        t.get(i).is_some_and(|tk| {
            tk.kind == TokenKind::Word && tk.bytes(text).eq_ignore_ascii_case(w.as_bytes())
        })
    };
    if !word(0, "SET") {
        return false;
    }
    let mut i = 1;
    loop {
        if word(i, "SESSION") || word(i, "LOCAL") {
            i += 1;
        }
        let Some(name) = t.get(i) else { return false };
        let n = String::from_utf8_lossy(name.bytes(text)).to_ascii_lowercase();
        let n = n
            .trim_start_matches("@@session.")
            .trim_start_matches("@@local.")
            .trim_start_matches("@@");
        if !MYSQL_ONLY_VARS.contains(&n) {
            return false;
        }
        if t.get(i + 1).is_none_or(|e| e.bytes(text) != b"=") {
            return false;
        }
        if t.get(i + 2).is_none_or(|v| {
            !matches!(
                v.kind,
                TokenKind::Number | TokenKind::String | TokenKind::Word
            )
        }) {
            return false;
        }
        i += 3;
        match t.get(i) {
            None => return true,
            Some(c) if c.bytes(text) == b"," => i += 1,
            Some(c) if c.bytes(text) == b";" && i + 1 == t.len() => return true,
            Some(_) => return false,
        }
    }
}

/// `FLUSH [NO_WRITE_TO_BINLOG | LOCAL] {TABLES | PRIVILEGES}` and nothing
/// else (one trailing `;` allowed): no table list, no `WITH READ LOCK`.
fn noop_flush(text: &[u8], lex: LexOptions) -> bool {
    let Ok(tokens) = sprig_sql::lex::lex(text, &lex) else {
        return false;
    };
    let mut w: Vec<String> = Vec::new();
    for t in tokens.iter().filter(|t| !t.kind.is_trivia()) {
        match t.kind {
            TokenKind::Word => w.push(String::from_utf8_lossy(t.bytes(text)).to_ascii_uppercase()),
            _ if t.bytes(text) == b";" => {}
            _ => return false,
        }
    }
    let w: Vec<&str> = w.iter().map(String::as_str).collect();
    matches!(
        w.as_slice(),
        ["FLUSH", "TABLES" | "PRIVILEGES"]
            | [
                "FLUSH",
                "NO_WRITE_TO_BINLOG" | "LOCAL",
                "TABLES" | "PRIVILEGES"
            ]
    )
}

/// The column name MariaDB gives a literal: a string's value, or the
/// literal itself (`NULL`).
fn literal_name(lit: &str) -> String {
    match lit.strip_prefix('\'').and_then(|l| l.strip_suffix('\'')) {
        Some(inner) => inner.replace("''", "'").replace("\\\\", "\\"),
        None => lit.to_owned(),
    }
}

/// DDL kinds: a statement of one without a target is refused (39051).
fn is_ddl_kind(k: StmtKind) -> bool {
    matches!(
        k,
        StmtKind::Ddl | StmtKind::CreateDatabase | StmtKind::DropDatabase | StmtKind::AlterDatabase
    )
}

/// What to do with one planned statement.
enum Route {
    /// Send the SQL, mapping its result.
    Forward(Vec<u8>, ResultMapper),
    /// Already answered.
    Done(Step),
}

/// [`PassSession::lex_opts`]'s last answer and what it came from.
#[derive(Debug)]
pub(super) struct LexMemo {
    sql_mode: Option<String>,
    version: Option<u32>,
    out: (LexOptions, bool),
}

/// The lexer's options for `persona` at version `version` (executable
/// comments run by the version the greeting reports) under `sql_mode`
/// `mode`, and whether the mode has `IGNORE_SPACE`.
fn lex_opts_of(persona: Persona, version: Option<u32>, mode: Option<&str>) -> (LexOptions, bool) {
    let mut lex = LexOptions::for_persona(persona);
    if let Some(v) = version {
        lex = lex.version(v);
    }
    let mut ignore_space = false;
    if let Some(mode) = mode {
        // MariaDB reports `sql_mode` in capitals: copy only otherwise.
        let m: std::borrow::Cow<'_, str> = if mode.bytes().any(|b| b.is_ascii_lowercase()) {
            std::borrow::Cow::Owned(mode.to_ascii_uppercase())
        } else {
            std::borrow::Cow::Borrowed(mode)
        };
        lex = lex
            .ansi_quotes(m.contains("ANSI_QUOTES") || m.contains("ANSI,") || m == "ANSI")
            .no_backslash_escapes(m.contains("NO_BACKSLASH_ESCAPES"));
        ignore_space = m.contains("IGNORE_SPACE");
    }
    (lex, ignore_space)
}

impl PassSession {
    /// The session's `sql_mode` flags that change how the engine reads a
    /// statement (`PIPES_AS_CONCAT`, `REAL_AS_FLOAT`; on their own or
    /// through `ANSI`, `DB2`, ...: the value lists the members; SE1176).
    pub(super) fn engine_modes(&self) -> sprig_sql::lex::versioned::EngineModes {
        self.bs
            .as_ref()
            .and_then(|b| b.vars().vars.get("sql_mode"))
            .map(|m| sprig_sql::lex::versioned::EngineModes::of(m))
            .unwrap_or_default()
    }

    /// The lexer options of the session: the persona, and `sql_mode`'s
    /// `ANSI_QUOTES` and `NO_BACKSLASH_ESCAPES` as the session last set
    /// them.
    pub(super) fn lex_opts(&self) -> (LexOptions, bool) {
        // Asked several times per statement: worked out again only when the
        // session's `sql_mode` or the persona's version changed.
        let version = self.settings.persona_version_number(self.persona);
        let mode = self.bs.as_ref().and_then(|b| b.vars().vars.get("sql_mode"));
        let mut memo = self
            .lex_memo
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(m) = memo.as_ref()
            && m.version == version
            && m.sql_mode.as_deref() == mode.map(String::as_str)
        {
            return m.out;
        }
        let out = lex_opts_of(self.persona, version, mode.map(String::as_str));
        *memo = Some(LexMemo {
            sql_mode: mode.cloned(),
            version,
            out,
        });
        out
    }

    /// The session's `sql_mode` has MariaDB's `ORACLE` (where `SQLERRM` is
    /// the caught error text).
    pub(super) fn oracle_mode(&self) -> bool {
        self.bs
            .as_ref()
            .and_then(|b| b.vars().vars.get("sql_mode"))
            .is_some_and(|m| {
                m.split(',')
                    .any(|i| i.trim().eq_ignore_ascii_case("ORACLE"))
            })
    }

    /// The session's current logical database: the backend session's
    /// tracked schema, mapped (a system schema keeps its name).
    pub(super) fn current_logical(&self) -> Option<String> {
        let ts = self.tenant.as_deref()?;
        let Some(bs) = &self.bs else {
            return ts.current.clone();
        };
        // No schema on MariaDB: the current database, if any, is an
        // engine database (`use_engine_database`).
        let Some(schema) = bs.vars().schema.as_deref() else {
            return ts.current.clone().filter(|c| self.engine_database_named(c));
        };
        if let Some(db) = ts.map().logical(schema) {
            return Some(db.name.clone());
        }
        // After `USE performance_schema` or `USE sys` on 3306
        // the backend sits in `information_schema` (see `tenant_init_db`).
        if self.persona == Persona::MySql84
            && schema.eq_ignore_ascii_case("information_schema")
            && let Some(s) = ts.current.as_deref().and_then(SystemSchema::parse)
            && matches!(s, SystemSchema::PerformanceSchema | SystemSchema::Sys)
        {
            return Some(s.as_str().to_owned());
        }
        SystemSchema::parse(schema).map(|s| s.as_str().to_owned())
    }

    /// The backend session, opened (for a tenant session) in the schema of
    /// its current logical database (see `PassSession::bs`).
    fn tenant_bs(&mut self, cx: &ExecCtx<'_>) {
        let _ = self.bs(cx);
    }

    /// `sql.local_infile` for the session's tenant and current database.
    /// A tenant session without a catalog snapshot loads one; it never
    /// falls back to this gateway's own scopes (SE760).
    ///
    /// # Errors
    /// 39301 when the tenant's catalog can't be loaded.
    pub(super) async fn tenant_local_infile(&self) -> Result<bool> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(self.settings.current().local_infile);
        };
        let svc = ts.services();
        let cat = match ts.catalog() {
            Some(c) => Arc::clone(c),
            None => svc.settings_catalog(ts.tenant).await?,
        };
        Ok(local_infile_in(
            svc,
            &cat,
            self.current_logical().as_deref(),
        ))
    }

    /// `COM_QUERY` for a tenant session.
    pub(super) async fn tenant_query(
        &mut self,
        cx: &mut ExecCtx<'_>,
        sql: Bytes,
        attrs: &QueryAttrs,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        // A plain statement on one table (`sprig_sql::compat::fastpath`):
        // one statement, its target known, read once.
        let fast = self.fast_classify(&sql);
        let mut pieces = if fast.is_some() {
            vec![sql.clone()]
        } else {
            split::split(&sql)
        };
        if pieces.len() > 1 && !cx.proto.multi_statements {
            let second = pieces[1].as_ptr() as usize - sql.as_ptr() as usize;
            return Err(multi_statements_off(
                &sql[second.min(sql.len())..],
                self.persona,
            ));
        }
        if pieces.is_empty() {
            pieces.push(sql);
        }
        let n = pieces.len();
        let mut summary = ExecSummary::default();
        self.wl_multi = n > 1;
        for (i, piece) in pieces.into_iter().enumerate() {
            // 3306: MySQL's `'table.key'` in 1062.
            let dup_table = if self.persona != Persona::MySql84 {
                None
            } else if let Some(f) = &fast {
                f.dup_key_table().map(str::to_owned)
            } else {
                sprig_sql::compat::errmap::dup_key_table(&piece, &self.lex_opts().0)
            };
            self.fast_hint(fast.clone());
            self.eng.dup_table.clone_from(&dup_table);
            let step = match dup_table.as_deref() {
                Some(table) => {
                    let mut wrapped = super::compat_sink::DupKeySink::new(&mut *out, table);
                    let r = Box::pin(self.tenant_text(
                        cx,
                        &piece,
                        attrs,
                        i + 1 < n,
                        RowFormat::Text,
                        &mut wrapped,
                    ))
                    .await;
                    // A value that doesn't fit a functional index: MySQL's
                    // 3752 or 3751 naming the index (exec/mysql_ddl.rs).
                    match (wrapped.take_held(), r) {
                        (Some(e), Ok(step)) => {
                            let e = Box::pin(self.fx_dml_error(cx, &piece, e)).await;
                            out.error(&e).await.map(|()| Step {
                                errored: true,
                                ..step
                            })
                        }
                        (_, r) => r,
                    }
                }
                // 3306: MySQL's integer result types.
                None if self.persona == Persona::MySql84
                    && super::compat_sink::IntMetaSink::wanted(&piece) =>
                {
                    let lex = self.lex_opts().0;
                    let mut wrapped = super::compat_sink::IntMetaSink::new(&mut *out, &piece, lex);
                    Box::pin(self.tenant_text(
                        cx,
                        &piece,
                        attrs,
                        i + 1 < n,
                        RowFormat::Text,
                        &mut wrapped,
                    ))
                    .await
                }
                None => {
                    Box::pin(self.tenant_text(cx, &piece, attrs, i + 1 < n, RowFormat::Text, out))
                        .await
                }
            };
            let step = match step {
                Ok(s) => s,
                Err(e) => {
                    summary.db = Some(self.current_logical());
                    let e = if dup_table.is_some() {
                        Box::pin(self.fx_dml_error(cx, &piece, e)).await
                    } else {
                        e
                    };
                    return Err(super::compat_sink::map(e, dup_table.as_deref()));
                }
            };
            summary.status = step.status.or(summary.status);
            if step.errored {
                break;
            }
        }
        summary.db = Some(self.current_logical());
        Ok(summary)
    }

    /// One statement (or one compound piece) of a client text. A
    /// client's statement (not a plan's) that ends the session's
    /// transaction releases the record-hierarchy locks it held.
    pub(super) async fn tenant_text(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        attrs: &QueryAttrs,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        let client = self.tenant.as_deref().is_some_and(|ts| !ts.types.internal);
        if client {
            self.release_hier_locks().await;
        }
        // Any text statement may change a session variable or the current
        // database: the engine path reads them again.
        self.eng.stale();
        let saved = self.fast_enter();
        if !client {
            // A plan's statement: its answer is the layer's, and a
            // `LAST_INSERT_ID(expr)` it ran is the client statement's.
            let r = Box::pin(self.tenant_text_one(cx, text, attrs, more, format, out)).await;
            self.fast_leave(saved);
            return r;
        }
        // What a client statement answers is the session's `ROW_COUNT()`
        // and `FOUND_ROWS()` afterwards.
        let conn = u64::from(cx.session.id.0);
        let mut counted = super::engine_seam::diag::CountSink::new(out, conn);
        let r = Box::pin(self.tenant_text_one(cx, text, attrs, more, format, &mut counted)).await;
        let (got, set_id) = counted.finish();
        self.fast_leave(saved);
        let got = if r.is_err() {
            super::engine_seam::diag::Answered::Error
        } else {
            got
        };
        self.eng.after_statement(got, set_id);
        self.release_hier_locks().await;
        r
    }

    /// [`Self::tenant_text`]'s statement.
    #[allow(clippy::too_many_lines)] // the per-statement flow, step by step
    async fn tenant_text_one(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        attrs: &QueryAttrs,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        let (lex, ignore_space) = self.lex_opts();
        self.wl_text = None;
        let status = |s: StatusFlags| {
            if more {
                s | StatusFlags::MORE_RESULTS_EXISTS
            } else {
                s
            }
        };
        if let Some(ts) = self.tenant.as_deref() {
            super::logic_bound::warm_validations(ts);
        }
        // Row-level security: no earlier statement's rewrite covers this one.
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.rls.covered.clear();
        }
        // `PARTITION (p)` after an engine table's name: the statement
        // rewritten (exec/engine_seam/partition.rs).
        if text
            .windows(9)
            .any(|w| w.eq_ignore_ascii_case(b"PARTITION"))
            && let Some(step) =
                Box::pin(self.engine_partition_dml(cx, text, attrs, more, format, out)).await?
        {
            return Ok(step);
        }
        // A plain statement on an engine table of a shape seen to pass
        // every step below unchanged: straight to the engine
        // (exec/engine_seam/fast.rs).
        let entry = text.clone();
        self.eng.entry = Some(entry.clone());
        if let Some(f) = self.fast_take()
            && let Some(step) = Box::pin(self.engine_fast(cx, text, &f, more, format, out)).await?
        {
            return Ok(step);
        }
        // `ALTER TABLE ... ADD c TYPE AS (f(...))` with a logic function `f`
        // becomes a generated column.
        if sprig_logic::enforce::is_computed_candidate(&String::from_utf8_lossy(text)) {
            let s = status(self.status());
            if let Some(step) =
                Box::pin(self.tenant_computed(cx, text, attrs, more, format, s, out)).await?
            {
                return Ok(step);
            }
        }
        // `ALTER TABLE` changing columns compiled validations or triggers
        // read: refused when they would no longer compile, recompiled
        // after it when only a type changes.
        if sprig_logic::dependent::is_candidate(&String::from_utf8_lossy(text)) {
            let s = status(self.status());
            if let Some(step) = Box::pin(self.tenant_column_change(cx, text, s, out)).await? {
                return Ok(step);
            }
        }
        // Sinks and connections, before anything else
        // reads the text (it may hold credentials).
        if let Some(step) = Box::pin(self.tenant_sinks(cx, text, more, format, out)).await? {
            return Ok(step);
        }
        // The read-only `sprig_docs` database, before the name layer.
        if let Some(step) = Box::pin(self.tenant_docs(cx, text, more, format, out)).await? {
            return Ok(step);
        }
        // `ASK '<question>'`: answered by an assistant, never sent on.
        if let Some(step) = Box::pin(self.tenant_ask(cx, text, more, format, out)).await? {
            return Ok(step);
        }
        // AI functions: answered in the gateway, never sent on.
        if let Some(step) = Box::pin(self.tenant_ai_fn(cx, text, attrs, more, format, out)).await? {
            return Ok(step);
        }
        // Inherited messaging objects (`FOR EACH TENANT`), before the logic
        // declarations and the stream layer see them.
        if let Some(step) =
            Box::pin(self.tenant_inherit_msg(cx, text, attrs, more, format, out)).await?
        {
            return Ok(step);
        }
        // `DROP` of logic modules; a DROP that
        // names no logic module goes on as DDL.
        if self
            .tenant
            .as_deref()
            .is_some_and(|ts| !ts.principal.must_change_password)
            && let Some(d) = sprig_logic::drop::parse(&String::from_utf8_lossy(text))
        {
            let s = status(self.status());
            if let Some(step) = Box::pin(self.tenant_logic_drop(cx, d, s, out)).await? {
                return Ok(step);
            }
        }
        // `ALTER TRIGGER [db.]name DISABLE | ENABLE` of a trigger on a
        // stream or queue (MySQL has no ALTER TRIGGER).
        if self
            .tenant
            .as_deref()
            .is_some_and(|ts| !ts.principal.must_change_password)
            && let Some(a) = sprig_logic::drop::parse_alter_trigger(&String::from_utf8_lossy(text))
        {
            let s = status(self.status());
            if let Some(step) = Box::pin(self.tenant_logic_toggle(&a, s, out)).await? {
                return Ok(step);
            }
        }
        // `ALTER SCHEDULE [db.]name PAUSE | RESUME`.
        if self
            .tenant
            .as_deref()
            .is_some_and(|ts| !ts.principal.must_change_password)
            && text
                .iter()
                .position(|b| !b.is_ascii_whitespace())
                .is_some_and(|i| {
                    text.len() > i + 15 && text[i..i + 6].eq_ignore_ascii_case(b"alter ")
                })
        {
            let s = status(self.status());
            if let Some(step) = Box::pin(self.tenant_alter_schedule(text, s, out)).await? {
                return Ok(step);
            }
        }
        // `SHOW DEPENDENTS OF FUNCTION | PROCEDURE`, what that DROP
        // would find, as rows.
        if self
            .tenant
            .as_deref()
            .is_some_and(|ts| !ts.principal.must_change_password)
            && let Some(d) =
                sprig_logic::drop::parse_show_dependents(&String::from_utf8_lossy(text))
        {
            return Box::pin(self.tenant_logic_dependents(cx, d, more, format, out)).await;
        }
        let charset = cx.proto.collation;
        // The diagnostics area the previous statement left (`diag`).
        let previous_warnings = self.diag_begin();
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("a tenant statement without a tenant"));
        };
        let sandbox = ts.principal.must_change_password;
        let (user, host) = (ts.principal.user.clone(), ts.principal.host.clone());

        // `Functions.Call` over HTTP and gRPC.
        if !sandbox && let Some(req) = sprig_logic::invoke::FunctionCall::parse(text) {
            return self.tenant_function_call(cx, req, more, format, out).await;
        }
        // `EXPLAIN FUNCTION | PROCEDURE [db.]name`.
        if !sandbox
            && let Some(e) = sprig_logic::placement::parse_explain(&String::from_utf8_lossy(text))
        {
            return Box::pin(self.tenant_logic_explain(cx, e, more, format, out)).await;
        }
        // `Logic.TestRun` and `TEST FUNCTION ...`.
        if !sandbox && let Some(req) = sprig_logic::testrun::parse_statement(text) {
            return self.tenant_test_run(cx, req, more, format, out).await;
        }
        // `CREATE FUNCTION | PROCEDURE ... LANGUAGE kirun | javascript`
        // compiles and deploys through `sprig-logic`.
        if !sandbox && sprig_logic::is_declaration(&String::from_utf8_lossy(text)) {
            let s = status(self.status());
            return self.tenant_logic(cx, text, s, out).await;
        }

        // Own password change (allowed in sandbox mode).
        if let Some(pc) = password::parse(text, &lex, &user, &host)
            && !pc.other_account
        {
            let (Some(tenant), Some(uid)) = (ts.principal.tenant, ts.principal.user_id) else {
                return self.fail(out, &account_refused()).await;
            };
            let svc = Arc::clone(ts.services());
            // The password rules (strength, history, reuse,
            // REQUIRE CURRENT), checked against the tenant's settings.
            let catalog = match ts.catalog() {
                Some(c) => Arc::clone(c),
                None => match ts.refresh().await {
                    Ok(c) => c,
                    Err(e) => return self.fail(out, &e).await,
                },
            };
            let tenant_name = ts.principal.tenant_name.clone();
            let policy = sprig_auth::SettingsPolicy::new(svc.settings.clone(), svc.dc.clone());
            let audit = sprig_auth::audit::LogAudit::default();
            let ctx = sprig_auth::policy::PasswordCtx {
                tenant_name: tenant_name.as_deref(),
                cat: &svc.auth,
                catalog: &catalog,
                policy: &policy,
                audit: &audit,
                clock: &*svc.clock,
            };
            debug_assert_eq!(catalog.tenant, tenant);
            let r = sprig_auth::policy::change_password(
                &ctx,
                uid,
                &sprig_auth::policy::PasswordChange {
                    password: &pc.password,
                    current: pc.current.as_ref().map(|c| c.as_slice()),
                    retain_current: pc.retain_current,
                    discard_old: false,
                    actor: None,
                    persona: self.persona,
                },
            )
            .await;
            return match r {
                Ok(_) => {
                    if let Some(ts) = self.tenant.as_deref_mut() {
                        ts.principal.must_change_password = false;
                    }
                    let s = status(self.status());
                    out.ok(OkPacket::new(s)).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Err(e) => self.fail(out, &e).await,
            };
        }

        // MySQL-only session variables MariaDB doesn't have (`mysqldump`
        // 8.4 sets them in executable comments): accepted and ignored on
        // the MySQL persona.
        if self.persona == Persona::MySql84 && mysql_only_set(text, lex) {
            let s = status(self.status());
            out.ok(OkPacket::new(s)).await?;
            return Ok(Step {
                errored: false,
                status: Some(s),
            });
        }

        // A tenant's bare `FLUSH TABLES` and `FLUSH PRIVILEGES`: nothing to
        // do (privileges apply at once; tables are the cluster's), so OK on
        // both ports, as for a user holding RELOAD. Test suites and tools
        // run them before their work (MariaDB Connector/J's suite in nearly
        // every class); MariaDB would refuse the backend account with 1227.
        if self.tenant.is_some() && noop_flush(text, lex) {
            let s = status(self.status());
            out.ok(OkPacket::new(s)).await?;
            return Ok(Step {
                errored: false,
                status: Some(s),
            });
        }

        // `SET @sprig_show_auto_indexes`: the gateway's.
        if let Some(ts) = self.tenant.as_deref_mut()
            && let Some(r) = autoindex::session_flag(ts, text, &lex)
        {
            if let Err(e) = r {
                return self.fail(out, &e).await;
            }
            let s = status(self.status());
            out.ok(OkPacket::new(s)).await?;
            return Ok(Step {
                errored: false,
                status: Some(s),
            });
        }

        // Account statements.
        if let Some(parsed) = sprig_sql::account_stmt::parse(text, &lex) {
            if sandbox {
                return self.fail(out, &must_reset()).await;
            }
            let stmt = match parsed {
                Ok(s) => s,
                Err(e) => return self.fail(out, &e).await,
            };
            let current = self.current_logical();
            let persona = self.persona;
            let Some(ts) = self.tenant.as_deref_mut() else {
                return Err(SprigError::internal("no tenant"));
            };
            let cat = match ts.refresh().await {
                Ok(c) => c,
                Err(e) => return self.fail(out, &e).await,
            };
            let r = crate::tenant::authz::account_statement(
                ts,
                &cat,
                &stmt,
                persona,
                current.as_deref(),
                charset,
            )
            .await;
            let s = status(self.status());
            return match r {
                Ok(crate::tenant::authz::AccountAnswer::Ok(warnings)) => {
                    let mut ok = OkPacket::new(s);
                    ok.warnings = u16::try_from(warnings.len()).unwrap_or(u16::MAX);
                    if let Some(ts) = self.tenant.as_deref_mut()
                        && !warnings.is_empty()
                    {
                        ts.warnings = Some(warnings);
                    }
                    out.ok(ok).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Ok(crate::tenant::authz::AccountAnswer::Rows(ans)) => {
                    send_local(out, &ans, format, s).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Err(e) => self.fail(out, &e).await,
            };
        }

        // The advisor's pins and advice (`SPRIG PIN`, `UNPIN`, `SHOW`).
        if let Some(parsed) = sprig_sql::pin_stmt::parse(text, &lex) {
            if sandbox {
                return self.fail(out, &must_reset()).await;
            }
            let stmt = match parsed {
                Ok(s) => s,
                Err(e) => return self.fail(out, &e.into()).await,
            };
            // Pins and the sharding advisor's designs are rows of a MariaDB
            // cluster's catalog tables; an engine-only tenant has none (its
            // tables split as engine shards): 39960 (SE765).
            if self.engine_only() {
                return self.fail(out, &pins_sql::not_on_engine()).await;
            }
            let current = self.current_logical();
            let Some(ts) = self.tenant.as_deref_mut() else {
                return Err(SprigError::internal("no tenant"));
            };
            let cat = match ts.refresh().await {
                Ok(c) => c,
                Err(e) => return self.fail(out, &e).await,
            };
            // Boxed: the statement's catalog transaction would grow every
            // statement's future.
            let r = Box::pin(pins_sql::execute(
                ts,
                &cat,
                current.as_deref(),
                &stmt,
                charset,
            ))
            .await;
            let s = status(self.status());
            return match r {
                Ok(pins_sql::PinAnswer::Ok { affected }) => {
                    let mut ok = OkPacket::new(s);
                    ok.affected_rows = affected;
                    out.ok(ok).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Ok(pins_sql::PinAnswer::Rows(ans)) => {
                    send_local(out, &ans, format, s).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Err(e) => self.fail(out, &e).await,
            };
        }

        // SHOW SPRIG RECOMMENDATIONS, SPRIG APPROVE|IGNORE|
        // SNOOZE RECOMMENDATION.
        if let Some(parsed) = sprig_sql::rec_stmt::parse(text, &lex) {
            if sandbox {
                return self.fail(out, &must_reset()).await;
            }
            let stmt = match parsed {
                Ok(s) => s,
                Err(e) => return self.fail(out, &e.into()).await,
            };
            let current = self.current_logical();
            let Some(ts) = self.tenant.as_deref_mut() else {
                return Err(SprigError::internal("no tenant"));
            };
            let cat = match ts.refresh().await {
                Ok(c) => c,
                Err(e) => return self.fail(out, &e).await,
            };
            let r = Box::pin(crate::tenant::rec_sql::execute(
                ts,
                &cat,
                current.as_deref(),
                &stmt,
                charset,
            ))
            .await;
            let s = status(self.status());
            return match r {
                Ok(crate::tenant::rec_sql::RecAnswer::Ok) => {
                    let mut ok = OkPacket::new(s);
                    ok.affected_rows = 1;
                    out.ok(ok).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Ok(crate::tenant::rec_sql::RecAnswer::Rows(ans)) => {
                    send_local(out, &ans, format, s).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Err(e) => self.fail(out, &e).await,
            };
        }

        // SHOW SPRIG VECTOR INDEXES.
        if let Some(parsed) = crate::autovector::sql::parse(text) {
            let stmt = match parsed {
                Ok(s) => s,
                Err(e) => return self.fail(out, &e).await,
            };
            let current = self.current_logical();
            let Some(ts) = self.tenant.as_deref_mut() else {
                return Err(SprigError::internal("no tenant"));
            };
            let cat = match ts.refresh().await {
                Ok(c) => c,
                Err(e) => return self.fail(out, &e).await,
            };
            let r = Box::pin(crate::autovector::sql::execute(
                ts,
                &cat,
                current.as_deref(),
                &stmt,
                charset,
            ))
            .await;
            let s = status(self.status());
            return match r {
                Ok(ans) => {
                    send_local(out, &ans, format, s).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Err(e) => self.fail(out, &e).await,
            };
        }

        // Row-level security statements.
        if let Some(step) = Box::pin(self.tenant_policy(cx, text, more, format, out)).await? {
            return Ok(step);
        }

        // Settings statements (the inheritance grammar's `ALTER TABLE ...
        // SPRIG INHERITABLE` and `SPRIG RESET <table>` are not).
        if let Some(parsed) = settings_stmt::parse(text, &lex)
            .filter(|_| !sprig_inherit::grammar::is_extension(text, &lex))
        {
            if sandbox {
                return self.fail(out, &must_reset()).await;
            }
            let stmt = match parsed {
                Ok(s) => s,
                Err(e) => return self.fail(out, &e.into()).await,
            };
            let current = self.current_logical();
            let Some(ts) = self.tenant.as_deref_mut() else {
                return Err(SprigError::internal("no tenant"));
            };
            let cat = match ts.refresh().await {
                Ok(c) => c,
                Err(e) => return self.fail(out, &e).await,
            };
            let r = settings_sql::execute(ts, &cat, current.as_deref(), &stmt, charset).await;
            // `stream.change_topic` creates or drops the change topic.
            let r = match r {
                Ok(SettingsAnswer::Ok { warnings }) => {
                    match self.streams_after_settings(text).await {
                        // `queue.change_exchange` starts or
                        // stops the table's forwarder.
                        Ok(()) => Box::pin(self.change_exchange_after_settings(text))
                            .await
                            .map(|()| SettingsAnswer::Ok { warnings }),
                        Err(e) => Err(e),
                    }
                }
                other => other,
            };
            let s = status(self.status());
            return match r {
                Ok(SettingsAnswer::Ok { warnings }) => {
                    let mut ok = OkPacket::new(s);
                    ok.warnings = u16::try_from(warnings.len()).unwrap_or(u16::MAX);
                    if let Some(ts) = self.tenant.as_deref_mut()
                        && !warnings.is_empty()
                    {
                        ts.warnings = Some(warnings);
                    }
                    out.ok(ok).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Ok(SettingsAnswer::Rows(ans)) => {
                    send_local(out, &ans, format, s).await?;
                    Ok(Step {
                        errored: false,
                        status: Some(s),
                    })
                }
                Err(e) => self.fail(out, &e).await,
            };
        }

        // The snapshot and the plan.
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        let cat = match ts.refresh().await {
            Ok(c) => c,
            Err(e) => return self.fail(out, &e).await,
        };
        // A child tenant
        // holds every table and column its parent shares to it.
        let cat = match Box::pin(self.inherit_adopt(cat)).await {
            Ok(c) => c,
            Err(e) => return self.fail(out, &e).await,
        };
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        // SprigDB's own information_schema view.
        let inlined = settings_sql::inline_view(text, &lex, || {
            settings_sql::view_sql(ts, &cat, lex.no_backslash_escapes)
        });
        let owned;
        let text: &Bytes = match inlined {
            None => text,
            Some(Ok(t)) => {
                owned = Bytes::from(t);
                &owned
            }
            Some(Err(e)) => return self.fail(out, &e).await,
        };
        // 3306: MySQL-only executable comments whose body MariaDB
        // understands, and `CAST(? AS JSON)`.
        let expanded;
        let text: &Bytes = match sprig_sql::compat::mysql_text_rewrites(text, &lex, BACKEND_VERSION)
        {
            Some(t) => {
                expanded = Bytes::from(t);
                &expanded
            }
            None => text,
        };
        // 3306: the rules inside views and stored bodies, and 39602.
        let stored_owned;
        let text: &Bytes = match sprig_sql::compat::stored::rewrite(text, &lex) {
            None => text,
            Some(Ok(t)) => {
                stored_owned = Bytes::from(t);
                &stored_owned
            }
            Some(Err(e)) => {
                let e = SprigError::standard(e.code, e.sqlstate, e.message);
                return self.fail(out, &e).await;
            }
        };
        // Stored bodies and documents: a body writing a collection fails
        // with 39602.
        if let Some(e) = self.stored_collection_write(text, lex) {
            return self.fail(out, &e).await;
        }
        // 3306: `USE performance_schema` and `USE sys`: see `tenant_init_db`.
        let use_owned;
        let text: &Bytes = match self.use_system_schema(text, lex) {
            Some(t) => {
                use_owned = t;
                &use_owned
            }
            None => text,
        };
        // 3306: `performance_schema` and `sys`, before the name layer scopes
        // their PROCESSLIST.
        let ps_owned;
        let text: &Bytes = match self.ps_rewrite(cx, text) {
            None => text,
            Some(Ok(t)) => {
                self.wl_text = Some(text.to_vec());
                ps_owned = Bytes::from(t);
                &ps_owned
            }
            Some(Err(e)) => return self.fail(out, &e).await,
        };
        // 3306: `SET sql_mode` and `max_execution_time` as MySQL 8.4
        // reads them.
        let set_rewritten;
        // 3306: functional key parts of CREATE INDEX and ALTER TABLE,
        // typed from the table's columns.
        let fx_owned;
        let text: &Bytes = match Box::pin(self.fx_typed(cx, text)).await {
            Ok(Some(t)) => {
                fx_owned = t;
                &fx_owned
            }
            Ok(None) => text,
            Err(e) => return self.fail(out, &e).await,
        };
        // Storage engines other than InnoDB: an InnoDB table with the
        // server's warning, or refused (exec/engine.rs).
        let engine_owned;
        let text: &Bytes = match self.engine_substitution(text) {
            super::engine::EngineStep::Run => text,
            super::engine::EngineStep::Rewritten(t) => {
                engine_owned = t;
                &engine_owned
            }
            super::engine::EngineStep::Refused(e) => return self.fail(out, &e).await,
        };
        // MySQL's answers to DDL that need a lookup: long names, descending
        // parts of MyISAM tables, a column of a multi-column unique index
        // (exec/mysql_ddl.rs).
        let ddl_owned;
        let text: &Bytes = match Box::pin(self.mysql_ddl_checks(cx, text)).await {
            super::mysql_ddl::DdlCheck::Run => text,
            super::mysql_ddl::DdlCheck::Rewritten(t) => {
                ddl_owned = t;
                &ddl_owned
            }
            super::mysql_ddl::DdlCheck::Refused(e) => return self.fail(out, &e).await,
        };
        // 3306: a LATERAL the text rewrite left, applied in the gateway.
        if let Some(step) =
            Box::pin(self.tenant_lateral_apply(cx, text, attrs, more, format, out)).await?
        {
            return Ok(step);
        }
        // 3306: nearest neighbours (`ORDER BY ST_Distance(...) LIMIT k`)
        // with a growing radius.
        if self.persona == Persona::MySql84
            && let Some(step) =
                Box::pin(self.tenant_geo_knn(cx, text, attrs, more, format, &lex, out)).await?
        {
            return Ok(step);
        }
        // 3306: SRID 4326 as MySQL reads it.
        let geo_rewritten;
        let text: &Bytes = if self.persona == Persona::MySql84 {
            match sprig_sql::compat::geo::rewrite(text, &lex) {
                None => text,
                Some(Ok(t)) => {
                    geo_rewritten = Bytes::from(t);
                    &geo_rewritten
                }
                Some(Err(e)) => {
                    let e = SprigError::standard(e.code, e.sqlstate, e.message);
                    return self.fail(out, &e).await;
                }
            }
        } else {
            text
        };
        // A `DEFINER` naming another account needs
        // `SET_ANY_DEFINER` (MariaDB's `SET USER`) and a live user of the
        // tenant, as on MySQL 8.4; the DDL step makes that user's backend
        // account the definer (exec/definer.rs).
        if let Err(e) = self.named_definer(text, lex) {
            return self.fail(out, &e).await;
        }
        // With `SYSTEM_VARIABLES_ADMIN`, the
        // allow-list's server-wide assignments become the tenant's
        // defaults (exec/set_global.rs); anything else is refused (1227)
        // and never reaches MariaDB.
        let global_rest;
        let text: &Bytes = if sprig_sql::compat::setvar::sets_global(text, &lex) {
            match Box::pin(self.tenant_set_global(cx, text, &lex)).await {
                Ok(super::set_global::GlobalOutcome::Done) => {
                    let s = status(self.status());
                    out.ok(OkPacket::new(s)).await?;
                    return Ok(Step {
                        errored: false,
                        status: Some(s),
                    });
                }
                Ok(super::set_global::GlobalOutcome::Rest(r)) => {
                    global_rest = r;
                    &global_rest
                }
                Err(e) => return self.fail(out, &e).await,
            }
        } else {
            text
        };
        let text: &Bytes = if self.persona == Persona::MySql84 {
            match sprig_sql::compat::setvar::rewrite_set(text, &lex) {
                None => text,
                Some(sprig_sql::compat::setvar::SetRewrite::Refused(e)) => {
                    let e = SprigError::standard(e.code, e.sqlstate, e.message);
                    return self.fail(out, &e).await;
                }
                Some(sprig_sql::compat::setvar::SetRewrite::Rewritten { sql, sql_mode }) => {
                    self.tenant_bs(cx);
                    if let (Some(m), Some(bs)) = (sql_mode, self.bs.as_mut()) {
                        bs.vars_mut().expect_sql_mode(m.render(), m.backend());
                    }
                    set_rewritten = Bytes::from(sql);
                    &set_rewritten
                }
            }
        } else {
            text
        };
        // Embedded columns: `GENERATED BY EMBEDDING` in CREATE and ALTER
        // TABLE, and ALTER TABLE changes to embedded columns
        // (exec/embed_ddl.rs).
        if let Some(step) =
            Box::pin(self.tenant_embed_ddl(cx, text, attrs, more, format, out)).await?
        {
            return Ok(step);
        }
        // Retrieval indexes: CREATE, DROP and SHOW (exec/retrieval.rs).
        if let Some(step) =
            Box::pin(self.tenant_retrieval_ddl(cx, text, attrs, more, format, out)).await?
        {
            return Ok(step);
        }
        // Search DDL and MySQL FULLTEXT DDL.
        if let Some(step) =
            Box::pin(self.tenant_search_ddl(cx, text, attrs, more, format, out)).await?
        {
            return Ok(step);
        }
        // Stream DDL, publishing and reads.
        if let Some(step) = self
            .tenant_streams(cx, text, attrs, more, format, &cat, out)
            .await?
        {
            return Ok(step);
        }
        // `CALL sprig.mq_publish | mq_get | mq_ack | mq_nack`; a run of a
        // trigger on a stream or queue (from the peer service only), and the
        // stream layer's `sprig.commit_offset`.
        if let Some(step) = Box::pin(self.tenant_msg_trigger(cx, text, more, out)).await? {
            return Ok(step);
        }
        // A run of an SQL event (from this process's scheduler only).
        if let Some(step) = Box::pin(self.engine_sql_event_run(cx, text, more, out)).await? {
            return Ok(step);
        }
        // Row-level security: an image check for a change stream or a
        // keyspace notification (from this process only).
        if let Some(step) = Box::pin(self.tenant_rls_images(cx, text, more, out)).await? {
            return Ok(step);
        }
        // Data inheritance: a change stream's visibility probe (from this
        // process only), answered before other layers read its JSON.
        if super::inherit_probe::parse(text).marked() {
            let mut deferred = false;
            if let Some(step) = self
                .tenant_inherit(
                    cx,
                    text,
                    attrs,
                    more,
                    format,
                    &cat,
                    out,
                    false,
                    &mut deferred,
                )
                .await?
            {
                return Ok(step);
            }
        }
        if let Some(step) = Box::pin(self.tenant_offsets(cx, text, more, out)).await? {
            return Ok(step);
        }
        if let Some(step) = Box::pin(self.tenant_queues(cx, text, more, format, out)).await? {
            return Ok(step);
        }
        // CREATE GRAPH and DROP GRAPH.
        if let Some(step) = Box::pin(self.tenant_graph_ddl(text, more, out)).await? {
            return Ok(step);
        }
        // GRAPH_TABLE, run and inlined.
        if let Some(step) =
            Box::pin(self.tenant_graph_table(cx, text, attrs, more, format, out)).await?
        {
            return Ok(step);
        }
        // RETRIEVE() over retrieval indexes, searched and inlined.
        if let Some(step) =
            Box::pin(self.tenant_retrieve(cx, text, attrs, more, format, out)).await?
        {
            return Ok(step);
        }
        // MATCH ... AGAINST and sprig_search(),
        // searched and inlined.
        if let Some(step) =
            Box::pin(self.tenant_search_rewrite(cx, text, attrs, more, format, out)).await?
        {
            return Ok(step);
        }
        // Data inheritance: spaces, shares and merged views of inheritable
        // objects. A statement naming a typed table goes to the typed-table
        // layer first, whose plan's statements come back through inheritance
        // (typed tables in inheritance groups).
        let mut deferred = false;
        if let Some(step) = self
            .tenant_inherit(
                cx,
                text,
                attrs,
                more,
                format,
                &cat,
                out,
                false,
                &mut deferred,
            )
            .await?
        {
            return Ok(step);
        }
        // Typed tables and record hierarchies.
        if let Some(step) = self
            .tenant_types(cx, text, attrs, more, format, &cat, out)
            .await?
        {
            return Ok(step);
        }
        // Inheritance again for what it left to the typed-table layer and
        // that layer didn't take.
        if deferred
            && let Some(step) = self
                .tenant_inherit(
                    cx,
                    text,
                    attrs,
                    more,
                    format,
                    &cat,
                    out,
                    true,
                    &mut deferred,
                )
                .await?
        {
            return Ok(step);
        }
        // 3306: `WITH ROLLUP` with `ORDER BY` and `GROUPING()`.
        let rolled;
        let text: &Bytes = match (self.persona == Persona::MySql84)
            .then(|| {
                sprig_sql::compat::rollup::rewrite(
                    text,
                    sprig_sql::compat::rollup::DEFAULT_MAX_COLUMNS,
                )
            })
            .flatten()
        {
            Some(t) => {
                rolled = Bytes::from(t);
                &rolled
            }
            None => text,
        };
        // 3306: MySQL's ONLY_FULL_GROUP_BY and ORDER BY rules.
        if let Some(e) = self.group_check(cx, text, &lex).await? {
            return self.fail(out, &e).await;
        }
        let mysql_funcs;
        let text: &Bytes = if self.persona == Persona::MySql84 {
            // An engine-only tenant keeps `ANY_VALUE()`: the engine has it
            // and checks ONLY_FULL_GROUP_BY itself (SE1177).
            match sprig_sql::compat::funcs::rewrite_with(text, &lex, self.engine_only()) {
                Some(t) => {
                    mysql_funcs = Bytes::from(t);
                    &mysql_funcs
                }
                None => text,
            }
        } else {
            text
        };
        // Both ports: user-level locks per tenant.
        let scoped_locks;
        let text: &Bytes = match self.tenant.as_deref().and_then(|ts| {
            let p = sprig_sql::compat::locks::prefix(ts.tenant.0);
            sprig_sql::compat::locks::rewrite(text, &lex, &p)
        }) {
            Some(t) => {
                scoped_locks = Bytes::from(t);
                &scoped_locks
            }
            None => text,
        };
        // Row-level security: every protected table's policies.
        let rls_owned;
        let text: &Bytes = match Box::pin(self.tenant_rls(cx, text, &lex)).await {
            Ok(Some(t)) => {
                rls_owned = t;
                &rls_owned
            }
            Ok(None) => text,
            Err(e) => return self.fail(out, &e).await,
        };
        let attr_owned = attr_pairs(attrs);
        let mut retried = false;
        let planned = loop {
            let current = self.current_logical();
            let Some(ts) = self.tenant.as_deref() else {
                return Err(SprigError::internal("no tenant"));
            };
            let map = ts.map();
            let r = {
                let attr_refs: Vec<(&str, Option<&str>)> = attr_owned
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_deref()))
                    .collect();
                let client_host = ts.principal.client_ip.to_string();
                let sessions = TenantSessions {
                    table: &ts.services().sessions,
                    tenant: ts.tenant,
                    user: &ts.principal.user,
                };
                let names: &dyn NameMap = &*map;
                let mut rw = RewriteCtx::new(names, self.persona)
                    .lex(lex)
                    .current_db(current.as_deref())
                    .account(AccountInfo {
                        user: &ts.principal.user,
                        account_host: &ts.principal.host,
                        client_host: &client_host,
                    })
                    .query_attributes(&attr_refs)
                    .engine(Engine::Lexer)
                    .backend_version(BACKEND_VERSION);
                rw.ignore_space = ignore_space;
                rw.lower_case_table_names = ts.lower_case_table_names();
                // A typed-table plan's own statement names its `_sprig_`
                // columns and indexes.
                rw.internal = ts.types.internal;
                let dbs = crate::tenant::authz::DbVisibility::of(ts);
                let visible = |d: &sprig_sql::names::LogicalDb| dbs.allows(d);
                // SE775b: a tenant with no MariaDB, by its session's backend
                // and by the placement known now, both, for this statement:
                // its `PREPARE` texts are the engine's own (`sqlprep`),
                // planned again under this tenant when they run, and never
                // reach a backend as written. Anything else fails closed.
                let engine_only = crate::tenant::locator::ENGINE_ONLY_CLUSTER;
                let replanned = ts.principal.backend.cluster.as_str() == engine_only
                    && ts
                        .services()
                        .locator
                        .cached_cluster(ts.tenant)
                        .is_some_and(|c| c.as_str() == engine_only);
                let pctx = PlanCtx::new(rw, &ts.services().columns)
                    .vis(ts.visibility(self.persona))
                    .sessions(&sessions)
                    .visible(&visible)
                    // Account columns mapped inside MariaDB.
                    .stored_names(crate::tenant::stored_names::ready(&ts.principal.backend.cluster))
                    .oracle(self.oracle_mode())
                    .prepares_replanned(replanned);
                plan(text, &pctx)
            };
            match r {
                Ok(p) => break Ok((p, map)),
                Err(NameError::UnknownDatabase(n)) if !retried => {
                    retried = true;
                    let Some(ts) = self.tenant.as_deref_mut() else {
                        return Err(SprigError::internal("no tenant"));
                    };
                    match ts.reload_after_miss().await {
                        Ok(true) => {}
                        Ok(false) => break Err(NameError::UnknownDatabase(n)),
                        Err(e) => return self.fail(out, &e).await,
                    }
                }
                Err(e) => break Err(e),
            }
        };
        let (p, map) = match planned {
            Ok(x) => x,
            Err(NameError::UnknownDatabase(db)) => {
                // An engine-only tenant: what the servers answer for a few
                // statements about a database that doesn't exist (SE1187).
                if let Some(answer) = self.engine_missing_db(text, &db) {
                    let Some(map) = self
                        .tenant
                        .as_deref()
                        .map(crate::tenant::session::TenantSession::map)
                    else {
                        return Err(SprigError::internal("no tenant"));
                    };
                    return self
                        .engine_show_answer(
                            cx,
                            answer,
                            more,
                            format,
                            sprig_sql::names::ResultMapper::relay(),
                            &*map,
                            out,
                        )
                        .await;
                }
                return self.fail(out, &NameError::UnknownDatabase(db).into()).await;
            }
            Err(e) => return self.fail(out, &e.into()).await,
        };
        self.subst = p
            .rewritten
            .edits
            .iter()
            .filter(|e| {
                matches!(
                    e.kind,
                    EditKind::Database
                        | EditKind::CurrentUser
                        | EditKind::User
                        | EditKind::QueryAttribute
                )
            })
            .filter_map(|e| {
                let to = text.get(e.range.clone())?;
                Some(super::split::Renamed {
                    from: Bytes::from(literal_name(&e.replacement)),
                    to: Bytes::copy_from_slice(to),
                })
            })
            .collect();

        // Several statements in one piece (a compound tail): forwarded as
        // one text when the gateway answers none of them.
        if p.statements.len() > 1 {
            if sandbox {
                return self.fail(out, &must_reset()).await;
            }
            // Authorization: every statement of the piece is checked.
            {
                let current = self.current_logical();
                let persona = self.persona;
                if let Some(ts) = self.tenant.as_deref() {
                    for st in &p.statements {
                        let orig = text.get(st.info.range.clone()).unwrap_or(&[]);
                        if let Err(e) = crate::tenant::authz::check_session(
                            ts,
                            persona,
                            st,
                            orig,
                            &lex,
                            current.as_deref(),
                        ) {
                            return self.fail(out, &e).await;
                        }
                    }
                }
            }
            let routable = p.statements.iter().all(|s| {
                matches!(s.action, Action::Forward { .. })
                    && s.info.ddl.is_none()
                    && s.info.kind != StmtKind::Account
                    && (s.info.nested_ddl || !is_ddl_kind(s.info.kind))
            });
            if !routable {
                return self
                    .fail(
                        out,
                        &SprigError::new(
                            SprigCode::NameRewriteUnsupported,
                            "name rewrite unsupported: a compound text mixing statements the \
                             gateway answers itself; send them one by one",
                        ),
                    )
                    .await;
            }
            let Some(sql) = p.forward_sql() else {
                return Err(SprigError::internal("forward_sql of a forwardable plan"));
            };
            let mapper = if p.statements.iter().any(|s| match &s.action {
                Action::Forward { mapper, .. } => mapper.needs_rows(),
                _ => false,
            }) {
                ResultMapper::scrub()
            } else {
                ResultMapper::relay()
            };
            return self
                .forward(cx, Bytes::from(sql), None, more, format, mapper, &*map, out)
                .await;
        }
        let Some(sp) = p.statements.into_iter().next() else {
            // Nothing but comments: the backend answers it (1065).
            return self
                .forward(
                    cx,
                    text.clone(),
                    None,
                    more,
                    format,
                    ResultMapper::relay(),
                    &*map,
                    out,
                )
                .await;
        };

        // Sandbox mode: SET only.
        if sandbox && sp.info.kind != StmtKind::Set {
            return self.fail(out, &must_reset()).await;
        }
        let original = text
            .get(sp.info.range.clone())
            .map_or_else(|| text.to_vec(), <[u8]>::to_vec);
        // The diagnostics area: SHOW WARNINGS / ERRORS and the counts are
        // answered from the gateway's when it holds it (the statement
        // that left it ran here), and leave it as it was.
        if let Some(step) =
            Box::pin(self.diag_statement(cx, &sp, &original, previous_warnings, more, format, out))
                .await?
        {
            return Ok(step);
        }
        // MySQL 8.4's parse-time warnings for naming utf8mb3: counted in
        // the answer, first in the diagnostics area.
        let utf8mb3 = self.utf8mb3_warnings(&original);
        let mut extra_sink;
        let out: &mut dyn ResultSink = if utf8mb3.is_empty() {
            out
        } else {
            extra_sink = super::engine_seam::diag::ExtraWarnings::new(out, utf8mb3.len());
            &mut extra_sink
        };
        let is_call = sp.info.kind == StmtKind::Call;
        // `SELECT f(constants)` of an engine-tier
        // function, answered by the gateway (`exec::logic`).
        let logic_select =
            sp.info.kind == StmtKind::Select && sprig_logic::invoke::select_candidate(&original);
        // Boxed (clippy's large_futures): the statement paths below are big.
        let route = Box::pin(self.route(cx, sp, &original, more, format, charset, out)).await?;
        let step = match route {
            Route::Done(step) => Ok(step),
            // A CALL may reach an engine-tier wrapper,
            // which the gateway answers itself (`exec::logic`).
            Route::Forward(sql, mapper) if is_call => {
                Box::pin(self.tenant_call(cx, sql, &original, more, format, mapper, &*map, out))
                    .await
            }
            Route::Forward(sql, mapper) if logic_select => {
                Box::pin(self.tenant_select(cx, sql, &original, more, format, mapper, &*map, out))
                    .await
            }
            Route::Forward(sql, mapper) => {
                // Every step left a plain statement's text alone: its
                // shape may skip them next time (exec/engine_seam/fast.rs).
                let unchanged = text.as_ptr() == entry.as_ptr()
                    && text.len() == entry.len()
                    && utf8mb3.is_empty();
                self.fast_forwarding(&sql, &entry, unchanged);
                Box::pin(self.forward(
                    cx,
                    Bytes::from(sql),
                    Some(&original),
                    more,
                    format,
                    mapper,
                    &*map,
                    out,
                ))
                .await
            }
        };
        self.diag_prepend(utf8mb3);
        step
    }

    /// What a single planned statement does.
    #[allow(clippy::too_many_arguments)]
    async fn route(
        &mut self,
        cx: &mut ExecCtx<'_>,
        sp: StmtPlan,
        original: &[u8],
        more: bool,
        format: RowFormat,
        charset: u16,
        out: &mut dyn ResultSink,
    ) -> Result<Route> {
        let s = {
            let st = self.status();
            if more {
                st | StatusFlags::MORE_RESULTS_EXISTS
            } else {
                st
            }
        };
        if sp.info.kind == StmtKind::Account {
            return Ok(Route::Done(self.fail(out, &account_refused()).await?));
        }
        // Authorization: the session's privileges.
        {
            let current = self.current_logical();
            let (lex, _) = self.lex_opts();
            let persona = self.persona;
            if let Some(ts) = self.tenant.as_deref()
                && let Err(e) = crate::tenant::authz::check_session(
                    ts,
                    persona,
                    &sp,
                    original,
                    &lex,
                    current.as_deref(),
                )
            {
                return Ok(Route::Done(self.fail(out, &e).await?));
            }
        }
        // `USE` of an engine database: answered here, MariaDB told nothing.
        if sp.info.kind == StmtKind::Use
            && let Some(sprig_sql::names::rewrite::UseTarget::Database { logical, .. }) =
                &sp.info.use_target
            && self.engine_database_named(logical)
        {
            let name = logical.clone();
            if let Err(e) = self.use_engine_database(&name) {
                return Ok(Route::Done(self.fail(out, &e).await?));
            }
            let mut ok = OkPacket::new(s);
            ok.set_session_changes(&[SessionChange::Schema(Bytes::from(name))]);
            out.ok(ok).await?;
            return Ok(Route::Done(Step {
                errored: false,
                status: Some(s),
            }));
        }
        if let Some(target) = &sp.info.ddl {
            // The session's temporary tables of engine databases.
            if let Some(r) = Box::pin(self.engine_temp_ddl(cx, target, original, s, out)).await {
                return r.map(Route::Done);
            }
            // DDL an engine database's rows can't follow.
            if let Err(e) = self.engine_ddl_check(target, original) {
                return Ok(Route::Done(self.fail(out, &e).await?));
            }
            // DDL commits the session's transaction on the engine first,
            // as it commits MariaDB's.
            let mut s = s;
            if self.engine_ddl_commits(target) {
                if let Err(e) = self.engine_implicit_commit().await {
                    return Ok(Route::Done(self.fail(out, &e).await?));
                }
                s.remove(StatusFlags::IN_TRANS | StatusFlags::IN_TRANS_READONLY);
            }
            return Box::pin(self.ddl(cx, &sp, target, original, s, out)).await;
        }
        if is_ddl_kind(sp.info.kind) && !sp.info.nested_ddl {
            return Ok(Route::Done(self.fail(out, &ddl_unsupported()).await?));
        }
        match sp.action {
            // A routine's results hold what its body computed, with backend
            // names (`DATABASE()` in the body is the schema):
            // every value is scrubbed.
            Action::Forward { sql, .. } if sp.info.kind == StmtKind::Call => {
                Ok(Route::Forward(sql, ResultMapper::scrub()))
            }
            Action::Forward { sql, mapper } => Ok(Route::Forward(sql, mapper)),
            Action::Local(mut ans) => {
                if sp
                    .show
                    .as_ref()
                    .is_some_and(|i| i.kind == ShowKind::Databases)
                    && let Some(ts) = self.tenant.as_deref()
                {
                    crate::tenant::authz::filter_session_databases(ts, &mut ans);
                }
                ans.set_text_charset(charset);
                send_local(out, &ans, format, s).await?;
                Ok(Route::Done(Step {
                    errored: false,
                    status: Some(s),
                }))
            }
            Action::CreateLike { .. } => Ok(Route::Done(self.fail(out, &ddl_unsupported()).await?)),
        }
    }

    /// A DDL statement with a target (see the module docs).
    #[allow(clippy::too_many_lines)]
    async fn ddl(
        &mut self,
        cx: &mut ExecCtx<'_>,
        sp: &StmtPlan,
        target: &DdlTarget,
        original: &[u8],
        status: StatusFlags,
        out: &mut dyn ResultSink,
    ) -> Result<Route> {
        // The engine step's warnings (exec/engine.rs), answered with the OK.
        let mut engine_notes = self
            .tenant
            .as_deref_mut()
            .and_then(|ts| ts.warnings.take())
            .unwrap_or_default();
        let Some(ts) = self.tenant.as_deref() else {
            return Err(SprigError::internal("no tenant"));
        };
        let forward = |sp: &StmtPlan| match &sp.action {
            Action::Forward { sql, mapper } => Some(Route::Forward(sql.clone(), mapper.clone())),
            _ => None,
        };
        // A plain ALTER, DROP, TRUNCATE or RENAME of one of the session's
        // temporary tables runs where the table lives.
        if temp_candidates(target)
            .iter()
            .any(|n| ts.is_temp(n.db.as_deref(), &n.name))
            && let Some(r) = forward(sp)
        {
            self.track_temp(target);
            return Ok(r);
        }
        let stmt = match target.to_catalog() {
            Ok(Some(s)) => s,
            Ok(None) => {
                // Temporary objects: the backend's, the session pins.
                self.track_temp(target);
                return match forward(sp) {
                    Some(r) => Ok(r),
                    None => Ok(Route::Done(self.fail(out, &ddl_unsupported()).await?)),
                };
            }
            Err(e) => return Ok(Route::Done(self.fail(out, &e.into()).await?)),
        };
        // DDL inside a transaction on the session's own connection commits
        // it first, as MySQL does: the DDL runs on another connection, so
        // without the commit it would stay open (and its metadata locks
        // could block the DDL); a failed commit is the statement's error.
        let status = if self.bs.as_ref().is_some_and(|b| b.pins().in_transaction()) {
            if let Err(e) = self.backend_rows(cx, "COMMIT").await {
                return Ok(Route::Done(self.fail(out, &e).await?));
            }
            (status & StatusFlags::MORE_RESULTS_EXISTS) | self.status()
        } else {
            status
        };
        // The physical text.
        let physical = match &sp.action {
            Action::Forward { sql, .. } => {
                let (lex, _) = self.lex_opts();
                String::from_utf8_lossy(&definer_as_current_user(sql, lex)).into_owned()
            }
            Action::CreateLike { show_sql, head } => {
                match self.create_like_text(cx, show_sql, head).await {
                    Ok(t) => t,
                    Err(e) => return Ok(Route::Done(self.fail(out, &e).await?)),
                }
            }
            Action::Local(_) => return Ok(Route::Done(self.fail(out, &ddl_unsupported()).await?)),
        };
        let logical = String::from_utf8_lossy(original).into_owned();
        let current = self.current_logical();
        // Another account named as `DEFINER`, for
        // a `SET_ANY_DEFINER` holder, defines the code.
        let named_definer = match self.named_definer(original, self.lex_opts().0) {
            Ok(d) => d,
            Err(e) => return Ok(Route::Done(self.fail(out, &e).await?)),
        };
        let Some(ts) = self.tenant.as_deref() else {
            return Err(SprigError::internal("no tenant"));
        };
        let svc = Arc::clone(ts.services());
        let tenant = ts.tenant;
        let user = ts.principal.user_id;
        let definer_account = named_definer.map(|u| {
            (
                sprig_auth::authz::backend::account(tenant, u),
                "%".to_owned(),
            )
        });
        let lctn = ts.lower_case_table_names();
        let ddl_wait = ts.ddl_wait();
        let map = ts.map();
        let ctl = match svc.locator.ctl_pool(&self.target.cluster).await {
            Ok(p) => p,
            Err(e) => return Ok(Route::Done(self.fail(out, &e).await?)),
        };
        let (lex, _) = self.lex_opts();
        // The committed rows of a dropped
        // database's cross-tenant outbox are forwarded first (39245 when
        // they can't be within inherit.outbox_drain_seconds).
        if let DdlStatement::DropDatabase { name, .. } = &stmt
            && let Err(e) = Box::pin(crate::inherited::outbox::before_drop_database(
                &svc, tenant, name, lctn,
            ))
            .await
        {
            return Ok(Route::Done(self.fail(out, &e).await?));
        }
        // The database's sinks, connections and logic modules
        // go with it once the drop has published.
        let db_drop = match &stmt {
            DdlStatement::DropDatabase { name, .. } => self
                .tenant
                .as_deref()
                .and_then(|ts| super::dropdb::DbDrop::before(ts, name, lctn)),
            _ => None,
        };
        let ctl_pool = ctl.clone();
        let ctl = MariaExecutor::new(ctl);
        let req = DdlRequest {
            tenant,
            statement: stmt.clone(),
            sql: &physical,
            logical_sql: &logical,
            current_db: current.as_deref(),
            user,
            lower_case_table_names: lctn,
            wait: ddl_wait,
        };
        // What a DROP removes goes to the authorization
        // engine (routine grants go with the routine; table and database
        // grants per auth.grants_on_drop).
        let dropped = self
            .tenant
            .as_deref()
            .map(|ts| crate::tenant::authz::dropped_objects(ts, &stmt, current.as_deref()))
            .unwrap_or_default();
        // A rename leaves table grants with the old names, as
        // MySQL does; the engine records that before the statement runs.
        if let Some(ts) = self.tenant.as_deref() {
            let renamed = crate::tenant::authz::renamed_objects(ts, &stmt, current.as_deref());
            crate::tenant::authz::objects_renamed(ts, &renamed).await;
        }
        // A change of an engine database's tables: the engine takes part in
        // the statement (its rows follow the new definition, or the
        // statement fails and nothing changes).
        let engine_hook = self
            .engine_ddl_hook(cx, target)
            .map(|h| h.with_services(Arc::clone(&svc)));
        // The engine parses the statement as the session read it (SE668): a
        // comment the session skips stays out, and under
        // `NO_BACKSLASH_ESCAPES` strings keep their values (default-mode
        // text, which the definitions it stores are).
        let (engine_physical, engine_logical);
        let req = if engine_hook.is_some() {
            engine_physical =
                String::from_utf8_lossy(&self.engine_reading(physical.as_bytes())?).into_owned();
            engine_logical =
                String::from_utf8_lossy(&self.engine_reading(logical.as_bytes())?).into_owned();
            DdlRequest {
                sql: &engine_physical,
                logical_sql: &engine_logical,
                ..req
            }
        } else {
            req
        };
        self.tenant_bs(cx);
        // Gaps row 53: `VERSION()` in a body gives this persona's version.
        let version = self.settings.persona_version(self.persona);
        let Some(bs) = self.bs.as_mut() else {
            return Err(SprigError::internal("no backend session"));
        };
        // The backends' OK rows and `Records:` line.
        let backend_rows = Arc::new(crate::tenant::ddl::BackendRows::default());
        let result = {
            let exec = GatewayDdl::new(bs, ctl)
                .checked_by(ctl_pool)
                .reporting_version(version)
                .counting(Arc::clone(&backend_rows))
                .defined_by(definer_account);
            match &engine_hook {
                Some(h) => svc.ddl.execute(&req, &h.over(&exec)).await,
                None => svc.ddl.execute(&req, &exec).await,
            }
        };
        // The engine applies a published change of its tables, and gives
        // up one that wasn't published.
        let engine_report = self
            .engine_ddl_done(
                engine_hook,
                result.is_err(),
                result.as_ref().ok().and_then(|o| o.version),
            )
            .await;
        engine_notes.extend(engine_report.conds.iter().map(|c| LocalWarning {
            level: match c.level {
                crate::engine::assign::Level::Note => "Note",
                crate::engine::assign::Level::Warning => "Warning",
            },
            code: c.code,
            message: c.message.clone(),
        }));
        if result.as_ref().is_ok_and(|o| o.version.is_some())
            && !dropped.is_empty()
            && let Some(ts) = self.tenant.as_deref()
        {
            // Every gateway reloads the tenant at the new auth version.
            crate::tenant::authz::objects_dropped(ts, &dropped).await;
        }
        // After a rename, MariaDB's grants follow the names
        // before the client hears OK.
        if let Some(v) = result.as_ref().ok().and_then(|o| o.version)
            && crate::tenant::authz::renames_relations(&stmt)
            && let Some(ts) = self.tenant.as_deref()
        {
            crate::tenant::authz::after_rename(ts, v).await;
        }
        // A routine without SQL SECURITY over
        // policy-protected tables applies its definer's policies; say so.
        let definer_note = match &stmt {
            DdlStatement::CreateObject {
                kind:
                    sprig_catalog::store::ObjectKind::Procedure
                    | sprig_catalog::store::ObjectKind::Function,
                ..
            } if result.is_ok() => self.tenant.as_deref().and_then(|ts| {
                crate::tenant::rls::definer_default_note(ts, original, &lex, current.as_deref())
            }),
            _ => None,
        };
        match result {
            Ok(outcome) => {
                let sinks_version = match (db_drop, outcome.version) {
                    (Some(d), Some(v)) => {
                        let a = Box::pin(d.after(&svc, v)).await;
                        engine_notes.extend(a.warnings.into_iter().map(|message| LocalWarning {
                            level: "Warning",
                            code: 1105,
                            message,
                        }));
                        a.version
                    }
                    _ => None,
                };
                if let Some(ts) = self.tenant.as_deref_mut() {
                    // An `IF [NOT] EXISTS` no-op names the version it read,
                    // so the next statement sees what it saw.
                    ts.changed(outcome.version.or(outcome.seen));
                    ts.changed(sinks_version);
                    if !outcome.notes.is_empty()
                        || definer_note.is_some()
                        || !engine_notes.is_empty()
                    {
                        ts.warnings = Some(
                            engine_notes
                                .iter()
                                .cloned()
                                .chain(outcome.notes.iter().map(|n| LocalWarning {
                                    level: "Note",
                                    code: n.code,
                                    message: n.message.clone(),
                                }))
                                .chain(definer_note.clone())
                                .collect(),
                        );
                    }
                }
                // Stored code over tables with policy views reads those views
                // from its creation on, whoever calls it first.
                if outcome.version.is_some()
                    && matches!(
                        &stmt,
                        DdlStatement::CreateObject {
                            kind: sprig_catalog::store::ObjectKind::View
                                | sprig_catalog::store::ObjectKind::Procedure
                                | sprig_catalog::store::ObjectKind::Function
                                | sprig_catalog::store::ObjectKind::Trigger,
                            ..
                        }
                    )
                {
                    Box::pin(self.rls_wire_code()).await;
                }
                // Dropping the current database leaves the session without
                // one, as on MySQL.
                if let DdlStatement::DropDatabase { name, .. } = &stmt
                    && current.as_deref() == Some(name.as_str())
                    && outcome.version.is_some()
                {
                    if let Some(bs) = self.bs.as_mut() {
                        bs.vars_mut().schema = None;
                    }
                    if let Some(ts) = self.tenant.as_deref_mut() {
                        ts.current = None;
                    }
                }
                let mut ok = OkPacket::new(status);
                ok.affected_rows = outcome.affected_rows;
                ok.warnings = u16::try_from(
                    engine_notes.len() + outcome.notes.len() + usize::from(definer_note.is_some()),
                )
                .unwrap_or(u16::MAX);
                // An `ALTER TABLE`, `CREATE INDEX` or
                // `DROP INDEX` reports what the backend did, with its
                // `Records: R  Duplicates: D  Warnings: W` line, as MariaDB
                // and MySQL do.
                if let (affected, Some(info)) = backend_rows.get()
                    && matches!(stmt, DdlStatement::AlterObject { .. })
                {
                    ok.affected_rows = ok.affected_rows.max(affected);
                    // The line counts the gateway's own warnings too.
                    ok.info = Bytes::from(sprig_sql::compat::engine::info_with_warnings(
                        &info,
                        engine_notes.len(),
                    ));
                }
                // The rows of an engine table that the servers report as
                // copied (its MariaDB copy has none).
                if let Some(rows) = engine_report.rows {
                    ok.affected_rows = rows;
                    ok.info = Bytes::from(format!(
                        "Records: {rows}  Duplicates: 0  Warnings: {}",
                        engine_notes.len()
                    ));
                }
                if matches!(stmt, DdlStatement::DropDatabase { .. })
                    && self.current_logical().is_none()
                    && current.is_some()
                {
                    ok.set_session_changes(&[SessionChange::Schema(Bytes::new())]);
                }
                out.ok(ok).await?;
                Ok(Route::Done(Step {
                    errored: false,
                    status: Some(status),
                }))
            }
            Err(e) => {
                // MySQL's foreign key errors.
                let e = Box::pin(self.mysql_ddl_error(cx, original, e)).await;
                let accounts = Accounts(self.tenant.as_deref().and_then(|t| t.auth()));
                let octx = OutputCtx::new(&*map).accounts(&accounts);
                let e = map_error(e, &octx);
                Ok(Route::Done(self.fail(out, &e).await?))
            }
        }
    }

    /// Records the session's temporary tables as a forwarded statement
    /// changes them (`CREATE TEMPORARY TABLE`, `DROP [TEMPORARY] TABLE`,
    /// `RENAME` / `ALTER ... RENAME` of one).
    fn track_temp(&mut self, target: &DdlTarget) {
        let Some(ts) = self.tenant.as_deref_mut() else {
            return;
        };
        let key = |n: &DdlName| (n.db.clone(), n.name.to_ascii_lowercase());
        match target {
            DdlTarget::CreateObject {
                temporary: true,
                kind: DdlKind::Table | DdlKind::Sequence,
                name,
                ..
            } => {
                ts.temp.insert(key(name));
            }
            DdlTarget::DropObjects { names, .. } => {
                for n in names {
                    ts.temp.remove(&key(n));
                }
            }
            DdlTarget::RenameTables { pairs, .. } => {
                for (a, b) in pairs {
                    if ts.temp.remove(&key(a)) {
                        ts.temp.insert(key(b));
                    }
                }
            }
            _ => {}
        }
    }

    /// `CREATE TABLE new LIKE old`: `SHOW CREATE TABLE old` on the session,
    /// then the statement the name layer builds from it.
    async fn create_like_text(
        &mut self,
        cx: &mut ExecCtx<'_>,
        show_sql: &[u8],
        head: &str,
    ) -> Result<String> {
        // The engine's table: its own definition.
        if let Some(text) = Box::pin(self.engine_show_create_text(show_sql)).await {
            return create_like_sql(head, &text?).ok_or_else(ddl_unsupported);
        }
        self.tenant_bs(cx);
        let Some(bs) = self.bs.as_mut() else {
            return Err(SprigError::internal("no backend session"));
        };
        bs.query(&StmtInfo::read(), show_sql).await?;
        let mut text: Option<String> = None;
        let mut err = None;
        let mut idx = 1usize;
        let mut seen = 0usize;
        let mut cols = 0usize;
        while let Some(p) = bs.next().await? {
            use sprig_proto_mysql::client::PacketKind;
            match p.kind {
                PacketKind::ColumnCount(n) => cols = usize::try_from(n).unwrap_or(2),
                PacketKind::ColumnDef => {
                    // Encoded with the serving connection's capabilities
                    // (MariaDB's extended metadata adds a field).
                    let caps = bs
                        .backend_caps()
                        .unwrap_or(sprig_proto_mysql::Caps::empty());
                    let c = ColumnDef::decode(&p.payload, caps)?;
                    if c.name.eq_ignore_ascii_case(b"Create Table") {
                        idx = seen;
                    }
                    seen += 1;
                }
                PacketKind::Row => {
                    let vals =
                        sprig_proto_mysql::resultset::decode_text_row(&p.payload, cols.max(2))?;
                    if let Some(Some(v)) = vals.get(idx) {
                        text = Some(String::from_utf8_lossy(v).into_owned());
                    }
                }
                PacketKind::Err(e) => {
                    err = Some(SprigError::backend(e.code, e.sqlstate, e.message.clone()));
                }
                _ => {}
            }
        }
        let _ = bs.finish().await;
        if let Some(e) = err {
            let map = self
                .tenant
                .as_deref()
                .map(crate::tenant::session::TenantSession::map);
            return Err(match &map {
                Some(m) => map_error(e, &OutputCtx::new(&**m)),
                None => e,
            });
        }
        let text =
            text.ok_or_else(|| SprigError::internal("SHOW CREATE TABLE returned no text"))?;
        create_like_sql(head, &text).ok_or_else(ddl_unsupported)
    }

    /// Sends `err` as the statement's ERR packet.
    pub(super) async fn fail(
        &mut self,
        out: &mut dyn ResultSink,
        err: &SprigError,
    ) -> Result<Step> {
        // A failed statement's diagnostics area holds its error.
        if self.tenant.is_some() {
            self.diag_set(self.diag_error(err), 0);
        }
        let shown = SprigError {
            kind: err.kind,
            message: err.message.clone(),
            retryable: err.retryable,
            source: None,
        };
        out.error(&scrub_typed(shown)).await?;
        Ok(Step {
            errored: true,
            status: None,
        })
    }

    /// Sends `sql` (rewritten) to the backend and relays the response
    /// through `mapper`. `logical`: the client's text of a single
    /// statement, which workload capture fingerprints.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn forward(
        &mut self,
        cx: &mut ExecCtx<'_>,
        sql: Bytes,
        logical: Option<&[u8]>,
        more: bool,
        format: RowFormat,
        mapper: ResultMapper,
        map: &dyn NameMap,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        // An engine database's statement runs in the gateway, never on
        // its empty MariaDB copy.
        if let Some(step) = Box::pin(self.engine_text(cx, &sql, logical, more, format, out)).await?
        {
            return Ok(step);
        }
        // A transaction on the engine stays open across a statement
        // MariaDB answers: the answer's status flags say so.
        let txn_flags = self.engine_txn_flags();
        let mut txn_sink;
        let out: &mut dyn ResultSink = if txn_flags.is_empty() {
            out
        } else {
            txn_sink = super::engine_seam::TxnSink::new(out, txn_flags);
            &mut txn_sink
        };
        // What the backend raised decides where the diagnostics area is.
        let mut diag_sink = super::engine_seam::diag::DiagSink::new(out);
        let text = sql.clone();
        let step = Box::pin(self.forward_backend(
            cx,
            sql,
            logical,
            more,
            format,
            mapper,
            map,
            &mut diag_sink,
        ))
        .await;
        // A tenant without MariaDB: a statement nothing here could parse
        // is a syntax error (1064, as the server would answer), not one
        // that "needs MariaDB".
        let step = step.map_err(|e| {
            if e.code() == Some(sprig_common::SprigCode::NotOnEngine) && self.engine_only() {
                super::engine_seam::syntax_error(&text, self.persona == Persona::MySql84)
                    .unwrap_or(e)
            } else {
                e
            }
        });
        let (warnings, error) = (diag_sink.warnings, diag_sink.error.take());
        if let Some(e) = error {
            self.diag_set(self.diag_error(&e), 0);
        } else if warnings > 0 {
            self.eng.diag.on_backend();
        }
        step
    }

    /// [`Self::forward`] past the engine: the backend runs `sql`.
    #[allow(clippy::too_many_arguments)]
    async fn forward_backend(
        &mut self,
        cx: &mut ExecCtx<'_>,
        sql: Bytes,
        logical: Option<&[u8]>,
        more: bool,
        format: RowFormat,
        mut mapper: ResultMapper,
        map: &dyn NameMap,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        let txn_flags = self.engine_txn_flags();
        let (piece, mut renames) = self.session_rewrites(sql, cx.session.id.0);
        renames.append(&mut self.subst);
        let infile_name = split::local_infile_name(&piece);
        let mut allowed = false;
        if infile_name.is_some() {
            allowed = cx.proto.has(sprig_proto_mysql::Caps::LOCAL_FILES)
                && self.tenant_local_infile().await?;
            if !allowed {
                return Err(local_infile_disabled(self.persona));
            }
        }
        // A tenant without MariaDB: the server's `SHOW` statements and the
        // session tables answer from the session (SE641, SE642), read
        // from the client's text (3306 rewrote some).
        let client_text = logical.unwrap_or(&piece[..]);
        let facts = (self.wants_session_facts(client_text) || self.wants_session_facts(&piece))
            .then(|| self.session_facts(cx));
        if let Some(f) = &facts
            && let Some(answer) = self.engine_server_show(client_text, f)
        {
            return self
                .engine_show_answer(cx, answer, more, format, mapper, map, out)
                .await;
        }
        // A `SHOW` about tables: the engine answers (no table exists on
        // MariaDB), through the same name mapping.
        if let Some(answer) = Box::pin(self.engine_show_with(&piece, facts.as_ref())).await {
            return self
                .engine_show_answer(cx, answer, more, format, mapper, map, out)
                .await;
        }
        let info = StmtInfo::classify(&piece);
        let conn_status = self.conn_status_for(&piece, cx.proto);
        let backend_caps = self.backend_caps(cx);
        let mysql = self.persona == Persona::MySql84;
        self.backend_account_needed().await;
        self.tenant_bs(cx);
        let pending = logical.and_then(|l| self.wl_start(l));
        self.wl_probe(pending.as_ref());
        let Some(bs) = self.bs.as_mut() else {
            return Err(SprigError::internal("no backend session"));
        };
        bs.query(&info, &piece).await?;
        let r = Relay {
            more,
            format,
            cursor: false,
            fetch: false,
            backend_caps: bs.backend_caps().unwrap_or(backend_caps),
            infile: Infile {
                name: infile_name.as_deref(),
                allowed,
            },
            conn_status: conn_status.as_ref(),
            renames: &renames,
            mysql_nowait: mysql && split::has_keyword(&piece, "NOWAIT"),
        };
        let accounts = Accounts(self.tenant.as_deref().and_then(|t| t.auth()));
        let aliases = self
            .tenant
            .as_deref()
            .map(crate::tenant::session::TenantSession::aliases);
        let mut names = NamesOut {
            mapper: &mut mapper,
            ctx: OutputCtx {
                map,
                accounts: Some(&accounts),
                lex: LexOptions::mariadb(),
            },
            aliases: aliases.as_ref(),
        };
        let relayed = relay(bs, out, &r, Some(&mut names)).await?;
        let outcome = self.finish_outcome(out.finished()).await?;
        if let Some(l) = logical {
            let ran = super::capture::Ran {
                outcome: outcome.as_ref(),
                errored: relayed.errored,
                params: &[],
            };
            self.wl_finish(cx, pending, l, &ran);
        }
        Ok(Step {
            errored: relayed.errored,
            status: outcome
                .map(|o| o.status)
                .or(relayed.status)
                .map(|s| s | txn_flags),
        })
    }

    /// A text `USE` of a system schema on 3306: `performance_schema` and
    /// `sys` become `USE information_schema` on the backend, as at login
    /// (`tenant_init_db`), with the name the client gave kept as the
    /// session's current database; `information_schema` is recorded so
    /// the two don't mix up. `None` for any other statement.
    fn use_system_schema(&mut self, text: &[u8], lex: sprig_sql::lex::LexOptions) -> Option<Bytes> {
        if self.persona != Persona::MySql84 {
            return None;
        }
        let head = text.trim_ascii_start();
        if !head
            .get(..3)
            .is_some_and(|w| w.eq_ignore_ascii_case(b"USE"))
        {
            return None;
        }
        let toks: Vec<sprig_sql::lex::Token> = sprig_sql::lex::lex(text, &lex)
            .ok()?
            .into_iter()
            .filter(|t| !t.kind.is_trivia())
            .collect();
        let n = toks.len() - usize::from(toks.last().is_some_and(|t| t.bytes(text) == b";"));
        if n != 2 || !toks[1].kind.is_ident_like() {
            return None;
        }
        let name =
            String::from_utf8_lossy(&sprig_sql::lex::ident_value(toks[1].bytes(text))).into_owned();
        let s = SystemSchema::parse(&name)?;
        let ts = self.tenant.as_deref_mut()?;
        ts.current = Some(s.as_str().to_owned());
        matches!(s, SystemSchema::PerformanceSchema | SystemSchema::Sys)
            .then(|| Bytes::from_static(b"USE information_schema"))
    }

    /// 39602 when `text` creates a procedure, function, trigger or event
    /// whose body writes a collection (MariaDB would run the
    /// write without the gateway's document path), resolved in the
    /// session's snapshot; both ports.
    fn stored_collection_write(
        &self,
        text: &[u8],
        lex: sprig_sql::lex::LexOptions,
    ) -> Option<SprigError> {
        let ts = self.tenant.as_deref()?;
        let cat = ts.catalog()?;
        let head = text.trim_ascii_start();
        let starts = |w: &[u8]| {
            head.get(..w.len())
                .is_some_and(|h| h.eq_ignore_ascii_case(w))
        };
        if !(starts(b"CREATE") || starts(b"ALTER")) {
            return None;
        }
        let targets = sprig_sql::compat::stored::write_targets(text, &lex);
        if targets.is_empty() {
            return None;
        }
        let current = self.current_logical();
        let lctn = ts.lower_case_table_names();
        let key = |n: &str| sprig_catalog::ddl::database_key(n, lctn);
        for (db, table) in targets {
            let Some(db) = db.or_else(|| current.clone()) else {
                continue;
            };
            let Some(row) = cat.database(&key(&db)) else {
                continue;
            };
            // Collections live in the doc module's state.
            let is_collection = cat
                .ext
                .get::<crate::mongo::catalog::DocState>(crate::mongo::catalog::MODULE)
                .is_some_and(|d| {
                    d.of(row.db_id.0).any(|m| {
                        if lctn {
                            m.table.eq_ignore_ascii_case(&table)
                        } else {
                            m.table == table
                        }
                    })
                });
            if is_collection {
                let e = sprig_sql::compat::stored::collection_write_error(
                    text,
                    &lex,
                    &format!("{db}.{table}"),
                );
                return Some(SprigError::standard(e.code, e.sqlstate, e.message));
            }
        }
        None
    }

    /// `USE` at login and `COM_INIT_DB` for a tenant session: the logical
    /// name's schema (1049 for a name the tenant doesn't have, after one
    /// writer reload); a system schema by its own name.
    pub(super) async fn tenant_init_db(&mut self, cx: &mut ExecCtx<'_>, name: &str) -> Result<()> {
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        if ts.principal.must_change_password {
            return Err(must_reset());
        }
        let cat = ts.refresh().await?;
        // A database a parent has just shared is
        // the child's before its first statement, as in `tenant_text`: a
        // client connecting with it as its default database, or sending
        // COM_INIT_DB first, got 1049 until a statement ran.
        Box::pin(self.inherit_adopt(cat)).await?;
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        let schema = if let Some(s) = SystemSchema::parse(name) {
            // On 3306 the gateway answers
            // `performance_schema` and `sys`, so `USE` of either succeeds
            // as on MySQL; the backend, where the tenant's account has no
            // rights there, sits in `information_schema` meanwhile.
            if self.persona == Persona::MySql84
                && matches!(s, SystemSchema::PerformanceSchema | SystemSchema::Sys)
            {
                "information_schema".to_owned()
            } else {
                s.as_str().to_owned()
            }
        } else {
            let lookup = |ts: &crate::tenant::session::TenantSession| {
                let key = if ts.lower_case_table_names() {
                    name.to_lowercase()
                } else {
                    name.to_owned()
                };
                ts.map()
                    .physical(&key, Purpose::Session)
                    .ok()
                    .and_then(|s| s.single())
            };
            if let Some(s) = lookup(ts) {
                s.to_string()
            } else {
                let again = ts.reload_after_miss().await?;
                match lookup(ts).filter(|_| again) {
                    Some(s) => s.to_string(),
                    None => {
                        return Err(scrub_typed(SprigError::from(NameError::UnknownDatabase(
                            name.to_owned(),
                        ))));
                    }
                }
            }
        };
        if SystemSchema::parse(name).is_none() && self.engine_database_named(name) {
            self.use_engine_database(name)?;
            return Ok(());
        }
        self.init_physical(cx, &schema).await?;
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.current = Some(name.to_owned());
        }
        Ok(())
    }

    /// The session is about to send MariaDB a statement: its tenant's
    /// backend accounts are made first if no session here needed them yet
    /// (`AuthzServices::ensure_needed`); a failure is logged, and the
    /// statement then fails on MariaDB as it would have.
    async fn backend_account_needed(&self) {
        let Some(ts) = self.tenant.as_deref() else {
            return;
        };
        let Some(cat) = ts.catalog().cloned() else {
            return;
        };
        let svc = Arc::clone(ts.services());
        let cluster = ts.principal.backend.cluster.clone();
        // No MariaDB cluster: no accounts to make (the statement is refused).
        if cluster.as_str() == crate::tenant::locator::ENGINE_ONLY_CLUSTER {
            return;
        }
        if let Err(e) = svc.authz.ensure_needed(&svc, &cat, &cluster).await {
            tracing::warn!(tenant = %ts.tenant, error = %e, "backend account not made before a statement for MariaDB");
        }
    }

    /// The session's current database becomes engine database `name`
    /// (`USE`, `COM_INIT_DB`, a login's database), with no word to
    /// MariaDB: 1044 unless the session has some privilege in it, as the
    /// servers check. MariaDB has no schema for it: a backend session
    /// already open keeps no default database.
    pub(super) fn use_engine_database(&mut self, name: &str) -> Result<()> {
        let Some(ts) = self.tenant.as_deref() else {
            return Err(SprigError::internal("no tenant"));
        };
        let Some(cat) = Self::session_catalog(ts) else {
            return Err(SprigError::internal("no catalog"));
        };
        let key = sprig_catalog::ddl::database_key(name, ts.lower_case_table_names());
        let p = crate::tenant::authz::privileges(ts, &cat);
        if !p.unrestricted() && !p.sees_database(&key, cat.database(&key).map(|d| d.db_id)) {
            return Err(sprig_auth::authz::account_sql::db_denied(
                &ts.principal.user,
                &ts.principal.host,
                name,
            ));
        }
        if let Some(bs) = self.bs.as_mut() {
            bs.vars_mut().schema = None;
        }
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.current = Some(name.to_owned());
        }
        // The engine path reads the current database again.
        self.eng.stale();
        Ok(())
    }

    /// `COM_STMT_PREPARE` for a tenant session (see the module docs).
    #[allow(clippy::too_many_lines)] // one branch per kind of answer
    pub(super) async fn tenant_prepare(
        &mut self,
        cx: &mut ExecCtx<'_>,
        sql: Bytes,
    ) -> Result<ExecSummary> {
        let (lex, ignore_space) = self.lex_opts();
        let charset = cx.proto.collation;
        let client_text = sql.clone();
        // AI functions run only in plain statements.
        super::ai_fn::refuse_prepared(&sql, lex)?;
        // So does RETRIEVE().
        super::retrieval::refuse_prepared(&sql, lex)?;
        // `MATCH ... AGAINST (?)` on a search
        // index is prepared for its metadata without the call, and run as
        // text with the bound values at each execute.
        if let Some(prep) = self.search_prepare_text(&sql).await? {
            let summary = Box::pin(self.tenant_prepare(cx, Bytes::from(prep))).await?;
            if let Some(meta) = &summary.prepared
                && let Ok(s) = self.stmts.get_mut(meta.stmt)
            {
                s.deferred = Some(sql);
                s.deferred_params = true;
                s.client = Some(client_text);
            }
            return Ok(summary);
        }
        // A publish into a stream: run as text at each execute, its
        // values written in, so every record is measured.
        if let Some(summary) = self.streams_prepare(&sql, charset) {
            return Ok(summary);
        }
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        let params = sprig_sql::lex::lex(&sql, &lex)
            .map(|t| t.iter().filter(|t| t.kind == TokenKind::Param).count())
            .unwrap_or(0);
        let deferred = |cols: Vec<ColumnDef>| -> Result<Option<Vec<ColumnDef>>> {
            if params > 0 {
                return Err(SprigError::new(
                    SprigCode::NameRewriteUnsupported,
                    "name rewrite unsupported: a prepared statement the gateway answers itself \
                     (DDL, settings, a local answer) can't take parameters",
                ));
            }
            Ok(Some(cols))
        };
        let sandbox = ts.principal.must_change_password;
        let mut keep: Option<Vec<ColumnDef>> = None;
        if password::parse(&sql, &lex, &ts.principal.user, &ts.principal.host).is_some() {
            keep = deferred(Vec::new())?;
        } else if let Some(parsed) = sprig_sql::account_stmt::parse(&sql, &lex) {
            // Run at execute time, as text.
            let cols = match parsed? {
                sprig_auth::authz::stmt::AccountStmt::ShowGrants { .. } => {
                    vec![crate::pipeline::text_column("Grants", charset)]
                }
                sprig_auth::authz::stmt::AccountStmt::ShowCreateUser { account } => {
                    let (n, h) = match &account {
                        sprig_auth::authz::stmt::UserSpec::Named(a) => {
                            (a.name.clone(), a.host.clone())
                        }
                        sprig_auth::authz::stmt::UserSpec::Current => {
                            (ts.principal.user.clone(), ts.principal.host.clone())
                        }
                    };
                    vec![crate::pipeline::text_column(
                        &format!("CREATE USER for {n}@{h}"),
                        charset,
                    )]
                }
                _ => Vec::new(),
            };
            keep = deferred(cols)?;
        } else if let Some(parsed) = sprig_sql::pin_stmt::parse(&sql, &lex) {
            // Run at execute time, as text.
            if sandbox {
                return Err(must_reset());
            }
            let cols = match parsed? {
                sprig_sql::pin_stmt::PinStmt::ShowAdvice => pins_sql::advice_columns(charset),
                sprig_sql::pin_stmt::PinStmt::ShowPins => pins_sql::pins_columns(charset),
                _ => Vec::new(),
            };
            keep = deferred(cols)?;
        } else if let Some(parsed) = sprig_sql::rls::stmt::parse(&sql, &lex) {
            // Run at execute time, as text.
            if sandbox {
                return Err(must_reset());
            }
            let cols = match parsed? {
                sprig_sql::rls::stmt::PolicyStmt::Show { .. } => [
                    "Database",
                    "Table",
                    "Policy",
                    "Mode",
                    "Commands",
                    "Roles",
                    "Using",
                    "With_check",
                    "Enabled",
                    "Forced",
                ]
                .iter()
                .map(|c| crate::pipeline::text_column(c, charset))
                .collect(),
                sprig_sql::rls::stmt::PolicyStmt::ShowCreate { .. } => vec![
                    crate::pipeline::text_column("Policy", charset),
                    crate::pipeline::text_column("Create Policy", charset),
                ],
                _ => Vec::new(),
            };
            keep = deferred(cols)?;
        } else if let Some(parsed) = settings_stmt::parse(&sql, &lex) {
            if sandbox {
                return Err(must_reset());
            }
            let cols = match parsed? {
                settings_stmt::SettingsStmt::Show { .. } => settings_sql::show_columns(charset),
                settings_stmt::SettingsStmt::Alter { .. } => Vec::new(),
            };
            keep = deferred(cols)?;
        } else if std::str::from_utf8(&sql).is_ok_and(|t| {
            sprig_graph::graph_table::mentions(t)
                && sprig_graph::graph_table::find(t).is_ok_and(|v| !v.is_empty())
        }) {
            // `GRAPH_TABLE` runs as text at execute time (its plan depends
            // on the graph's rows); its columns come with the result. With
            // `?`, the bound values are written in at each execute.
            if params > 0 {
                let n = u16::try_from(params).map_err(|_| {
                    SprigError::standard(
                        1390,
                        *b"HY000",
                        "Prepared statement contains too many placeholders",
                    )
                })?;
                let mut st = Stmt::deferred(sql, Vec::new());
                st.params = n;
                st.graph_params = true;
                let stmt = self.stmts.insert(st);
                metrics::gauge!("sprig_mysql_prepared_statements", "persona" => self.persona.as_str())
                    .increment(1.0);
                return Ok(ExecSummary {
                    status: None,
                    prepared: Some(PreparedMeta {
                        stmt,
                        params: (0..n)
                            .map(|_| crate::pipeline::text_column("?", charset))
                            .collect(),
                        columns: Vec::new(),
                        warnings: 0,
                    }),
                    db: None,
                });
            }
            keep = deferred(Vec::new())?;
        }
        if let Some(columns) = keep {
            return Ok(self.prepared_deferred(sql, columns));
        }
        let cat = ts.refresh().await?;
        // As `tenant_text`, the tables a parent
        // shares are the child's before the statement is prepared.
        Box::pin(self.inherit_adopt(cat)).await?;
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        // Prepared statements on typed tables come later.
        if let Some(e) = super::types::prepare_refusal(ts, &sql, lex) {
            return Err(e);
        }
        // And on inheritable objects.
        if let Some(e) = super::inherit::prepare_refusal(ts, &sql, lex) {
            return Err(e);
        }
        // 3306: the same text rewrites as for COM_QUERY.
        let sql = match sprig_sql::compat::mysql_text_rewrites(&sql, &lex, BACKEND_VERSION) {
            Some(t) => Bytes::from(t),
            None => sql,
        };
        let sql = match sprig_sql::compat::stored::rewrite(&sql, &lex) {
            None => sql,
            Some(Ok(t)) => Bytes::from(t),
            Some(Err(e)) => return Err(SprigError::standard(e.code, e.sqlstate, e.message)),
        };
        let sql = match self.ps_rewrite(cx, &sql) {
            None => sql,
            Some(r) => Bytes::from(r?),
        };
        // 3306: SRID 4326 as MySQL reads it.
        let sql = if self.persona == Persona::MySql84 {
            match sprig_sql::compat::geo::rewrite(&sql, &lex) {
                None => sql,
                Some(Ok(t)) => Bytes::from(t),
                Some(Err(e)) => return Err(SprigError::standard(e.code, e.sqlstate, e.message)),
            }
        } else {
            sql
        };
        // 3306: `WITH ROLLUP` with `ORDER BY` and `GROUPING()`.
        let sql = match (self.persona == Persona::MySql84)
            .then(|| {
                sprig_sql::compat::rollup::rewrite(
                    &sql,
                    sprig_sql::compat::rollup::DEFAULT_MAX_COLUMNS,
                )
            })
            .flatten()
        {
            Some(t) => Bytes::from(t),
            None => sql,
        };
        // 3306: MySQL checks ONLY_FULL_GROUP_BY when it prepares.
        if let Some(e) = self.group_check(cx, &sql, &lex).await? {
            return Err(e);
        }
        let sql = match (self.persona == Persona::MySql84)
            .then(|| sprig_sql::compat::funcs::rewrite_with(&sql, &lex, self.engine_only()))
            .flatten()
        {
            Some(t) => Bytes::from(t),
            None => sql,
        };
        // Both ports: user-level locks per tenant.
        let sql = match self.tenant.as_deref().and_then(|ts| {
            let p = sprig_sql::compat::locks::prefix(ts.tenant.0);
            sprig_sql::compat::locks::rewrite(&sql, &lex, &p)
        }) {
            Some(t) => Bytes::from(t),
            None => sql,
        };
        // Row-level security: every protected table's policies.
        let sql = match Box::pin(self.tenant_rls(cx, &sql, &lex)).await? {
            Some(t) => t,
            None => sql,
        };
        let current = self.current_logical();
        let Some(ts) = self.tenant.as_deref() else {
            return Err(SprigError::internal("no tenant"));
        };
        let map = ts.map();
        let client_host = ts.principal.client_ip.to_string();
        let names: &dyn NameMap = &*map;
        let mut rw = RewriteCtx::new(names, self.persona)
            .lex(lex)
            .current_db(current.as_deref())
            .account(AccountInfo {
                user: &ts.principal.user,
                account_host: &ts.principal.host,
                client_host: &client_host,
            })
            .backend_version(BACKEND_VERSION);
        rw.ignore_space = ignore_space;
        rw.lower_case_table_names = ts.lower_case_table_names();
        // The document engine's prepared statements name its
        // own columns, as its text statements do.
        rw.internal = ts.types.internal;
        let sessions = TenantSessions {
            table: &ts.services().sessions,
            tenant: ts.tenant,
            user: &ts.principal.user,
        };
        let dbs = crate::tenant::authz::DbVisibility::of(ts);
        let visible = |d: &sprig_sql::names::LogicalDb| dbs.allows(d);
        let pctx = PlanCtx::new(rw, &ts.services().columns)
            .vis(ts.visibility(self.persona))
            .sessions(&sessions)
            .visible(&visible)
            // Account columns mapped inside MariaDB.
            .stored_names(crate::tenant::stored_names::ready(&ts.principal.backend.cluster))
            .oracle(self.oracle_mode());
        let p = plan(&sql, &pctx)?;
        // An empty text: the servers' 1065 (PHP's mysqlnd tests check it).
        if p.statements.is_empty() {
            return Err(SprigError::standard(1065, *b"42000", "Query was empty"));
        }
        let [sp] = p.statements.as_slice() else {
            return Err(SprigError::standard(
                1064,
                *b"42000",
                "You have an error in your SQL syntax: a prepared statement holds one statement",
            ));
        };
        if sandbox && sp.info.kind != StmtKind::Set {
            return Err(must_reset());
        }
        if sp.info.kind == StmtKind::Account {
            return Err(account_refused());
        }
        crate::tenant::authz::check_session(
            ts,
            self.persona,
            sp,
            sql.get(sp.info.range.clone()).unwrap_or(&[]),
            &lex,
            current.as_deref(),
        )?;
        let recheck = crate::tenant::authz::Recheck::new(
            ts,
            sp.info.kind,
            sql.get(sp.info.range.clone()).unwrap_or(&[]),
            lex,
            current.as_deref(),
        );
        let ddl_here = sp.info.ddl.as_ref().is_some_and(DdlTarget::is_catalog)
            && !temp_candidates(sp.info.ddl.as_ref().unwrap_or(&DdlTarget::Truncate {
                name: DdlName::unqualified("", None),
            }))
            .iter()
            .any(|n| ts.is_temp(n.db.as_deref(), &n.name));
        if ddl_here {
            let cols = deferred(Vec::new())?.unwrap_or_default();
            return Ok(self.prepared_deferred(sql, cols));
        }
        if sp.info.ddl.is_none() && is_ddl_kind(sp.info.kind) && !sp.info.nested_ddl {
            return Err(ddl_unsupported());
        }
        let (rewritten, mut mapper) = match &sp.action {
            Action::Forward { sql, mapper } => (Bytes::from(sql.clone()), mapper.clone()),
            Action::Local(ans) => {
                let mut ans = ans.clone();
                ans.set_text_charset(charset);
                let cols = deferred(ans.columns)?.unwrap_or_default();
                return Ok(self.prepared_deferred(sql, cols));
            }
            Action::CreateLike { .. } => {
                let cols = deferred(Vec::new())?.unwrap_or_default();
                return Ok(self.prepared_deferred(sql, cols));
            }
        };
        // An engine database's statement: planned once, here.
        if let Some(summary) =
            Box::pin(self.engine_prepare(cx, &rewritten, &sql, &client_text, recheck.clone()))
                .await?
        {
            return Ok(summary);
        }
        self.tenant_bs(cx);
        self.backend_account_needed().await;
        let mut summary = self.prepare(cx, rewritten).await?;
        let accounts = Accounts(self.tenant.as_deref().and_then(|t| t.auth()));
        let octx = OutputCtx::new(&*map).accounts(&accounts);
        if let Some(meta) = summary.prepared.as_mut() {
            mapper.column_defs(&mut meta.columns, &octx);
            let mut params = meta.params.clone();
            for c in &mut params {
                sprig_sql::names::map_column_def(c, &octx);
            }
            meta.params = params;
            if let Ok(s) = self.stmts.get_mut(meta.stmt) {
                s.mapper = Some(mapper);
                s.columns.clone_from(&meta.columns);
                s.logical = Some(sql.clone());
                s.recheck = recheck;
                s.client = Some(client_text);
            }
            // 3306: MySQL's integer result types.
            if self.persona == Persona::MySql84 {
                super::compat_sink::prepared_columns(&sql, lex, &mut meta.columns);
            }
        }
        Ok(summary)
    }

    /// A prepared statement kept as text, answered at execute time.
    pub(super) fn prepared_deferred(&mut self, sql: Bytes, columns: Vec<ColumnDef>) -> ExecSummary {
        let st = Stmt::deferred(sql, columns.clone());
        let stmt = self.stmts.insert(st);
        metrics::gauge!("sprig_mysql_prepared_statements", "persona" => self.persona.as_str())
            .increment(1.0);
        ExecSummary {
            status: None,
            prepared: Some(PreparedMeta {
                stmt,
                params: Vec::new(),
                columns,
                warnings: 0,
            }),
            db: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn noop_flushes_are_recognized() {
        let lex = LexOptions::mysql84();
        assert!(noop_flush(b"FLUSH TABLES", lex));
        assert!(noop_flush(b"flush privileges;", lex));
        assert!(noop_flush(b"FLUSH LOCAL TABLES", lex));
        assert!(!noop_flush(b"FLUSH TABLES WITH READ LOCK", lex));
        assert!(!noop_flush(b"FLUSH TABLES t1", lex));
        assert!(!noop_flush(b"FLUSH LOGS", lex));
        assert!(!noop_flush(b"FLUSH TABLES; DROP TABLE t", lex));
    }

    #[test]
    fn mysql_only_variables_are_recognized() {
        let lex = LexOptions::mysql84();
        assert!(mysql_only_set(
            b"/*!80000 SET SESSION information_schema_stats_expiry=0 */",
            lex
        ));
        assert!(mysql_only_set(
            b"SET @@information_schema_stats_expiry = 86400",
            lex
        ));
        assert!(!mysql_only_set(
            b"SET SESSION information_schema_stats_expiry=0, autocommit=1",
            lex
        ));
        assert!(!mysql_only_set(b"SET autocommit = 0", lex));
    }

    #[test]
    fn definers_become_the_running_account() {
        let d = |s: &str| {
            String::from_utf8(definer_as_current_user(s.as_bytes(), LexOptions::mariadb())).unwrap()
        };
        assert_eq!(
            d("CREATE DEFINER=`app`@`%` PROCEDURE p() SELECT 1"),
            "CREATE DEFINER=CURRENT_USER PROCEDURE p() SELECT 1"
        );
        assert_eq!(
            d(
                "/*!50001 CREATE ALGORITHM=UNDEFINED */ /*!50013 DEFINER='app'@'%' SQL SECURITY DEFINER */ /*!50001 VIEW v AS SELECT 1 */"
            ),
            "/*!50001 CREATE ALGORITHM=UNDEFINED */ /*!50013 DEFINER=CURRENT_USER SQL SECURITY DEFINER */ /*!50001 VIEW v AS SELECT 1 */"
        );
        assert_eq!(
            d("CREATE DEFINER = CURRENT_USER() VIEW v AS SELECT 1"),
            "CREATE DEFINER=CURRENT_USER VIEW v AS SELECT 1"
        );
        assert_eq!(
            d("CREATE VIEW v AS SELECT 'DEFINER=x'"),
            "CREATE VIEW v AS SELECT 'DEFINER=x'"
        );
    }

    #[test]
    fn literals_name_columns_as_mariadb_does() {
        assert_eq!(literal_name("'app@%'"), "app@%");
        assert_eq!(literal_name("'it''s'"), "it's");
        assert_eq!(literal_name("NULL"), "NULL");
    }
}
