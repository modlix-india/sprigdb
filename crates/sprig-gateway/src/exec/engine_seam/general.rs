//! The seam's part for general `SELECT`s on engine tables
//! ([`crate::engine::general`]): the statements the single-table binder
//! doesn't take, checked here and run through the planner.
//!
//! ```text
//! text:     engine_bind → Bound::General → general_text
//! prepare:  engine_bind → Bound::General → general_prepare (described, not run)
//! execute:  engine_execute sees the prepared record's statement → general_execute
//!
//! every path, before a row is read:
//!   general_checks:
//!     row-level security   each table whose policies bind the session must be
//!                          one the statement's rewrite covered, else refused
//!     privileges           SELECT on each table, or on every column of it the
//!                          statement may read (1143); none at all: 1142
//!   a prepared statement is bound and checked again from the client's text
//!   when the catalog or the session's privileges changed since
//! ```

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use sprig_auth::authz::account_sql::table_denied;
use sprig_auth::authz::{Action, CompiledPrivileges, SessionGrants, Target};
use sprig_catalog::TenantCatalog;
use sprig_catalog::ddl::database_key;
use sprig_common::ids::DbId;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::command::{ExecuteParams, ParamValue, StmtExecute};
use sprig_proto_mysql::{Caps, StatusFlags};

use super::{EnginePrepared, SessVars, diag};
use crate::engine::general::results::{self, Layout};
use crate::engine::general::{AnswerStream, General, Rows, RunArgs};
use crate::engine::meta;
use crate::engine::row::Datum;
use crate::engine::session::{Start, XaPhase};
use crate::engine::{self, catalog, expr, not_on_engine};
use crate::exec::PassSession;
use crate::exec::capture::Ran;
use crate::exec::capture::StmtOutcome;
use crate::exec::stmt::Stmt;
use crate::exec::tenant::Step;
use crate::pipeline::{
    EndOfRows, ExecCtx, ExecSummary, PreparedMeta, ResultSink, RowFormat, RowValues, StmtRef,
};
use crate::session::classify::StmtInfo;

/// 1615: the statement is prepared again from the client's text.
fn needs_reprepare() -> SprigError {
    SprigError::standard(
        1615,
        *b"HY000",
        "Prepared statement needs to be re-prepared",
    )
}

/// Whether `g`'s tables are still the ones `cat` holds.
fn current(cat: &TenantCatalog, g: &General) -> bool {
    // A share read in process is planned again each time: the parent's
    // definitions and the share's query aren't in `cat`.
    if !g.views.foreign.is_empty() {
        return false;
    }
    // A statement without a table or sequence (`SELECT HEX(?)`) reads
    // nothing a catalog change moves.
    if cat.version == g.catalog_version || (g.tables.is_empty() && g.sequences.is_empty()) {
        return true;
    }
    let Some(eng) = catalog::of(cat) else {
        return false;
    };
    g.tables.iter().all(|t| {
        // A MongoDB collection or a stream is found by name again at each
        // run.
        t.coll.is_some()
            || t.stream.is_some()
            || matches!(
                eng.tables.get(&t.def.object).map(AsRef::as_ref),
                Some(Ok(d)) if d.version == t.def.version && d.indexes.len() == t.def.indexes.len()
            )
    })
}

impl PassSession {
    /// What must hold before a general `SELECT` reads a row: every table
    /// whose row-level security binds the session is covered by the
    /// statement's rewrite (`covered`: the tables the rewrite of this
    /// statement covered), and the session may read every table, and
    /// every column the statement may read. Returns the privileges checked.
    ///
    /// # Errors
    /// 1142, 1143; `ER_SPRIG_NOT_ON_ENGINE` for a protected table the
    /// rewrite didn't cover.
    pub(super) fn general_checks(
        &self,
        cat: &TenantCatalog,
        g: &General,
    ) -> Result<Option<Arc<dyn SessionGrants>>> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        let p = crate::tenant::authz::privileges(ts, cat);
        // Row-level security. The rewrite put each bound table's predicate
        // into the text and listed the table; a bound table that isn't
        // listed would be read unfiltered.
        let mut bound: Vec<sprig_common::ids::ObjectId> = Vec::new();
        if let Some(rls) = p.row_policies() {
            bound.extend(
                g.tables
                    .iter()
                    .filter(|t| t.tenant.is_none())
                    .map(|t| t.def.object)
                    .filter(|o| rls.tables.contains_key(o)),
            );
            for t in g.tables.iter().filter(|t| t.tenant.is_none()) {
                if rls.tables.contains_key(&t.def.object) && !ts.rls.covered.contains(&t.def.object)
                {
                    return Err(not_on_engine(&format!(
                        "a statement that reads table '{}', whose rows are filtered for this \
                         session, in a way its row-level security can't be applied to",
                        t.def.name
                    )));
                }
            }
        }
        if p.unrestricted() {
            return Ok(Some(p));
        }
        let Some(cp) = p.as_any().downcast_ref::<CompiledPrivileges>() else {
            // Another authorizer: its check of each table already ran; the
            // exact column rules are the built-in model's.
            return Ok(Some(p));
        };
        let client_host = ts.principal.client_ip.to_string();
        self.view_definer_checks(cat, g)?;
        for t in &g.tables {
            // A table only a view's definer reads is checked as that
            // definer (above); a parent's table, read through a share,
            // is the share's to allow.
            if t.tenant.is_some() || !g.views.invoker_reads(t.def.db, &t.def.name) {
                continue;
            }
            // A chunk table: checked on its source by the retrieval code.
            if ts.types.internal && sprig_ai::retrieval::is_chunk_table(&t.def.name) {
                continue;
            }
            let db_key = database_key(&t.db_name, ts.lower_case_table_names());
            // A stream: `SELECT` on it by name, or on its database; a
            // key-value namespace's relation also on its catalog object
            // (`engine::kvcat`).
            if t.stream.is_some() {
                if stream_readable(cp, &db_key, &t.def, ts.lower_case_table_names()) {
                    continue;
                }
                return Err(table_denied(
                    self.persona,
                    Action::Select.command(),
                    &ts.principal.user,
                    &client_host,
                    &t.db_name,
                    &t.def.name,
                ));
            }
            let target = Target::Object {
                db_key: &db_key,
                db: t.def.db,
                object: t.def.object,
            };
            if cp.actions_on(target).has(Action::Select) {
                continue;
            }
            let may = |c: usize| {
                cp.columns
                    .get(&(t.def.object, t.def.columns[c].name.to_lowercase()))
                    .is_some_and(|a| a.has(Action::Select))
            };
            // No privilege on the table at all: the table is denied, as
            // the servers deny it before they look at columns.
            let first_missing = t.order.iter().copied().find(|c| !may(*c));
            // No privilege on the table at all, a `*` over a column the
            // session may not read (the servers deny the table then), or a
            // table whose rows the session's row-level security filters:
            // its predicate's columns are in the text but aren't the
            // client's to be told about, so the table is denied as a whole.
            // Read only through an invoker's view: the servers name the view.
            let through = g.views.only_through(t.def.db, &t.def.name);
            if through.is_some() && first_missing.is_some() {
                let (db, view) = through.unwrap_or_default();
                return Err(crate::engine::view::errors::invalid(&db, &view));
            }
            if !(0..t.def.columns.len()).any(may)
                || first_missing.is_some_and(|c| t.starred[c] || bound.contains(&t.def.object))
            {
                return Err(table_denied(
                    self.persona,
                    Action::Select.command(),
                    &ts.principal.user,
                    &client_host,
                    &t.db_name,
                    &t.def.name,
                ));
            }
            if let Some(c) = first_missing {
                return Err(SprigError::standard(
                    1143,
                    *b"42000",
                    format!(
                        "{} command denied to user '{}'@'{}' for column '{}' in table '{}'",
                        Action::Select.command(),
                        ts.principal.user,
                        client_host,
                        t.def.columns[c].name,
                        t.def.name
                    ),
                ));
            }
        }
        Ok(Some(p))
    }

    /// The views of `g` that run with their definer's rights
    /// (`SQL SECURITY DEFINER`): the definer must exist and may read
    /// every table and view their selects name, as the servers check
    /// when they open the view.
    ///
    /// # Errors
    /// 1449 for a definer that doesn't exist; 1356 for one without the
    /// rights.
    fn view_definer_checks(&self, cat: &TenantCatalog, g: &General) -> Result<()> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(());
        };
        let Some(eng) = catalog::of(cat) else {
            return Ok(());
        };
        let lctn = ts.lower_case_table_names();
        let mut seen: Vec<(String, String)> = Vec::new();
        for (i, u) in g.views.uses.iter().enumerate() {
            let Some(j) = g.views.principal(i) else {
                continue;
            };
            let definer = &g.views.uses[j].view.definer;
            let owner = &g.views.uses[j];
            let uid = sprig_auth::TenantAuth::of(cat).and_then(|auth| {
                auth.accounts(&definer.0)
                    .iter()
                    .find(|a| a.row.host.eq_ignore_ascii_case(&definer.1))
                    .map(|a| a.row.user_id)
            });
            let Some(uid) = uid else {
                // The tenant's own administrator account (no user row)
                // may read everything.
                if definer.0 == ts.principal.user && ts.principal.user_id.is_none() {
                    continue;
                }
                return Err(SprigError::standard(
                    1449,
                    *b"HY000",
                    format!(
                        "The user specified as a definer ('{}'@'{}') does not exist",
                        definer.0, definer.1
                    ),
                ));
            };
            if seen.contains(definer) && u.tables.is_empty() {
                continue;
            }
            seen.push(definer.clone());
            let p = crate::tenant::authz::grants_of(ts.services(), cat, Some(uid));
            if p.unrestricted() {
                continue;
            }
            let Some(cp) = p.as_any().downcast_ref::<CompiledPrivileges>() else {
                continue;
            };
            for (db, name) in &u.tables {
                let object = match eng.table(*db, name, lctn).map(AsRef::as_ref) {
                    Some(Ok(d)) => d.object,
                    _ => match eng.view(*db, name, lctn).map(AsRef::as_ref) {
                        Some(Ok(v)) => v.object,
                        _ => continue,
                    },
                };
                let db_name = cat
                    .databases
                    .get(*db)
                    .map_or_else(String::new, |d| d.name.clone());
                let db_key = database_key(&db_name, lctn);
                let target = Target::Object {
                    db_key: &db_key,
                    db: *db,
                    object,
                };
                let any_column = cp
                    .columns
                    .iter()
                    .any(|((o, _), a)| *o == object && a.has(Action::Select));
                if !cp.actions_on(target).has(Action::Select) && !any_column {
                    return Err(crate::engine::view::errors::invalid(
                        &owner.db_name,
                        &owner.view.name,
                    ));
                }
            }
        }
        Ok(())
    }

    /// Runs `g`: as a statement of the session's engine transaction
    /// (opened now when `autocommit` is off), or in its own.
    pub(super) async fn general_run(
        &mut self,
        tenant: u64,
        g: &General,
        params: &[Datum],
        sv: &SessVars,
        stop: std::sync::Arc<crate::session::SessionHandle>,
    ) -> Result<Rows> {
        self.general_run_answering(tenant, g, params, sv, stop, None)
            .await
    }

    /// [`Self::general_run`], its answer sent through `answer` once the
    /// statement reads past its first stretch (SE1259).
    async fn general_run_answering(
        &mut self,
        tenant: u64,
        g: &General,
        params: &[Datum],
        sv: &SessVars,
        stop: std::sync::Arc<crate::session::SessionHandle>,
        answer: Option<&mut (dyn AnswerStream + Send)>,
    ) -> Result<Rows> {
        let e = engine::engine()?;
        // An XA branch takes statements only while it is active; one that
        // reads no table (`SELECT 1`) runs, as on both servers.
        if let Some(ph) = self.eng.txn.xa_phase()
            && ph != XaPhase::Active
            && !g.tables.is_empty()
        {
            return Err(Self::xa_refusal(ph, sv.mysql));
        }
        // The session's statement time limit: storage checks it as the
        // statement reads.
        let timed_out: fn() -> SprigError = if sv.mysql {
            sprig_engine::txn::errors::statement_timeout_mysql
        } else {
            sprig_engine::txn::errors::statement_timeout_mariadb
        };
        let a = RunArgs {
            tenant,
            params,
            seed: &sv.general,
            deadline: sv.time_limit.map(|d| (Instant::now() + d, timed_out)),
            stop: Some(stop),
        };
        if !self.eng.txn.is_open() {
            if !sv.autocommit_off {
                return e
                    .general_run_answering(g, &a, sv.opts, sv.env, answer)
                    .await;
            }
            // `autocommit = 0`: the statement opens the transaction.
            self.eng
                .txn
                .begin(e, sv.opts, sv.read_only, Start::default())?;
        }
        // The session's `sql_mode` and time zone as they are now. The
        // statement itself starts in `general_run_in`: starting it here
        // too marked the previous statement as still running, and the
        // second start undid that statement's writes.
        if let Some(tx) = self.eng.txn.open_tx() {
            tx.set_env(sv.env);
        }
        let r = match answer {
            Some(ans) => e.general_answer_in(g, &a, &mut self.eng.txn, ans).await,
            None => e.general_run_in(g, &a, &mut self.eng.txn).await,
        };
        self.eng.txn.statement_done();
        r
    }

    /// Sends a general `SELECT`'s rows.
    async fn general_answer(
        &mut self,
        g: &General,
        rows: &Rows,
        format: RowFormat,
        status: StatusFlags,
        sv: &SessVars,
        out: &mut dyn ResultSink,
    ) -> Result<()> {
        // The statement's conditions become the diagnostics area; one
        // that read no table and raised nothing leaves it as the
        // statement's kind says (`diag`).
        if rows.warnings > 0 || !g.tables.is_empty() {
            let (area, extra) = diag::kept(
                rows.conds
                    .iter()
                    .map(|w| diag::warning(w.level.name(), w.code, w.message.clone())),
            );
            let beyond = usize::from(rows.warnings).saturating_sub(area.len());
            self.diag_set(area, extra.max(beyond));
        }
        self.eng.calc_found = rows.found;
        let mut s = status;
        if rows.no_index || results::set_operation_scans(&g.stmt) {
            s |= StatusFlags::NO_INDEX_USED;
        }
        // Streamed: the columns and the rows went as the plan found them.
        if rows.streamed.is_some() {
            return out
                .end_rows(EndOfRows {
                    status: s,
                    warnings: rows.warnings,
                })
                .await;
        }
        let Layout { shapes, defs } = results::layout(g, &rows.columns, sv.results);
        match format {
            RowFormat::Binary => {
                // Every value is made before anything is sent: one that
                // doesn't fit its column's announced type fails the
                // statement instead of breaking the row stream.
                let mut all = Vec::with_capacity(rows.rows.len());
                for r in &rows.rows {
                    let mut vals = Vec::with_capacity(defs.len());
                    for ((v, shape), def) in r.iter().zip(&shapes).zip(&defs) {
                        vals.push(results::binary(g, shape, def, v, &sv.env, sv.results)?);
                    }
                    all.push(vals);
                }
                out.begin_rows(&defs, format).await?;
                for vals in &all {
                    out.row(RowValues::Binary(vals)).await?;
                }
            }
            RowFormat::Text => {
                out.begin_rows(&defs, format).await?;
                let mut texts: Vec<Option<Bytes>> = Vec::with_capacity(defs.len());
                for r in &rows.rows {
                    texts.clear();
                    texts.extend(
                        r.iter()
                            .zip(&shapes)
                            .map(|(v, shape)| results::text(g, shape, v, &sv.env, sv.results)),
                    );
                    let refs: Vec<Option<&[u8]>> = texts.iter().map(|t| t.as_deref()).collect();
                    out.row(RowValues::Text(&refs)).await?;
                }
            }
        }
        out.end_rows(EndOfRows {
            status: s,
            warnings: rows.warnings,
        })
        .await
    }

    /// The outcome workload capture records.
    fn general_outcome(rows: &Rows, status: StatusFlags) -> StmtOutcome {
        StmtOutcome {
            status,
            affected_rows: 0,
            rows: rows.streamed.unwrap_or(rows.rows.len() as u64),
            examined: Some(rows.examined),
        }
    }

    /// The text-protocol path of a general `SELECT`: checked, run,
    /// answered (or refused with its error).
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn general_text(
        &mut self,
        cx: &mut ExecCtx<'_>,
        cat: &Arc<TenantCatalog>,
        current_db: Option<DbId>,
        g: General,
        sql: &Bytes,
        logical: Option<&[u8]>,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        if let Err(e) = self.general_checks(cat, &g) {
            return self.fail(out, &e).await;
        }
        let sv = self.engine_vars(cx);
        let pending = logical.and_then(|l| self.wl_start(l));
        // A text answer streams once it is long (SE1259); a binary one is
        // made whole first (a value that doesn't fit its column's type
        // fails the statement before anything is sent).
        let mut text = (format == RowFormat::Text).then(|| TextAnswer {
            g: &g,
            sv: &sv,
            out: &mut *out,
            shapes: Vec::new(),
            started: false,
        });
        let r = self
            .general_run_answering(
                cat.tenant.0,
                &g,
                &[],
                &sv,
                std::sync::Arc::clone(cx.session.handle()),
                text.as_mut().map(|t| t as &mut (dyn AnswerStream + Send)),
            )
            .await;
        let streamed = text.is_some_and(|t| t.started);
        let mut status = self.engine_status(&sv);
        if more {
            status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        match r {
            Ok(rows) => {
                self.general_answer(&g, &rows, format, status, &sv, out)
                    .await?;
                if let Some(l) = logical {
                    let oc = Self::general_outcome(&rows, status);
                    let ran = Ran {
                        outcome: Some(&oc),
                        errored: false,
                        params: &[],
                    };
                    self.wl_finish(cx, pending, l, &ran);
                }
                Ok(Step {
                    errored: false,
                    status: Some(status),
                })
            }
            Err(e) => {
                if let Some(l) = logical {
                    let ran = Ran {
                        errored: true,
                        ..Ran::default()
                    };
                    self.wl_finish(cx, pending, l, &ran);
                }
                // A table's definition changed while the statement waited
                // for the change: outside a transaction it is read again
                // against the new catalog and run once more.
                if e.protocol().mysql_errno == 1412
                    && !streamed
                    && !self.eng.retrying
                    && !self.eng.txn.is_open()
                    && let Some(t) = g.tables.first()
                    && let Some(newer) =
                        self.engine_newer_catalog(t.def.object, t.def.version).await
                {
                    self.eng.retrying = true;
                    let r =
                        Box::pin(self.engine_text_in(
                            cx, &newer, current_db, sql, logical, more, format, out,
                        ))
                        .await;
                    self.eng.retrying = false;
                    return r.map(|s| {
                        s.unwrap_or(Step {
                            errored: true,
                            status: Some(status),
                        })
                    });
                }
                let mut step = self.fail(out, &e).await?;
                // The transaction's state after the error.
                step.status = Some(status);
                Ok(step)
            }
        }
    }

    /// The prepare path of a general `SELECT`: checked and described; it
    /// is planned at each execute, with that execute's parameter values.
    /// (`async` like the seam's other prepare paths it sits beside.)
    #[allow(clippy::too_many_arguments, clippy::unused_async)]
    pub(super) async fn general_prepare(
        &mut self,
        cx: &mut ExecCtx<'_>,
        cat: &Arc<TenantCatalog>,
        g: General,
        rewritten: &Bytes,
        logical: &Bytes,
        client: &Bytes,
        recheck: Option<crate::tenant::authz::Recheck>,
    ) -> Result<ExecSummary> {
        let checked = self.general_checks(cat, &g)?;
        let sv = self.engine_vars(cx);
        let described = engine::Engine::general_describe(&g, &sv.general)?;
        let Layout { defs, .. } = results::layout(&g, &described, sv.results);
        let params = u16::try_from(g.params).map_err(|_| {
            SprigError::standard(
                1390,
                *b"HY000",
                "Prepared statement contains too many placeholders",
            )
        })?;
        // A statement without a table (`SELECT HEX(?)`) needs no stand-in.
        let plan = g.placeholder().map(Arc::new);
        let persona = self.persona;
        // MySQL types each `?` from its context.
        let param_types = if persona == sprig_proto_mysql::Persona::MySql84 {
            let named: Vec<engine::paramtype::Named<'_>> = g
                .tables
                .iter()
                .map(|t| engine::paramtype::Named {
                    aliases: &t.aliases,
                    def: &t.def,
                })
                .collect();
            engine::paramtype::infer(&g.stmt, &named)
        } else {
            Vec::new()
        };
        let mut st = Stmt::engine(
            rewritten.clone(),
            StmtInfo::classify(rewritten),
            params,
            defs.clone(),
        );
        st.logical = Some(logical.clone());
        st.recheck = recheck;
        st.client = Some(client.clone());
        st.engine = Some(Box::new(EnginePrepared {
            plan,
            columns: defs.clone().into(),
            results: sv.results,
            checked,
            general: Some(Arc::new(g)),
            temp_gen: self.eng.temps.generation(),
        }));
        let stmt = self.stmts.insert(st);
        metrics::gauge!("sprig_mysql_prepared_statements", "persona" => self.persona.as_str())
            .increment(1.0);
        Ok(ExecSummary {
            status: None,
            prepared: Some(PreparedMeta {
                stmt,
                params: (0..usize::from(params))
                    .map(|i| {
                        meta::param_def(persona, param_types.get(i).copied().flatten(), sv.results)
                    })
                    .collect(),
                columns: defs,
                warnings: 0,
            }),
            db: None,
        })
    }

    /// The execute path of a prepared general `SELECT`.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(super) async fn general_execute(
        &mut self,
        cx: &mut ExecCtx<'_>,
        stmt: StmtRef,
        g: Arc<General>,
        recheck: Option<crate::tenant::authz::Recheck>,
        logical: Option<Bytes>,
        raw: &StmtExecute,
        params: &ExecuteParams,
        out: &mut dyn ResultSink,
    ) -> Result<Option<ExecSummary>> {
        let persona = self.persona;
        // Privileges, as the general execute checks them.
        if let Some(rc) = &recheck
            && let Some(ts) = self.tenant.as_deref_mut()
        {
            ts.refresh().await?;
            match crate::tenant::authz::recheck(ts, persona, rc) {
                Err(e) if e.protocol().mysql_errno == 1615 => {
                    if !Box::pin(self.reprepare_engine(cx, stmt)).await? {
                        return Err(e);
                    }
                    return Box::pin(self.engine_execute(cx, stmt, raw, params, out)).await;
                }
                r => r?,
            }
        }
        // A statement without a table runs on a tenant without engine
        // databases too (SE1021).
        let cat = match self.engine_cat() {
            Some(c) => c,
            None if g.tables.is_empty() => match self.tenant.as_deref().and_then(|t| t.catalog()) {
                Some(c) => self.eng.temps.overlay(c),
                None => return Err(not_on_engine("the database is no longer on the engine")),
            },
            None => return Err(not_on_engine("the database is no longer on the engine")),
        };
        // A table changed, or the session's privileges did (and with them,
        // perhaps, the row-level security predicates in the text): the
        // statement is bound and checked again from the client's text.
        let checked = {
            let s = self.stmts.get_mut(stmt)?;
            s.engine.as_ref().and_then(|e| e.checked.clone())
        };
        let now = self
            .tenant
            .as_deref()
            .map(|ts| crate::tenant::authz::privileges(ts, &cat));
        let same_privileges = match (&now, &checked) {
            // The same compiled privileges; or everything allowed then and
            // now (an internal principal's are made anew at each call).
            (Some(a), Some(b)) => Arc::ptr_eq(a, b) || (a.unrestricted() && b.unrestricted()),
            (None, None) => true,
            _ => false,
        };
        let same_temps = self.engine_temp_gen_of(stmt) == Some(self.eng.temps.generation());
        if !same_privileges || !same_temps || !current(&cat, &g) {
            if !Box::pin(self.reprepare_engine(cx, stmt)).await? {
                return Err(needs_reprepare());
            }
            return Box::pin(self.engine_execute(cx, stmt, raw, params, out)).await;
        }
        // Parameters, long data folded in.
        let mut vals: Vec<Datum> = Vec::with_capacity(g.params);
        {
            let s = self.stmts.get_mut(stmt)?;
            for (i, p) in params
                .params
                .iter()
                .filter(|p| p.name.is_empty())
                .enumerate()
            {
                vals.push(match &p.value {
                    ParamValue::Value(v) => expr::param_datum(v)?,
                    ParamValue::LongData => {
                        let k = u16::try_from(i).unwrap_or(u16::MAX);
                        Datum::Str(
                            s.long_data
                                .remove(&k)
                                .map(bytes::BytesMut::freeze)
                                .unwrap_or_default(),
                        )
                    }
                });
            }
            s.clear_long_data();
        }
        let sv = self.engine_vars(cx);
        let pending = match &logical {
            Some(l) => self.wl_start_stmt_known(stmt, l, sv.current.as_deref(), sv.lex),
            None => None,
        };
        // A long binary answer streams as a text one does (SE1372): each
        // batch's values are made before any of them is sent, so a value
        // that doesn't fit its column's announced type stops the answer
        // between rows, with the error.
        let mut bin = BinaryAnswer {
            g: &g,
            sv: &sv,
            out: &mut *out,
            shapes: Vec::new(),
            defs: Vec::new(),
            started: false,
        };
        let r = self
            .general_run_answering(
                cat.tenant.0,
                &g,
                &vals,
                &sv,
                std::sync::Arc::clone(cx.session.handle()),
                Some(&mut bin as &mut (dyn AnswerStream + Send)),
            )
            .await;
        let streamed = bin.started;
        // Once per statement, after it: the engine may have ended the
        // transaction.
        let status = self.engine_status(&sv);
        let answered = if std::mem::take(&mut self.eng.metadata_changed) {
            status | StatusFlags::METADATA_CHANGED
        } else {
            status
        };
        let _ = cx.proto.has(Caps::FOUND_ROWS);
        match r {
            Ok(rows) => {
                self.general_answer(&g, &rows, RowFormat::Binary, answered, &sv, out)
                    .await?;
                if let Some(l) = &logical {
                    let oc = Self::general_outcome(&rows, status);
                    let ran = Ran {
                        outcome: Some(&oc),
                        errored: false,
                        params: &[],
                    };
                    self.wl_finish(cx, pending, l, &ran);
                }
            }
            Err(e) => {
                if let Some(l) = &logical {
                    let ran = Ran {
                        errored: true,
                        ..Ran::default()
                    };
                    self.wl_finish(cx, pending, l, &ran);
                }
                if e.protocol().mysql_errno == 1412
                    && !streamed
                    && !self.eng.retrying
                    && !self.eng.txn.is_open()
                    && let Some(t) = g.tables.first()
                    && self
                        .engine_newer_catalog(t.def.object, t.def.version)
                        .await
                        .is_some()
                {
                    self.eng.retrying = true;
                    let r = Box::pin(self.engine_execute(cx, stmt, raw, params, out)).await;
                    self.eng.retrying = false;
                    return r;
                }
                self.fail(out, &e).await?;
            }
        }
        Ok(Some(ExecSummary {
            status: Some(status),
            prepared: None,
            db: None,
        }))
    }
}

/// Whether `cp` may read stream `def` of the database keyed `db_key`:
/// `SELECT` on it by name, or on the database; a key-value namespace's or
/// Redis database's relation also on its catalog object (`engine::kvcat`;
/// their ids only, so a stream's id never matches another object's grant).
fn stream_readable(
    cp: &CompiledPrivileges,
    db_key: &str,
    def: &crate::engine::table::TableDef,
    lctn: bool,
) -> bool {
    if crate::engine::kvcat::is_kv_relation(def.object)
        && cp
            .actions_on(Target::Object {
                db_key,
                db: def.db,
                object: def.object,
            })
            .has(Action::Select)
    {
        return true;
    }
    let name = &def.name;
    let name_key =
        sprig_catalog::ddl::object_key(sprig_catalog::store::ObjectKind::Table, name, lctn);
    cp.actions_on(Target::Named {
        db_key,
        name_key: &name_key,
    })
    .has(Action::Select)
        || cp
            .actions_on(Target::Database { db_key })
            .has(Action::Select)
}

/// A text-protocol answer sent as the plan finds its rows (SE1259): the
/// column definitions once planned, then the rows a batch at a time. It
/// runs on the plan's thread, off the runtime's worker, and waits there
/// for the client (`block_on`): a client that reads slowly holds the plan
/// back, as a slow reader holds back a server sending a result.
struct TextAnswer<'a> {
    g: &'a General,
    sv: &'a SessVars,
    out: &'a mut dyn ResultSink,
    shapes: Vec<results::Shape>,
    /// The column definitions went: whatever follows is this answer's.
    started: bool,
}

impl AnswerStream for TextAnswer<'_> {
    fn begin(&mut self, columns: &[sprig_plan::Column]) -> Result<()> {
        let Layout { shapes, defs } = results::layout(self.g, columns, self.sv.results);
        self.shapes = shapes;
        self.started = true;
        let out = &mut *self.out;
        tokio::runtime::Handle::current().block_on(out.begin_rows(&defs, RowFormat::Text))
    }

    fn rows(&mut self, rows: &[Vec<Datum>]) -> Result<()> {
        let (g, sv, shapes) = (self.g, self.sv, &self.shapes);
        let out = &mut *self.out;
        tokio::runtime::Handle::current().block_on(async move {
            let mut texts: Vec<Option<Bytes>> = Vec::with_capacity(shapes.len());
            for r in rows {
                texts.clear();
                texts.extend(
                    r.iter()
                        .zip(shapes)
                        .map(|(v, shape)| results::text(g, shape, v, &sv.env, sv.results)),
                );
                let refs: Vec<Option<&[u8]>> = texts.iter().map(|t| t.as_deref()).collect();
                out.row(RowValues::Text(&refs)).await?;
            }
            Ok(())
        })
    }
}

/// A binary-protocol (prepared) answer sent as the plan finds its rows
/// (SE1372), as [`TextAnswer`] sends a text one: the column definitions
/// once planned, then the rows a batch at a time, from the plan's thread.
/// A batch's values are all made before any is sent.
struct BinaryAnswer<'a> {
    g: &'a General,
    sv: &'a SessVars,
    out: &'a mut dyn ResultSink,
    shapes: Vec<results::Shape>,
    defs: Vec<sprig_proto_mysql::ColumnDef>,
    /// The column definitions went: whatever follows is this answer's.
    started: bool,
}

impl AnswerStream for BinaryAnswer<'_> {
    fn begin(&mut self, columns: &[sprig_plan::Column]) -> Result<()> {
        let Layout { shapes, defs } = results::layout(self.g, columns, self.sv.results);
        self.shapes = shapes;
        self.started = true;
        let out = &mut *self.out;
        let r =
            tokio::runtime::Handle::current().block_on(out.begin_rows(&defs, RowFormat::Binary));
        self.defs = defs;
        r
    }

    fn rows(&mut self, rows: &[Vec<Datum>]) -> Result<()> {
        let (g, sv) = (self.g, self.sv);
        let mut all = Vec::with_capacity(rows.len());
        for r in rows {
            let mut vals = Vec::with_capacity(self.defs.len());
            for ((v, shape), def) in r.iter().zip(&self.shapes).zip(&self.defs) {
                vals.push(results::binary(g, shape, def, v, &sv.env, sv.results)?);
            }
            all.push(vals);
        }
        let out = &mut *self.out;
        tokio::runtime::Handle::current().block_on(async move {
            for vals in &all {
                out.row(RowValues::Binary(vals)).await?;
            }
            Ok(())
        })
    }
}
