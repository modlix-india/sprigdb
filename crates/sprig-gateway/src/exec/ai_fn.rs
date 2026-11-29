//! The AI functions step of a tenant statement: `AI_EMBED`,
//! `AI_CLASSIFY`, `AI_EXTRACT`, `AI_SUMMARIZE` and `AI_COMPLETE`, answered
//! in the gateway (`sprig_sql::ai_fn` finds them, `sprig_ai::functions`
//! answers them).
//!
//! 1. Calls with a literal input are answered first and replaced by their
//!    values, so they may stand anywhere (`ORDER BY VEC_DISTANCE(v,
//!    AI_EMBED('red shoes'))`, `INSERT ... VALUES (AI_EMBED('...'))`).
//! 2. Calls over row values that are whole items of the outermost `SELECT`
//!    list: the statement runs through this session with each call's input
//!    expression in its place (names, privileges, row-level security and
//!    the transaction apply as to any statement), the rows are read, the
//!    inputs of each column answered at once, and the rows sent with the
//!    answers in that column.
//! 3. Calls over row values anywhere else they may stand (`WHERE`, inside
//!    expressions, `ORDER BY`, `UPDATE ... SET`) are bound ([`bound`]): their
//!    distinct inputs are read through this session first, answered, and the
//!    statement runs with each call replaced by a lookup of its answers.
//!
//! The calls' inputs are the caller's own statement's values, so they are
//! only ever values the caller can read. Settings are the tenant's: the
//! functions need `ai.functions.enabled`, and a provider model needs
//! `ai.share_data` on every database the statement names (and on the
//! session's database; the tenant's value when it names none). The
//! MongoDB engine's statements name their database in a leading
//! `/* sprig-ai-db:<name> */` comment, honoured only for the gateway's own
//! internal statements.
//!
//! Not in prepared statements (39051): run them as plain statements.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_ai::UsageToday;
use sprig_ai::functions::{
    self, AiFn, FnCache, FnEnv, FnSettings, LOCAL_MODEL, Output, RecordFnCache,
};
use sprig_ai::provider::{Provider, Usage};
use sprig_ai::settings::Lookup;
use sprig_catalog::TenantCatalog;
use sprig_common::ids::{TenantId, UserId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::resultset::{ColumnFlags, column_type as ct};
use sprig_proto_mysql::{ColumnDef, Persona, StatusFlags};
use sprig_settings::Setting;
use sprig_sql::ai_fn::{self, Plan};

use super::PassSession;
use super::tenant::Step;
use crate::http::studio::SettingsCatalogs;
use crate::http::studio::ai::reads::{DbName, database_named, lctn_of};
use crate::pipeline::{EndOfRows, ExecCtx, ResultSink, RowFormat, RowValues};
use crate::tenant::TenantServices;
use crate::tenant::session::LocalWarning;

mod bound;

/// Rows a statement with AI function columns may return at most (they are
/// held in the gateway while their inputs are answered); also the rows of
/// inputs a bound statement may read.
const MAX_ROWS: usize = 100_000;

/// The longest text a column announces (`MEDIUMTEXT`'s).
const TEXT_LENGTH: u32 = 16_777_215;

/// The binary collation.
const BINARY: u16 = 63;

/// The tenant's values from its catalog `cat`, at a database's scope when
/// one is given. Always over the tenant's catalog ([`settings_catalog`]):
/// never this gateway's scopes in its place.
struct ExecLookup<'a> {
    settings: &'a sprig_settings::Settings,
    dc: &'a sprig_common::ids::DcId,
    cat: &'a TenantCatalog,
    db: Option<&'a str>,
}

impl ExecLookup<'_> {
    fn get<T: sprig_settings::SettingValue>(&self, s: &'static Setting<T>) -> T {
        let cat = self.cat;
        let mut ctx = cat.setting_ctx(self.dc);
        if let Some(d) = self
            .db
            .filter(|d| !d.is_empty())
            .and_then(|d| database_named(cat, d, lctn_of(self.settings, self.dc, cat)).scope())
        {
            ctx = ctx.with_db(d.db_id);
        }
        self.settings.get(s, &ctx, Some(&cat.settings))
    }
}

/// The tenant's catalog for its `ai.*` settings: the snapshot this gateway
/// has cached (the freshest it holds), else the one the session installed,
/// else one loaded at the directory's latest versions. A cache miss is
/// never taken for "the tenant set nothing": this gateway's scopes alone
/// would read `ai.functions.enabled` as off for a tenant that turned it on,
/// or a global `ai.share_data` over a tenant's or database's off.
///
/// # Errors
/// 39301 when there is no snapshot and the load fails.
async fn settings_catalog(
    catalogs: &dyn SettingsCatalogs,
    session: Option<&Arc<TenantCatalog>>,
    tenant: TenantId,
) -> Result<Arc<TenantCatalog>> {
    if let Some(c) = catalogs.cached(tenant).or_else(|| session.cloned()) {
        return Ok(c);
    }
    catalogs.load(tenant).await.map_err(|e| {
        SprigError::new(
            SprigCode::AuthUnavailable,
            format!("the tenant's AI settings are unavailable on this gateway; retry ({e})"),
        )
    })
}

/// The databases a statement reads, for its `ai.share_data`: the MongoDB
/// engine's hinted one; else
/// [`databases_read`](crate::http::studio::ai::reads::databases_read) from the session's
/// current database. `None` when they can't all be found.
fn statement_dbs(
    hint: Option<&str>,
    current: Option<&str>,
    text: &[u8],
    cat: &TenantCatalog,
    lctn: bool,
    version: u32,
) -> Option<Vec<String>> {
    if let Some(h) = hint {
        return Some(vec![h.to_owned()]);
    }
    crate::http::studio::ai::reads::databases_read(cat, lctn, current, text, &[version])
}

/// The statement with each AI function call replaced by its input
/// expression: what it reads.
fn reads_text(plan: &Plan, text: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len());
    let mut at = 0;
    for c in &plan.calls {
        if c.range.start < at {
            continue;
        }
        out.extend_from_slice(text.get(at..c.range.start).unwrap_or_default());
        out.push(b'(');
        out.extend_from_slice(text.get(c.input.clone()).unwrap_or_default());
        out.push(b')');
        at = c.range.end;
    }
    out.extend_from_slice(text.get(at..).unwrap_or_default());
    out
}

/// `ai.share_data` for a statement reading `dbs`: on only when it is on
/// for every one of them (the tenant's value when it names none). Off for
/// a name that two databases differing only in case match
/// (`lower_case_table_names = 0`): which one is read isn't sure.
fn share_data_for(
    settings: &sprig_settings::Settings,
    dc: &sprig_common::ids::DcId,
    cat: &TenantCatalog,
    dbs: &[String],
) -> bool {
    let lctn = lctn_of(settings, dc, cat);
    if dbs
        .iter()
        .any(|d| matches!(database_named(cat, d, lctn), DbName::Twins { .. }))
    {
        return false;
    }
    let at = |db: Option<&str>| {
        ExecLookup {
            settings,
            dc,
            cat,
            db,
        }
        .flag(&sprig_ai::settings::SHARE_DATA)
    };
    if dbs.is_empty() {
        at(None)
    } else {
        dbs.iter().all(|d| at(Some(d)))
    }
}

impl Lookup for ExecLookup<'_> {
    fn flag(&self, s: &'static Setting<bool>) -> bool {
        self.get(s)
    }
    fn number(&self, s: &'static Setting<u64>) -> u64 {
        self.get(s)
    }
    fn text(&self, s: &'static Setting<std::borrow::Cow<'static, str>>) -> String {
        self.get(s).to_string()
    }
}

/// The tenant catalog records the AI features write (the function cache,
/// token counts, embedded columns' records): on this node when it leads
/// the tenant's unit (or the engine doesn't replicate), else on the
/// unit's leader through its peer service. One per process.
pub(crate) fn writers(svc: &TenantServices) -> Arc<dyn sprig_catalog::records::RecordStore> {
    static W: std::sync::OnceLock<Arc<dyn sprig_catalog::records::RecordStore>> =
        std::sync::OnceLock::new();
    Arc::clone(W.get_or_init(|| {
        Arc::new(crate::tenant::catalog_records::LeaderRecords::new(
            Arc::clone(&svc.records),
            svc.locator.dc_store(),
        ))
    }))
}

/// The gateway's surroundings for [`functions::evaluate`]: the cache and
/// the token counts are the tenant's catalog records (on the engine node,
/// or reached through its peer service).
struct GatewayEnv {
    svc: Arc<TenantServices>,
    tenant: TenantId,
    user: UserId,
}

#[async_trait]
impl FnEnv for GatewayEnv {
    fn tenant(&self) -> Option<TenantId> {
        Some(self.tenant)
    }

    fn user(&self) -> UserId {
        self.user
    }

    async fn provider(&self, model: &str) -> Result<(Arc<dyn Provider>, String)> {
        crate::http::studio::ai::provider_for(model).await
    }

    async fn embed_local(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>> {
        let failed = |why: String| {
            SprigError::new(
                SprigCode::EmbeddingFailed,
                format!("AI_EMBED with {LOCAL_MODEL}: {why}"),
            )
        };
        let dir = crate::docs::service()
            .ok_or_else(|| failed("this gateway has no tenant logins".into()))?
            .model_dir();
        tokio::task::spawn_blocking(move || {
            let model = sprig_embed::local::shared(&dir)?;
            let refs: Vec<&str> = texts.iter().map(String::as_str).collect();
            model
                .embed_passages(&refs)
                .map(|v| v.into_iter().map(|x| x.to_vec()).collect())
                .map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| failed(format!("the embedding task stopped: {e}")))?
        .map_err(failed)
    }

    async fn cache(&self) -> Result<Arc<dyn FnCache>> {
        Ok(Arc::new(RecordFnCache::new(
            writers(&self.svc),
            self.tenant,
        )))
    }

    async fn usage_today(&self) -> Result<UsageToday> {
        functions::cache::usage_today(&*writers(&self.svc), self.tenant, self.user).await
    }

    async fn add_usage(&self, usage: &Usage) -> Result<()> {
        functions::cache::add_usage(&*writers(&self.svc), self.tenant, self.user, usage).await
    }
}

/// Warning 39992 for `n` values left `NULL` by a spent budget.
fn budget_warning(f: AiFn, n: usize) -> Option<LocalWarning> {
    (n > 0).then(|| LocalWarning {
        level: "Warning",
        code: 39992,
        message: format!(
            "{}: {n} values are NULL because the daily AI token budget is used up (ai.functions.on_budget = null)",
            f.sql_name()
        ),
    })
}

/// A value as a SQL literal.
fn literal(v: Option<&Output>, nbe: bool) -> String {
    match v {
        None => "NULL".to_owned(),
        Some(Output::Text(t) | Output::Json(t)) => ai_fn::string_literal(t, nbe),
        Some(Output::Vector(v)) => ai_fn::hex_literal(&functions::vector_bytes(v)),
    }
}

/// The column an answer goes out in.
fn column(f: AiFn, name: &str, persona: Persona, charset: u16) -> ColumnDef {
    let mut c = ColumnDef {
        name: Bytes::copy_from_slice(name.as_bytes()),
        ..ColumnDef::default()
    };
    match f {
        AiFn::Embed => {
            c.col_type = ct::VAR_STRING;
            c.charset = BINARY;
            c.length = u32::try_from(functions::LOCAL_DIM * 4).unwrap_or(u32::MAX);
            c.flags = ColumnFlags::BINARY.bits();
        }
        AiFn::Extract if persona == Persona::MySql84 => {
            // As MySQL 8.4 sends JSON_OBJECT(...).
            c.col_type = ct::JSON;
            c.charset = charset;
            c.length = 4_294_967_292;
            c.flags = ColumnFlags::BINARY.bits();
        }
        _ => {
            c.col_type = ct::VAR_STRING;
            c.charset = charset;
            c.length = TEXT_LENGTH;
        }
    }
    c
}

fn prepared_refused() -> SprigError {
    SprigError::new(
        SprigCode::NameRewriteUnsupported,
        "AI functions in a prepared statement: run it as a plain statement",
    )
}

/// 39051 when `sql`, being prepared, calls an AI function.
///
/// # Errors
/// 39051.
pub(super) fn refuse_prepared(sql: &[u8], lex: sprig_sql::lex::LexOptions) -> Result<()> {
    if ai_fn::mentions(sql)
        && ai_fn::analyze(sql, &lex)
            .is_some_and(|p| p.is_err() || p.is_ok_and(|p| !p.calls.is_empty()))
    {
        return Err(prepared_refused());
    }
    Ok(())
}

impl PassSession {
    /// Answers a statement calling AI functions; `None` for any other.
    #[allow(clippy::too_many_lines)] // constants, then columns
    pub(super) async fn tenant_ai_fn(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        attrs: &QueryAttrs,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        if !ai_fn::mentions(text) {
            return Ok(None);
        }
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        if ts.principal.must_change_password {
            return Ok(None);
        }
        let internal = ts.types.internal;
        let svc = Arc::clone(ts.services());
        let tenant = ts.tenant;
        let user = ts.principal.user_id.unwrap_or(UserId(0));
        let (lex, _) = self.lex_opts();
        let mut plan: Plan = match ai_fn::analyze(text, &lex) {
            None => return Ok(None),
            Some(Err(e)) => return self.fail(out, &e.into()).await.map(Some),
            Some(Ok(p)) => p,
        };
        // The gateway's own statements are left alone, but for the MongoDB
        // engine's, which name their database; a client's hint is a comment.
        match (internal, plan.hint_db.is_some()) {
            (true, false) => return Ok(None),
            (false, true) => plan.hint_db = None,
            _ => {}
        }
        if format == RowFormat::Binary {
            return self.fail(out, &prepared_refused()).await.map(Some);
        }
        // The tenant's settings, from its catalog.
        let session_cat = self.tenant.as_deref().and_then(|t| t.catalog().cloned());
        let cat = match settings_catalog(&*svc, session_cat.as_ref(), tenant).await {
            Ok(c) => c,
            Err(e) => return self.fail(out, &e).await.map(Some),
        };
        // The databases the statement reads.
        // Off when they can't all be told (a view or routine whose sources
        // can't be read).
        let dbs = statement_dbs(
            plan.hint_db.as_deref(),
            self.current_logical().as_deref(),
            text,
            &cat,
            lctn_of(&svc.settings, &svc.dc, &cat),
            lex.version,
        );
        // On engine databases, also every database the engine's own parse
        // and bind of what the statement reads names; off when that can't
        // be told.
        let dbs = match dbs {
            Some(d) if plan.hint_db.is_none() && crate::engine::catalog::of(&cat).is_some() => {
                crate::pipeline::relations::share_dbs(
                    d,
                    self.engine_relations(&reads_text(&plan, text)),
                )
            }
            d => d,
        };
        let share_data = dbs
            .as_deref()
            .is_some_and(|d| share_data_for(&svc.settings, &svc.dc, &cat, d));
        let tenant_scope = ExecLookup {
            settings: &svc.settings,
            dc: &svc.dc,
            cat: &cat,
            db: None,
        };
        let settings = FnSettings::read(&tenant_scope, share_data);
        let env = GatewayEnv {
            svc: Arc::clone(&svc),
            tenant,
            user,
        };
        let nbe = lex.no_backslash_escapes;
        let mut warnings: Vec<LocalWarning> = Vec::new();
        // Every call's arguments, checked before anything runs.
        let mut calls = Vec::with_capacity(plan.calls.len());
        for c in &plan.calls {
            let f = AiFn::from_sql(c.name).ok_or_else(|| SprigError::internal("an AI function"))?;
            match functions::Call::from_args(f, &c.rest, &settings.known_models(f)) {
                Ok(call) => calls.push(call),
                Err(e) => return self.fail(out, &e).await.map(Some),
            }
        }
        // 1. Literal inputs.
        let mut values = Vec::with_capacity(plan.calls.len());
        for (c, call) in plan.calls.iter().zip(&calls) {
            let Some(input) = &c.literal else {
                values.push(String::new());
                continue;
            };
            match Box::pin(functions::evaluate(
                &env,
                &settings,
                call,
                std::slice::from_ref(input),
            ))
            .await
            {
                Ok((v, r)) => {
                    warnings.extend(budget_warning(call.f, r.budget_nulls));
                    values.push(literal(v.first().and_then(Option::as_ref), nbe));
                }
                Err(e) => return self.fail(out, &e).await.map(Some),
            }
        }
        // Calls over rows bound by their answers.
        if plan.bind.is_some() {
            let b = bound::Bound {
                plan: &plan,
                calls: &calls,
                env: &env,
                settings: &settings,
                nbe,
                values,
                warnings,
            };
            return Box::pin(self.tenant_ai_bound(cx, text, attrs, more, out, b))
                .await
                .map(Some);
        }
        let sql = Bytes::from(plan.render(text, &values));
        metrics::counter!("sprig_translator_rules_applied_total", "rule" => "ai_functions")
            .increment(1);
        if !plan.has_columns() {
            let step = Box::pin(self.tenant_text(cx, &sql, attrs, more, format, out)).await?;
            if !warnings.is_empty()
                && !step.errored
                && let Some(ts) = self.tenant.as_deref_mut()
            {
                ts.warnings.get_or_insert_with(Vec::new).extend(warnings);
            }
            return Ok(Some(step));
        }
        // 2. Columns over rows: run, read, answer, send.
        let got = match Box::pin(self.run_checked(cx, &String::from_utf8_lossy(&sql), false)).await
        {
            Ok(g) => g,
            Err(e) => return self.fail(out, &e).await.map(Some),
        };
        if got.rows.len() > MAX_ROWS {
            let e = SprigError::standard(
                39601,
                *b"HY000",
                format!(
                    "ER_SPRIG_TRANSLATE_LIMIT: a statement with AI functions over its rows may return at most {MAX_ROWS} rows; add a LIMIT or a narrower WHERE"
                ),
            );
            return self.fail(out, &e).await.map(Some);
        }
        let mut columns = got.defs.clone();
        let mut rows: Vec<Vec<Option<Bytes>>> = got
            .rows
            .into_iter()
            .map(|r| r.into_iter().map(|v| v.map(Bytes::from)).collect())
            .collect();
        let charset = cx.proto.collation;
        for (c, call) in plan.calls.iter().zip(&calls) {
            if c.constant() {
                continue;
            }
            let Some(item) = &c.item else { continue };
            let Some(i) = item.column.index(columns.len()) else {
                let e = SprigError::internal("an AI function's column isn't in the result");
                return self.fail(out, &e).await.map(Some);
            };
            let inputs: Vec<Option<String>> = rows
                .iter()
                .map(|r| {
                    r.get(i)
                        .cloned()
                        .flatten()
                        .map(|b| String::from_utf8_lossy(&b).into_owned())
                })
                .collect();
            let answers = match Box::pin(functions::evaluate(&env, &settings, call, &inputs)).await
            {
                Ok((a, r)) => {
                    warnings.extend(budget_warning(call.f, r.budget_nulls));
                    a
                }
                Err(e) => return self.fail(out, &e).await.map(Some),
            };
            let name = item
                .alias
                .clone()
                .unwrap_or_else(|| c.written(text).into_owned());
            columns[i] = column(call.f, &name, self.persona, charset);
            for (r, a) in rows.iter_mut().zip(answers) {
                if let Some(cell) = r.get_mut(i) {
                    *cell = a.map(|a| Bytes::from(a.sql_bytes()));
                }
            }
        }
        let mut status = self.status();
        if more {
            status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        out.begin_rows(&columns, RowFormat::Text).await?;
        for r in &rows {
            let vals: Vec<Option<&[u8]>> = r.iter().map(Option::as_deref).collect();
            out.row(RowValues::Text(&vals)).await?;
        }
        out.end_rows(EndOfRows {
            status,
            warnings: u16::try_from(warnings.len()).unwrap_or(u16::MAX),
        })
        .await?;
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.warnings = (!warnings.is_empty()).then_some(warnings);
        }
        Ok(Some(Step {
            errored: false,
            status: Some(status),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::studio::StudioSource;
    use crate::http::studio::tests::{catalog_with, live_with, no_slot};
    use serde_json::json;

    async fn settings_with(
        global: &[(&str, serde_json::Value)],
    ) -> (sprig_settings::Settings, sprig_common::ids::DcId) {
        match live_with(global).await {
            StudioSource::Live { live, dc } => (sprig_settings::Settings::new(live), dc),
            StudioSource::Fixed(..) => unreachable!(),
        }
    }

    /// What a statement reads: each AI call by its input, so the engine
    /// binds the tables and subqueries the inputs read.
    #[test]
    fn the_reads_text_keeps_each_input() {
        let lex = sprig_sql::lex::LexOptions::mariadb();
        let t = b"SELECT id, AI_SUMMARIZE((SELECT body FROM crm.notes n WHERE n.id = d.id)) AS s \
                  FROM docs d WHERE AI_CLASSIFY(body, 'a,b') = 'a'";
        let plan = ai_fn::analyze(t, &lex).unwrap().unwrap();
        assert_eq!(
            String::from_utf8(reads_text(&plan, t)).unwrap(),
            "SELECT id, ((SELECT body FROM crm.notes n WHERE n.id = d.id)) AS s \
                  FROM docs d WHERE (body) = 'a'"
        );
    }

    /// A statement over two databases shares data only when both allow it:
    /// `crm`'s off is honoured though the tenant's and the global value are
    /// on, and a qualifier naming no database (a table) adds nothing.
    #[tokio::test]
    async fn every_database_a_statement_names_must_share_data() {
        let (settings, dc) = settings_with(&[("ai.share_data", json!(true))]).await;
        let cat = crate::http::studio::tests::catalog_with_objects(
            &[
                (None, "ai.share_data", json!(true)),
                (Some(2), "ai.share_data", json!(false)),
            ],
            &[],
            &[],
        );
        let q = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let dbs = statement_dbs(
            None,
            Some("shop"),
            b"SELECT AI_SUMMARIZE(o.notes) FROM CRM.notes o JOIN shop.orders USING (id)",
            &cat,
            false,
            80408,
        )
        .unwrap();
        assert_eq!(dbs, q(&["shop", "crm"]));
        assert!(!share_data_for(&settings, &dc, &cat, &dbs));
        assert!(share_data_for(&settings, &dc, &cat, &q(&["shop"])));
        assert!(share_data_for(&settings, &dc, &cat, &[]));
        let dbs =
            statement_dbs(Some("crm"), Some("shop"), b"SELECT 1", &cat, false, 80408).unwrap();
        assert_eq!(dbs, q(&["crm"]));
        assert!(!share_data_for(&settings, &dc, &cat, &dbs));
        // Databases the engine doesn't hold (here: a catalog without the
        // engine's module) can't have their views followed: unresolved.
        let plain = catalog_with(&[]);
        assert_eq!(
            statement_dbs(None, Some("shop"), b"SELECT * FROM v", &plain, false, 80408),
            None
        );
        assert_eq!(
            statement_dbs(None, None, b"SELECT 1", &plain, false, 80408),
            Some(vec![])
        );
    }

    /// A view or stored function over another database counts that
    /// database (`shop.v AS SELECT ... FROM crm.customers`, `shop.f` reading
    /// crm), to any depth; one whose sources can't be read (a view the
    /// engine can't load, a routine running dynamic SQL) makes the whole
    /// statement unresolved, which its caller takes as sharing off.
    #[tokio::test]
    async fn views_and_routines_count_the_databases_they_read() {
        use crate::http::studio::ai::reads::databases_read;
        use crate::http::studio::tests::catalog_with_objects;
        let q = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let cat = catalog_with_objects(
            &[(Some(2), "ai.share_data", json!(false))],
            &[
                (
                    1,
                    "v",
                    Some(
                        "CREATE ALGORITHM=UNDEFINED DEFINER=`app`@`%` SQL SECURITY DEFINER VIEW `v` AS select `notes` AS `notes` from `crm`.`customers`",
                    ),
                ),
                (
                    1,
                    "w",
                    Some(
                        "CREATE ALGORITHM=UNDEFINED DEFINER=`app`@`%` SQL SECURITY DEFINER VIEW `w` AS select `notes` AS `notes` from `v`",
                    ),
                ),
                (
                    1,
                    "local_v",
                    Some(
                        "CREATE ALGORITHM=UNDEFINED DEFINER=`app`@`%` SQL SECURITY DEFINER VIEW `local_v` AS select `id` AS `id` from `orders`",
                    ),
                ),
                (1, "broken", None),
            ],
            &[
                (
                    1,
                    "f",
                    "CREATE DEFINER=`app`@`%` FUNCTION `f`(i INT) RETURNS TEXT READS SQL DATA RETURN (SELECT notes FROM crm.customers WHERE id = i)",
                ),
                (
                    1,
                    "g",
                    "CREATE DEFINER=`app`@`%` FUNCTION `g`(i INT) RETURNS INT READS SQL DATA RETURN i + 1",
                ),
                (
                    1,
                    "p",
                    "CREATE DEFINER=`app`@`%` PROCEDURE `p`() BEGIN PREPARE s FROM @q; EXECUTE s; END",
                ),
            ],
        );
        let read = |sql: &str| databases_read(&cat, false, Some("shop"), sql.as_bytes(), &[80408]);
        assert_eq!(
            read("SELECT AI_SUMMARIZE(notes) FROM v"),
            Some(q(&["shop", "crm"]))
        );
        assert_eq!(read("SELECT * FROM shop.w"), Some(q(&["shop", "crm"])));
        assert_eq!(read("SELECT * FROM local_v"), Some(q(&["shop"])));
        assert_eq!(
            read("SELECT AI_SUMMARIZE(shop.f(id)) FROM orders"),
            Some(q(&["shop", "crm"]))
        );
        assert_eq!(read("SELECT g(id) FROM orders"), Some(q(&["shop"])));
        assert_eq!(read("SELECT * FROM broken"), None);
        assert_eq!(read("CALL p()"), None);
        // From another current database, `v` is crm's name, not shop's view.
        assert_eq!(
            databases_read(&cat, false, Some("crm"), b"SELECT * FROM v", &[80408]),
            Some(q(&["crm"]))
        );
    }

    /// A tenant catalog with databases `dbs` (id, name, name key), the
    /// engine's (none of them has views), and `rows` settings.
    fn catalog_of_dbs(
        dbs: &[(u32, &str, &str)],
        rows: &[(Option<u32>, &str, serde_json::Value)],
    ) -> Arc<TenantCatalog> {
        use crate::engine::catalog::{EngineCatalog, MODULE};
        use sprig_catalog::cache::Loaded;
        use sprig_catalog::store::{DatabaseRow, DbState, SettingRow, SettingScope};
        use sprig_common::ids::{DbId, GroupId};
        let mut eng = EngineCatalog::default();
        eng.dbs.extend(dbs.iter().map(|d| DbId(d.0)));
        let databases = dbs
            .iter()
            .map(|(id, name, key)| DatabaseRow {
                db_id: DbId(*id),
                name: (*name).into(),
                name_key: (*key).into(),
                default_charset: "utf8mb4".into(),
                default_collation: "utf8mb4_uca1400_ai_ci".into(),
                default_group_id: GroupId(0),
                state: DbState::Active,
                options: json!({}),
                created_at: std::time::SystemTime::UNIX_EPOCH,
                created_by: None,
                changed_version: 1,
            })
            .collect();
        let settings = rows
            .iter()
            .map(|(d, k, v)| SettingRow {
                scope: d.map_or(SettingScope::Tenant, |d| SettingScope::Database(DbId(d))),
                key: (*k).to_owned(),
                value: Some(v.clone()),
                bounds: None,
                set_by: "user:1".into(),
                set_at: std::time::SystemTime::UNIX_EPOCH,
                version: 1,
            })
            .collect();
        Arc::new(TenantCatalog::build(
            sprig_settings::Registry::global().unwrap(),
            TenantId(7),
            Loaded {
                snapshot: sprig_catalog::Snapshot {
                    versions: sprig_catalog::Versions {
                        catalog: 1,
                        auth: 1,
                        purged: 0,
                    },
                    since: None,
                    databases,
                    objects: Vec::new(),
                    settings,
                },
                ext: vec![(MODULE, Arc::new(eng) as Arc<dyn sprig_catalog::ExtState>)],
            },
        ))
    }

    /// ai-review13 M1: under `lower_case_table_names = 0`, `CRM` and `crm`
    /// are two databases (exact keys). `CRM.t` is never decided by `crm`'s
    /// `ai.share_data`: with both there the name is ambiguous and sharing
    /// is off (fail closed); with only `CRM` its own value counts, on or
    /// off. Under `lower_case_table_names = 1` (lower-case keys) `CRM.t` is
    /// `crm`'s.
    #[tokio::test]
    async fn names_that_differ_only_in_case_resolve_by_the_key_rule() {
        use crate::http::studio::ai::reads::{DbName, database_named, databases_read};
        let (settings, dc) = settings_with(&[("ai.share_data", json!(true))]).await;
        let q = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let read = |cat: &TenantCatalog, lctn: bool, sql: &str| {
            databases_read(cat, lctn, Some("shop"), sql.as_bytes(), &[80408])
        };
        let share = |cat: &TenantCatalog, sql: &str| {
            let lctn = lctn_of(&settings, &dc, cat);
            statement_dbs(None, Some("shop"), sql.as_bytes(), cat, lctn, 80408)
                .is_some_and(|d| share_data_for(&settings, &dc, cat, &d))
        };
        let sql = "SELECT AI_SUMMARIZE(notes) FROM CRM.t";

        // lctn 0, both: CRM off, crm on. Before the fix CRM.t read crm's on.
        let twins = catalog_of_dbs(
            &[(1, "shop", "shop"), (2, "crm", "crm"), (3, "CRM", "CRM")],
            &[
                (Some(3), "ai.share_data", json!(false)),
                (Some(2), "ai.share_data", json!(true)),
            ],
        );
        assert!(!lctn_of(&settings, &dc, &twins));
        assert!(matches!(
            database_named(&twins, "CRM", false),
            DbName::Twins { exact: Some(d) } if d.name == "CRM"
        ));
        assert!(matches!(
            database_named(&twins, "Crm", false),
            DbName::Twins { exact: None }
        ));
        assert_eq!(read(&twins, false, sql), None, "ambiguous: unresolved");
        assert_eq!(read(&twins, false, "SELECT * FROM crm.t"), None);
        assert!(!share(&twins, sql));
        assert!(
            !share_data_for(&settings, &dc, &twins, &q(&["crm"])),
            "a name with a twin fails closed in the setting check too"
        );
        // The setting scope of an exact name is its own database.
        let scope = |db: &str| {
            ExecLookup {
                settings: &settings,
                dc: &dc,
                cat: &twins,
                db: Some(db),
            }
            .flag(&sprig_ai::settings::SHARE_DATA)
        };
        assert!(!scope("CRM"), "CRM's own off, not crm's on");
        assert!(scope("crm"));
        // Even with crm off and CRM on, the twins stay closed.
        let flipped = catalog_of_dbs(
            &[(1, "shop", "shop"), (2, "crm", "crm"), (3, "CRM", "CRM")],
            &[(Some(2), "ai.share_data", json!(false))],
        );
        assert!(!share(&flipped, sql));

        // lctn 0, only CRM: its own value decides; `crm.t` (no such
        // database under exact keys) still counts the one database that
        // differs only in case.
        let only = |on: bool| {
            catalog_of_dbs(
                &[(1, "shop", "shop"), (3, "CRM", "CRM")],
                &[(Some(3), "ai.share_data", json!(on))],
            )
        };
        assert_eq!(read(&only(false), false, sql), Some(q(&["shop", "CRM"])));
        assert!(!share(&only(false), sql));
        assert!(share(&only(true), sql));
        assert_eq!(
            read(&only(false), false, "SELECT * FROM crm.t"),
            Some(q(&["shop", "CRM"]))
        );

        // lctn 1: keys are lower case, so `CRM.t` is crm (one database).
        let lower = catalog_of_dbs(
            &[(1, "shop", "shop"), (2, "CRM", "crm")],
            &[
                (None, "names.lower_case_table_names", json!(1)),
                (Some(2), "ai.share_data", json!(false)),
            ],
        );
        assert!(lctn_of(&settings, &dc, &lower));
        assert!(matches!(
            database_named(&lower, "Crm", true),
            DbName::One(d) if d.name == "CRM"
        ));
        assert_eq!(read(&lower, true, sql), Some(q(&["shop", "CRM"])));
        assert!(!share(&lower, sql));
        let lower_on = catalog_of_dbs(
            &[(1, "shop", "shop"), (2, "CRM", "crm")],
            &[(None, "names.lower_case_table_names", json!(1))],
        );
        assert!(share(&lower_on, "SELECT AI_SUMMARIZE(notes) FROM crm.t"));
    }

    /// With no cache slot the tenant's catalog is the session's, else a
    /// loaded one; with neither the statement is refused (39301), never
    /// answered with this gateway's `ai.functions.enabled` or
    /// `ai.share_data` (global on, the tenant's off).
    #[tokio::test]
    async fn ai_settings_never_fall_back_to_the_gateway() {
        let (settings, dc) = settings_with(&[("ai.share_data", json!(true))]).await;
        let t = TenantId(7);
        let cat = catalog_with(&[(None, "ai.share_data", json!(false))]);
        let slot = no_slot(Some(Arc::clone(&cat)));
        let got = settings_catalog(&slot, None, t).await.unwrap();
        assert!(
            !share_data_for(&settings, &dc, &got, &[]),
            "the tenant's off"
        );
        let empty = no_slot(None);
        let got = settings_catalog(&empty, Some(&cat), t).await.unwrap();
        assert!(Arc::ptr_eq(&got, &cat), "the session's snapshot");
        assert_eq!(empty.loads.load(std::sync::atomic::Ordering::Relaxed), 0);
        let Err(e) = settings_catalog(&empty, None, t).await else {
            panic!("not refused")
        };
        assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
    }

    #[test]
    fn values_become_literals_and_columns_are_typed() {
        assert_eq!(literal(None, false), "NULL");
        assert_eq!(
            literal(Some(&Output::Text("it's".into())), false),
            "'it''s'"
        );
        assert_eq!(
            literal(Some(&Output::Vector(vec![1.0, 2.0])), false),
            "X'0000803F00000040'"
        );
        let c = column(AiFn::Embed, "e", Persona::MariaDb, 45);
        assert_eq!(
            (c.col_type, c.charset, c.length),
            (ct::VAR_STRING, 63, 1536)
        );
        let c = column(AiFn::Extract, "j", Persona::MySql84, 255);
        assert_eq!((c.col_type, c.charset), (ct::JSON, 255));
        let c = column(AiFn::Classify, "k", Persona::MySql84, 255);
        assert_eq!((c.col_type, &c.name[..]), (ct::VAR_STRING, &b"k"[..]));
    }
}
