//! Logic declarations in a tenant session: `CREATE FUNCTION | PROCEDURE
//! ... LANGUAGE kirun | javascript AS ...` is compiled, placed, recorded in the tenant's logic
//! catalog and deployed into the database's shard schema by
//! `sprig_logic::service`, on this session's own backend connection, so
//! the routines' definer is the session's backend account and MariaDB
//! checks its `CREATE ROUTINE` right.
//!
//! The client gets OK with one note per placement line (`SHOW WARNINGS`):
//! the module, version, tier, and each reason the code runs in the engine
//! tier.
//!
//! **Engine-tier calls** (`sprig_logic::invoke`): a `CALL`
//! goes to MariaDB as always. When the routine is an engine-tier wrapper,
//! its first resultset is the marker row; [`Tap`] holds it back, with the
//! wrapper's 39876, and the gateway runs the version on the native KIRun
//! runtime. Each `Sprig.Db.*` statement runs through this same tenant
//! session ([`PassSession::tenant_text`]): name virtualization, the
//! authorization checks, the caller's backend connection and transaction. The
//! client gets the row a compiled wrapper returns, then OK.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_logic::deploy::Session;
use sprig_logic::engine::bridge::{self as eb, ColKind, Column, DbBridge, DbOp, Reply};
use sprig_logic::engine::kirun::Host;
use sprig_logic::engine::outbound::HttpOutbound;
use sprig_logic::invoke::{self, EngineVersion, Marker, OutTy};
use sprig_logic::service::{self, Target};
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::resultset::{ColumnFlags, column_type as ct};
use sprig_proto_mysql::{ColumnDef, StatusFlags, Value};
use sprig_sql::names::{NameMap, ResultMapper};
use tokio::sync::{mpsc, oneshot};

use super::PassSession;
use super::tenant::{Step, scrub_typed};
use crate::pipeline::{EndOfRows, ExecCtx, ResultSink, RowFormat, RowValues, Wire};
use crate::tenant::session::LocalWarning;

/// `logic.max_call_depth`'s default.
const MAX_CALL_DEPTH: u32 = 8;

tokio::task_local! {
    /// How deep engine-tier calls nest on this session's task.
    static LOGIC_DEPTH: u32;
}

/// `logic.max_loop_iterations`'s default.
const MAX_LOOP_ITERATIONS: u64 = 100_000;
/// `logic.compile_max_cost`'s default.
const COMPILE_MAX_COST: u64 = 100_000;

/// A deploy's MariaDB session: none, since every database is the
/// engine's (its routines get nothing on MariaDB: an empty column list,
/// and 39960 for a statement; SE1216).
struct NoCtl;

#[async_trait]
impl Session for NoCtl {
    async fn exec(&mut self, _sql: &str) -> Result<()> {
        Err(SprigError::new(
            SprigCode::NotOnEngine,
            "an engine database's routines have nothing on MariaDB",
        ))
    }

    async fn rows(&mut self, _sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        Ok(Vec::new())
    }
}

/// The columns of engine database `db`'s tables, as (table, column) in
/// lower case: which computed columns still exist (SE1783).
fn engine_columns(
    cat: &sprig_catalog::TenantCatalog,
    db: sprig_common::ids::DbId,
) -> Vec<(String, String)> {
    let Some(ec) = crate::engine::catalog::of(cat) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for parsed in ec.tables.values() {
        let Ok(def) = parsed.as_ref() else { continue };
        if def.db != db {
            continue;
        }
        let t = def.name.to_lowercase();
        out.extend(
            def.columns
                .iter()
                .map(|c| (t.clone(), c.name.to_lowercase())),
        );
    }
    out
}

impl PassSession {
    /// A logic declaration (see the module docs).
    pub(super) async fn tenant_logic(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        status: StatusFlags,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        match self.logic_deploy(cx, text).await {
            Ok(notes) => {
                let n = notes.len();
                if let Some(ts) = self.tenant.as_deref_mut() {
                    ts.warnings = Some(
                        notes
                            .into_iter()
                            .map(|m| LocalWarning {
                                level: "Note",
                                code: 1105,
                                message: m,
                            })
                            .collect(),
                    );
                }
                let mut ok = OkPacket::new(status);
                ok.warnings = u16::try_from(n).unwrap_or(u16::MAX);
                out.ok(ok).await?;
                Ok(Step {
                    errored: false,
                    status: Some(status),
                })
            }
            Err(e) => {
                let shown = SprigError {
                    kind: e.kind,
                    message: e.message.clone(),
                    retryable: e.retryable,
                    source: None,
                };
                out.error(&scrub_typed(shown)).await?;
                Ok(Step {
                    errored: true,
                    status: None,
                })
            }
        }
    }

    async fn logic_deploy(&mut self, cx: &mut ExecCtx<'_>, text: &Bytes) -> Result<Vec<String>> {
        let r = self.logic_deploy_with(cx, text, None).await;
        if let Some(ts) = self.tenant.as_deref() {
            super::logic_rollout::invalidate(ts.tenant.0);
        }
        r
    }

    /// [`Self::logic_deploy`]; with `auto`, SprigDB itself runs the
    /// statement for that user (the module's owner): an automatic
    /// rollback of a staged rollout. Rights aren't checked
    /// then, and the columns are read as `sprig_ctl` sees them.
    #[allow(clippy::too_many_lines)] // the deploy, then the SELECT function
    pub(super) async fn logic_deploy_with(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        auto: Option<sprig_common::ids::UserId>,
    ) -> Result<Vec<String>> {
        let text_s = String::from_utf8_lossy(text);
        // `ALTER FUNCTION f ROLLBACK [TO VERSION n]`: the
        // declaration comes from the catalog once it is read (below).
        let rollback = match sprig_logic::rollback::parse(&text_s) {
            Some(r) => Some(r?),
            None => None,
        };
        let decl = match &rollback {
            Some(r) => r.placeholder(),
            None => sprig_logic::declare::parse(&text_s)?,
        };
        // Triggers ON STREAM and ON QUEUE (`exec::msg_trigger`).
        if decl.source.is_some() {
            return Box::pin(self.logic_deploy_message(cx, decl)).await;
        }
        if matches!(
            decl.kind,
            sprig_logic::declare::Kind::Validation
                | sprig_logic::declare::Kind::Trigger
                | sprig_logic::declare::Kind::Schedule
        ) {
            return self.logic_deploy_bound(cx, decl).await;
        }
        // The session's logical database (`USE` included).
        let current = self.current_logical();
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        let db = decl
            .db
            .clone()
            .or(current)
            .ok_or_else(|| SprigError::standard(1046, *b"3D000", "No database selected"))?;
        let catalog = match ts.catalog() {
            Some(c) => Arc::clone(c),
            None => ts.refresh().await?,
        };
        let row = catalog
            .database(&db)
            .or_else(|| catalog.database(&db.to_ascii_lowercase()))
            .cloned()
            .ok_or_else(|| {
                SprigError::standard(1049, *b"42000", format!("Unknown database '{db}'"))
            })?;
        // An engine database's code runs on the engine tier: its tables
        // aren't in MariaDB, where a compiled version would run (SE79).
        let mut decl = decl;
        // A database that isn't the engine's had its code on MariaDB,
        // which isn't served (SE1216).
        if !crate::engine::catalog::of(&catalog).is_some_and(|e| e.dbs.contains(&row.db_id)) {
            return Err(super::no_backend());
        }
        if decl.tier == sprig_logic::declare::TierPref::Mariadb {
            return Err(SprigError::new(
                SprigCode::LogicTierUnavailable,
                format!(
                    "SPRIG_TIER = 'mariadb': database {db} is stored on the engine, where \
                     code runs on the engine tier"
                ),
            ));
        }
        decl.tier = sprig_logic::declare::TierPref::Engine;
        // Every shard of the database:
        // a sharded database gets the routines on each, all or nothing.
        let shard_list = shard_list(
            ts,
            &crate::tenant::locator::engine_only_cluster(),
            &db,
            &row,
        )?;
        // Compiled code publishes to no stream: streams are stored on the
        // engine, which compiled routines can't reach.
        let streams = service::StreamList::new();
        let schema = shard_list[0].0.clone();
        let single_shard = shard_list.len() == 1;
        let user = match auto {
            Some(u) => u,
            None => ts
                .principal
                .user_id
                .ok_or_else(|| SprigError::internal("a logic deploy without a user"))?,
        };
        // `CREATE ROUTINE` on the database: the routines are
        // created through `sprig_ctl` (below), so MariaDB doesn't check it.
        if auto.is_none() {
            let grants = crate::tenant::authz::privileges(ts, &catalog);
            let db_key = sprig_catalog::ddl::database_key(&db, ts.lower_case_table_names());
            let action = if rollback.is_some() {
                sprig_auth::authz::Action::AlterRoutine
            } else {
                sprig_auth::authz::Action::CreateRoutine
            };
            if !grants.unrestricted()
                && !grants.allows(
                    action,
                    sprig_auth::authz::Target::Database { db_key: &db_key },
                )
            {
                return Err(SprigError::standard(
                    1044,
                    *b"42000",
                    format!(
                        "Access denied for user '{}' to database '{db}'",
                        ts.principal.user
                    ),
                ));
            }
        }
        let svc = Arc::clone(ts.services());
        let tenant = ts.tenant;
        let catalog_schema = sprig_common::names::SchemaName::catalog(tenant).to_string();
        // The logic catalog's records: one transaction for the deploy.
        let mut rtx = svc.records.begin(tenant).await?;
        // The routines are created as `sprig_ctl` with the user as
        // `DEFINER`, as the DDL path creates stored programs: the session's
        // own connection can't hold `sql_mode=ORACLE` between statements on
        // the MySQL persona (its `sql_mode` tracking resets it).
        let account = sprig_auth::authz::backend::account(tenant, user);
        let definer = format!("`{}`@`%`", account.replace('`', "``"));
        // No MariaDB session: the routines' creator and the columns'
        // reader have nothing on MariaDB (an engine database).
        let mut ctl = NoCtl;
        let mut ctl_cols = NoCtl;
        let session: &mut dyn Session = &mut ctl_cols;
        // The wall budget a compiled version's wrapper sets for each call:
        // `logic.function_budget_ms` for the database, as the engine tier
        // reads it per call (a later change reaches compiled code when it
        // is deployed again). Calls it makes into other compiled code run
        // inside that budget, as an engine-tier call's nested calls do.
        let budget_ms = svc.settings.get(
            &sprig_logic::settings::FUNCTION_BUDGET_MS,
            &catalog.setting_ctx(&svc.dc).with_db(row.db_id),
            Some(&catalog.settings),
        );
        let (decl, fixed) = match &rollback {
            Some(r) => {
                let store = sprig_logic::LogicStore::new(&catalog_schema);
                let (d, v) =
                    sprig_logic::rollback::resolve(&store, &mut *rtx, row.db_id.0, r).await?;
                (d, Some(v))
            }
            None => (decl, None),
        };
        let outcome = service::deploy_at(
            &decl,
            Target {
                catalog: &mut *rtx,
                catalog_schema: &catalog_schema,
                catalog_version: catalog.version,
                db_id: row.db_id.0,
                shard_schema: &schema,
                single_shard,
                user_id: user.0,
                budget_ms,
                max_loop_iterations: MAX_LOOP_ITERATIONS,
                compile_max_cost: COMPILE_MAX_COST,
            },
            session,
            Some(service::Creator {
                session: &mut ctl,
                definer: definer.clone(),
            }),
            service::At {
                version: fixed,
                shards: None,
                tenant: tenant.0,
                db_name: &row.name,
                streams,
                no_mariadb: true,
                engine_columns: Some(engine_columns(&catalog, row.db_id)),
            },
        )
        .await?;
        rtx.commit().await?;
        let mut notes = outcome.notes();
        if let Some(v) = fixed {
            let what = match rollback.as_ref().and_then(|r| r.rollout) {
                Some(sprig_logic::rollout::RolloutOp::Promote) => {
                    format!(
                        "{}: version {v} promoted, active for every caller",
                        decl.name
                    )
                }
                Some(sprig_logic::rollout::RolloutOp::Abort) => {
                    format!(
                        "{}: rollout ended, version {v} active for every caller",
                        decl.name
                    )
                }
                Some(sprig_logic::rollout::RolloutOp::To(pct, _)) => {
                    format!(
                        "{}: version {v} is the candidate for {pct}% of callers",
                        decl.name
                    )
                }
                None => format!("{} rolled back to version {v}", decl.name),
            };
            notes.insert(0, what);
        }
        if !single_shard {
            notes.push(format!("deployed on {} shards", shard_list.len()));
        }
        // `SELECT db.f(args)`: answered by the gateway from the records
        // (`select_rewrite`); a staged rollout's active version keeps it.
        if outcome.staged.is_some() {
            // CALL and every protocol follow the stage.
            notes.push(format!(
                "SELECT {}(...) keeps the active version until the candidate is promoted",
                decl.name
            ));
        } else if decl.kind == sprig_logic::declare::Kind::Function {
            notes.push(format!("SELECT {}(...) is available", decl.name));
        }
        Ok(notes)
    }
}

/// The schema of database `db` this session's statements go to.
pub(super) fn shard_list(
    ts: &crate::tenant::session::TenantSession,
    cluster: &sprig_common::ids::ClusterId,
    db: &str,
    row: &sprig_catalog::DatabaseRow,
) -> Result<Vec<(String, sprig_common::ids::ClusterId)>> {
    let _ = row;
    match ts.schema_of(Some(db)) {
        Some(t) => Ok(vec![(t, cluster.clone())]),
        None => Err(SprigError::new(
            SprigCode::LogicUnsupported,
            format!("database {db} has no shard this gateway can find"),
        )),
    }
}

// ---- engine-tier calls -----------------------------------------------------

/// A request from the KIRun run to this session: one statement.
pub(super) type DbRequest = (DbOp, oneshot::Sender<Result<Reply>>);

/// The run's `db`: statements go to the session's loop, which runs them
/// through [`PassSession::tenant_text`].
pub(super) struct ChannelDb(pub(super) mpsc::Sender<DbRequest>);

#[async_trait]
impl DbBridge for ChannelDb {
    async fn exec(&self, op: DbOp) -> Result<Reply> {
        let (tx, rx) = oneshot::channel();
        self.0
            .send((op, tx))
            .await
            .map_err(|_| SprigError::internal("the logic call's session went away"))?;
        rx.await
            .map_err(|_| SprigError::internal("the logic call's session went away"))?
    }
}

fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn value_text(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::Int(i) => Some(i.to_string()),
        Value::UInt(u) => Some(u.to_string()),
        Value::Float(f) => Some(f.to_string()),
        Value::Double(d) => Some(d.to_string()),
        Value::Bytes(b) => Some(lossy(b)),
        other => Some(format!("{other:?}")),
    }
}

fn row_text(values: RowValues<'_>) -> Vec<Option<String>> {
    match values {
        RowValues::Text(v) => v.iter().map(|c| c.map(lossy)).collect(),
        RowValues::Binary(v) => v.iter().map(value_text).collect(),
    }
}

fn is_marker(columns: &[ColumnDef]) -> bool {
    columns
        .first()
        .is_some_and(|c| c.name.as_ref() == invoke::MARKER.as_bytes())
}

/// What [`Tap`] has seen of a `CALL`'s response.
enum TapState {
    /// Nothing yet.
    Idle,
    /// An ordinary response: everything passes.
    Passing,
    /// The marker resultset is arriving.
    Capturing {
        names: Vec<String>,
        types: Vec<(u8, bool)>,
        format: RowFormat,
        row: Option<Vec<Option<String>>>,
    },
    /// The marker is complete: the rest (39876, or an OK) is dropped.
    Done(Option<Marker>),
}

/// A sink in front of the client's for a `CALL`: passes an ordinary
/// response through, and holds back an engine-tier wrapper's marker and
/// error.
struct Tap<'a> {
    inner: &'a mut dyn ResultSink,
    state: TapState,
}

impl Tap<'_> {
    fn captured(&self) -> bool {
        matches!(self.state, TapState::Capturing { .. } | TapState::Done(_))
    }

    fn finish_capture(&mut self) {
        if let TapState::Capturing { names, row, .. } = &self.state {
            let m = row.as_ref().and_then(|r| Marker::parse(names, r));
            self.state = TapState::Done(m);
        }
    }

    fn into_marker(mut self) -> Option<Marker> {
        self.finish_capture();
        match self.state {
            TapState::Done(m) => m,
            _ => None,
        }
    }
}

#[async_trait]
impl ResultSink for Tap<'_> {
    fn wire(&self) -> Wire {
        self.inner.wire()
    }

    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        if matches!(self.state, TapState::Idle) {
            if is_marker(columns) {
                self.state = TapState::Capturing {
                    names: columns.iter().map(|c| lossy(&c.name)).collect(),
                    types: columns
                        .iter()
                        .map(|c| (c.col_type, c.flags & ColumnFlags::UNSIGNED.bits() != 0))
                        .collect(),
                    format,
                    row: None,
                };
                return Ok(());
            }
            self.state = TapState::Passing;
        }
        if self.captured() {
            return Ok(());
        }
        self.inner.begin_rows(columns, format).await
    }

    async fn begin_rows_raw(&mut self, defs: &[Bytes], format: RowFormat) -> Result<()> {
        if matches!(self.state, TapState::Idle) {
            let caps = self.wire().caps;
            let mut cols = Vec::with_capacity(defs.len());
            for d in defs {
                cols.push(ColumnDef::decode(d, caps)?);
            }
            if is_marker(&cols) {
                return self.begin_rows(&cols, format).await;
            }
            self.state = TapState::Passing;
        }
        if self.captured() {
            return Ok(());
        }
        self.inner.begin_rows_raw(defs, format).await
    }

    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        match &mut self.state {
            TapState::Capturing { row, .. } => {
                *row = Some(row_text(values));
                Ok(())
            }
            TapState::Done(_) => Ok(()),
            _ => self.inner.row(values).await,
        }
    }

    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        match &mut self.state {
            TapState::Capturing {
                names,
                types,
                format,
                row,
            } => {
                *row = Some(match format {
                    RowFormat::Text => {
                        sprig_proto_mysql::resultset::decode_text_row(&payload, names.len())?
                            .into_iter()
                            .map(|c| c.map(lossy))
                            .collect()
                    }
                    RowFormat::Binary => {
                        sprig_proto_mysql::resultset::decode_binary_row_types(&payload, types)?
                            .iter()
                            .map(value_text)
                            .collect()
                    }
                });
                Ok(())
            }
            TapState::Done(_) => Ok(()),
            _ => self.inner.raw_row(payload).await,
        }
    }

    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        if self.captured() {
            self.finish_capture();
            return Ok(());
        }
        self.inner.end_rows(end).await
    }

    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        if self.captured() {
            return Ok(());
        }
        self.inner.ok(ok).await
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        if self.captured() {
            self.finish_capture();
            return Ok(());
        }
        self.inner.error(err).await
    }

    async fn column_list(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()> {
        self.inner.column_list(columns, end).await
    }

    async fn local_infile_request(&mut self, file_name: &[u8]) -> Result<()> {
        self.inner.local_infile_request(file_name).await
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        self.inner.local_infile_read().await
    }

    async fn flush(&mut self) -> Result<()> {
        self.inner.flush().await
    }

    fn finished(&self) -> bool {
        self.inner.finished()
    }
}

/// A sink that keeps one statement's result for the KIRun run.
struct Collect {
    wire: Wire,
    columns: Vec<Column>,
    rows: Vec<Vec<Option<String>>>,
    affected: Option<u64>,
    error: Option<SprigError>,
    done: bool,
}

fn column_of(c: &ColumnDef) -> Column {
    let json = c.col_type == ct::JSON || c.ext_type_name() == Some(b"json".as_slice());
    Column {
        name: lossy(&c.name),
        kind: if json {
            ColKind::Json
        } else {
            eb::kind_of_type(c.col_type, c.flags & ColumnFlags::UNSIGNED.bits() != 0)
        },
    }
}

#[async_trait]
impl ResultSink for Collect {
    fn wire(&self) -> Wire {
        self.wire
    }

    async fn begin_rows(&mut self, columns: &[ColumnDef], _format: RowFormat) -> Result<()> {
        self.columns = columns.iter().map(column_of).collect();
        Ok(())
    }

    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        self.rows.push(row_text(values));
        Ok(())
    }

    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        let r = sprig_proto_mysql::resultset::decode_text_row(&payload, self.columns.len())?
            .into_iter()
            .map(|c| c.map(lossy))
            .collect();
        self.rows.push(r);
        Ok(())
    }

    async fn end_rows(&mut self, _end: EndOfRows) -> Result<()> {
        self.done = true;
        Ok(())
    }

    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.affected = Some(ok.affected_rows);
        self.done = true;
        Ok(())
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        self.error = Some(SprigError {
            kind: err.kind,
            message: err.message.clone(),
            retryable: err.retryable,
            source: None,
        });
        self.done = true;
        Ok(())
    }

    async fn column_list(&mut self, _columns: &[ColumnDef], _end: EndOfRows) -> Result<()> {
        Ok(())
    }

    async fn local_infile_request(&mut self, _file_name: &[u8]) -> Result<()> {
        Err(SprigError::new(
            SprigCode::LogicRuntimeError,
            "LOAD DATA LOCAL INFILE can't run from logic code",
        ))
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    fn finished(&self) -> bool {
        self.done
    }
}

/// The wrapper's column for an output column.
pub(super) fn out_column(c: &invoke::OutCol, charset: u16) -> ColumnDef {
    let name = Bytes::copy_from_slice(c.name.as_bytes());
    match c.ty {
        OutTy::Event => ColumnDef {
            name,
            charset,
            length: 256,
            col_type: ct::VAR_STRING,
            ..ColumnDef::default()
        },
        OutTy::Int => ColumnDef {
            name,
            charset: 63,
            length: 21,
            col_type: ct::LONGLONG,
            flags: (ColumnFlags::NUM | ColumnFlags::BINARY).bits(),
            ..ColumnDef::default()
        },
        OutTy::Float => ColumnDef {
            name,
            charset: 63,
            length: 22,
            col_type: ct::DOUBLE,
            decimals: 31,
            flags: (ColumnFlags::NUM | ColumnFlags::BINARY).bits(),
            ..ColumnDef::default()
        },
        OutTy::Str | OutTy::Json => ColumnDef {
            name,
            charset,
            length: u32::MAX,
            col_type: ct::BLOB,
            ..ColumnDef::default()
        },
    }
}

pub(super) fn binary_value(text: Option<&String>, ty: OutTy) -> Value {
    let Some(t) = text else {
        return Value::Null;
    };
    match ty {
        OutTy::Int => t
            .parse()
            .map_or_else(|_| Value::Bytes(Bytes::from(t.clone())), Value::Int),
        OutTy::Float => t
            .parse()
            .map_or_else(|_| Value::Bytes(Bytes::from(t.clone())), Value::Double),
        _ => Value::Bytes(Bytes::from(t.clone())),
    }
}

impl PassSession {
    /// A `CALL` in a tenant session (see the module docs): relayed as
    /// always, unless the routine is an engine-tier wrapper, which the
    /// gateway answers by running the version.
    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_lines)] // SQL routines, engine-tier wrappers, the relay
    pub(super) async fn tenant_call(
        &mut self,
        cx: &mut ExecCtx<'_>,
        sql: Vec<u8>,
        original: &[u8],
        more: bool,
        format: RowFormat,
        mapper: ResultMapper,
        map: &dyn NameMap,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        // A SQL stored procedure of an engine database
        // (`engine_seam::routine`).
        if let Some(r) = Box::pin(self.engine_sql_call(cx, original, more, format, out)).await {
            return r;
        }
        // A function in a staged rollout: its calls are
        // counted per version (`exec::logic_rollout`).
        let pick = self.rollout_pick(original).await;
        let called = std::time::Instant::now();
        // An engine database has no MariaDB schema, so no wrapper routine
        // to forward to: the gateway runs its engine-tier routine directly.
        let direct = match self.engine_db_marker(original, pick).await {
            Ok(m) => m,
            Err(e) => return self.fail(out, &e).await,
        };
        let marker = if let Some(m) = direct {
            Some(m)
        } else {
            let mut tap = Tap {
                inner: &mut *out,
                state: TapState::Idle,
            };
            let step = Box::pin(self.forward(
                cx,
                Bytes::from(sql),
                Some(original),
                more,
                format,
                mapper,
                map,
                &mut tap,
            ))
            .await?;
            if !tap.captured() {
                if let Some((m, v)) = pick {
                    self.rollout_count(cx, m, v, called.elapsed(), step.errored)
                        .await;
                }
                return Ok(step);
            }
            tap.into_marker()
        };
        let Some(marker) = marker else {
            return self
                .fail(
                    out,
                    &SprigError::internal("an engine-tier wrapper returned an unreadable marker"),
                )
                .await;
        };
        let charset = cx.proto.collation;
        let started = std::time::Instant::now();
        let r = self.engine_call(cx, &marker).await;
        if let Some((m, _)) = pick.filter(|(m, _)| *m == marker.module_id) {
            self.rollout_count(cx, m, marker.version, called.elapsed(), r.is_err())
                .await;
        }
        match r {
            Ok((v, event, result)) => {
                tracing::debug!(
                    module = v.module_id,
                    version = v.version,
                    elapsed_ms = started.elapsed().as_millis(),
                    "engine-tier call"
                );
                let cols = v.columns_for(&result);
                let defs: Vec<ColumnDef> = cols.iter().map(|c| out_column(c, charset)).collect();
                let row = EngineVersion::row_with(&cols, &event, &result);
                let st = self.status();
                out.begin_rows(&defs, format).await?;
                match format {
                    RowFormat::Text => {
                        let vals: Vec<Option<&[u8]>> = row
                            .iter()
                            .map(|c| c.as_deref().map(str::as_bytes))
                            .collect();
                        out.row(RowValues::Text(&vals)).await?;
                    }
                    RowFormat::Binary => {
                        let vals: Vec<Value> = row
                            .iter()
                            .zip(&cols)
                            .map(|(t, c)| binary_value(t.as_ref(), c.ty))
                            .collect();
                        out.row(RowValues::Binary(&vals)).await?;
                    }
                }
                out.end_rows(EndOfRows {
                    status: st | StatusFlags::MORE_RESULTS_EXISTS,
                    warnings: 0,
                })
                .await?;
                let fin = if more {
                    st | StatusFlags::MORE_RESULTS_EXISTS
                } else {
                    st
                };
                out.ok(OkPacket::new(fin)).await?;
                Ok(Step {
                    errored: false,
                    status: Some(fin),
                })
            }
            Err(e) => self.fail(out, &e).await,
        }
    }

    /// A `CALL` of an engine-tier function or procedure of an engine
    /// database: the marker the gateway runs itself, with the version a
    /// staged rollout picked (`pick`). `None` when the call names anything
    /// else (it is forwarded as before).
    ///
    /// # Errors
    /// 39960 for arguments other than constants; 1305 for a routine the
    /// engine database doesn't have.
    async fn engine_db_marker(
        &mut self,
        original: &[u8],
        pick: Option<(u64, u64)>,
    ) -> Result<Option<Marker>> {
        let Some((db, name)) = super::logic_rollout::call_target(original) else {
            return Ok(None);
        };
        let Some(db) = db.or_else(|| self.current_logical()) else {
            return Ok(None);
        };
        if !self.engine_database_named(&db) {
            return Ok(None);
        }
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Ok(None);
        };
        let cat = match ts.catalog() {
            Some(c) => Arc::clone(c),
            None => ts.refresh().await?,
        };
        let Some(row) = cat
            .database(&db)
            .or_else(|| cat.database(&db.to_ascii_lowercase()))
            .cloned()
        else {
            return Ok(None);
        };
        let svc = Arc::clone(ts.services());
        let callable = {
            let mut conn = svc.records.begin(ts.tenant).await?;
            sprig_logic::LogicStore::default()
                .callable(&mut *conn, row.db_id.0, &name)
                .await?
        };
        // An engine database holds no MariaDB routines: a name the logic
        // records don't know doesn't exist, as MariaDB would say.
        let Some(f) = callable else {
            return Err(SprigError::standard(
                1305,
                *b"42000",
                format!("PROCEDURE {}.{name} does not exist", row.name),
            ));
        };
        let (Some(active), Some("engine")) = (f.version, f.tier.as_deref()) else {
            return Ok(None);
        };
        let version = match pick {
            Some((m, v)) if m == f.module_id => v,
            _ => active,
        };
        Ok(Some(Marker {
            module_id: f.module_id,
            version,
            args: call_args(original)?,
        }))
    }

    /// Runs the version a marker names: loads it (cached), resolves the
    /// budgets for the session's tenant and database, and runs it with
    /// this session as its `db`.
    async fn engine_call(
        &mut self,
        cx: &mut ExecCtx<'_>,
        marker: &Marker,
    ) -> Result<(Arc<EngineVersion>, String, serde_json::Value)> {
        // `logic.max_call_depth`: `db.call` nests engine
        // calls on this task.
        let depth = LOGIC_DEPTH.try_with(|d| *d).unwrap_or(0);
        if depth >= MAX_CALL_DEPTH {
            return Err(SprigError::new(
                SprigCode::LogicCallDepth,
                format!("logic calls nest deeper than logic.max_call_depth = {MAX_CALL_DEPTH}"),
            ));
        }
        Box::pin(LOGIC_DEPTH.scope(depth + 1, self.engine_call_inner(cx, marker))).await
    }

    #[allow(clippy::too_many_lines)] // the version, budgets, the run and its statements
    async fn engine_call_inner(
        &mut self,
        cx: &mut ExecCtx<'_>,
        marker: &Marker,
    ) -> Result<(Arc<EngineVersion>, String, serde_json::Value)> {
        let current = self.current_logical();
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        let svc = Arc::clone(ts.services());
        let tenant = ts.tenant;
        let cat = match ts.catalog() {
            Some(c) => Arc::clone(c),
            None => ts.refresh().await?,
        };
        let tenant_key = tenant.0;
        let v = if let Some(v) = invoke::cached(tenant_key, marker.module_id, marker.version) {
            v
        } else {
            let mut rtx = svc.records.begin(tenant).await?;
            let v = invoke::load(&mut *rtx, tenant_key, marker.module_id, marker.version).await?;
            rtx.rollback().await?;
            v
        };
        let program = v.runnable()?;
        let args = program.coerce(&v.name, marker.args.clone())?;
        // The code's own database: its budgets, and the default database
        // of its statements (a compiled routine runs in its own schema).
        let db_row = cat.databases.get(sprig_common::ids::DbId(v.db_id)).cloned();
        let mut ctx = cat.setting_ctx(&svc.dc);
        if let Some(r) = &db_row {
            ctx = ctx.with_db(r.db_id);
        } else if let Some(db) = current.and_then(|d| cat.database(&d).map(|r| r.db_id)) {
            ctx = ctx.with_db(db);
        }
        let (mut limits, policy) =
            sprig_logic::settings::limits(&svc.settings, &ctx, Some(&cat.settings));
        // A schedule's run (the session the schedule runner opened) is a
        // job: its code runs under `logic.job_budget_ms`, the bound the
        // runner holds the whole run to, not under the procedure's
        // `logic.function_budget_ms` (SE1782).
        if cx.session.handle().listener() == crate::engine_schedules::LISTENER {
            limits.wall = std::time::Duration::from_millis(
                svc.settings
                    .get(
                        &sprig_logic::settings::JOB_BUDGET_MS,
                        &ctx,
                        Some(&cat.settings),
                    )
                    .max(1),
            );
        }
        let wire = Wire {
            persona: self.persona,
            caps: cx.proto.caps,
        };
        let (tx, mut rx) = mpsc::channel::<DbRequest>(1);
        let info = serde_json::json!({
            "user": ts.principal.user.clone(),
            "tenant": tenant_key,
            "database": db_row.as_ref().map(|r| r.name.clone()),
            "function": v.name.clone(),
            "version": v.version,
        });
        // Inside a test run (`exec::logic_test`), a nested call sends no
        // outbound calls and meets the run's refusals.
        let testing = super::logic_test::in_test_run();
        let outbound: Arc<dyn sprig_logic::engine::outbound::Outbound> = if testing {
            Arc::new(sprig_logic::testrun::MockOutbound {
                policy,
                mocks: Vec::new(),
                rec: Arc::new(sprig_logic::testrun::Recorder::default()),
            })
        } else {
            Arc::new(HttpOutbound::new(policy))
        };
        let host = Host {
            db: Arc::new(ChannelDb(tx)),
            outbound,
            default_db: db_row.map(|r| r.name.clone()),
            info,
        };
        let run = program.run(args, host, limits);
        tokio::pin!(run);
        // In autocommit, a call
        // that writes runs in its own transaction, opened before its first
        // write and committed at the end (rolled back on an error).
        let mut opened = false;
        let outcome = loop {
            tokio::select! {
                biased;
                r = &mut run => break r,
                Some((op, reply)) = rx.recv() => {
                    if testing
                        && let sprig_logic::testrun::StmtClass::Refused(why) =
                            sprig_logic::testrun::classify(&op.sql)
                    {
                        let _ = reply.send(Err(SprigError::new(SprigCode::LogicUnsupported, why)));
                        continue;
                    }
                    if !opened && matches!(op.shape, eb::Shape::Exec | eb::Shape::Call | eb::Shape::Sprig) {
                        let st = self.status();
                        if st.contains(StatusFlags::AUTOCOMMIT) && !st.contains(StatusFlags::IN_TRANS) {
                            if let Err(e) = self.session_stmt(cx, "START TRANSACTION", wire).await {
                                let _ = reply.send(Err(e));
                                continue;
                            }
                            opened = true;
                        }
                    }
                    let r = self.engine_db(cx, op, wire).await;
                    let _ = reply.send(r);
                }
            }
        };
        if opened {
            let end = if outcome.is_ok() {
                "COMMIT"
            } else {
                "ROLLBACK"
            };
            let e = self.session_stmt(cx, end, wire).await;
            if outcome.is_ok() {
                e?;
            }
        }
        let outcome = outcome?;
        Ok((Arc::clone(&v), outcome.event, outcome.result))
    }

    /// One `Sprig.Db.*` statement, run as if the client had sent it.
    pub(super) async fn engine_db(
        &mut self,
        cx: &mut ExecCtx<'_>,
        op: DbOp,
        wire: Wire,
    ) -> Result<Reply> {
        let mut sink = Collect {
            wire,
            columns: Vec::new(),
            rows: Vec::new(),
            affected: None,
            error: None,
            done: false,
        };
        let text = Bytes::from(op.sql.into_bytes());
        let attrs = QueryAttrs::default();
        let fut = Box::pin(self.tenant_text(cx, &text, &attrs, false, RowFormat::Text, &mut sink));
        fut.await?;
        if let Some(e) = sink.error {
            return Err(e);
        }
        Ok(match (op.shape, sink.affected) {
            (eb::Shape::Exec, Some(n)) => Reply::Affected(n),
            _ => Reply::Rows {
                columns: sink.columns,
                rows: sink.rows,
            },
        })
    }
}

/// The arguments of `CALL [db.]name(constants)` as values (none for
/// `CALL name` or `CALL name()`).
///
/// # Errors
/// 39960 when an argument isn't a constant (a variable, an expression).
fn call_args(original: &[u8]) -> Result<Vec<serde_json::Value>> {
    let text = String::from_utf8_lossy(original);
    let mut t = text.trim_start();
    while let Some(r) = t.strip_prefix("/*") {
        t = r.split_once("*/").map_or("", |x| x.1).trim_start();
    }
    let rest = t
        .get(4..)
        .unwrap_or("")
        .trim()
        .trim_end_matches(';')
        .trim_end();
    if !rest.contains('(') {
        return Ok(Vec::new());
    }
    invoke::select_calls(&format!("SELECT {rest}"))
        .and_then(|c| c.into_iter().next())
        .map(|c| c.args)
        .ok_or_else(|| {
            SprigError::new(
                SprigCode::NotOnEngine,
                "a CALL of an engine database's routine takes constant arguments",
            )
        })
}

// ---- SELECT f(constants) of engine-tier functions --------------------------

/// Held column definitions of a `SELECT` whose result may be replaced.
enum Held {
    Defs(Vec<ColumnDef>, RowFormat),
    Raw(Vec<Bytes>, RowFormat),
}

/// A sink in front of the client's for a `SELECT` without `FROM`: holds
/// the column definitions until a row or the end, and catches an
/// engine-tier SQL function's 39876 (which MariaDB sends after them).
struct SelectTap<'a> {
    inner: &'a mut dyn ResultSink,
    held: Option<Held>,
    caught: Option<SprigError>,
}

impl SelectTap<'_> {
    async fn release(&mut self) -> Result<()> {
        match self.held.take() {
            Some(Held::Defs(d, f)) => self.inner.begin_rows(&d, f).await,
            Some(Held::Raw(d, f)) => self.inner.begin_rows_raw(&d, f).await,
            None => Ok(()),
        }
    }
}

fn select_marked(e: &SprigError) -> bool {
    let errno = match e.kind {
        sprig_common::ErrorKind::Sprig(c) => c.number(),
        sprig_common::ErrorKind::Backend { errno, .. }
        | sprig_common::ErrorKind::Standard { errno, .. } => errno,
    };
    errno == SprigCode::LogicEngineUnavailable.number()
        && sprig_logic::deploy::select_mark(&e.message).is_some()
}

#[async_trait]
impl ResultSink for SelectTap<'_> {
    fn wire(&self) -> Wire {
        self.inner.wire()
    }

    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        self.held = Some(Held::Defs(columns.to_vec(), format));
        Ok(())
    }

    async fn begin_rows_raw(&mut self, defs: &[Bytes], format: RowFormat) -> Result<()> {
        self.held = Some(Held::Raw(defs.to_vec(), format));
        Ok(())
    }

    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        self.release().await?;
        self.inner.row(values).await
    }

    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        self.release().await?;
        self.inner.raw_row(payload).await
    }

    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        self.release().await?;
        self.inner.end_rows(end).await
    }

    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.release().await?;
        self.inner.ok(ok).await
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        if self.caught.is_none() && select_marked(err) {
            self.held = None;
            self.caught = Some(SprigError {
                kind: err.kind,
                message: err.message.clone(),
                retryable: err.retryable,
                source: None,
            });
            return Ok(());
        }
        self.release().await?;
        self.inner.error(err).await
    }

    async fn column_list(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()> {
        self.inner.column_list(columns, end).await
    }

    async fn local_infile_request(&mut self, file_name: &[u8]) -> Result<()> {
        self.inner.local_infile_request(file_name).await
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        self.inner.local_infile_read().await
    }

    async fn flush(&mut self) -> Result<()> {
        self.inner.flush().await
    }

    fn finished(&self) -> bool {
        self.caught.is_some() || self.inner.finished()
    }
}

impl PassSession {
    /// A `SELECT` without `FROM` that may call engine-tier functions. It
    /// runs as always; when an engine-tier function's SQL form refuses with
    /// its mark, the gateway runs that function for each of its calls with constant
    /// arguments (MariaDB has just checked `EXECUTE` on it), puts the
    /// values in their place as literals, and runs the statement again.
    /// One function per round; calls with other arguments get the 39876.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn tenant_select(
        &mut self,
        cx: &mut ExecCtx<'_>,
        sql: Vec<u8>,
        original: &[u8],
        more: bool,
        format: RowFormat,
        mapper: ResultMapper,
        map: &dyn NameMap,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        // An engine database's functions have no MariaDB wrapper: their
        // constant calls are answered here first.
        match self.select_rewrite(cx, original, None).await {
            Ok(Some(text)) => {
                let text = Bytes::from(text.into_bytes());
                let attrs = QueryAttrs::default();
                return Box::pin(self.tenant_text(cx, &text, &attrs, more, format, out)).await;
            }
            Ok(None) => {}
            Err(e) => return self.fail(out, &e).await,
        }
        let caught = {
            let mut tap = SelectTap {
                inner: &mut *out,
                held: None,
                caught: None,
            };
            let step = Box::pin(self.forward(
                cx,
                Bytes::from(sql),
                Some(original),
                more,
                format,
                mapper,
                map,
                &mut tap,
            ))
            .await?;
            match tap.caught.take() {
                None => {
                    tap.release().await?;
                    return Ok(step);
                }
                Some(e) => e,
            }
        };
        let Some(mark) = sprig_logic::deploy::select_mark(&caught.message) else {
            return self.fail(out, &caught).await;
        };
        match self.select_rewrite(cx, original, Some(mark)).await {
            Ok(Some(text)) => {
                let text = Bytes::from(text.into_bytes());
                let attrs = QueryAttrs::default();
                Box::pin(self.tenant_text(cx, &text, &attrs, more, format, out)).await
            }
            Ok(None) => self.fail(out, &caught).await,
            Err(e) => self.fail(out, &e).await,
        }
    }

    /// The statement with the marked function's constant calls replaced
    /// by their values; `None` when there is nothing to replace. With no
    /// `mark` (module, version), the calls of engine-tier functions of
    /// engine databases, at their active versions.
    async fn select_rewrite(
        &mut self,
        cx: &mut ExecCtx<'_>,
        original: &[u8],
        mark: Option<(u64, u64)>,
    ) -> Result<Option<String>> {
        let text = String::from_utf8_lossy(original).into_owned();
        let Some(calls) = invoke::select_calls(&text) else {
            return Ok(None);
        };
        if calls.is_empty() {
            return Ok(None);
        }
        let current = self.current_logical();
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        let cat = match ts.catalog() {
            Some(c) => Arc::clone(c),
            None => ts.refresh().await?,
        };
        let svc = Arc::clone(ts.services());
        let mut conn = svc.records.begin(ts.tenant).await?;
        let store = sprig_logic::LogicStore::default();
        let engine_dbs = crate::engine::catalog::of(&cat).map(|e| e.dbs.clone());
        let mut mine = Vec::new();
        for c in calls {
            let Some(db) = c.db.clone().or_else(|| current.clone()) else {
                continue;
            };
            let Some(row) = cat
                .database(&db)
                .or_else(|| cat.database(&db.to_ascii_lowercase()))
            else {
                continue;
            };
            if mark.is_none() && !engine_dbs.as_ref().is_some_and(|e| e.contains(&row.db_id)) {
                continue;
            }
            let Some(f) = store.callable(&mut *conn, row.db_id.0, &c.name).await? else {
                continue;
            };
            if f.kind != "function" {
                continue;
            }
            match (mark, f.version, f.tier.as_deref()) {
                (Some((m, v)), _, _) if f.module_id == m => mine.push((c, m, v)),
                (None, Some(v), Some("engine")) => mine.push((c, f.module_id, v)),
                _ => {}
            }
        }
        drop(conn);
        let mut edits = Vec::new();
        for (c, module_id, version) in mine {
            let marker = Marker {
                module_id,
                version,
                args: c.args,
            };
            let (_, event, result) = self.engine_call(cx, &marker).await?;
            let v = invoke::scalar(&event, &result)?;
            let lit = eb::literal(&v);
            edits.push((
                c.range,
                match c.alias {
                    Some(a) => format!("{lit} AS `{}`", a.replace('`', "``")),
                    None => lit,
                },
            ));
        }
        if edits.is_empty() {
            return Ok(None);
        }
        Ok(Some(invoke::splice(&text, edits)))
    }
}

// ---- logic functions as HTTP and gRPC endpoints ---------------------------

/// The result row's columns: `event`, then `result` (the event's fields
/// as a JSON object).
fn call_columns(charset: u16) -> Vec<ColumnDef> {
    vec![
        out_column(
            &invoke::OutCol {
                name: "event".into(),
                ty: OutTy::Event,
            },
            charset,
        ),
        ColumnDef {
            col_type: ct::JSON,
            ..out_column(
                &invoke::OutCol {
                    name: "result".into(),
                    ty: OutTy::Json,
                },
                charset,
            )
        },
    ]
}

impl PassSession {
    /// `Functions.Call`: finds
    /// the function in the session's database, checks it is exposed to the
    /// caller's protocol (39789), maps named arguments to the signature,
    /// and runs `CALL db.name(...)` through this session, so `EXECUTE`,
    /// tiers, budgets and the caller's transaction are a SQL `CALL`'s.
    /// Outside a transaction the call runs in its own (`START TRANSACTION`
    /// ... `COMMIT`, rolled back on an error). Answers one row: `event`,
    /// `result` (the event's fields as JSON).
    pub(super) async fn tenant_function_call(
        &mut self,
        cx: &mut ExecCtx<'_>,
        req: invoke::FunctionCall,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        // A front end's own statements may run in internal mode (the
        // document engine's, Redis's); the function's must not, so its
        // code meets the name layer's reserved-name check as any client does.
        let internal = self
            .tenant
            .as_deref_mut()
            .is_some_and(|ts| std::mem::replace(&mut ts.types.internal, false));
        let r = self.function_call(cx, &req).await;
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.types.internal = internal;
        }
        match r {
            Ok((event, result)) => {
                let charset = cx.proto.collation;
                let defs = call_columns(charset);
                let st = self.status();
                out.begin_rows(&defs, format).await?;
                let row = [Some(event), Some(result.to_string())];
                match format {
                    RowFormat::Text => {
                        let vals: Vec<Option<&[u8]>> = row
                            .iter()
                            .map(|c| c.as_deref().map(str::as_bytes))
                            .collect();
                        out.row(RowValues::Text(&vals)).await?;
                    }
                    RowFormat::Binary => {
                        let vals: Vec<Value> = row
                            .iter()
                            .map(|t| binary_value(t.as_ref(), OutTy::Str))
                            .collect();
                        out.row(RowValues::Binary(&vals)).await?;
                    }
                }
                out.end_rows(EndOfRows {
                    status: st | StatusFlags::MORE_RESULTS_EXISTS,
                    warnings: 0,
                })
                .await?;
                let fin = if more {
                    st | StatusFlags::MORE_RESULTS_EXISTS
                } else {
                    st
                };
                out.ok(OkPacket::new(fin)).await?;
                Ok(Step {
                    errored: false,
                    status: Some(fin),
                })
            }
            Err(e) => self.fail(out, &e).await,
        }
    }

    #[allow(clippy::too_many_lines)] // lookup, arguments, the call, its row
    async fn function_call(
        &mut self,
        cx: &mut ExecCtx<'_>,
        req: &invoke::FunctionCall,
    ) -> Result<(String, serde_json::Value)> {
        let protocol = req.protocol.clone();
        let name = req.name.clone();
        let db = req
            .db
            .clone()
            .or_else(|| self.current_logical())
            .ok_or_else(|| SprigError::standard(1046, *b"3D000", "No database selected"))?;
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        let cat = match ts.catalog() {
            Some(c) => Arc::clone(c),
            None => ts.refresh().await?,
        };
        let row = cat
            .database(&db)
            .or_else(|| cat.database(&db.to_ascii_lowercase()))
            .cloned()
            .ok_or_else(|| {
                SprigError::standard(1049, *b"42000", format!("Unknown database '{db}'"))
            })?;
        let svc = Arc::clone(ts.services());
        let callable = {
            let mut conn = svc.records.begin(ts.tenant).await?;
            sprig_logic::LogicStore::default()
                .callable(&mut *conn, row.db_id.0, &name)
                .await?
        };
        let Some(f) = callable else {
            return Err(SprigError::new(
                SprigCode::LogicNotFound,
                format!("no function {name} in database {db}"),
            ));
        };
        if !f.exposed_to(&protocol) {
            return Err(SprigError::new(
                SprigCode::FunctionNotExposed,
                format!(
                    "{name} isn't exposed to {protocol}; deploy it with EXPOSE ({protocol}, ...)"
                ),
            ));
        }
        let params = f.params();
        let args: Vec<serde_json::Value> = match &req.args {
            serde_json::Value::Null => Vec::new(),
            serde_json::Value::Array(a) => a.clone(),
            serde_json::Value::Object(o) => {
                if let Some(k) = o.keys().find(|k| !params.contains(k)) {
                    return Err(SprigError::new(
                        SprigCode::LogicSignatureMismatch,
                        format!(
                            "{name} has no parameter {k} (it takes {})",
                            params.join(", ")
                        ),
                    ));
                }
                params
                    .iter()
                    .map(|p| o.get(p).cloned().unwrap_or(serde_json::Value::Null))
                    .collect()
            }
            other => vec![other.clone()],
        };
        let lits: Vec<String> = args.iter().map(eb::literal).collect();
        let call = format!(
            "CALL `{}`.`{}`({})",
            row.name.replace('`', "``"),
            f.name.replace('`', "``"),
            lits.join(", ")
        );
        let wire = Wire {
            persona: self.persona,
            caps: cx.proto.caps,
        };
        let st = self.status();
        let own = st.contains(StatusFlags::AUTOCOMMIT) && !st.contains(StatusFlags::IN_TRANS);
        if req.read_only && !own {
            // Redis's FCALL_RO inside MULTI: the open transaction can't
            // become read-only.
            return Err(SprigError::new(
                SprigCode::LogicSignatureMismatch,
                format!("{name}: a read-only call can't join an open transaction"),
            ));
        }
        if own {
            let start = if req.read_only {
                "START TRANSACTION READ ONLY"
            } else {
                "START TRANSACTION"
            };
            self.session_stmt(cx, start, wire).await?;
        }
        let r = self
            .engine_db(
                cx,
                DbOp {
                    shape: eb::Shape::Call,
                    sql: call,
                },
                wire,
            )
            .await;
        if own {
            let end = if r.is_ok() { "COMMIT" } else { "ROLLBACK" };
            let e = self.session_stmt(cx, end, wire).await;
            if r.is_ok() {
                e?;
            }
        }
        let Reply::Rows { columns, rows } = r? else {
            return Ok(("output".to_owned(), serde_json::json!({})));
        };
        let Some(first) = rows.first() else {
            return Ok(("output".to_owned(), serde_json::json!({})));
        };
        let mut obj = eb::row_object(&columns, first)?;
        let fields = obj.as_object_mut().map(std::mem::take).unwrap_or_default();
        let mut fields = fields;
        let event = fields
            .shift_remove("event")
            .and_then(|e| e.as_str().map(str::to_owned))
            .unwrap_or_else(|| "output".to_owned());
        // The event's own fields, as declared; undeclared events keep
        // their non-null fields.
        let declared: Option<Vec<String>> = f.signature.as_ref().and_then(|s| {
            s["events"].as_array().and_then(|evs| {
                evs.iter().find(|e| e["name"] == event.as_str()).map(|e| {
                    e["fields"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|x| x["name"].as_str().map(str::to_owned))
                        .collect()
                })
            })
        });
        let kept: serde_json::Map<String, serde_json::Value> = fields
            .into_iter()
            .filter(|(k, v)| match &declared {
                Some(d) => d.contains(k),
                None => !v.is_null(),
            })
            .collect();
        Ok((event, serde_json::Value::Object(kept)))
    }

    /// A statement for the session's own use (transaction control).
    async fn session_stmt(&mut self, cx: &mut ExecCtx<'_>, sql: &str, wire: Wire) -> Result<()> {
        self.engine_db(
            cx,
            DbOp {
                shape: eb::Shape::Exec,
                sql: sql.to_owned(),
            },
            wire,
        )
        .await
        .map(|_| ())
    }
}

#[cfg(test)]
mod call_args_tests {
    use super::call_args;
    use serde_json::json;

    #[test]
    fn constants_by_position() {
        assert_eq!(
            call_args(b"CALL shop.quote(7, 'a', NULL)").unwrap(),
            vec![json!(7), json!("a"), json!(null)]
        );
        assert_eq!(
            call_args(b"/* x */ call `shop`.`quote`(1.5);").unwrap(),
            vec![json!(1.5)]
        );
        assert!(call_args(b"CALL quote()").unwrap().is_empty());
        assert!(call_args(b"CALL quote").unwrap().is_empty());
    }

    #[test]
    fn variables_are_refused() {
        assert_eq!(
            call_args(b"CALL quote(@a)").unwrap_err().code(),
            Some(sprig_common::SprigCode::NotOnEngine)
        );
    }
}
