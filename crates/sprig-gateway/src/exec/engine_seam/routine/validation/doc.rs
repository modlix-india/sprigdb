//! Validations on MongoDB collections (ER-906): `CREATE [OR REPLACE]
//! VALIDATION v ON c FOR INSERT, UPDATE LANGUAGE {javascript | kirun |
//! lua} AS ...` where `c` is no table of the engine database but a
//! collection of the MongoDB database of the same name.
//!
//! ```text
//! deploy  TRIGGER on the collection or its database;
//!         the source checked by its runtime; the module, a version (engine
//!         tier), the binding (before_write, enforcement document, object:
//!         the collection's engine object, its events) and the activation in
//!         one record transaction
//! write   the document store's write hook (sprig_doc::docstore::hook), on
//!         every document about to be inserted or replaced, from any writer:
//!         MongoDB's insert, update, findAndModify, bulk writes, $merge and
//!         $out, and SQL's INSERT, REPLACE and UPDATE of the collection; the
//!         collection's validations for the event, in the order they were
//!         created, before the collection's own validator
//! run     the version from the logic records (cached); the document bound
//!         as an after-commit trigger binds a row (KIRun parameters: a
//!         top-level field, old_<field>, op; JavaScript: row, old, op, ctx or
//!         fields; Lua: ctx.row, ctx.old, ctx.trigger), as relaxed Extended
//!         JSON; wall budget logic.validation_budget_ms; db reads run as the
//!         definer, each in a session of its own opened for it (the marked
//!         statement below), and nothing may be written (39862)
//! answer  sprig.reject(m), or a reject or error event with message m: to a
//!         MongoDB client 121 DocumentValidationFailure with errmsg m and
//!         errInfo {failingDocumentId, details: {operatorName:
//!         "sprigValidation", validationName, reason: m}}; to an SQL writer
//!         39863 m; any other error keeps its SprigDB code
//! ```
//!
//! `bypassDocumentValidation` doesn't skip these: it bypasses only the
//! collection's own validator. Deletes aren't checked. A tenant's
//! validations of collections are read from its records at most once a
//! second per node, and again at once after this node's own logic DDL.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bson::{Bson, Document, doc};
use bytes::Bytes;
use serde_json::{Value, json};
use sprig_auth::authz::{Action, Target as AuthzTarget};
use sprig_common::ids::{DbId, TenantId, UserId};
use sprig_common::{SprigCode, SprigError};
use sprig_doc::docstore::Coll;
use sprig_doc::docstore::hook::{Checked, WriteHook};
use sprig_logic::LogicStore;
use sprig_logic::catalog::{BindingRow, DOCUMENT, ModuleRow, NewVersion};
use sprig_logic::declare::{Declaration, TierPref};
use sprig_logic::engine::Program;
use sprig_logic::engine::bridge::{ColKind, Column, DbOp, Reply, Shape};
use sprig_logic::engine::kirun::Host;
use sprig_logic::engine::outbound::HttpOutbound;
use sprig_proto_mongo::errors::MongoError;
use sprig_proto_mysql::StatusFlags;
use tokio::sync::mpsc;

use super::{FRESH, PassSession, Result, VALIDATING, event_message, may_run, writes_refused};
use crate::exec::logic::{ChannelDb, DbRequest};
use crate::exec::tenant::Step;
use crate::http::sql::{Caller, SqlCall, SqlEngine, collect};
use crate::pipeline::{ExecCtx, ResultSink, RowFormat, Wire};
use crate::tenant::TenantServices;

/// `errInfo.details.operatorName` of a refusal by a SprigDB validation.
pub(crate) const OPERATOR: &str = "sprigValidation";

/// The marked statement a definer session runs one `db` read of a
/// validation by: `MARK <nonce> */ {"name", "shape", "sql"}`.
const MARK: &str = "/* sprig doc validation ";

/// Replies above this are refused (a read's rows, as JSON).
const MAX_REPLY: usize = 16 << 20;

/// The node's services the write hook runs validations with.
struct Node {
    svc: Arc<TenantServices>,
    login: Arc<sprig_auth::LoginService>,
    engine: Arc<SqlEngine>,
}

static NODE: OnceLock<Node> = OnceLock::new();

/// Gives the write hook the node's services (once, at start; the hook
/// checks nothing before).
pub(crate) fn init(
    svc: Arc<TenantServices>,
    login: Arc<sprig_auth::LoginService>,
    engine: Arc<SqlEngine>,
) {
    let _ = NODE.set(Node { svc, login, engine });
}

/// One active validation of a collection.
#[derive(Debug)]
struct DocValidation {
    module: u64,
    version: u64,
    name: String,
    db: DbId,
    insert: bool,
    update: bool,
    definer: UserId,
}

/// A tenant's active validations of collections, by the collection's
/// engine object, each collection's in the order they were created.
#[derive(Debug, Default)]
struct DocValidations {
    by_coll: HashMap<u64, Vec<Arc<DocValidation>>>,
}

impl DocValidations {
    fn of(&self, object: u64, update: bool) -> Vec<Arc<DocValidation>> {
        self.by_coll
            .get(&object)
            .map(|l| {
                l.iter()
                    .filter(|v| if update { v.update } else { v.insert })
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }
}

type Cache = HashMap<u64, (Instant, Arc<DocValidations>)>;

static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn cache() -> std::sync::MutexGuard<'static, Cache> {
    CACHE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Forgets `tenant`'s validations of collections as read.
pub(super) fn invalidate(tenant: u64) {
    cache().remove(&tenant);
}

/// The tenant's validations of collections: as read less than [`FRESH`]
/// ago, else read from its records now.
async fn validations(svc: &TenantServices, tenant: TenantId) -> Result<Arc<DocValidations>> {
    if let Some((at, v)) = cache().get(&tenant.0)
        && at.elapsed() < FRESH
    {
        return Ok(Arc::clone(v));
    }
    let store = LogicStore::default();
    let mut conn = svc.records.begin(tenant).await?;
    let bindings = store.doc_validations(&mut *conn).await?;
    let mut by_coll: HashMap<u64, Vec<Arc<DocValidation>>> = HashMap::new();
    for b in bindings {
        let Some(object) = b.object_id else { continue };
        let Some(m) = store.module_by_id(&mut *conn, b.module_id).await? else {
            continue;
        };
        let (true, true, Some(version)) = (
            m.state == "active",
            m.kind == "validation",
            m.active_version,
        ) else {
            continue;
        };
        let events: Vec<&str> = b.events.split(',').map(str::trim).collect();
        by_coll
            .entry(object)
            .or_default()
            .push(Arc::new(DocValidation {
                module: m.module_id,
                version,
                name: m.name,
                db: DbId(m.db_id),
                insert: events.contains(&"insert"),
                update: events.contains(&"update"),
                definer: UserId(m.created_by),
            }));
    }
    drop(conn);
    let v = Arc::new(DocValidations { by_coll });
    cache().insert(tenant.0, (Instant::now(), Arc::clone(&v)));
    Ok(v)
}

/// The document store's write hook (see the module docs).
#[derive(Debug)]
pub(crate) struct DocHook;

impl WriteHook for DocHook {
    fn check<'a>(
        &'a self,
        c: &'a Coll,
        old: Option<&'a Document>,
        new: &'a Document,
    ) -> Checked<'a> {
        Box::pin(check(c, old, new))
    }
}

/// A document as the code sees it: relaxed Extended JSON.
fn doc_json(d: &Document) -> Value {
    Bson::Document(d.clone()).into_relaxed_extjson()
}

async fn check(
    c: &Coll,
    old: Option<&Document>,
    new: &Document,
) -> std::result::Result<(), MongoError> {
    let Some(node) = NODE.get() else {
        return Ok(());
    };
    let tenant = TenantId(c.space.tenant);
    let vals = validations(&node.svc, tenant)
        .await
        .map_err(|e| mongo_error(&e, None, new))?;
    let list = vals.of(u64::from(c.space.object), old.is_some());
    if list.is_empty() {
        return Ok(());
    }
    let event = json!({
        "op": if old.is_some() { "update" } else { "insert" },
        "db": c.meta.db,
        "collection": c.meta.name,
        "before": old.map_or(Value::Null, doc_json),
        "after": doc_json(new),
    });
    for v in &list {
        if let Err(e) = Box::pin(run(node, tenant, v, &event)).await {
            return Err(mongo_error(&e, Some(v), new));
        }
    }
    Ok(())
}

/// A validation's error as the MongoDB writer gets it: a refusal is 121
/// with the message alone and `errInfo`; any other SprigDB error keeps
/// its number, a server error its text.
fn mongo_error(e: &SprigError, v: Option<&DocValidation>, d: &Document) -> MongoError {
    match (e.code(), v) {
        (Some(SprigCode::LogicValidationFailed), Some(v)) => {
            let mut info = Document::new();
            if let Some(id) = d.get("_id") {
                info.insert("failingDocumentId", id.clone());
            }
            info.insert(
                "details",
                doc! {"operatorName": OPERATOR, "validationName": &v.name, "reason": &e.message},
            );
            MongoError::new(
                sprig_doc::validate::DOCUMENT_VALIDATION_FAILURE,
                e.message.clone(),
            )
            .with_extra(doc! {"errInfo": info})
        }
        (Some(c), _) => MongoError::new(i32::from(c.number()), e.message.clone()),
        (None, _) => MongoError::new(
            sprig_proto_mongo::errors::code::INTERNAL_ERROR,
            e.message.clone(),
        ),
    }
}

/// The SQL error of a store error a validation of a collection raised (an
/// SQL writer of the collection gets 39863 with the message, or the
/// code's own SprigDB error); `None` for any other store error.
pub(crate) fn sql_error_of(e: &MongoError) -> Option<SprigError> {
    let ours = e
        .extra
        .as_ref()
        .and_then(|x| x.get_document("errInfo").ok())
        .and_then(|i| i.get_document("details").ok())
        .and_then(|d| d.get_str("operatorName").ok())
        == Some(OPERATOR);
    if e.code == sprig_doc::validate::DOCUMENT_VALIDATION_FAILURE && ours {
        return Some(SprigError::new(
            SprigCode::LogicValidationFailed,
            e.message.clone(),
        ));
    }
    let n = u16::try_from(e.code)
        .ok()
        .filter(|n| (39860..=39877).contains(n))?;
    SprigCode::from_number(n).map(|c| SprigError::new(c, e.message.clone()))
}

/// One validation on one document (see the module docs).
async fn run(node: &Node, tenant: TenantId, v: &DocValidation, event: &Value) -> Result<()> {
    let svc = &node.svc;
    let cat = svc.settings_catalog(tenant).await?;
    let ver = if let Some(x) = sprig_logic::invoke::cached(tenant.0, v.module, v.version) {
        x
    } else {
        let mut conn = svc.records.begin(tenant).await?;
        sprig_logic::invoke::load_any(&mut *conn, tenant.0, v.module, v.version).await?
    };
    let program = ver.program.as_ref().ok_or_else(|| {
        SprigError::new(
            SprigCode::LogicEngineUnavailable,
            format!("{}: the {} runtime isn't built", ver.name, ver.runtime),
        )
    })?;
    let db_row = cat.databases.get(v.db).cloned();
    let mut sctx = cat.setting_ctx(&svc.dc);
    if let Some(r) = &db_row {
        sctx = sctx.with_db(r.db_id);
    }
    let (mut limits, policy) =
        sprig_logic::settings::limits(&svc.settings, &sctx, Some(&cat.settings));
    limits.wall = Duration::from_millis(
        svc.settings
            .get(
                &sprig_logic::settings::VALIDATION_BUDGET_MS,
                &sctx,
                Some(&cat.settings),
            )
            .max(1),
    );
    limits.wall_setting = "logic.validation_budget_ms";
    let db_name = db_row.as_ref().map(|r| r.name.clone());
    // No session writes here: `ctx.user` is the definer.
    let definer = sprig_auth::TenantAuth::of(&cat)
        .and_then(|a| a.user(v.definer))
        .map(|u| u.row.name.clone());
    let mut ctx = json!({
        "user": definer,
        "tenant": tenant.0,
        "database": db_name,
        "function": ver.name,
        "version": ver.version,
        "trigger": event,
    });
    let params: Vec<String> = match program {
        Program::Kirun(p) => p.params().to_vec(),
        _ => Vec::new(),
    };
    let args =
        crate::exec::change_trigger::args(&ver.runtime, &params, &ver.signature, event, &mut ctx);
    let (tx, mut rx) = mpsc::channel::<DbRequest>(1);
    let host = Host {
        db: Arc::new(ChannelDb(tx)),
        outbound: Arc::new(HttpOutbound::new(policy)),
        default_db: db_name.clone(),
        info: ctx,
    };
    let run = program.run(args, host, limits);
    tokio::pin!(run);
    let outcome = loop {
        tokio::select! {
            biased;
            r = &mut run => break r,
            Some((op, reply)) = rx.recv() => {
                let op: DbOp = op;
                let r = if may_run(&op) {
                    Box::pin(definer_read(node, tenant, v, db_name.as_deref(), op)).await
                } else {
                    Err(writes_refused(&v.name, &op.sql))
                };
                let _ = reply.send(r);
            }
        }
    }?;
    if matches!(outcome.event.as_str(), "reject" | "error") {
        return Err(SprigError::new(
            SprigCode::LogicValidationFailed,
            event_message(&outcome.result),
        ));
    }
    Ok(())
}

/// The marked request of one `db` read.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ReadRequest {
    name: String,
    shape: String,
    sql: String,
}

fn shape_name(s: Shape) -> &'static str {
    match s {
        Shape::One => "one",
        Shape::Many => "many",
        Shape::Call => "call",
        Shape::Exec => "exec",
        Shape::Sprig => "sprig",
    }
}

fn shape_of(s: &str) -> Option<Shape> {
    Some(match s {
        "one" => Shape::One,
        "many" => Shape::Many,
        "call" => Shape::Call,
        "exec" => Shape::Exec,
        "sprig" => Shape::Sprig,
        _ => return None,
    })
}

fn kind_name(k: ColKind) -> &'static str {
    match k {
        ColKind::Int => "int",
        ColKind::Float => "float",
        ColKind::Str => "str",
        ColKind::Json => "json",
    }
}

fn kind_of(s: &str) -> ColKind {
    match s {
        "int" => ColKind::Int,
        "float" => ColKind::Float,
        "json" => ColKind::Json,
        _ => ColKind::Str,
    }
}

/// A read's reply as the marked statement's one value.
fn encode(r: &Reply) -> String {
    match r {
        Reply::Rows { columns, rows } => json!({
            "columns": columns.iter().map(|c| json!([c.name, kind_name(c.kind)])).collect::<Vec<_>>(),
            "rows": rows,
        })
        .to_string(),
        Reply::Affected(n) => json!({"affected": n}).to_string(),
    }
}

fn decode(text: &str) -> Result<Reply> {
    let bad = || SprigError::internal("a validation's read answered an unreadable reply");
    let v: Value = serde_json::from_str(text).map_err(|_| bad())?;
    if let Some(n) = v.get("affected").and_then(Value::as_u64) {
        return Ok(Reply::Affected(n));
    }
    let columns = v["columns"]
        .as_array()
        .ok_or_else(bad)?
        .iter()
        .map(|c| Column {
            name: c[0].as_str().unwrap_or_default().to_owned(),
            kind: kind_of(c[1].as_str().unwrap_or_default()),
        })
        .collect();
    let rows = serde_json::from_value(v["rows"].clone()).map_err(|_| bad())?;
    Ok(Reply::Rows { columns, rows })
}

/// One `db` read of validation `v`, as its definer, in a session of its
/// own: the marked statement [`PassSession::doc_validation_read`] answers.
async fn definer_read(
    node: &Node,
    tenant: TenantId,
    v: &DocValidation,
    db: Option<&str>,
    op: DbOp,
) -> Result<Reply> {
    let name = crate::inherited::tenant_name(&node.svc, tenant).await?;
    let principal = crate::triggers::principal_of(&node.login, tenant.0, &name, v.definer.0)
        .await
        .map_err(|e| {
            if e.code() == Some(SprigCode::LogicNotFound) {
                SprigError::standard(
                    1449,
                    *b"HY000",
                    format!(
                        "The user specified as a definer of validation {} (user id {}) does not \
                         exist",
                        v.name, v.definer.0
                    ),
                )
            } else {
                e
            }
        })?;
    let caller = Caller {
        principal,
        peer: SocketAddr::from(([127, 0, 0, 1], 0)),
        tls: None,
        listener: "logic",
        generation: 0,
        authorization: None,
        client_dc: None,
    };
    let req = ReadRequest {
        name: v.name.clone(),
        shape: shape_name(op.shape).to_owned(),
        sql: op.sql,
    };
    let sql = format!(
        "{MARK}{} */ {}",
        crate::exec::msg_trigger::nonce(),
        serde_json::to_string(&req).unwrap_or_default()
    );
    let call = SqlCall {
        database: db.unwrap_or("-").to_owned(),
        sql,
        multi: false,
    };
    let (tx, rx) = mpsc::channel(4);
    let ((), resp) = tokio::join!(
        node.engine.run(&caller, call, None, tx),
        collect(rx, MAX_REPLY, None)
    );
    let text = resp?
        .results
        .first()
        .and_then(|r| r.rows.first())
        .and_then(|row| row.values.first())
        .and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
        .ok_or_else(|| SprigError::internal("a validation's read answered no reply"))?;
    decode(&text)
}

impl PassSession {
    /// The marked statement of one `db` read of a validation of a
    /// collection (from this process's write hook only): the read runs
    /// in this session (the definer's), and may only read. `None` for
    /// any other statement.
    pub(in crate::exec) async fn doc_validation_read(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        more: bool,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        let Some(rest) = text.strip_prefix(MARK.as_bytes()) else {
            return Ok(None);
        };
        let s = String::from_utf8_lossy(rest).into_owned();
        let req = s
            .split_once(" */ ")
            .filter(|(n, _)| *n == crate::exec::msg_trigger::nonce())
            .and_then(|(_, j)| serde_json::from_str::<ReadRequest>(j).ok())
            .filter(|_| self.tenant.is_some());
        let Some(req) = req else {
            let e = SprigError::standard(
                1064,
                *b"42000",
                "You have an error in your SQL syntax: a validation's read isn't a client statement",
            );
            return self.fail(out, &e).await.map(Some);
        };
        let Some(shape) = shape_of(&req.shape) else {
            return self
                .fail(
                    out,
                    &SprigError::internal("a validation's read of no shape"),
                )
                .await
                .map(Some);
        };
        let op = DbOp {
            shape,
            sql: req.sql,
        };
        if !may_run(&op) {
            let e = writes_refused(&req.name, &op.sql);
            return self.fail(out, &e).await.map(Some);
        }
        let wire = Wire {
            persona: self.persona,
            caps: cx.proto.caps,
        };
        let r = VALIDATING
            .scope(req.name, Box::pin(self.engine_db(cx, op, wire)))
            .await;
        match r {
            Ok(reply) => {
                let mut status = self.status();
                if more {
                    status |= StatusFlags::MORE_RESULTS_EXISTS;
                }
                let rows = sprig_types::Rows {
                    columns: vec![crate::pipeline::text_column("reply", cx.proto.collation)],
                    rows: vec![vec![Some(encode(&reply).into_bytes())]],
                };
                crate::exec::types::send_rows(out, &rows, RowFormat::Text, status).await?;
                Ok(Some(Step {
                    errored: false,
                    status: Some(status),
                }))
            }
            Err(e) => self.fail(out, &e).await.map(Some),
        }
    }

    /// `CREATE [OR REPLACE] VALIDATION` on collection `coll` of engine
    /// database `db` (row `row`; see the module docs). Returns the
    /// client's notes.
    #[allow(clippy::too_many_lines)] // checks, the source, then one record transaction
    pub(super) async fn logic_deploy_doc_validation(
        &mut self,
        decl: Declaration,
        row: &sprig_catalog::DatabaseRow,
        coll: &crate::engine::collection::CollTable,
    ) -> Result<Vec<String>> {
        let ts = self
            .tenant
            .as_deref_mut()
            .ok_or_else(|| SprigError::internal("no tenant"))?;
        let catalog = match ts.catalog() {
            Some(c) => Arc::clone(c),
            None => ts.refresh().await?,
        };
        let lctn = ts.lower_case_table_names();
        let db_key = super::database_key(&row.name, lctn);
        let user = ts
            .principal
            .user_id
            .ok_or_else(|| SprigError::internal("a logic deploy without a user"))?;
        let user_name = ts.principal.user.clone();
        // TRIGGER on the collection (its catalog object, `mongo::collcat`)
        // or its database is the right to bind code to its writes.
        let grants = crate::tenant::authz::privileges(ts, &catalog);
        if !grants.unrestricted()
            && !grants.allows(
                Action::Trigger,
                AuthzTarget::Object {
                    db_key: &db_key,
                    db: row.db_id,
                    object: coll.def.object,
                },
            )
        {
            return Err(SprigError::standard(
                1142,
                *b"42000",
                format!(
                    "TRIGGER command denied to user '{user_name}' for table '{}'",
                    coll.name
                ),
            ));
        }
        let events: Vec<String> = if decl.events.is_empty() {
            vec!["insert".into(), "update".into()]
        } else {
            decl.events.clone()
        };
        // The source, checked by the runtime that will run it. A
        // document's fields aren't fixed: any parameter name binds the
        // field of that name (`null` when the document has none).
        let (sig, mut sig_json) = super::signature(&decl, &events, &coll.name);
        sig_json["validation"] = json!({"collection": coll.name, "events": events});
        match decl.runtime {
            sprig_logic::compiler::Runtime::Kirun => {
                let missing = sprig_logic::engine::kirun::Prepared::new(&decl.body)?
                    .missing_functions()
                    .await;
                if !missing.is_empty() {
                    return Err(SprigError::new(
                        SprigCode::LogicUnsupported,
                        format!(
                            "{} calls functions no tier can run: {}",
                            decl.name,
                            missing.join(", ")
                        ),
                    ));
                }
                Program::new("kirun", &decl.name, &decl.body, sig)?;
            }
            sprig_logic::compiler::Runtime::Javascript | sprig_logic::compiler::Runtime::Lua => {
                Program::new(decl.runtime.as_str(), &decl.name, &decl.body, sig)?;
            }
            sprig_logic::compiler::Runtime::Sql => {
                return Err(SprigError::new(
                    SprigCode::LogicUnsupported,
                    format!(
                        "validation {}: validations are written in javascript, kirun or lua",
                        decl.name
                    ),
                ));
            }
        }
        let svc = Arc::clone(ts.services());
        let tenant: TenantId = ts.tenant;
        let store = LogicStore::default();
        let mut conn = svc.records.begin(tenant).await?;
        let kind = decl.kind.as_str();
        let existing = store
            .module(&mut *conn, row.db_id.0, kind, &decl.name)
            .await?;
        if existing.is_some() && !decl.or_replace {
            return Err(SprigError::standard(
                1304,
                *b"42000",
                format!("VALIDATION {} already exists", decl.name),
            ));
        }
        let (module, exists) = match existing {
            Some(mut m) => {
                decl.runtime.as_str().clone_into(&mut m.runtime);
                "definer".clone_into(&mut m.security);
                TierPref::Engine.as_str().clone_into(&mut m.tier_pref);
                (m, true)
            }
            None => (
                ModuleRow {
                    module_id: sprig_catalog::store::rec::CoreRecords::next_ids(
                        &mut *conn,
                        sprig_catalog::store::Counter::Object,
                        1,
                    )
                    .await?,
                    db_id: row.db_id.0,
                    name: decl.name.clone(),
                    kind: kind.to_owned(),
                    runtime: decl.runtime.as_str().to_owned(),
                    security: "definer".to_owned(),
                    tier_pref: TierPref::Engine.as_str().to_owned(),
                    active_version: None,
                    state: "active".to_owned(),
                    created_by: user.0,
                },
                false,
            ),
        };
        let mut binding = store
            .binding(&mut *conn, module.module_id)
            .await?
            .unwrap_or(BindingRow {
                binding_id: 0,
                module_id: module.module_id,
                object_id: None,
                column_name: None,
                timing: String::new(),
                events: String::new(),
                when_fields: Vec::new(),
                enforcement: None,
                state: String::new(),
            });
        // A validation that is a table's CHECK constraint keeps it until
        // it is dropped.
        if binding.enforcement.as_deref() == Some("check") {
            return Err(SprigError::new(
                SprigCode::LogicUnsupported,
                format!(
                    "validation {} is a table's CHECK constraint: DROP VALIDATION {} first, then \
                     create it on the collection",
                    decl.name, decl.name
                ),
            ));
        }
        if exists {
            store
                .update_options(&mut *conn, &module, catalog.version)
                .await?;
        } else {
            store
                .create_module(&mut *conn, &module, catalog.version)
                .await?;
        }
        let version = store.next_version(&mut *conn, module.module_id).await?;
        binding.object_id = Some(coll.def.object.0);
        "before_write".clone_into(&mut binding.timing);
        binding.events = events.join(",");
        binding.enforcement = Some(DOCUMENT.to_owned());
        "active".clone_into(&mut binding.state);
        binding.binding_id = store.put_binding(&mut *conn, &binding).await?;
        let detail = "validations on collections run on the language runtimes in the document \
                      store's write path";
        store
            .add_version(
                &mut *conn,
                module.module_id,
                version,
                &NewVersion {
                    source: &decl.body,
                    signature: sig_json,
                    catalog_version: catalog.version,
                    tier: "engine",
                    placement: json!({
                        "tier": "engine",
                        "reasons": [{"code": "validation.engine", "at": "source", "detail": detail}],
                        "route": null,
                        "objects": [coll.name.clone()],
                        "cost": 0,
                        "check_message": null,
                    }),
                    plsql: None,
                    created_by: user.0,
                },
            )
            .await?;
        sprig_logic::rollout::clear(&mut *conn, module.module_id).await?;
        store
            .activate(&mut *conn, module.module_id, version, catalog.version)
            .await?;
        conn.commit().await?;
        super::invalidate(tenant.0);
        let mut notes = vec![
            format!(
                "validation {} version {version} on collection {}.{} ({}): checked before each \
                 document is written, on the {} runtime",
                decl.name,
                coll.db,
                coll.name,
                events.join(", "),
                decl.runtime.as_str()
            ),
            format!(
                "MongoDB writers get 121 DocumentValidationFailure with the validation's \
                 message; bypassDocumentValidation doesn't skip validation {}",
                decl.name
            ),
        ];
        if decl.rollout.is_some() {
            notes.push(format!(
                "SPRIG_ROLLOUT doesn't apply to validations: version {version} checks every write \
                 now"
            ));
        }
        tracing::info!(%tenant, module = module.module_id, version, collection = %coll.name, name = %decl.name, "validation on a collection deployed");
        Ok(notes)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn reads_travel_as_json() {
        let r = Reply::Rows {
            columns: vec![
                Column {
                    name: "n".into(),
                    kind: ColKind::Int,
                },
                Column {
                    name: "j".into(),
                    kind: ColKind::Json,
                },
            ],
            rows: vec![vec![Some("7".into()), None]],
        };
        assert_eq!(decode(&encode(&r)).unwrap(), r);
        assert_eq!(
            decode(&encode(&Reply::Affected(3))).unwrap(),
            Reply::Affected(3)
        );
        for s in [
            Shape::One,
            Shape::Many,
            Shape::Call,
            Shape::Exec,
            Shape::Sprig,
        ] {
            assert_eq!(shape_of(shape_name(s)), Some(s));
        }
        assert!(decode("{").is_err());
    }

    #[test]
    fn refusals_reach_both_kinds_of_writer() {
        let v = DocValidation {
            module: 1,
            version: 1,
            name: "qty_positive".into(),
            db: DbId(1),
            insert: true,
            update: true,
            definer: UserId(1),
        };
        let d = doc! {"_id": 7, "qty": -1};
        let e = SprigError::new(SprigCode::LogicValidationFailed, "qty must be positive");
        let m = mongo_error(&e, Some(&v), &d);
        assert_eq!(m.code, 121);
        assert_eq!(m.message, "qty must be positive");
        let info = m.extra.as_ref().unwrap().get_document("errInfo").unwrap();
        assert_eq!(info.get_i32("failingDocumentId").unwrap(), 7);
        assert_eq!(
            info.get_document("details").unwrap(),
            &doc! {"operatorName": OPERATOR, "validationName": "qty_positive", "reason": "qty must be positive"}
        );
        // An SQL writer of the collection gets 39863 with the message.
        let back = sql_error_of(&m).unwrap();
        assert_eq!(back.code(), Some(SprigCode::LogicValidationFailed));
        assert_eq!(back.message, "qty must be positive");
        // The code's own errors keep their numbers both ways.
        let budget = SprigError::new(SprigCode::LogicBudgetExceeded, "over budget");
        let m = mongo_error(&budget, Some(&v), &d);
        assert_eq!(m.code, 39864);
        assert_eq!(
            sql_error_of(&m).unwrap().code(),
            Some(SprigCode::LogicBudgetExceeded)
        );
        // The collection's own validator's 121 isn't ours.
        let native = MongoError::new(121, "Document failed validation")
            .with_extra(doc! {"errInfo": {"details": {"operatorName": "$jsonSchema"}}});
        assert!(sql_error_of(&native).is_none());
    }

    #[test]
    fn events_choose_validations() {
        let v = |name: &str, insert, update| {
            Arc::new(DocValidation {
                module: 1,
                version: 1,
                name: name.to_owned(),
                db: DbId(1),
                insert,
                update,
                definer: UserId(1),
            })
        };
        let mut by_coll = HashMap::new();
        by_coll.insert(
            0x4D00_0001,
            vec![v("a", true, true), v("b", false, true), v("c", true, false)],
        );
        let vals = DocValidations { by_coll };
        let names =
            |l: Vec<Arc<DocValidation>>| l.iter().map(|x| x.name.clone()).collect::<Vec<_>>();
        assert_eq!(names(vals.of(0x4D00_0001, false)), ["a", "c"]);
        assert_eq!(names(vals.of(0x4D00_0001, true)), ["a", "b"]);
        assert!(vals.of(0x4D00_0002, true).is_empty());
    }
}
