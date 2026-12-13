//! Plain and unique indexes a user's statement adds to an engine table,
//! built online: `ALTER TABLE t ADD [UNIQUE] INDEX k (...)[, ADD KEY ...]`,
//! `ADD CONSTRAINT c UNIQUE (...)` and `CREATE [UNIQUE] INDEX k ON t
//! (...)`, with no `ALGORITHM = COPY` or `LOCK = SHARED | EXCLUSIVE`
//! (`engine::alter::adds_indexes_only`). The table stays readable and
//! writable while the entries are written:
//!
//! ```text
//! the statement, as usual, with engine::ddl::USER_ONLINE set: each new
//!   index is published IGNORED and without entries (the change waits for
//!   the table's users once, briefly); every write from then on keeps it,
//!   a unique one refusing duplicates among the rows written since, and no
//!   plan reads it. The table gets an online build mark naming them.
//! backfill   Engine::backfill (SE1663, SE1666): each source shard read
//!            on its leader at a snapshot taken after write_only, no row
//!            locks, the table never held; each entry written as a version
//!            at that snapshot through its unit's leader, paced by
//!            ddl.backfill_mb_per_second per shard and ddl.backfill_parallel
//!            shards per node; a unique index then checked from a newer
//!            snapshot (two rows with the same values: 1062)
//! public     ALTER INDEX k NOT IGNORED, a metadata-only change; plans may
//!            read it; the mark goes
//! the client gets the statement's own OK then (affected rows, info)
//! ```
//!
//! A backfill or publish that fails drops the new indexes and answers its
//! error, unless the failure is a leadership move: then the build is left
//! to the next leader (N2P-9). A gateway that dies in between leaves
//! `IGNORED` indexes that writes keep, and the table's job record
//! (`engine::ddljob`), whose heartbeat stops: the node leading the tenant
//! takes it over once it has been quiet for 30 s, at a tenant statement
//! ([`resume_once`], at most every 30 s per tenant), and on any node `ALTER
//! TABLE t ALTER INDEX k NOT IGNORED` (or `VISIBLE`) writes the missing
//! entries before it makes the index public. A full-text or spatial index, and any other change in the
//! same statement, take the usual path (the change holds the table while
//! it writes the entries).
//!
//! A statement that only drops (`DROP INDEX k ON t`, `ALTER TABLE t DROP
//! INDEX k, DROP [COLUMN] c, ...`) moves the indexes it removes (those it
//! names, and those whose every column it drops) out through F1's states
//! first (SE1664): `ALTER INDEX k IGNORED` (`write_only`: no plan reads
//! them, writes keep them), then `delete_only` (writes delete their entries
//! and add none), each one catalog version every node serving the tenant
//! holds before the next; then the statement runs as usual. The table's job
//! record (`drop_index` / `drop_column`) names them meanwhile: drops roll
//! forward, so a drop a stopped gateway left is finished by whoever takes
//! the job over. A statement that fails puts the indexes back as they were.
//!
//! Every job's end is counted (`sprig_ddl_jobs_total {kind, outcome}`, with
//! `sprig_ddl_job_duration_seconds`; N2 M16 step 6), each shard leader
//! counts the rows its backfill reads (`sprig_ddl_backfill_rows_total
//! {shard}`), and `information_schema.SPRIG_DDL_JOBS` shows the jobs in
//! flight with each shard's progress (`engine::ddljob::view_select`).

use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_catalog::{Freshness, TenantCatalog};
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::{ColumnDef, StatusFlags};
use sprig_sql::names::{DdlKind, DdlTarget};

use crate::exec::PassSession;
use crate::exec::QueryAttrs;
use crate::exec::tenant::Step;
use crate::pipeline::{EndOfRows, ExecCtx, ResultSink, RowFormat, RowValues, Wire};
use crate::tenant::TenantServices;

/// Rows per backfill transaction.
const BATCH: usize = 1_000;

/// How long the publish waits for the table's users.
const WAIT: Duration = Duration::from_secs(60);

/// A sink that passes everything on but keeps the statement's final OK.
struct HoldOk<'a> {
    inner: &'a mut dyn ResultSink,
    ok: Option<OkPacket>,
}

#[async_trait]
impl ResultSink for HoldOk<'_> {
    fn wire(&self) -> Wire {
        self.inner.wire()
    }
    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        self.inner.begin_rows(columns, format).await
    }
    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        self.inner.row(values).await
    }
    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        self.inner.raw_row(payload).await
    }
    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        self.inner.end_rows(end).await
    }
    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.ok = Some(ok);
        Ok(())
    }
    async fn error(&mut self, err: &SprigError) -> Result<()> {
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
        self.ok.is_some() || self.inner.finished()
    }
}

fn q(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

impl PassSession {
    /// DDL statement `target` (client text `text`) when it only adds
    /// indexes to an engine table: built online (see the module docs).
    /// `None` for any other statement; one that makes indexes of an
    /// unfinished online build public first writes their entries (then
    /// `None`: it runs as usual).
    #[allow(clippy::too_many_lines)]
    pub(in crate::exec) async fn engine_online_index(
        &mut self,
        cx: &mut ExecCtx<'_>,
        target: &DdlTarget,
        text: &[u8],
        status: StatusFlags,
        out: &mut dyn ResultSink,
    ) -> Option<Result<Step>> {
        // The statement itself comes back here while it runs.
        if crate::engine::ddl::USER_ONLINE.try_with(|_| ()).is_ok()
            || crate::engine::ddl::DROP_STATES.try_with(|()| ()).is_ok()
        {
            return None;
        }
        let DdlTarget::AlterObject {
            kind: DdlKind::Table,
            name,
            ..
        } = target
        else {
            return None;
        };
        let sql = std::str::from_utf8(text).ok()?;
        let adds = crate::engine::alter::adds_indexes_only(sql);
        let drops = if adds {
            None
        } else {
            crate::engine::alter::drops_only(sql)
        };
        let public = if adds || drops.is_some() {
            Vec::new()
        } else {
            crate::engine::alter::made_public(sql)?
        };
        let db = name.db.clone().or_else(|| self.current_logical())?;
        if !self.engine_database_named(&db) {
            return None;
        }
        // A temporary table of that name (it hides the table) takes its
        // own path.
        if self
            .eng
            .temps
            .iter()
            .any(|t| t.name.eq_ignore_ascii_case(&name.name))
        {
            return None;
        }
        let mysql = self.persona == sprig_proto_mysql::Persona::MySql84;
        let ts = self.tenant.as_deref()?;
        let (svc, tenant) = (Arc::clone(ts.services()), ts.tenant);
        if let Some((indexes, columns)) = drops {
            let staged = match drop_states(&svc, tenant, &db, &name.name, &indexes, &columns).await
            {
                Ok(Some(s)) => s,
                // Nothing to move out: the statement runs as usual.
                Ok(None) => return None,
                Err(e) => return Some(self.fail(out, &e).await),
            };
            return Some(self.drop_staged(cx, text, status, out, staged).await);
        }
        if !adds {
            return match resume_named(&svc, tenant, &db, &name.name, &public, mysql).await {
                Ok(()) => None,
                Err(e) => Some(self.fail(out, &e).await),
            };
        }
        let names = Arc::new(Mutex::new(Vec::new()));
        let text = Bytes::copy_from_slice(text);
        let (ran, held) = {
            let mut hold = HoldOk {
                inner: &mut *out,
                ok: None,
            };
            let ran = crate::engine::ddl::USER_ONLINE
                .scope(
                    Arc::clone(&names),
                    Box::pin(self.tenant_text(
                        cx,
                        &text,
                        &QueryAttrs::default(),
                        false,
                        RowFormat::Text,
                        &mut hold,
                    )),
                )
                .await;
            (ran, hold.ok.take())
        };
        let step = match ran {
            Err(e) => return Some(Err(e)),
            Ok(step) => step,
        };
        // An error was answered already: the statement is done. (`None`
        // here sent the caller on to run the statement a second time,
        // and the client got a second error packet as the answer to its
        // next statement: SE1480.)
        let Some(mut ok) = held else {
            return Some(Ok(step));
        };
        let built = names.lock().unwrap_or_else(PoisonError::into_inner).clone();
        match finish(&svc, tenant, &db, &name.name, &built, mysql).await {
            // The session reads the indexes' public version from its next
            // statement on: a change of the table right after it starts
            // from it (it met 1412 when the session's catalog lagged).
            Ok(published) => {
                if let Some(ts) = self.tenant.as_deref_mut() {
                    ts.changed(published);
                }
            }
            Err(e) => return Some(self.fail(out, &e).await),
        }
        if status.contains(StatusFlags::MORE_RESULTS_EXISTS) {
            ok.status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        let st = ok.status;
        if let Err(e) = out.ok(ok).await {
            return Some(Err(e));
        }
        Some(Ok(Step {
            errored: step.errored,
            status: Some(st),
        }))
    }
}

/// A drop whose indexes are in `delete_only` (SE1664): what the statement
/// still has to do, and how to put things back if it fails.
struct Staged {
    svc: Arc<TenantServices>,
    tenant: TenantId,
    db: String,
    table: String,
    object: u32,
    /// The indexes moved out.
    indexes: Vec<String>,
    /// Those of them that were public before.
    were_public: Vec<String>,
}

impl PassSession {
    /// Runs drop statement `text` once its indexes are in `delete_only`
    /// (`staged`): the indexes go, and the job's record with them. A
    /// statement that fails (a column a foreign key needs, say) puts the
    /// indexes back as they were, through `write_only`.
    async fn drop_staged(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &[u8],
        status: StatusFlags,
        out: &mut dyn ResultSink,
        st: Staged,
    ) -> Result<Step> {
        let text = Bytes::copy_from_slice(text);
        let (ran, held) = {
            let mut hold = HoldOk {
                inner: &mut *out,
                ok: None,
            };
            let ran = crate::engine::ddl::DROP_STATES
                .scope(
                    (),
                    Box::pin(self.tenant_text(
                        cx,
                        &text,
                        &QueryAttrs::default(),
                        false,
                        RowFormat::Text,
                        &mut hold,
                    )),
                )
                .await;
            (ran, hold.ok.take())
        };
        let eng = crate::engine::engine()?;
        let (step, mut ok) = match (ran, held) {
            // Not answered (the connection, the store): the job stays, and
            // whoever takes it over finishes the drop.
            (Err(e), _) => return Err(e),
            (Ok(step), None) => {
                // The statement answered its error: the indexes come back.
                if let Err(e) = undrop(&st).await {
                    tracing::warn!(tenant = %st.tenant, db = %st.db, table = %st.table, error = %e, "a failed drop's indexes weren't put back");
                }
                if let Err(e) = eng.end_ddl_job(st.tenant.0, st.object, "rolled_back").await {
                    tracing::warn!(tenant = %st.tenant, error = %e, "a drop's job record wasn't removed");
                }
                return Ok(step);
            }
            (Ok(step), Some(ok)) => (step, ok),
        };
        if let Err(e) = eng.end_ddl_job(st.tenant.0, st.object, "ok").await {
            tracing::warn!(tenant = %st.tenant, error = %e, "a drop's job record wasn't removed");
        }
        if status.contains(StatusFlags::MORE_RESULTS_EXISTS) {
            ok.status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        let s = ok.status;
        out.ok(ok).await?;
        Ok(Step {
            errored: step.errored,
            status: Some(s),
        })
    }
}

/// A drop's first steps (SE1664): the indexes `indexes` names, and those
/// whose every column `columns` drops, leave `public` for `write_only`
/// (`ALTER INDEX k IGNORED`: no plan reads them, writes keep them), then
/// for `delete_only` (writes delete their entries and add none), each one
/// catalog version every node serving the tenant holds before the next.
/// The table's job record (`drop_index` / `drop_column`) names them, so a
/// drop a stopped gateway left is finished by whoever takes it over: drops
/// only roll forward. `None` when there's nothing to move (no such index,
/// or the table has another job in flight: the statement then runs as
/// before).
async fn drop_states(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: &str,
    table: &str,
    indexes: &[String],
    columns: &[String],
) -> Result<Option<Staged>> {
    let cat = svc.cache.get(tenant, Freshness::Latest).await?;
    let Some(def) = crate::autoindex::ddl::table_def(svc, &cat, db, table) else {
        return Ok(None);
    };
    let Ok(object) = crate::engine::object_of(&def) else {
        return Ok(None);
    };
    let gone = |ci: &usize| {
        def.columns
            .get(*ci)
            .is_some_and(|c| columns.iter().any(|n| n.eq_ignore_ascii_case(&c.name)))
    };
    let moving: Vec<&crate::engine::table::Index> = def
        .indexes
        .iter()
        .filter(|x| !x.delete_only)
        .filter(|x| {
            indexes.iter().any(|n| n.eq_ignore_ascii_case(&x.name))
                || (!x.cols.is_empty() && x.cols.iter().all(gone))
        })
        .collect();
    if moving.is_empty() {
        return Ok(None);
    }
    let names: Vec<String> = moving.iter().map(|x| x.name.clone()).collect();
    let were_public: Vec<String> = moving
        .iter()
        .filter(|x| !x.ignored)
        .map(|x| x.name.clone())
        .collect();
    let eng = crate::engine::engine()?;
    let job = crate::engine::ddljob::DdlJob::drop_indexes(object, &names, !columns.is_empty());
    if !eng.put_new_ddl_job(tenant.0, &job).await? {
        return Ok(None);
    }
    let staged = Staged {
        svc: Arc::clone(svc),
        tenant,
        db: db.to_owned(),
        table: table.to_owned(),
        object,
        indexes: names,
        were_public,
    };
    if let Err(e) = to_delete_only(&staged).await {
        // Nothing dropped yet: the indexes come back, and the job goes.
        if let Err(e2) = undrop(&staged).await {
            tracing::warn!(%tenant, db, table, error = %e2, "a drop's indexes weren't put back");
        }
        if let Err(e2) = eng.end_ddl_job(tenant.0, object, "rolled_back").await {
            tracing::warn!(%tenant, error = %e2, "a drop's job record wasn't removed");
        }
        return Err(e);
    }
    Ok(Some(staged))
}

/// `public` → `write_only` → `delete_only` for a drop's indexes, each step
/// held behind the barrier; the job's state follows.
async fn to_delete_only(st: &Staged) -> Result<()> {
    let (svc, tenant) = (&st.svc, st.tenant);
    let eng = crate::engine::engine()?;
    let clause = |names: &[String]| {
        names
            .iter()
            .map(|n| format!("ALTER INDEX {} IGNORED", q(n)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    if !st.were_public.is_empty() {
        let v = crate::autoindex::ddl::alter_published(
            svc,
            tenant,
            &st.db,
            &st.table,
            &clause(&st.were_public),
            WAIT,
            false,
        )
        .await?;
        if let Some(v) = v {
            svc.catalog.hold(tenant, v).await?;
        }
    }
    let v = crate::engine::ddl::DROP_STATES
        .scope(
            (),
            crate::autoindex::ddl::alter_published(
                svc,
                tenant,
                &st.db,
                &st.table,
                &clause(&st.indexes),
                WAIT,
                false,
            ),
        )
        .await?;
    if let Some(v) = v {
        svc.catalog.hold(tenant, v).await?;
    }
    if let Some(mut job) = eng.ddl_job(tenant.0, st.object)? {
        job.state = crate::engine::ddljob::JobState::DeleteOnly;
        eng.put_ddl_job(tenant.0, &job).await?;
    }
    Ok(())
}

/// Puts a drop's indexes back (the statement failed): `delete_only` →
/// `write_only` (`ALTER INDEX k IGNORED` on a `delete_only` index, held
/// behind the barrier), then those that were public are made public
/// again. An index the drop never reached is left as it is.
async fn undrop(st: &Staged) -> Result<()> {
    let (svc, tenant) = (&st.svc, st.tenant);
    let cat = svc.cache.get(tenant, Freshness::Latest).await?;
    let Some(def) = crate::autoindex::ddl::table_def(svc, &cat, &st.db, &st.table) else {
        return Ok(());
    };
    let deleting: Vec<String> = st
        .indexes
        .iter()
        .filter(|n| {
            def.indexes
                .iter()
                .any(|x| x.delete_only && x.name.eq_ignore_ascii_case(n))
        })
        .cloned()
        .collect();
    if !deleting.is_empty() {
        let clause = deleting
            .iter()
            .map(|n| format!("ALTER INDEX {} IGNORED", q(n)))
            .collect::<Vec<_>>()
            .join(", ");
        let v = crate::autoindex::ddl::alter_published(
            svc, tenant, &st.db, &st.table, &clause, WAIT, false,
        )
        .await?;
        if let Some(v) = v {
            svc.catalog.hold(tenant, v).await?;
        }
    }
    let back: Vec<&String> = st
        .were_public
        .iter()
        .filter(|n| def.indexes.iter().any(|x| x.name.eq_ignore_ascii_case(n)))
        .collect();
    if back.is_empty() {
        return Ok(());
    }
    let clause = back
        .iter()
        .map(|n| format!("ALTER INDEX {} NOT IGNORED", q(n)))
        .collect::<Vec<_>>()
        .join(", ");
    crate::autoindex::ddl::alter_published(svc, tenant, &st.db, &st.table, &clause, WAIT, false)
        .await
        .map(|_| ())
}

/// A taken-over drop job of table `object` (`place`: its database and
/// name, `None` once the table went): finished, then its record goes. A
/// failure leaves the record (its heartbeat stops), and the next take-over
/// tries again.
async fn roll_drop_forward(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    object: u32,
    place: Option<&(String, String)>,
    names: &[String],
) {
    if let Some((db, table)) = place {
        match finish_drop(svc, tenant, db, table, names).await {
            Ok(()) => {
                tracing::info!(%tenant, db, table, indexes = ?names, "an unfinished drop was finished");
            }
            Err(e) => {
                tracing::warn!(%tenant, db, table, error = %e, "an unfinished drop failed; it is tried again later");
                return;
            }
        }
    }
    match crate::engine::engine() {
        Ok(eng) => {
            if let Err(e) = eng.end_ddl_job(tenant.0, object, "ok").await {
                tracing::warn!(%tenant, object, error = %e, "a drop's job record wasn't removed");
            }
        }
        Err(e) => tracing::warn!(%tenant, object, error = %e, "a drop's job record wasn't removed"),
    }
}

/// Finishes a drop a stopped gateway left (SE1664): indexes `names` of
/// `db`.`table` that are still there reach `delete_only` (an earlier
/// step may not have run), then go.
async fn finish_drop(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: &str,
    table: &str,
    names: &[String],
) -> Result<()> {
    let cat = svc.cache.get(tenant, Freshness::Latest).await?;
    let Some(def) = crate::autoindex::ddl::table_def(svc, &cat, db, table) else {
        return Ok(());
    };
    let Ok(object) = crate::engine::object_of(&def) else {
        return Ok(());
    };
    let there: Vec<&crate::engine::table::Index> = def
        .indexes
        .iter()
        .filter(|x| names.iter().any(|n| n.eq_ignore_ascii_case(&x.name)))
        .collect();
    if there.is_empty() {
        return Ok(());
    }
    let st = Staged {
        svc: Arc::clone(svc),
        tenant,
        db: db.to_owned(),
        table: table.to_owned(),
        object,
        indexes: there
            .iter()
            .filter(|x| !x.delete_only)
            .map(|x| x.name.clone())
            .collect(),
        were_public: there
            .iter()
            .filter(|x| !x.ignored)
            .map(|x| x.name.clone())
            .collect(),
    };
    if !st.indexes.is_empty() {
        to_delete_only(&st).await?;
    }
    let clause = there
        .iter()
        .map(|x| format!("DROP INDEX {}", q(&x.name)))
        .collect::<Vec<_>>()
        .join(", ");
    crate::autoindex::ddl::alter_published(svc, tenant, db, table, &clause, WAIT, false)
        .await
        .map(|_| ())
}

/// F1's second step for indexes `names` of `db`.`table` (SE1661): those
/// still in `delete_only` move to `write_only` (`ALTER INDEX k IGNORED`, one
/// catalog version), and the build waits until every node serving the
/// tenant holds that version, so every write from then on keeps the
/// entries. The job's record follows. Gives the table's definition as it
/// is now.
async fn to_write_only(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: &str,
    table: &str,
    names: &[String],
) -> Result<Arc<crate::engine::table::TableDef>> {
    let cat = svc.cache.get(tenant, Freshness::Latest).await?;
    let def = crate::autoindex::ddl::table_def(svc, &cat, db, table)
        .ok_or_else(|| SprigError::internal(format!("table {db}.{table} went")))?;
    let deleting: Vec<&String> = names
        .iter()
        .filter(|n| {
            def.indexes
                .iter()
                .any(|x| x.delete_only && x.name.eq_ignore_ascii_case(n))
        })
        .collect();
    if deleting.is_empty() {
        return Ok(def);
    }
    let clause = deleting
        .iter()
        .map(|n| format!("ALTER INDEX {} IGNORED", q(n)))
        .collect::<Vec<_>>()
        .join(", ");
    let published =
        crate::autoindex::ddl::alter_published(svc, tenant, db, table, &clause, WAIT, false)
            .await?;
    if let Some(v) = published {
        svc.catalog.hold(tenant, v).await?;
    }
    let eng = crate::engine::engine()?;
    if let Ok(o) = crate::engine::object_of(&def)
        && let Some(mut job) = eng.ddl_job(tenant.0, o)?
    {
        job.state = crate::engine::ddljob::JobState::WriteOnly;
        eng.put_ddl_job(tenant.0, &job).await?;
    }
    let cat = svc.cache.get(tenant, Freshness::Latest).await?;
    crate::autoindex::ddl::table_def(svc, &cat, db, table)
        .ok_or_else(|| SprigError::internal(format!("table {db}.{table} went")))
}

/// Writes the entries of the new indexes `built` of `db`.`table`, then
/// makes them public; on a failure they are dropped. Either way the
/// table's online build mark goes. `mysql`: a duplicate's key is named as
/// MySQL names it.
async fn finish(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: &str,
    table: &str,
    built: &[String],
    mysql: bool,
) -> Result<Option<u64>> {
    if built.is_empty() {
        return Ok(None);
    }
    let eng = crate::engine::engine()?;
    let mut object = None;
    // The job's heartbeat while it runs (SE1660): a quiet job is taken
    // over by the node leading the tenant; a build whose statement went
    // away is taken over here too (SE2056).
    let mut beat: Option<crate::engine::ddljob::Heartbeat> = None;
    let r = async {
        // delete_only → write_only behind the barrier first (SE1661).
        let def = to_write_only(svc, tenant, db, table, built).await?;
        object = crate::engine::object_of(&def).ok();
        if let Some(o) = object {
            let job = eng.ddl_job(tenant.0, o).ok().flatten().map_or(0, |j| j.job);
            beat = Some(crate::engine::ddljob::Heartbeat::start(
                eng,
                tenant.0,
                o,
                job,
                "online build",
            ));
        }
        let cache = svc.cache.clone();
        let (d, t) = (db.to_owned(), table.to_owned());
        let svc2 = Arc::clone(svc);
        let version_now = move || {
            let cat = cache.cached(tenant)?;
            crate::autoindex::ddl::table_def(&svc2, &cat, &d, &t).map(|x| x.version)
        };
        for n in built {
            let (rows, _) = eng
                .backfill(
                    tenant.0,
                    &def,
                    n,
                    BATCH,
                    Duration::ZERO,
                    &version_now,
                    mysql,
                )
                .await?;
            tracing::info!(%tenant, db, table, index = %n, rows, "online index: entries written");
        }
        let clause = built
            .iter()
            .map(|n| format!("ALTER INDEX {} NOT IGNORED", q(n)))
            .collect::<Vec<_>>()
            .join(", ");
        crate::autoindex::ddl::alter_published(svc, tenant, db, table, &clause, WAIT, false).await
    }
    .await;
    if let Some(b) = beat.take() {
        b.finish();
    }
    if let Err(e) = &r
        && leadership_moved(e)
        && let Some(o) = object
        && crate::node_engine::table_led_elsewhere(tenant.0, o)
    {
        // A leadership move: the job's record stays, and the next leader
        // carries the build on (N2P-9: moves aren't excluded).
        tracing::info!(%tenant, db, table, "online index build stopped by a leadership move; the next leader finishes it");
        return r;
    }
    if let Err(e) = &r {
        tracing::warn!(%tenant, db, table, error = %e, "online index build failed; its indexes are dropped");
        let clause = built
            .iter()
            .map(|n| format!("DROP INDEX {}", q(n)))
            .collect::<Vec<_>>()
            .join(", ");
        if let Err(e2) =
            crate::autoindex::ddl::alter(svc, tenant, db, table, &clause, WAIT, false).await
        {
            tracing::warn!(%tenant, db, table, error = %e2, "an unfinished online index wasn't dropped");
        }
    }
    let outcome = if r.is_ok() { "ok" } else { "rolled_back" };
    if let Some(o) = object
        && let Err(e) = eng.end_ddl_job(tenant.0, o, outcome).await
    {
        tracing::warn!(%tenant, db, table, error = %e, "an online build mark wasn't removed");
    }
    r
}

/// Whether a build's error is a leadership move, after which the next
/// leader carries the build on: never a refusal of the build itself (a
/// unique index over duplicates, 1062), which drops it. With shard leaders
/// spread a split table is always led elsewhere in part, so that alone
/// can't tell a move (SE2282).
fn leadership_moved(e: &SprigError) -> bool {
    use sprig_common::SprigCode;
    matches!(
        e.code(),
        Some(SprigCode::ShardMoved | SprigCode::NotLeader | SprigCode::CommitOutcomeUnknown)
    ) || (e.protocol().mysql_errno == 1213 && e.message.contains("leader changed"))
}

/// `ALTER TABLE db.table ALTER INDEX k NOT IGNORED` for indexes `names`:
/// those an unfinished online build left get their entries first. The
/// statement itself then makes them public (and a failure here answers
/// the backfill's error, leaving them as they were).
async fn resume_named(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: &str,
    table: &str,
    names: &[String],
    mysql: bool,
) -> Result<()> {
    let cat = svc.cache.get(tenant, Freshness::Latest).await?;
    let Some(def) = crate::autoindex::ddl::table_def(svc, &cat, db, table) else {
        return Ok(());
    };
    let Ok(object) = crate::engine::object_of(&def) else {
        return Ok(());
    };
    let eng = crate::engine::engine()?;
    let Some((_, _, marked)) = eng
        .online_marks(tenant.0)?
        .into_iter()
        .find(|(o, _, _)| *o == object)
    else {
        return Ok(());
    };
    let unfinished: Vec<&String> = marked
        .iter()
        .filter(|m| names.iter().any(|n| n.eq_ignore_ascii_case(m)))
        .collect();
    if unfinished.is_empty() {
        return Ok(());
    }
    // Any still in delete_only reach write_only first (SE1661).
    let owned: Vec<String> = unfinished.iter().map(|s| (*s).clone()).collect();
    let def = to_write_only(svc, tenant, db, table, &owned).await?;
    let cache = svc.cache.clone();
    let (d, t) = (db.to_owned(), table.to_owned());
    let svc2 = Arc::clone(svc);
    let version_now = move || {
        let cat = cache.cached(tenant)?;
        crate::autoindex::ddl::table_def(&svc2, &cat, &d, &t).map(|x| x.version)
    };
    for n in &unfinished {
        let (rows, _) = eng
            .backfill(
                tenant.0,
                &def,
                n,
                BATCH,
                Duration::ZERO,
                &version_now,
                mysql,
            )
            .await?;
        tracing::info!(%tenant, db, table, index = %n, rows, "online index: unfinished build's entries written");
    }
    // What the mark names and the statement doesn't stays marked.
    let rest: Vec<&str> = marked
        .iter()
        .filter(|m| !unfinished.contains(m))
        .map(String::as_str)
        .collect();
    if rest.is_empty() {
        eng.end_ddl_job(tenant.0, object, "ok").await
    } else if let Some(mut job) = eng.ddl_job(tenant.0, object)? {
        job.indexes = rest.iter().map(|s| (*s).to_owned()).collect();
        eng.put_ddl_job(tenant.0, &job).await
    } else {
        Ok(())
    }
}

/// How often a tenant's statements look for online builds to take over.
const RESUME_EVERY: Duration = Duration::from_secs(30);

/// At a tenant's engine statement, at most every 30 s per tenant and
/// process: the online builds whose owner went quiet (an earlier process
/// of this node, or a node that no longer leads the tenant: SE1660) are
/// taken over and finished in the background (their indexes' entries
/// written, then made public), and records naming no unfinished index go.
#[allow(clippy::too_many_lines)] // each kind of job taken over in turn
pub(in crate::exec) fn resume_once(svc: &Arc<TenantServices>, cat: &TenantCatalog) {
    static SEEN: OnceLock<Mutex<std::collections::HashMap<u64, std::time::Instant>>> =
        OnceLock::new();
    let tenant = cat.tenant;
    {
        let mut seen = SEEN
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let now = std::time::Instant::now();
        if seen
            .get(&tenant.0)
            .is_some_and(|t| now.duration_since(*t) < RESUME_EVERY)
        {
            return;
        }
        seen.insert(tenant.0, now);
    }
    let Ok(eng) = crate::engine::engine() else {
        return;
    };
    let jobs = match eng.ddl_jobs(tenant.0) {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!(%tenant, error = %e, "online schema change jobs not read");
            return;
        }
    };
    let now = crate::engine::ddljob::now_ms();
    let mut work = Vec::new();
    for job in jobs {
        // A quiet owner's, or one of this process whose statement went
        // away (SE2056).
        if !job.abandoned(now) && !crate::engine::ddljob::released(tenant.0, &job) {
            continue;
        }
        let (object, names) = (job.object, job.indexes.clone());
        let row = cat.objects.iter().find(|o| {
            u64::from(object) == o.object_id.0
                && o.kind == sprig_catalog::ObjectKind::Table
                && o.state != sprig_catalog::ObjectState::Dropped
        });
        let place =
            row.and_then(|o| Some((cat.databases.get(o.db_id)?.name.clone(), o.name.clone())));
        work.push((job, object, place, names));
    }
    if work.is_empty() {
        return;
    }
    let svc = Arc::clone(svc);
    tokio::spawn(async move {
        for (job, object, place, names) in work {
            // Taken over only if no other node took it first.
            match eng.adopt_ddl_job(tenant.0, &job).await {
                Ok(Some(_)) => {}
                Ok(None) => continue,
                Err(e) => {
                    tracing::warn!(%tenant, object, error = %e, "an online schema change job wasn't taken over");
                    continue;
                }
            }
            // A rewrite rolls back (SE1665): nothing of it was visible.
            if job.kind == crate::engine::ddljob::JobKind::Rewrite {
                super::online_rewrite::roll_back_taken(&svc, tenant, object, place.as_ref()).await;
                continue;
            }
            // A drop rolls forward (SE1664): what it still names goes.
            if !job.kind.adds() {
                roll_drop_forward(&svc, tenant, object, place.as_ref(), &names).await;
                continue;
            }
            let unfinished = match &place {
                Some((db, table)) => {
                    let cat = svc.cache.get(tenant, Freshness::Latest).await;
                    cat.ok()
                        .and_then(|cat| crate::autoindex::ddl::table_def(&svc, &cat, db, table))
                        .map(|def| {
                            names
                                .iter()
                                .filter(|n| {
                                    def.indexes
                                        .iter()
                                        .any(|x| x.ignored && x.name.eq_ignore_ascii_case(n))
                                })
                                .cloned()
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default()
                }
                None => Vec::new(),
            };
            match (&place, unfinished.is_empty()) {
                (Some((db, table)), false) => {
                    match finish(&svc, tenant, db, table, &unfinished, false).await {
                        Ok(_) => {
                            tracing::info!(%tenant, db, table, indexes = ?unfinished, "an unfinished online index build was finished");
                        }
                        Err(e) => {
                            tracing::warn!(%tenant, db, table, error = %e, "an unfinished online index build failed; its indexes were dropped");
                        }
                    }
                }
                _ => {
                    if let Err(e) = eng.end_ddl_job(tenant.0, object, "ok").await {
                        tracing::warn!(%tenant, object, error = %e, "an online build mark wasn't removed");
                    }
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_common::SprigCode;

    #[test]
    fn only_a_leadership_move_leaves_a_build_to_the_next_leader() {
        let dup = SprigError::standard(1062, *b"23000", "Duplicate entry '1' for key 'ua'");
        assert!(
            !leadership_moved(&dup),
            "a unique index over duplicates drops"
        );
        assert!(!leadership_moved(&SprigError::internal("store")));
        assert!(leadership_moved(&SprigError::new(
            SprigCode::ShardMoved,
            "moved; retry"
        )));
        assert!(leadership_moved(&SprigError::new(
            SprigCode::NotLeader,
            "not leader"
        )));
        assert!(leadership_moved(&sprig_engine::txn::errors::leader_lost()));
        assert!(
            !leadership_moved(&sprig_engine::txn::errors::deadlock()),
            "a plain deadlock isn't a move"
        );
    }
}
