//! A user's rewriting column change of an engine table (`MODIFY` or
//! `CHANGE` to a narrower type, another type family, `NULL` to `NOT NULL`),
//! made online across nodes and shards (N2 M16 step 5b, SE1665): the
//! table's next row generation is built as F1 builds an index
//! (`engine::nextgen`), instead of being copied on the node running the
//! statement while the table is held at the end.
//!
//! ```text
//! job       the table's job record (kind rewrite); a table with a job in
//!           flight takes the usual path
//! prepare   the statement runs with engine::ddl::REWRITE set: a change the
//!           engine would copy online (an explicit primary key it keeps, no
//!           partitioning, full-text or vector keys; outside strict mode
//!           too, SE2058) records
//!           the next generation and publishes nothing; any other change
//!           runs as usual and its answer is the client's
//! states    the old definition published with the primary key's state
//!           option `delete_only`, then `write_only` (ALTER TABLE t
//!           LOCK=NONE under engine::ddl::GEN_STATE), each held behind the
//!           barrier: every node's writers keep the next generation
//! backfill  per source shard on its leader, at a snapshot after
//!           write_only, through Ingest (Engine::backfill_at, rows kind);
//!           then the new unique indexes checked, and the job's record
//!           read for a writer's failure
//! backfilled   the state option 'backfilled', held behind the barrier
//!           (SE2002): from it a statement a version behind the switch
//!           gets 1412 instead of the old generation
//! switch    the statement runs again, in REWRITE's switch mode: the built
//!           generation becomes the table's, the catalog publishes the new
//!           definition, the old generation is collected; the client gets
//!           the statement's OK (Records: the rows the backfill wrote; Warnings: the
//!           conditions their conversions raised, the first 64 listed in key
//!           order, SE2058)
//! ```
//!
//! A failure (a value that doesn't convert, a duplicate, a writer's mark,
//! a leadership move) rolls the change back: the state option back through
//! `delete_only` to none, each step behind the barrier, then the next
//! generation's keys deleted; the client gets the error. A job whose owner
//! went quiet (a gateway that died mid-change) is rolled back the same way
//! by whoever takes it over ([`roll_back_taken`]): nothing of the change
//! was ever visible.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_catalog::Freshness;
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::{ColumnDef, StatusFlags};
use sprig_sql::names::{DdlKind, DdlTarget};

use crate::engine::ddl::{GEN_STATE, REWRITE, Rewrite};
use crate::engine::nextgen::copy_error;
use crate::engine::table::GenState;
use crate::exec::PassSession;
use crate::exec::QueryAttrs;
use crate::exec::tenant::Step;
use crate::pipeline::{EndOfRows, ExecCtx, ResultSink, RowFormat, RowValues, Wire};
use crate::tenant::TenantServices;

/// Rows per backfill batch.
const BATCH: usize = 1_000;

/// How long each state's publish waits for the table's users.
const WAIT: Duration = Duration::from_secs(60);

/// How long after the switch the old generation's deletion starts (every
/// node holds the new definition by then: the barrier fences a slower
/// one after 5 s).
const COLLECT_AFTER: Duration = Duration::from_secs(10);

/// The pause between the old generation's delete batches (SE2004).
const COLLECT_PAUSE: Duration = Duration::from_millis(5);

/// A change that touches no column, which a state's publish carries.
const NO_CHANGE: &str = "LOCK=NONE";

/// A sink that passes rows on but keeps the statement's OK or error.
struct Capture<'a> {
    inner: &'a mut dyn ResultSink,
    ok: Option<OkPacket>,
    err: Option<SprigError>,
}

#[async_trait]
impl ResultSink for Capture<'_> {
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
        self.err = Some(copy_error(err));
        Ok(())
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
        self.ok.is_some() || self.err.is_some() || self.inner.finished()
    }
}

/// Whether statement `sql` may change a column's type or nullability: it
/// names `MODIFY` or `CHANGE` (a cheap look; the engine decides).
fn may_rewrite(sql: &str) -> bool {
    sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|w| w.eq_ignore_ascii_case("MODIFY") || w.eq_ignore_ascii_case("CHANGE"))
}

/// Whether this task already runs inside an online change's own steps.
fn inside_a_change() -> bool {
    REWRITE.try_with(|_| ()).is_ok()
        || GEN_STATE.try_with(|_| ()).is_ok()
        || crate::engine::ddl::USER_ONLINE.try_with(|_| ()).is_ok()
        || crate::engine::ddl::DROP_STATES.try_with(|()| ()).is_ok()
}

/// A statement's run under an online rewrite's mode: its answer, held.
struct Ran {
    step: Result<Step>,
    ok: Option<OkPacket>,
    err: Option<SprigError>,
}

impl PassSession {
    /// DDL statement `target` (client text `text`) when it may rewrite an
    /// engine table's rows: made online across nodes and shards (see the
    /// module docs). `None` for any other statement.
    #[allow(clippy::too_many_lines)] // the job's steps, in order
    pub(in crate::exec) async fn engine_online_rewrite(
        &mut self,
        cx: &mut ExecCtx<'_>,
        target: &DdlTarget,
        text: &[u8],
        status: StatusFlags,
        out: &mut dyn ResultSink,
    ) -> Option<Result<Step>> {
        if inside_a_change() {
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
        if !may_rewrite(sql) {
            return None;
        }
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
        let ts = self.tenant.as_deref()?;
        let (svc, tenant) = (Arc::clone(ts.services()), ts.tenant);
        let cat = svc.cache.get(tenant, Freshness::Latest).await.ok()?;
        let def = crate::autoindex::ddl::table_def(&svc, &cat, &db, &name.name)?;
        let object = crate::engine::object_of(&def).ok()?;
        if def.next_gen.is_some() {
            return None;
        }
        let eng = crate::engine::engine().ok()?;
        let new_job = crate::engine::ddljob::DdlJob::rewrite(object);
        let job = new_job.job;
        match eng.put_new_ddl_job(tenant.0, &new_job).await {
            Ok(true) => {}
            // Another change of the table is in flight: the usual path.
            Ok(false) => {
                tracing::info!(%tenant, db, table = %name.name, "online rewrite: the table has a change in flight; the statement takes the usual path");
                return None;
            }
            Err(e) => return Some(self.fail(out, &e).await),
        }
        let table = name.name.clone();
        // Prepare.
        let rw = Arc::new(Mutex::new(Rewrite::default()));
        let ran = self.rewrite_run(cx, text, out, &rw).await;
        if !rw.lock().unwrap_or_else(PoisonError::into_inner).prepared {
            // Not an online rewrite: the statement ran as usual.
            tracing::info!(%tenant, db, table, "online rewrite: not prepared (the change isn't one; it ran as usual)");
            if let Err(e) = eng.unmark_online(tenant.0, object).await {
                tracing::warn!(%tenant, db, table, error = %e, "a rewrite's job record wasn't removed");
            }
            return Some(self.rewrite_answer(ran, status, out).await);
        }
        // The job's heartbeat while the statement runs (SE1660); a statement
        // dropped before its switch leaves the job to be taken over and
        // rolled back (SE2056).
        let mut beat =
            crate::engine::ddljob::Heartbeat::start(eng, tenant.0, object, job, "online rewrite");
        tracing::info!(%tenant, db, table, "online rewrite: the next generation is prepared");
        let mysql = self.persona == sprig_proto_mysql::Persona::MySql84;
        let built = self
            .rewrite_build(&svc, tenant, &db, &table, object, mysql)
            .await;
        let result = match built {
            Ok((rows, conds, more)) => {
                // Switch: from here the statement carries the job to its
                // end (a takeover now would race the switch's own catalog
                // job).
                beat.keep();
                let rw = Arc::new(Mutex::new(Rewrite {
                    switch: true,
                    rows,
                    conds,
                    more,
                    ..Rewrite::default()
                }));
                let ran = self.rewrite_run(cx, text, out, &rw).await;
                match (&ran.step, &ran.err, &ran.ok) {
                    (Ok(_), None, Some(_)) => Ok(ran),
                    (Err(e), _, _) | (Ok(_), Some(e), _) => Err(copy_error(e)),
                    (Ok(_), None, None) => Err(SprigError::internal(
                        "engine: an online rewrite's switch didn't answer",
                    )),
                }
            }
            Err(e) => Err(e),
        };
        beat.finish();
        match result {
            Ok(ran) => {
                if let Err(e) = eng.end_ddl_job(tenant.0, object, "ok").await {
                    tracing::warn!(%tenant, db, table, error = %e, "a rewrite's job record wasn't removed");
                }
                tracing::info!(%tenant, db, table, "online rewrite: switched to the next generation");
                // The old generation goes in the background, paced, once
                // every node holds the new definition (SE2004).
                tokio::spawn(async move {
                    tokio::time::sleep(COLLECT_AFTER).await;
                    let t0 = std::time::Instant::now();
                    match eng.collect_deferred(tenant.0, object, COLLECT_PAUSE).await {
                        Ok(()) => {
                            tracing::info!(%tenant, object, took_ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX), "online rewrite: the old generation is deleted");
                        }
                        Err(e) => {
                            tracing::warn!(%tenant, object, error = %e, "online rewrite: the old generation wasn't deleted; the table's next keyspace build deletes it");
                        }
                    }
                });
                Some(self.rewrite_answer(ran, status, out).await)
            }
            Err(e) => {
                eng.undefer(tenant.0, object);
                tracing::warn!(%tenant, db, table, error = %e, "online rewrite failed; it is rolled back");
                if let Err(e2) = roll_back(&svc, tenant, &db, &table, object).await {
                    tracing::warn!(%tenant, db, table, error = %e2, "an online rewrite wasn't rolled back; whoever takes its job over does");
                    return Some(self.fail(out, &e).await);
                }
                if let Some(ts) = self.tenant.as_deref_mut() {
                    ts.changed(
                        svc.cache
                            .get(tenant, Freshness::Latest)
                            .await
                            .ok()
                            .map(|c| c.version),
                    );
                }
                if let Err(e2) = eng.end_ddl_job(tenant.0, object, "rolled_back").await {
                    tracing::warn!(%tenant, error = %e2, "a rewrite's job record wasn't removed");
                }
                Some(self.fail(out, &e).await)
            }
        }
    }

    /// Runs statement `text` under rewrite mode `rw`, its answer held.
    async fn rewrite_run(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &[u8],
        out: &mut dyn ResultSink,
        rw: &Arc<Mutex<Rewrite>>,
    ) -> Ran {
        let text = Bytes::copy_from_slice(text);
        let mut sink = Capture {
            inner: &mut *out,
            ok: None,
            err: None,
        };
        let step = REWRITE
            .scope(
                Arc::clone(rw),
                Box::pin(self.tenant_text(
                    cx,
                    &text,
                    &QueryAttrs::default(),
                    false,
                    RowFormat::Text,
                    &mut sink,
                )),
            )
            .await;
        Ran {
            step,
            ok: sink.ok.take(),
            err: sink.err.take(),
        }
    }

    /// The client's answer from a held run.
    async fn rewrite_answer(
        &mut self,
        ran: Ran,
        status: StatusFlags,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        let step = ran.step?;
        if let Some(e) = ran.err {
            return self.fail(out, &e).await;
        }
        let Some(mut ok) = ran.ok else {
            return Ok(step);
        };
        if status.contains(StatusFlags::MORE_RESULTS_EXISTS) {
            ok.status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        let st = ok.status;
        out.ok(ok).await?;
        Ok(Step {
            errored: step.errored,
            status: Some(st),
        })
    }

    /// The states and the backfill of a prepared rewrite of `db`.`table`;
    /// gives the rows written, and the first notes and warnings their
    /// conversions raised with how many more (outside strict mode, SE2058).
    async fn rewrite_build(
        &mut self,
        svc: &Arc<TenantServices>,
        tenant: TenantId,
        db: &str,
        table: &str,
        object: u32,
        mysql: bool,
    ) -> Result<(u64, Vec<crate::engine::assign::Condition>, u64)> {
        use crate::engine::ddljob::JobState;
        let eng = crate::engine::engine()?;
        for (state, job_state) in [
            (GenState::DeleteOnly, JobState::DeleteOnly),
            (GenState::WriteOnly, JobState::WriteOnly),
        ] {
            let v = publish(svc, tenant, db, table, Some(state)).await?;
            if let Some(ts) = self.tenant.as_deref_mut() {
                ts.changed(v);
            }
            eng.update_ddl_job(tenant.0, object, move |j| j.state = job_state)
                .await?;
        }
        let cat = svc.cache.get(tenant, Freshness::Latest).await?;
        let def = crate::autoindex::ddl::table_def(svc, &cat, db, table)
            .ok_or_else(|| SprigError::internal(format!("table {db}.{table} went")))?;
        if def.next_gen != Some(GenState::WriteOnly) {
            return Err(crate::engine::ddl::definition_changed());
        }
        let cache = svc.cache.clone();
        let (d, t) = (db.to_owned(), table.to_owned());
        let svc2 = Arc::clone(svc);
        let version_now = move || {
            let cat = cache.cached(tenant)?;
            crate::autoindex::ddl::table_def(&svc2, &cat, &d, &t).map(|x| x.version)
        };
        let filled = eng
            .backfill_noting(
                tenant.0,
                &def,
                crate::engine::nextgen::ROWS,
                BATCH,
                Duration::ZERO,
                &version_now,
                mysql,
                None,
            )
            .await?;
        let rows = filled.rows;
        tracing::info!(%tenant, db, table, rows, conditions = filled.conds.len() as u64 + filled.more, "online rewrite: the next generation's rows are written");
        eng.verify_next(tenant.0, &def, BATCH).await?;
        // Every node holds `backfilled` before the switch (SE2002): a
        // statement still at it once the switch is in sees the switch at
        // its read view and is refused, and a write finds a row the new
        // definition changed and is refused, rather than reading or
        // overwriting the old generation.
        let v = publish(svc, tenant, db, table, Some(GenState::Backfilled)).await?;
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.changed(v);
        }
        Ok((rows, filled.conds, filled.more))
    }
}

/// Publishes the next generation's state `state` (`None`: none) on
/// `db`.`table`, and waits until every node serving the tenant holds it.
/// Gives the version published.
async fn publish(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: &str,
    table: &str,
    state: Option<GenState>,
) -> Result<Option<u64>> {
    let v = GEN_STATE
        .scope(
            state,
            crate::autoindex::ddl::alter_published(svc, tenant, db, table, NO_CHANGE, WAIT, false),
        )
        .await?;
    if let Some(v) = v {
        svc.catalog.hold(tenant, v).await?;
    }
    Ok(v)
}

/// Rolls a rewrite of `db`.`table` back: its state back through
/// `delete_only` to none, each step behind the barrier, then its next
/// generation's keys deleted. The job's record stays (the caller ends it).
async fn roll_back(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: &str,
    table: &str,
    object: u32,
) -> Result<()> {
    let cat = svc.cache.get(tenant, Freshness::Latest).await?;
    if let Some(def) = crate::autoindex::ddl::table_def(svc, &cat, db, table) {
        if matches!(
            def.next_gen,
            Some(GenState::WriteOnly | GenState::Backfilled)
        ) {
            publish(svc, tenant, db, table, Some(GenState::DeleteOnly)).await?;
        }
        if def.next_gen.is_some() {
            publish(svc, tenant, db, table, None).await?;
        }
    }
    crate::engine::engine()?
        .discard_building(tenant.0, object)
        .await
}

/// A rewrite job taken over from a quiet owner (SE1660): rolled back
/// (`place`: the table's database and name, `None` once it went), then its
/// record goes. A failure leaves the record, and the next take-over tries
/// again.
pub(in crate::exec) async fn roll_back_taken(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    object: u32,
    place: Option<&(String, String)>,
) {
    let r = match place {
        Some((db, table)) => roll_back(svc, tenant, db, table, object).await,
        None => match crate::engine::engine() {
            Ok(eng) => eng.discard_building(tenant.0, object).await,
            Err(e) => Err(e),
        },
    };
    if let Err(e) = r {
        tracing::warn!(%tenant, object, error = %e, "an unfinished online rewrite wasn't rolled back; it is tried again later");
        return;
    }
    tracing::info!(%tenant, object, "an unfinished online rewrite was rolled back");
    match crate::engine::engine() {
        Ok(eng) => {
            if let Err(e) = eng.end_ddl_job(tenant.0, object, "rolled_back").await {
                tracing::warn!(%tenant, object, error = %e, "a rewrite's job record wasn't removed");
            }
        }
        Err(e) => {
            tracing::warn!(%tenant, object, error = %e, "a rewrite's job record wasn't removed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::may_rewrite;

    #[test]
    fn only_column_changes_take_the_look() {
        assert!(may_rewrite("ALTER TABLE t MODIFY pad VARCHAR(70)"));
        assert!(may_rewrite("alter table t change `a` `a` int not null"));
        assert!(!may_rewrite("ALTER TABLE t ADD INDEX k (a)"));
        assert!(!may_rewrite("ALTER TABLE modifyx ADD COLUMN changed INT"));
    }
}
