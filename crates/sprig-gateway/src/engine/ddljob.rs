//! Online schema change jobs (N2 M16, SE1660): one record per table with a
//! change in flight, in the tenant's records object (object 0, kind M,
//! index 2), replicated with the tenant's unit like every catalog record.
//!
//! The record says what the change is and how far it got, so any node that
//! leads the tenant next can carry it on, and a split or merge of the table
//! can see it and wait:
//!
//! ```text
//! key    records object, index 2, | object u32
//! value  "DDJ1" | JSON {job, object, kind, state, indexes, write_only_ts,
//!                       shards: {shard: {rows, done}}, owner, beat_ms,
//!                       started_ms}
//! ```
//!
//! - **The online build mark it replaces** (owner, 16 bytes, then the
//!   indexes' names, one per line) still reads as a job: an `add_index` in
//!   `write_only` whose heartbeat is unknown, so a build an older process
//!   started is finished as before.
//! - **The owner** is the node and process carrying the job out
//!   ([`super::temp::owner`]); it writes `beat_ms` every few seconds while
//!   it runs. A job whose owner is another process and whose heartbeat is
//!   older than [`STALE`] is taken over: by the next process of the same
//!   node, or by the node that leads the tenant after a leadership move
//!   (N2P-9: moves are not excluded, the job resumes from its record).
//! - **Splits and merges** of a table with a job answer 39470 (see
//!   `ops::splits`); a change of a table with a split running waits for it
//!   ([`super::Engine::wait_split_done`]).

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sprig_common::Result;
use sprig_engine::txn::{LockMode, TxnOptions};

use super::{Engine, keys};

/// What a job record's value starts with (older marks don't).
const MAGIC: &[u8; 4] = b"DDJ1";

/// A job whose owner hasn't written its heartbeat for this long is taken
/// over by the node that leads the tenant.
pub(crate) const STALE: Duration = Duration::from_secs(30);

/// How often a running job writes its heartbeat.
pub(crate) const BEAT: Duration = Duration::from_secs(5);

/// How long a job its statement left ([`Heartbeat`]) waits before this
/// process takes it over: the calls its backfill had out on the shards'
/// leaders (each about `backfill_peer::CHUNK`) end first.
const RELEASE_AFTER: Duration = Duration::from_secs(10);

/// Released jobs by `(tenant, object, job)`, with when ([`released_jobs`]).
type Released = std::collections::HashMap<(u64, u32, u64), std::time::Instant>;

/// The jobs of this process whose statement went away mid-change (its
/// future dropped: the client hung up, or `KILL QUERY`).
fn released_jobs() -> &'static std::sync::Mutex<Released> {
    static R: std::sync::OnceLock<std::sync::Mutex<Released>> = std::sync::OnceLock::new();
    R.get_or_init(Default::default)
}

/// Whether `job` of `tenant` is this process's and its statement went
/// away at least [`RELEASE_AFTER`] ago: it is taken over as a dead
/// owner's would be (SE2056).
pub(crate) fn released(tenant: u64, job: &DdlJob) -> bool {
    job.owner == super::temp::owner()
        && released_jobs()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(tenant, job.object, job.job))
            .is_some_and(|t| t.elapsed() >= RELEASE_AFTER)
}

/// Forgets the released jobs of table `object` (taken over, or ended).
fn unrelease(tenant: u64, object: u32) {
    released_jobs()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|(t, o, _), _| (*t, *o) != (tenant, object));
}

/// A running job's heartbeat (SE1660), for as long as its statement runs:
/// it beats every [`BEAT`] until the job is no longer this process's, and
/// stops when dropped. A drop before [`Heartbeat::keep`] or
/// [`Heartbeat::finish`] (the statement's future dropped mid-change)
/// releases the job too ([`released`]), so this process takes it over as
/// another node would once the heartbeat went quiet (SE2056).
pub(crate) struct Heartbeat {
    task: tokio::task::JoinHandle<()>,
    release: Option<(u64, u32, u64)>,
}

impl Heartbeat {
    /// The heartbeat of job `job` of table `object` (`what` names it in
    /// logs).
    pub(crate) fn start(
        eng: &'static Engine,
        tenant: u64,
        object: u32,
        job: u64,
        what: &'static str,
    ) -> Self {
        Self::every(
            BEAT,
            (tenant, object, job),
            move || eng.beat_ddl_job(tenant, object),
            what,
        )
    }

    /// A heartbeat that calls `beat` every `period` until it gives
    /// `Ok(false)`.
    fn every<F, Fut>(
        period: Duration,
        key: (u64, u32, u64),
        mut beat: F,
        what: &'static str,
    ) -> Self
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<bool>> + Send,
    {
        let task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(period).await;
                match beat().await {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(e) => {
                        tracing::debug!(tenant = key.0, object = key.1, error = %e, "{what} heartbeat not written");
                    }
                }
            }
        });
        Self {
            task,
            release: Some(key),
        }
    }

    /// The statement carries the job to its end from here: a drop stops
    /// the heartbeat without releasing the job.
    pub(crate) fn keep(&mut self) {
        self.release = None;
    }

    /// The job ended as its statement meant: the heartbeat stops.
    pub(crate) fn finish(mut self) {
        self.keep();
    }
}

impl Drop for Heartbeat {
    fn drop(&mut self) {
        self.task.abort();
        if let Some(k) = self.release.take() {
            released_jobs()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(k, std::time::Instant::now());
            tracing::info!(
                tenant = k.0,
                object = k.1,
                job = k.2,
                "an online schema change's statement went away; its job is taken over as a dead owner's"
            );
        }
    }
}

/// What a job changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JobKind {
    /// Plain secondary indexes added.
    AddIndex,
    /// Unique indexes added (duplicates roll the job back).
    AddUnique,
    /// Indexes dropped (roll forward only).
    DropIndex,
    /// Columns dropped (roll forward only).
    DropColumn,
    /// A change that rewrites rows into a new generation.
    Rewrite,
}

impl JobKind {
    /// The kind's name in metrics and logs.
    pub(crate) fn name(self) -> &'static str {
        match self {
            JobKind::AddIndex => "add_index",
            JobKind::AddUnique => "add_unique",
            JobKind::DropIndex => "drop_index",
            JobKind::DropColumn => "drop_column",
            JobKind::Rewrite => "rewrite",
        }
    }

    /// Whether the job builds indexes (their entries are written before
    /// they are public).
    pub(crate) fn adds(self) -> bool {
        matches!(self, JobKind::AddIndex | JobKind::AddUnique)
    }
}

/// Where a job's change stands (F1's states; the reverse order for drops).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JobState {
    /// Not published yet.
    Absent,
    /// Published; writes delete entries but add none.
    DeleteOnly,
    /// Published; every write keeps the entries, no plan reads them.
    WriteOnly,
    /// Write-only, and the backfill is writing the existing rows' entries.
    Backfill,
    /// Public: plans may read it (the job is over).
    Public,
}

/// One shard's part of a job's backfill (N2 M16 step 4).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ShardProgress {
    /// Rows read so far.
    pub rows: u64,
    /// Whether the shard is finished.
    pub done: bool,
    /// The shard's snapshot (0: not taken yet).
    #[serde(default)]
    pub at: u64,
    /// The last row key read (empty: none yet).
    #[serde(default)]
    pub resume: Vec<u8>,
}

/// One online schema change in flight.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DdlJob {
    /// The job's id (its start, ms since the epoch; 0 for an older mark).
    pub job: u64,
    /// The table.
    pub object: u32,
    /// What it changes.
    pub kind: JobKind,
    /// Where it stands.
    pub state: JobState,
    /// The indexes it builds or drops, by name.
    #[serde(default)]
    pub indexes: Vec<String>,
    /// The commit timestamp of the `write_only` publish: the backfill reads
    /// the rows as of it (step 3).
    #[serde(default)]
    pub write_only_ts: Option<u64>,
    /// Per shard of the table (0: the tenant's own unit), for the index
    /// in [`Self::backfilling`].
    #[serde(default)]
    pub shards: BTreeMap<u32, ShardProgress>,
    /// The index whose entries the backfill is writing.
    #[serde(default)]
    pub backfilling: Option<String>,
    /// The node and process carrying it out ([`super::temp::owner`]).
    pub owner: Vec<u8>,
    /// The owner's last heartbeat (ms since the epoch; 0: unknown).
    #[serde(default)]
    pub beat_ms: u64,
    /// When it started (ms since the epoch; 0: unknown).
    #[serde(default)]
    pub started_ms: u64,
    /// An online rewrite a writer's value failed (SE1665): the error
    /// (errno, SQLSTATE, message) the change rolls back with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed: Option<(u16, String, String)>,
}

/// Milliseconds since the epoch.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

impl DdlJob {
    /// A job that adds `indexes` to table `object`, owned by this process,
    /// in `delete_only` (the indexes are published; writes delete their
    /// entries and add none until the build moves them on: SE1661).
    pub(crate) fn add_indexes(object: u32, indexes: &[&str], unique: bool) -> Self {
        let now = now_ms();
        Self {
            job: now,
            object,
            kind: if unique {
                JobKind::AddUnique
            } else {
                JobKind::AddIndex
            },
            state: JobState::DeleteOnly,
            indexes: indexes.iter().map(|s| (*s).to_owned()).collect(),
            write_only_ts: None,
            shards: BTreeMap::new(),
            backfilling: None,
            owner: super::temp::owner(),
            beat_ms: now,
            started_ms: now,
            failed: None,
        }
    }

    /// A new job dropping indexes `indexes` of table `object` (SE1664),
    /// `columns`: whether a `DROP COLUMN` takes them. It starts as the
    /// indexes leave `public` for `write_only`.
    pub(crate) fn drop_indexes(object: u32, indexes: &[String], columns: bool) -> Self {
        let mut j = Self::add_indexes(object, &[], false);
        j.kind = if columns {
            JobKind::DropColumn
        } else {
            JobKind::DropIndex
        };
        j.state = JobState::WriteOnly;
        j.indexes = indexes.to_vec();
        j
    }

    /// A new online rewrite of table `object` (SE1665): nothing published
    /// yet.
    pub(crate) fn rewrite(object: u32) -> Self {
        let mut j = Self::add_indexes(object, &[], false);
        j.kind = JobKind::Rewrite;
        j.state = JobState::Absent;
        j
    }

    /// The record's value.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut v = MAGIC.to_vec();
        // A plain struct of numbers, strings and maps: it serializes.
        v.extend_from_slice(&serde_json::to_vec(self).unwrap_or_default());
        v
    }

    /// The job a record of table `object` holds: a job record, or an older
    /// online build mark (owner, then names one per line).
    pub(crate) fn decode(object: u32, v: &[u8]) -> Option<Self> {
        if let Some(json) = v.strip_prefix(MAGIC.as_slice()) {
            return serde_json::from_slice(json).ok();
        }
        let owner = v.get(..16)?.to_vec();
        let indexes = String::from_utf8_lossy(&v[16..])
            .split('\n')
            .filter(|n| !n.is_empty())
            .map(str::to_owned)
            .collect();
        Some(Self {
            job: 0,
            object,
            kind: JobKind::AddIndex,
            state: JobState::WriteOnly,
            indexes,
            write_only_ts: None,
            shards: BTreeMap::new(),
            backfilling: None,
            owner,
            beat_ms: 0,
            started_ms: 0,
            failed: None,
        })
    }

    /// Whether another process should take the job over: its owner is not
    /// this process and has gone quiet for [`STALE`] (an older mark: its
    /// owner was an earlier process of this node).
    pub(crate) fn abandoned(&self, now_ms: u64) -> bool {
        if self.owner == super::temp::owner() {
            return false;
        }
        if self.beat_ms == 0 {
            return super::temp::orphaned(&self.owner);
        }
        now_ms.saturating_sub(self.beat_ms) >= u64::try_from(STALE.as_millis()).unwrap_or(u64::MAX)
    }
}

impl Engine {
    /// Writes (or replaces) `job`'s record.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn put_ddl_job(&self, tenant: u64, job: &DdlJob) -> Result<()> {
        let mut tx = self.begin(TxnOptions::default())?;
        tx.put(
            Bytes::from(keys::online_mark(tenant, job.object)),
            Bytes::from(job.encode()),
        )
        .await?;
        tx.finish().await
    }

    /// Records new job `job`: `false` when the table has a job already.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn put_new_ddl_job(&self, tenant: u64, job: &DdlJob) -> Result<bool> {
        let k = Bytes::from(keys::online_mark(tenant, job.object));
        let mut tx = self.begin(TxnOptions::default())?;
        if tx
            .lock_key(&k, LockMode::Exclusive)
            .await?
            .flatten()
            .is_some()
        {
            tx.rollback();
            return Ok(false);
        }
        tx.put(k, Bytes::from(job.encode())).await?;
        tx.finish().await?;
        Ok(true)
    }

    /// Takes `job` over for this process if its record is still the one
    /// read (another node may have taken it first): owner and heartbeat
    /// become this process's. Gives the job as now recorded, or `None` when
    /// it changed or went.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn adopt_ddl_job(&self, tenant: u64, seen: &DdlJob) -> Result<Option<DdlJob>> {
        let k = Bytes::from(keys::online_mark(tenant, seen.object));
        let mut tx = self.begin(TxnOptions::default())?;
        let now = tx
            .lock_key(&k, LockMode::Exclusive)
            .await?
            .flatten()
            .and_then(|v| DdlJob::decode(seen.object, &v));
        if now.as_ref() != Some(seen) {
            tx.rollback();
            return Ok(None);
        }
        let mut job = seen.clone();
        job.owner = super::temp::owner();
        job.beat_ms = now_ms();
        tx.put(k, Bytes::from(job.encode())).await?;
        tx.finish().await?;
        unrelease(tenant, seen.object);
        Ok(Some(job))
    }

    /// Writes this process's heartbeat into table `object`'s job, if this
    /// process still owns it. Gives whether it does.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn beat_ddl_job(&self, tenant: u64, object: u32) -> Result<bool> {
        let k = Bytes::from(keys::online_mark(tenant, object));
        let mut tx = self.begin(TxnOptions::default())?;
        let Some(mut job) = tx
            .lock_key(&k, LockMode::Exclusive)
            .await?
            .flatten()
            .and_then(|v| DdlJob::decode(object, &v))
        else {
            tx.rollback();
            return Ok(false);
        };
        if job.owner != super::temp::owner() {
            tx.rollback();
            return Ok(false);
        }
        job.beat_ms = now_ms();
        tx.put(k, Bytes::from(job.encode())).await?;
        tx.finish().await?;
        Ok(true)
    }

    /// Changes table `object`'s job with `f` under the record's lock, if
    /// this process owns it (a heartbeat written meanwhile is kept). Gives
    /// whether it does.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn update_ddl_job(
        &self,
        tenant: u64,
        object: u32,
        f: impl FnOnce(&mut DdlJob) + Send,
    ) -> Result<bool> {
        let k = Bytes::from(keys::online_mark(tenant, object));
        let mut tx = self.begin(TxnOptions::default())?;
        let Some(mut job) = tx
            .lock_key(&k, LockMode::Exclusive)
            .await?
            .flatten()
            .and_then(|v| DdlJob::decode(object, &v))
        else {
            tx.rollback();
            return Ok(false);
        };
        if job.owner != super::temp::owner() {
            tx.rollback();
            return Ok(false);
        }
        f(&mut job);
        tx.put(k, Bytes::from(job.encode())).await?;
        tx.finish().await?;
        Ok(true)
    }

    /// Table `object`'s job, if one is in flight.
    ///
    /// # Errors
    /// The store's.
    pub(crate) fn ddl_job(&self, tenant: u64, object: u32) -> Result<Option<DdlJob>> {
        let k = keys::online_mark(tenant, object);
        let mut tx = self.begin(TxnOptions::default())?;
        let v = tx.get(&k)?;
        tx.rollback();
        Ok(v.and_then(|v| DdlJob::decode(object, &v)))
    }

    /// Every job of `tenant` in flight, by table.
    ///
    /// # Errors
    /// The store's.
    pub(crate) fn ddl_jobs(&self, tenant: u64) -> Result<Vec<DdlJob>> {
        let p = keys::online_prefix(tenant);
        let mut tx = self.begin(TxnOptions::default())?;
        let rows = tx.scan(&p, &keys::prefix_end(&p), false, 1 << 16)?;
        tx.rollback();
        Ok(rows
            .iter()
            .filter_map(|(k, v)| {
                let o = u32::from_be_bytes(k.get(p.len()..p.len() + 4)?.try_into().ok()?);
                DdlJob::decode(o, v)
            })
            .collect())
    }

    /// Ends table `object`'s job with `outcome` (`ok` or `rolled_back`):
    /// the job counted in `sprig_ddl_jobs_total` and its time in
    /// `sprig_ddl_job_duration_seconds` (N2 M16 step 6), then its record
    /// goes. A table without a job ends nothing.
    ///
    /// # Errors
    /// The store's.
    pub(crate) async fn end_ddl_job(
        &self,
        tenant: u64,
        object: u32,
        outcome: &'static str,
    ) -> Result<()> {
        if let Ok(Some(job)) = self.ddl_job(tenant, object) {
            record_end(&job, outcome, now_ms());
        }
        unrelease(tenant, object);
        self.unmark_online(tenant, object).await
    }

    /// Whether a split or merge is building over table `object` of `tenant`:
    /// one that takes the table out of the tenant's unit, or one whose
    /// sources are the table's shards.
    pub(crate) fn split_running(&self, tenant: u64, object: u32) -> bool {
        let map = self.eng.object_map(tenant, object);
        self.eng.split_sources().iter().any(|(_, st)| {
            st.phase == sprig_engine::shards::Phase::Building
                && st.spec.tenant == tenant
                && (st.spec.objects.contains(&object)
                    || map.as_ref().is_some_and(|m| {
                        st.spec
                            .sources
                            .iter()
                            .any(|s| m.ranges.iter().any(|(_, sh)| sh == s))
                    }))
        })
    }

    /// Waits up to `wait` for the splits and merges building over table
    /// `object` to finish: a definition change doesn't start under one
    /// (LLD 61; the split, for its part, refuses to start under a job).
    ///
    /// # Errors
    /// 1205 when one is still building after `wait`.
    pub(crate) async fn wait_split_done(
        &self,
        tenant: u64,
        object: u32,
        wait: Duration,
    ) -> Result<()> {
        let deadline = std::time::Instant::now() + wait;
        while self.split_running(tenant, object) {
            if std::time::Instant::now() >= deadline {
                return Err(super::ddl::split_wait_timeout());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }
}

/// A job's end in the metrics (N2 M16 step 6): `sprig_ddl_jobs_total
/// {kind, outcome}` and, when its start is known,
/// `sprig_ddl_job_duration_seconds {kind}` (from its first start: a job a
/// new owner took over counts its whole time).
pub(crate) fn record_end(job: &DdlJob, outcome: &'static str, now_ms: u64) {
    let kind = job.kind.name();
    metrics::counter!("sprig_ddl_jobs_total", "kind" => kind, "outcome" => outcome).increment(1);
    if job.started_ms > 0 {
        #[allow(clippy::cast_precision_loss)] // milliseconds as seconds
        let secs = now_ms.saturating_sub(job.started_ms) as f64 / 1000.0;
        metrics::histogram!("sprig_ddl_job_duration_seconds", "kind" => kind).record(secs);
    }
}

/// One shard's progress as `information_schema.SPRIG_DDL_JOBS` shows it:
/// `shard <n> <p>%` (or `done`), `<rows> rows` when no estimate of the
/// shard's rows is known (`per_shard`: the table's rows over its shards).
pub(crate) fn shard_text(shard: u32, p: &ShardProgress, per_shard: Option<u64>) -> String {
    if p.done {
        return format!("shard {shard} done ({} rows)", p.rows);
    }
    match per_shard {
        Some(n) if n > 0 => {
            let pct = (p.rows.saturating_mul(100) / n).min(99);
            format!("shard {shard} {pct}% ({} rows)", p.rows)
        }
        _ => format!("shard {shard} {} rows", p.rows),
    }
}

/// One row of `information_schema.SPRIG_DDL_JOBS` (N2 M16 step 6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JobRow {
    /// The table's database and name.
    pub schema: String,
    /// The table.
    pub table: String,
    /// The job.
    pub job: DdlJob,
    /// The table's rows, as its statistics know them.
    pub table_rows: Option<u64>,
}

/// The columns of `information_schema.SPRIG_DDL_JOBS`, and whether each is
/// a number.
pub(crate) const VIEW_COLUMNS: [(&str, bool); 14] = [
    ("TABLE_SCHEMA", false),
    ("TABLE_NAME", false),
    ("JOB_ID", true),
    ("KIND", false),
    ("STATE", false),
    ("INDEXES", false),
    ("BACKFILLING", false),
    ("OWNER_NODE", true),
    ("SECONDS", true),
    ("HEARTBEAT_AGE", true),
    ("SHARDS", true),
    ("SHARDS_DONE", true),
    ("ROWS_DONE", true),
    ("PROGRESS", false),
];

/// The values of `r`'s row of `information_schema.SPRIG_DDL_JOBS` as of
/// `now_ms`, in [`VIEW_COLUMNS`] order (`None`: NULL).
pub(crate) fn view_values(r: &JobRow, now_ms: u64) -> Vec<Option<String>> {
    let j = &r.job;
    let state = serde_json::to_value(j.state)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default();
    let owner = j
        .owner
        .get(..8)
        .and_then(|b| b.try_into().ok())
        .map(u64::from_be_bytes);
    let secs = |ms: u64| (ms > 0).then(|| (now_ms.saturating_sub(ms) / 1000).to_string());
    let shards = u64::try_from(j.shards.len()).unwrap_or(u64::MAX);
    let per_shard = r.table_rows.map(|n| n / shards.max(1));
    let progress = j
        .shards
        .iter()
        .map(|(s, p)| shard_text(*s, p, per_shard))
        .collect::<Vec<_>>()
        .join(", ");
    vec![
        Some(r.schema.clone()),
        Some(r.table.clone()),
        Some(j.job.to_string()),
        Some(j.kind.name().to_owned()),
        Some(state),
        Some(j.indexes.join(",")),
        j.backfilling.clone(),
        owner.map(|n| n.to_string()),
        secs(j.started_ms),
        secs(j.beat_ms),
        Some(shards.to_string()),
        Some(j.shards.values().filter(|p| p.done).count().to_string()),
        Some(j.shards.values().map(|p| p.rows).sum::<u64>().to_string()),
        (!progress.is_empty()).then_some(progress),
    ]
}

/// `information_schema.SPRIG_DDL_JOBS` as a derived table of literal rows
/// (as `SPRIG_SETTINGS` is), the first row typing the columns; an empty
/// table when there are no rows. `nbe`: the session's
/// `NO_BACKSLASH_ESCAPES`.
pub(crate) fn view_select(rows: &[JobRow], now_ms: u64, nbe: bool) -> String {
    use std::fmt::Write as _;
    let ty = |num: bool| if num { "UNSIGNED" } else { "CHAR" };
    if rows.is_empty() {
        let cols: Vec<String> = VIEW_COLUMNS
            .iter()
            .map(|(n, num)| format!("CAST(NULL AS {}) AS `{n}`", ty(*num)))
            .collect();
        return format!("(SELECT {} FROM DUAL WHERE 0)", cols.join(", "));
    }
    let mut sql = String::from("(");
    for (i, r) in rows.iter().enumerate() {
        if i > 0 {
            sql.push_str(" UNION ALL ");
        }
        sql.push_str("SELECT ");
        for (k, (v, (n, num))) in view_values(r, now_ms).iter().zip(VIEW_COLUMNS).enumerate() {
            if k > 0 {
                sql.push_str(", ");
            }
            let lit = match v {
                Some(v) if num => v.clone(),
                Some(v) => sprig_sql::names::rewrite::sql_string(v, nbe),
                None => "NULL".to_owned(),
            };
            if i == 0 {
                let _ = write!(sql, "CAST({lit} AS {}) AS `{n}`", ty(num));
            } else {
                sql.push_str(&lit);
            }
        }
    }
    sql.push(')');
    sql
}

impl Engine {
    /// The rows of `information_schema.SPRIG_DDL_JOBS` for `tenant`: each
    /// job whose table `place` names (its database and name; `None`: not
    /// shown, a table the session can't see or one that went), with the
    /// table's rows from its statistics.
    ///
    /// # Errors
    /// The store's.
    pub(crate) fn ddl_job_rows(
        &self,
        tenant: u64,
        place: &dyn Fn(u32) -> Option<(String, String)>,
    ) -> Result<Vec<JobRow>> {
        let mut out = Vec::new();
        for job in self.ddl_jobs(tenant)? {
            let Some((schema, table)) = place(job.object) else {
                continue;
            };
            let table_rows = {
                let mut tx = self.begin(TxnOptions::default())?;
                let raw = tx.get(&super::stats::record_key(tenant, job.object))?;
                tx.rollback();
                raw.and_then(|raw| sprig_plan::stats::TableStats::decode(&raw))
                    .map(|s| s.rows)
            };
            out.push(JobRow {
                schema,
                table,
                job,
                table_rows,
            });
        }
        out.sort_by(|a, b| (&a.schema, &a.table).cmp(&(&b.schema, &b.table)));
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_round_trips_and_an_old_mark_reads_as_one() {
        let mut j = DdlJob::add_indexes(7, &["k1", "k2"], true);
        j.write_only_ts = Some(42);
        j.shards.insert(
            3,
            ShardProgress {
                rows: 9,
                done: true,
                at: 41,
                resume: vec![0, 255, 7],
            },
        );
        j.backfilling = Some("k1".to_owned());
        let v = j.encode();
        assert!(v.starts_with(MAGIC));
        assert_eq!(DdlJob::decode(7, &v), Some(j.clone()));
        // A record written before step 4 reads with empty progress fields.
        let before = br#"DDJ1{"job":1,"object":7,"kind":"add_index","state":"backfill","shards":{"3":{"rows":2,"done":false}},"owner":[1]}"#;
        let b = DdlJob::decode(7, before).expect("a step-3 record decodes");
        assert_eq!(b.shards[&3].at, 0);
        assert!(b.shards[&3].resume.is_empty());
        assert_eq!(b.backfilling, None);
        // An older mark: owner, then names.
        let mut old = super::super::temp::owner();
        old.extend_from_slice(b"a\nb");
        let o = DdlJob::decode(5, &old).unwrap();
        assert_eq!(o.object, 5);
        assert_eq!(o.indexes, vec!["a".to_owned(), "b".to_owned()]);
        assert_eq!(
            (o.kind, o.state, o.beat_ms),
            (JobKind::AddIndex, JobState::WriteOnly, 0)
        );
        assert!(DdlJob::decode(5, b"short").is_none());
    }

    #[test]
    fn a_quiet_job_of_another_owner_is_taken_over() {
        let mut j = DdlJob::add_indexes(7, &["k"], false);
        // Ours: never.
        assert!(!j.abandoned(j.beat_ms + 10 * 60_000));
        j.owner = vec![0xEE; 16];
        assert!(!j.abandoned(j.beat_ms + 1_000), "it beat a second ago");
        assert!(j.abandoned(j.beat_ms + 31_000), "quiet for 31 s");
        // An older mark of another node: not ours to take (its own node
        // finishes it, as before).
        j.beat_ms = 0;
        assert!(!j.abandoned(now_ms()));
    }

    /// SE2056: a heartbeat stops when its statement ends or is dropped; a
    /// drop (the client went away) releases the job, so this process takes
    /// it over as a dead owner's.
    #[tokio::test]
    async fn a_dropped_heartbeat_stops_and_releases_its_job() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let n = Arc::new(AtomicU64::new(0));
        let beats = || {
            let n = Arc::clone(&n);
            move || {
                let n = Arc::clone(&n);
                async move {
                    n.fetch_add(1, Ordering::SeqCst);
                    Ok(true)
                }
            }
        };
        let pause = || tokio::time::sleep(Duration::from_millis(60));
        let j = DdlJob::rewrite(9);
        let key = (77, 9, j.job);
        let held = || {
            released_jobs()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains_key(&key)
        };
        // Finished: it stops, and the job stays ours.
        let hb = Heartbeat::every(Duration::from_millis(5), key, beats(), "test");
        pause().await;
        assert!(n.load(Ordering::SeqCst) > 0, "it beats");
        hb.finish();
        let at = n.load(Ordering::SeqCst);
        pause().await;
        assert_eq!(
            n.load(Ordering::SeqCst),
            at,
            "a finished heartbeat beats no more"
        );
        assert!(!held());
        // Kept (the switch runs), then dropped: it stops, the job stays ours.
        let mut hb = Heartbeat::every(Duration::from_millis(5), key, beats(), "test");
        hb.keep();
        drop(hb);
        assert!(!held());
        // Dropped mid-change: it stops and the job is released.
        let hb = Heartbeat::every(Duration::from_millis(5), key, beats(), "test");
        pause().await;
        drop(hb);
        let at = n.load(Ordering::SeqCst);
        pause().await;
        assert_eq!(
            n.load(Ordering::SeqCst),
            at,
            "a dropped heartbeat beats no more"
        );
        assert!(held());
        assert!(!released(77, &j), "not before the shards' calls end");
        released_jobs()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                key,
                std::time::Instant::now()
                    .checked_sub(RELEASE_AFTER)
                    .unwrap(),
            );
        assert!(released(77, &j));
        assert!(!released(78, &j), "another tenant's");
        let mut other = j.clone();
        other.owner = vec![0xEE; 16];
        assert!(!released(77, &other), "another process's job");
        // Taken over (or ended): ours again.
        unrelease(77, 9);
        assert!(!released(77, &j));
    }

    #[test]
    fn the_jobs_view_shows_each_shards_progress() {
        let mut j = DdlJob::add_indexes(7, &["k"], false);
        j.state = JobState::Backfill;
        j.backfilling = Some("k".to_owned());
        j.started_ms = 1_000;
        j.beat_ms = 9_000;
        j.owner = 3u64
            .to_be_bytes()
            .iter()
            .chain(&[0u8; 8])
            .copied()
            .collect();
        for (s, rows, done) in [(0, 400, true), (1, 120, false), (2, 0, false)] {
            j.shards.insert(
                s,
                ShardProgress {
                    rows,
                    done,
                    ..ShardProgress::default()
                },
            );
        }
        let r = JobRow {
            schema: "d".into(),
            table: "t'x".into(),
            job: j,
            table_rows: Some(1_200),
        };
        let v = view_values(&r, 11_000);
        assert_eq!(v.len(), VIEW_COLUMNS.len());
        let at = |n: &str| v[VIEW_COLUMNS.iter().position(|(c, _)| *c == n).unwrap()].clone();
        assert_eq!(at("KIND").as_deref(), Some("add_index"));
        assert_eq!(at("STATE").as_deref(), Some("backfill"));
        assert_eq!(at("OWNER_NODE").as_deref(), Some("3"));
        assert_eq!(at("SECONDS").as_deref(), Some("10"));
        assert_eq!(at("HEARTBEAT_AGE").as_deref(), Some("2"));
        assert_eq!(at("SHARDS_DONE").as_deref(), Some("1"));
        assert_eq!(at("ROWS_DONE").as_deref(), Some("520"));
        // 1,200 rows over three shards: 400 each.
        assert_eq!(
            at("PROGRESS").as_deref(),
            Some("shard 0 done (400 rows), shard 1 30% (120 rows), shard 2 0% (0 rows)")
        );
        // Without statistics: rows only; never 100% before done.
        assert_eq!(shard_text(1, &r.job.shards[&1], None), "shard 1 120 rows");
        let over = ShardProgress {
            rows: 999,
            ..ShardProgress::default()
        };
        assert_eq!(shard_text(4, &over, Some(10)), "shard 4 99% (999 rows)");
        let sql = view_select(std::slice::from_ref(&r), 11_000, false);
        assert!(
            sql.starts_with("(SELECT CAST('d' AS CHAR) AS `TABLE_SCHEMA`"),
            "{sql}"
        );
        assert!(sql.contains("CAST(10 AS UNSIGNED) AS `SECONDS`"), "{sql}");
        let empty = view_select(&[], 0, false);
        assert!(empty.ends_with("FROM DUAL WHERE 0)"), "{empty}");
    }
}
