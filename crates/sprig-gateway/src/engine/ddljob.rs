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

/// One shard's part of a job's backfill.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ShardProgress {
    /// Rows read so far.
    pub rows: u64,
    /// Whether the shard is finished.
    pub done: bool,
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
    /// Per shard of the table (0: the tenant's own unit).
    #[serde(default)]
    pub shards: BTreeMap<u32, ShardProgress>,
    /// The node and process carrying it out ([`super::temp::owner`]).
    pub owner: Vec<u8>,
    /// The owner's last heartbeat (ms since the epoch; 0: unknown).
    #[serde(default)]
    pub beat_ms: u64,
    /// When it started (ms since the epoch; 0: unknown).
    #[serde(default)]
    pub started_ms: u64,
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
            owner: super::temp::owner(),
            beat_ms: now,
            started_ms: now,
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
            owner,
            beat_ms: 0,
            started_ms: 0,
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
            },
        );
        let v = j.encode();
        assert!(v.starts_with(MAGIC));
        assert_eq!(DdlJob::decode(7, &v), Some(j.clone()));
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
}
