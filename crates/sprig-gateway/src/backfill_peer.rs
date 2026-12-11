//! An online index build's backfill across shards and nodes (N2 M16 step 4,
//! SE1666 to SE1668).
//!
//! ```text
//! the job's owner (Engine::backfill_at, on the node running the build)
//!     per source shard of the table (0 alone when it isn't split), at most
//!       ddl.backfill_parallel shards per leader node at once:
//!       chunk_routed: Engine::backfill_chunk here when the shard's unit is
//!         led here, else UnitPeer.Backfill to its leader; again with the
//!         reply's resume point until done; progress into the job's record
//! the shard's leader (Engine::backfill_chunk)
//!     the shard's snapshot: the one it read at so far (pinned here between
//!       calls), or a new one no older than the job's write_only floor;
//!       gone (a new leader, a long pause): `restart`, the owner starts the
//!       shard again from nothing (entries are versions at a snapshot after
//!       write_only: writing them again, at any such snapshot, is harmless)
//!     its rows read at the snapshot, their entries computed and sent with
//!       ingest_routed, paced by Pace, for about CHUNK of work
//! ingest_routed (whoever computed the entries)
//!     entries grouped by the unit each lands in (Engine::ingest_groups);
//!       led here -> proposed here (Engine::propose_ingest) and waited for;
//!       led by node n -> UnitPeer.Ingest to n; not led / no answer ->
//!       looked up again until ROUTE_WAIT (an ingest is idempotent)
//! ```
//!
//! The pace (SE1667): `ddl.backfill_mb_per_second` of entries per source
//! shard; halved (to no less than 256 KiB/s) while the 99th percentile of
//! the entries' own write latency, over the last [`WINDOW`] batches, is
//! above 1.5 times what the shard's first [`WARM`] batches saw; raised back
//! by an eighth of the setting each batch while it is below 1.2 times.
//! The entries go through the same logs as the clients' commits, so their
//! latency is the logs' commit latency as the build loads them.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use sprig_api::proto::internal::{UnitBackfillReply, UnitBackfillRequest, UnitIngestRequest};
use sprig_catalog::Freshness;
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::shards::{IngestGroup, shard_unit, unit_data_range, unit_tenant};
use sprig_engine::txn::{Txn, TxnOptions};
use sprig_engine::{Durability, UnitId};
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use crate::node_engine::{self, UnitLeader};
use crate::tenant::TenantServices;
use crate::unit_peer::CallErr;

/// `ddl.backfill_mb_per_second`: the most index entries per second one
/// source shard's backfill writes (SE1667).
pub static BACKFILL_MB_PER_SECOND: Setting<u64> = Setting {
    key: "ddl.backfill_mb_per_second",
    default: 16,
    scopes: Scopes::TREE,
    hard: HardBounds::range(1, 1024),
    apply: Apply::Live,
    operator_only: false,
    owner: 21,
    doc: "MiB of index entries per second each source shard of an online index build writes at most; lowered by itself while the logs' commit latency is above 1.5 times its level when the build began",
};
sprig_settings::register!(BACKFILL_MB_PER_SECOND);

/// `ddl.backfill_parallel`: the most source shards of one online index
/// build that one node backfills at once (SE1667).
pub static BACKFILL_PARALLEL: Setting<u64> = Setting {
    key: "ddl.backfill_parallel",
    default: 4,
    scopes: Scopes::TREE,
    hard: HardBounds::range(1, 64),
    apply: Apply::Live,
    operator_only: false,
    owner: 21,
    doc: "Source shards of one online index build that each node backfills at once",
};
sprig_settings::register!(BACKFILL_PARALLEL);

/// How long a call to a shard's leader works before it answers.
pub(crate) const CHUNK: Duration = Duration::from_secs(5);

/// One call's limit: its work, plus the entries' waits.
const CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// One ingest call's limit.
const INGEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a call keeps looking for its unit's leader (an election, with
/// margin).
const ROUTE_WAIT: Duration = Duration::from_secs(15);

/// The pause before looking a moved or unknown leader up again.
const ROUTE_PAUSE: Duration = Duration::from_millis(100);

/// How long a shard's snapshot stays pinned after its last call.
const PIN_IDLE: Duration = Duration::from_secs(60);

/// The node's tenant services, for a shard leader's lookup of the table.
static SVC: OnceLock<Arc<TenantServices>> = OnceLock::new();

/// Sets the tenant services the shard leaders' side looks tables up with.
pub fn init(svc: &Arc<TenantServices>) {
    let _ = SVC.set(Arc::clone(svc));
}

// ----- the pace ----------------------------------------------------------------

/// Batches whose latencies set a shard's base.
pub(crate) const WARM: usize = 8;

/// Batches whose latencies are compared with the base.
pub(crate) const WINDOW: usize = 32;

/// The lowest pace, in bytes per second.
pub(crate) const FLOOR: u64 = 256 << 10;

/// A shard's pace (see the module notes).
#[derive(Debug, Clone)]
pub(crate) struct Pace {
    /// Bytes of entries per second now.
    pub rate: u64,
    /// The setting's rate.
    pub ceiling: u64,
    /// The base write latency, microseconds (0: not measured yet).
    pub base_us: u64,
    warm: Vec<u64>,
    window: VecDeque<u64>,
}

impl Pace {
    /// A pace at `rate` (0: the ceiling) under `ceiling`, with base
    /// `base_us`.
    pub(crate) fn new(rate: u64, ceiling: u64, base_us: u64) -> Self {
        let ceiling = ceiling.max(1);
        let rate = if rate == 0 { ceiling } else { rate };
        Self {
            rate: rate.clamp(FLOOR.min(ceiling), ceiling),
            ceiling,
            base_us,
            warm: Vec::new(),
            window: VecDeque::new(),
        }
    }

    /// One batch's write latency.
    pub(crate) fn observe(&mut self, took: Duration) {
        let us = u64::try_from(took.as_micros()).unwrap_or(u64::MAX).max(1);
        if self.base_us == 0 {
            self.warm.push(us);
            if self.warm.len() >= WARM {
                self.base_us = p99(&self.warm).max(1);
                self.warm.clear();
            }
            return;
        }
        self.window.push_back(us);
        if self.window.len() > WINDOW {
            self.window.pop_front();
        }
        if self.window.len() < WARM {
            return;
        }
        let now: Vec<u64> = self.window.iter().copied().collect();
        let p = u128::from(p99(&now));
        let base = u128::from(self.base_us);
        if p * 2 > base * 3 {
            self.rate = (self.rate / 2).max(FLOOR.min(self.ceiling));
            self.window.clear();
        } else if p * 5 < base * 6 && self.rate < self.ceiling {
            self.rate = (self.rate + (self.ceiling / 8).max(1)).min(self.ceiling);
        }
    }

    /// How long to wait so that `bytes` written in `elapsed` stay at the
    /// pace.
    pub(crate) fn wait(&self, bytes: u64, elapsed: Duration) -> Duration {
        let due_us = u128::from(bytes) * 1_000_000 / u128::from(self.rate.max(1));
        Duration::from_micros(u64::try_from(due_us).unwrap_or(u64::MAX)).saturating_sub(elapsed)
    }
}

/// The 99th percentile of `v` (not empty).
fn p99(v: &[u64]) -> u64 {
    let mut s = v.to_vec();
    s.sort_unstable();
    let i = (s.len() * 99 / 100).min(s.len().saturating_sub(1));
    s.get(i).copied().unwrap_or(0)
}

// ----- snapshot pins -----------------------------------------------------------

/// A shard's snapshot, held open between calls so its versions stay.
struct Pin {
    _view: Txn,
    at: u64,
    last: Instant,
}

type PinKey = (u64, u64, u32);

fn pins() -> &'static Mutex<HashMap<PinKey, Pin>> {
    static P: OnceLock<Mutex<HashMap<PinKey, Pin>>> = OnceLock::new();
    P.get_or_init(Mutex::default)
}

/// The snapshot of shard `shard` of `tenant`'s job `job` on this node:
/// `at` when it is still readable here (0: a new one, no older than
/// `min_at`), pinned until [`PIN_IDLE`] after its last use. `None`: `at`
/// can't be read here any more.
///
/// # Errors
/// The engine's.
pub(crate) fn pin(
    eng: &sprig_engine::Engine,
    tenant: u64,
    job: u64,
    shard: u32,
    min_at: u64,
    at: u64,
) -> Result<Option<u64>> {
    let mut p = pins().lock().unwrap_or_else(PoisonError::into_inner);
    let now = Instant::now();
    p.retain(|_, x| now.duration_since(x.last) < PIN_IDLE);
    let k = (tenant, job, shard);
    // Reused only by a call that names its snapshot: a fresh start (`at`
    // 0) takes a new one, so builds sharing a key (no job record: job 0)
    // never read another build's snapshot.
    if let Some(x) = p.get_mut(&k)
        && at != 0
        && x.at == at
    {
        x.last = now;
        return Ok(Some(x.at));
    }
    let at = if at == 0 {
        min_at.max(eng.txn_shared().visible_ts().0)
    } else {
        at
    };
    match eng.begin_at(TxnOptions::default(), sprig_engine::Ts(at)) {
        Ok(view) => {
            p.insert(
                k,
                Pin {
                    _view: view,
                    at,
                    last: now,
                },
            );
            Ok(Some(at))
        }
        Err(e) if e.code() == Some(SprigCode::ShardMoved) => {
            p.remove(&k);
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// How long a shard's leader waits for the commits at or below its
/// snapshot to finish before it reads ([`catch_up`]).
const CATCH_UP: Duration = Duration::from_secs(5);

/// Waits until this node's read views see every commit at or below `at`,
/// as the engine's reads at a timestamp do (S3's `catch_up`): the node's
/// clock is raised to `at` first, so its commits from now on take later
/// timestamps, and commits that took one at or below it are in flight
/// until its views see them. A snapshot taken on another node (the job's
/// floor) can be ahead of this node's views; reading it before they catch
/// up would miss a commit at or below it.
///
/// # Errors
/// 39110 (retryable) when they don't finish within [`CATCH_UP`].
pub(crate) async fn catch_up(eng: &sprig_engine::Engine, at: u64) -> Result<()> {
    let sh = eng.txn_shared();
    sh.observe(sprig_engine::Ts(at));
    let deadline = Instant::now() + CATCH_UP;
    while sh.visible_ts().0 < at {
        if Instant::now() >= deadline {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                "ER_SPRIG_SHARD_MOVED: commits at or below the backfill's snapshot didn't finish on the shard's leader in time; retry",
            ));
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(())
}

/// Before a shard's leader reads its rows: it confirms it still leads
/// `unit` (its lease holds, or a majority answers) with everything its
/// group committed applied, as the engine's reads on a leader do
/// (`Engine::follower_read`). A view at a timestamp skips that: on a node
/// that just took the lead, entries the old leader committed may not be
/// applied yet, and a row changed by one of them would be read as it was
/// (found by `sim_ddl`: a stale unique entry written above the delete
/// that removed it).
///
/// # Errors
/// 39110 (retryable) when it doesn't lead the unit, or can't confirm it.
pub(crate) async fn confirm_leading(eng: &sprig_engine::Engine, unit: u64) -> Result<()> {
    let e = eng.clone();
    let r = tokio::task::spawn_blocking(move || e.follower_read(UnitId(unit)))
        .await
        .map_err(|e| SprigError::internal(format!("backfill: a read barrier task: {e}")))??;
    // `Some`: a replica that doesn't lead it (the barrier waited for the
    // leader's commits, but a backfill reads on the leader only).
    if r.is_some() {
        return Err(not_led(unit));
    }
    Ok(())
}

/// How long a backfill waits for the pending versions it read to become
/// durable ([`crate::engine::Engine::backfill_chunk`]).
pub(crate) const GATE_WAIT: Duration = Duration::from_secs(5);

/// 39110 (retryable) for a backfill batch that read a version which didn't
/// become durable: the owner calls again, and a new view reads the
/// outcome.
pub(crate) fn not_durable(why: &str) -> SprigError {
    SprigError::new(
        SprigCode::ShardMoved,
        format!(
            "ER_SPRIG_SHARD_MOVED: a row the backfill read at its snapshot isn't durable ({why}); retry"
        ),
    )
}

/// Lets shard `shard`'s snapshot go (its backfill is done).
pub(crate) fn unpin(tenant: u64, job: u64, shard: u32) {
    pins()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&(tenant, job, shard));
}

/// Snapshots pinned here now (tests).
#[cfg(test)]
pub(crate) fn pinned(tenant: u64, job: u64) -> usize {
    pins()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .keys()
        .filter(|k| k.0 == tenant && k.1 == job)
        .count()
}

// ----- ingest ------------------------------------------------------------------

fn moved(e: &SprigError) -> bool {
    e.code() == Some(SprigCode::ShardMoved)
}

fn not_led(unit: u64) -> SprigError {
    sprig_engine::txn::remote::not_led(unit)
}

/// Writes index entries `entries` (logical keys of `tenant`) as versions at
/// `at` for job `job`, each unit's share proposed by the unit's leader
/// (see the module notes). Gives the number of entries.
///
/// # Errors
/// 39110 when a unit's leader can't be reached within [`ROUTE_WAIT`],
/// 39470 when a unit's shards changed, the log's.
pub(crate) async fn ingest_routed(
    eng: &sprig_engine::Engine,
    tenant: u64,
    job: u64,
    at: u64,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<usize> {
    let n = entries.len();
    for g in eng.ingest_groups(tenant, entries) {
        ingest_unit(eng, tenant, job, at, g).await?;
    }
    Ok(n)
}

/// One unit's share of [`ingest_routed`].
async fn ingest_unit(
    eng: &sprig_engine::Engine,
    tenant: u64,
    job: u64,
    at: u64,
    g: IngestGroup,
) -> Result<()> {
    let deadline = Instant::now() + ROUTE_WAIT;
    let mut hint: Option<u64> = None;
    let unit = g.unit.0;
    loop {
        let target = match node_engine::unit_leader(unit) {
            UnitLeader::Here | UnitLeader::Any => Some(None),
            UnitLeader::Node(n) => Some(Some(n)),
            UnitLeader::Unknown => hint.map(Some),
        };
        let last = match target {
            Some(None) => {
                let (e, g) = (eng.clone(), g.clone());
                let r = tokio::task::spawn_blocking(move || {
                    e.propose_ingest(
                        g.unit,
                        job,
                        at,
                        g.split_epoch,
                        g.entries,
                        Durability::Strict,
                    )?
                    .wait_applied()
                })
                .await
                .map_err(|e| SprigError::internal(format!("backfill: an ingest task: {e}")))?;
                match r {
                    // Applied: this node's views see the entries before the
                    // batch counts as written.
                    Ok(()) => return catch_up(eng, at).await,
                    Err(e) if moved(&e) => e,
                    Err(e) => return Err(e),
                }
            }
            Some(Some(node)) => {
                let req = UnitIngestRequest {
                    tenant,
                    unit,
                    job,
                    at_ts: at,
                    split_epoch: g.split_epoch,
                    entries: g
                        .entries
                        .iter()
                        .map(|(key, value)| sprig_api::proto::internal::UnitIngestEntry {
                            key: key.clone(),
                            value: value.clone(),
                        })
                        .collect(),
                };
                match crate::unit_peer::call_ingest(node, req, INGEST_TIMEOUT).await {
                    Ok(_) => return Ok(()),
                    Err(CallErr::NotLed(leader)) => {
                        hint = leader.filter(|l| *l != node);
                        not_led(unit)
                    }
                    Err(CallErr::Retry(e)) => {
                        hint = None;
                        e
                    }
                    Err(CallErr::Fatal(e)) => return Err(e),
                }
            }
            None => not_led(unit),
        };
        if Instant::now() + ROUTE_PAUSE > deadline {
            return Err(last);
        }
        tokio::time::sleep(ROUTE_PAUSE).await;
    }
}

/// The tenant wall of an `Ingest`: the unit is the tenant's, every key in
/// the unit's keys.
///
/// # Errors
/// What is wrong, for `PERMISSION_DENIED`.
pub(crate) fn check_ingest(r: &UnitIngestRequest) -> std::result::Result<(), String> {
    let unit = UnitId(r.unit);
    if r.tenant == 0 || unit_tenant(unit) != r.tenant {
        return Err(format!("unit {} isn't tenant {}'s", r.unit, r.tenant));
    }
    let range = unit_data_range(unit);
    if let Some(e) = r.entries.iter().find(|e| !range.contains(&e.key)) {
        return Err(format!(
            "a key outside unit {}'s keys ({} bytes)",
            r.unit,
            e.key.len()
        ));
    }
    Ok(())
}

/// An `Ingest` on this node, which leads its unit: proposed and waited for
/// until it applies. Gives its log index.
///
/// # Errors
/// 39470 when the unit's shards changed, 39110 when this node no longer
/// leads it, the log's.
pub(crate) async fn serve_ingest(eng: sprig_engine::Engine, r: UnitIngestRequest) -> Result<u64> {
    let at = r.at_ts;
    let e = eng.clone();
    let index = tokio::task::spawn_blocking(move || {
        let entries = r.entries.into_iter().map(|e| (e.key, e.value)).collect();
        let t = eng.propose_ingest(
            UnitId(r.unit),
            r.job,
            r.at_ts,
            r.split_epoch,
            entries,
            Durability::Strict,
        )?;
        t.wait_applied()?;
        Ok::<u64, SprigError>(t.index())
    })
    .await
    .map_err(|e| SprigError::internal(format!("backfill: an ingest task: {e}")))??;
    // Applied: this node's views see the entries before the caller hears
    // they are written.
    catch_up(&e, at).await?;
    Ok(index)
}

// ----- backfill ----------------------------------------------------------------

/// The unit holding source shard `shard` of `tenant`'s tables.
pub(crate) fn source_unit(tenant: u64, shard: u32) -> u64 {
    shard_unit(tenant, shard).map_or(tenant, |u| u.0)
}

/// The tenant wall of a `Backfill`: the unit is the shard's, of the tenant.
///
/// # Errors
/// What is wrong, for `PERMISSION_DENIED`.
pub(crate) fn check_backfill(r: &UnitBackfillRequest) -> std::result::Result<(), String> {
    if r.tenant == 0 || source_unit(r.tenant, r.shard) != r.unit {
        return Err(format!(
            "unit {} isn't shard {} of tenant {}",
            r.unit, r.shard, r.tenant
        ));
    }
    Ok(())
}

/// A `Backfill` on this node, which leads the shard's unit: the table
/// looked up in the tenant's catalog, then [`crate::engine::Engine::backfill_chunk`].
///
/// # Errors
/// 1412 when the table's definition changed or the table went; the
/// chunk's.
pub(crate) async fn serve_backfill(r: UnitBackfillRequest) -> Result<UnitBackfillReply> {
    let svc = SVC
        .get()
        .ok_or_else(|| SprigError::internal("backfill: this node serves no tenants"))?;
    let tenant = TenantId(r.tenant);
    let cat = svc.cache.get(tenant, Freshness::Latest).await?;
    let place = cat
        .objects
        .iter()
        .find(|o| {
            o.object_id.0 == u64::from(r.object)
                && o.kind == sprig_catalog::ObjectKind::Table
                && o.state != sprig_catalog::ObjectState::Dropped
        })
        .and_then(|o| Some((cat.databases.get(o.db_id)?.name.clone(), o.name.clone())));
    let def = place
        .and_then(|(db, table)| crate::autoindex::ddl::table_def(svc, &cat, &db, &table))
        .filter(|d| d.version == r.table_version)
        .ok_or_else(crate::engine::ddl::definition_changed)?;
    // A unique index's check (SE2050) names the index (or the rewrite)
    // after its prefix. An online rewrite's rows (SE1665) are no index's.
    let name = crate::engine::ddl::check_kind(&r.index).map_or(r.index.as_str(), |(n, _)| n);
    let ix = if crate::engine::nextgen::rows_kind(name).is_some() {
        usize::MAX
    } else {
        def.indexes
            .iter()
            .position(|x| x.name.eq_ignore_ascii_case(name))
            .ok_or_else(crate::engine::ddl::definition_changed)?
    };
    crate::engine::engine()?
        .backfill_chunk(r.tenant, &def, ix, &r)
        .await
}

/// One call of shard `r.shard`'s backfill where its unit is led: here, or
/// on its leader; until [`ROUTE_WAIT`] of not finding it.
///
/// # Errors
/// The chunk's; 39110 when the shard's leader can't be reached.
pub(crate) async fn chunk_routed(
    eng: &crate::engine::Engine,
    def: &crate::engine::table::TableDef,
    ix: usize,
    r: &UnitBackfillRequest,
) -> Result<UnitBackfillReply> {
    let deadline = Instant::now() + ROUTE_WAIT;
    let mut hint: Option<u64> = None;
    loop {
        let target = match node_engine::unit_leader(r.unit) {
            UnitLeader::Here | UnitLeader::Any => Some(None),
            UnitLeader::Node(n) => Some(Some(n)),
            UnitLeader::Unknown => hint.map(Some),
        };
        let last = match target {
            Some(None) => match eng.backfill_chunk(r.tenant, def, ix, r).await {
                Ok(x) => return Ok(x),
                Err(e) if moved(&e) => e,
                Err(e) => return Err(e),
            },
            Some(Some(node)) => {
                match crate::unit_peer::call_backfill(node, r.clone(), CALL_TIMEOUT).await {
                    Ok(x) => return Ok(x),
                    Err(CallErr::NotLed(leader)) => {
                        hint = leader.filter(|l| *l != node);
                        not_led(r.unit)
                    }
                    Err(CallErr::Retry(e)) => {
                        hint = None;
                        e
                    }
                    Err(CallErr::Fatal(e)) => return Err(e),
                }
            }
            None => not_led(r.unit),
        };
        if Instant::now() + ROUTE_PAUSE > deadline {
            return Err(last);
        }
        tokio::time::sleep(ROUTE_PAUSE).await;
    }
}

/// The node leading `unit` now, for the per-node limit (0: this node, or
/// not known).
pub(crate) fn leader_node(unit: u64) -> u64 {
    match node_engine::unit_leader(unit) {
        UnitLeader::Node(n) => n,
        _ => 0,
    }
}

#[cfg(test)]
mod tests;
