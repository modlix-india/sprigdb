//! Reference tables (SE2466; SE2560 to SE2564): a table every node holding
//! a copy of its tenant's unit holds a copy of, kept in the tenant's one
//! reference unit (`shards::reference_unit`, shard
//! [`shards::REFERENCE_SHARD`]).
//!
//! ```text
//! definition   REFERENCE=ON in the table's stored text (`CREATE TABLE ...
//!              REFERENCE`, `ALTER TABLE ... REFERENCE = ON|OFF`), checked
//!              first (39471: size at ON, foreign keys, shape)
//! reconciler   every 2 s on the node leading a tenant's unit: a table whose
//!              definition and placement disagree gets a job
//!   first      the tenant's first reference table: a split of shard 0 into
//!              the reference shard, which gives birth to the reference unit
//!              (its descriptor marked `reference` and `with_tenant`)
//!   join       later ones (SE2560): a reference job into the existing unit
//!   leave      REFERENCE = OFF: a reference job back to the tenant's unit
//! job          both units led here (the reference unit's leadership is
//!              asked here); Build in each unit's log: the source freezes
//!              the table (writes wait, then 39110), the target takes its
//!              keys; a barrier, then the commits across units and XA
//!              branches holding the table drain; the target's range of the
//!              table is cleared and the newest rows copied in batches by
//!              transactions; Cutover on the source (its span retires; on the
//!              tenant's unit the map changes, SE2561: older views get
//!              39424), then on the target
//! ```
//!
//! A `CREATE` or `ALTER` waits up to [`PLACE_WAIT`] for the placement to
//! follow its definition; meanwhile writes to a table defined as a
//! reference table and not placed there yet wait (`engine::exec`, SE2563).

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys::{self, KeyRange};
use sprig_engine::shards::{self, Phase, REFERENCE_SHARD, SplitCmd, SplitSpec, Target};
use sprig_engine::txn::{Dir, ReadMode, TxnOptions};
use sprig_engine::{Durability, Engine, UnitId};
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use crate::node_engine;

/// Tenant and global (LLD 15).
const TENANT_GLOBAL: Scopes = Scopes(0b10_0100);

/// `sharding.reference_max_mb` (LLD 15): the largest table `ALTER TABLE ...
/// REFERENCE = ON` takes (data and indexes, as the store estimates them).
pub static REFERENCE_MAX_MB: Setting<u64> = Setting {
    key: "sharding.reference_max_mb",
    default: 64,
    scopes: TENANT_GLOBAL,
    hard: HardBounds::range(1, 65_536),
    apply: Apply::Live,
    operator_only: false,
    owner: 15,
    doc: "Largest table, in MB of data and indexes, that ALTER TABLE ... REFERENCE = ON makes a reference table",
};
sprig_settings::register!(REFERENCE_MAX_MB);

/// `sharding.reference_max_lag_ms` (LLD 15): a node's copy of the
/// reference unit lagging more serves no reads (SE2569).
pub static REFERENCE_MAX_LAG_MS: Setting<u64> = Setting {
    key: "sharding.reference_max_lag_ms",
    default: 2_000,
    // LLD 15: tenant, node_class, dc, global; the registry has no node
    // class scope.
    scopes: Scopes::TREE,
    hard: HardBounds::range(1, 3_600_000),
    apply: Apply::Live,
    operator_only: false,
    owner: 15,
    doc: "A node's copy of the tenant's reference tables lagging more than this serves no reads; they are read on the primary",
};
sprig_settings::register!(REFERENCE_MAX_LAG_MS);

/// `sharding.reference_reads` (LLD 15): `local` reads a reference table
/// through this node's copy, `primary` on the reference unit's leader
/// (SE2569).
pub static REFERENCE_READS: Setting<Cow<'static, str>> = Setting {
    key: "sharding.reference_reads",
    default: Cow::Borrowed("local"),
    scopes: Scopes::DATA,
    hard: HardBounds::one_of(&["local", "primary"]),
    apply: Apply::Live,
    operator_only: false,
    owner: 15,
    doc: "Where reads of reference tables go: local (this node's copy) or primary",
};
sprig_settings::register!(REFERENCE_READS);

/// How long a `CREATE TABLE` or `ALTER TABLE` waits for the table's
/// placement to follow its definition.
pub(crate) const PLACE_WAIT: Duration = Duration::from_secs(30);

/// How long a write to a table defined as a reference table waits for its
/// placement (SE2563), then 39110.
pub(crate) const WRITE_WAIT: Duration = Duration::from_secs(10);

/// How often the reconciler looks at one tenant.
const CHECK_EVERY: Duration = Duration::from_secs(2);

/// How long a job's copy waits for commits across units and XA branches
/// holding the table before it gives the job up (and tries again later).
const DRAIN_WAIT: Duration = Duration::from_secs(10);

/// Keys per copy transaction.
const BATCH: usize = 1_000;

/// How long a start waits for the units' leaderships it asked for.
const GATHER_WAIT: Duration = Duration::from_secs(10);

/// 39960: reference tables can't be made here yet, naming why.
fn not_yet(why: &str) -> SprigError {
    SprigError::new(
        SprigCode::NotOnEngine,
        format!("Reference tables aren't available here yet: {why}"),
    )
}

/// Whether reference tables may be made for `tenant` (SE2564): on a node of
/// a cluster (shard units), for a tenant that can have shard units, once
/// the DC's cluster version reaches this build (a reference job's log
/// entries are unknown to older builds).
///
/// # Errors
/// 39960 naming what is missing; 39471 for a tenant too large.
pub(crate) async fn allowed(tenant: u64) -> Result<()> {
    if tenant >= shards::MAX_SHARDED_TENANT {
        return Err(crate::engine::define::reference_refusal(
            "belongs to a tenant whose id is too large for shard units",
        ));
    }
    if node_engine::engine_raft().is_none() {
        return Err(not_yet("they need a node of a cluster (shard units)"));
    }
    let Some(dc) = super::dc() else {
        return Err(not_yet("this node has no cluster store"));
    };
    version_allows(dc.as_ref()).await
}

/// 39960 while `dc`'s cluster version is below this build (SE2564,
/// SE2640): no reference unit exists while a node of an older build could
/// lead it, trim its learners back to `placement.read_copies` or drop its
/// `reference` marker.
///
/// # Errors
/// 39960 naming the version to finalize.
async fn version_allows(dc: &dyn sprig_meta::MetaStore) -> Result<()> {
    if !super::dcs::fields_writable(dc).await {
        return Err(not_yet(&format!(
            "the DC's cluster version is below this build ({}); finalize it once every node runs \
             this build (`sprigctl node finalize`)",
            env!("CARGO_PKG_VERSION")
        )));
    }
    Ok(())
}

/// 39471 for a table of `bytes` above `max_mb` (SE2562), else `None`.
#[must_use]
pub(crate) fn size_refusal(bytes: u64, max_mb: u64) -> Option<SprigError> {
    let limit = max_mb.saturating_mul(1 << 20);
    (bytes > limit).then(|| {
        crate::engine::define::reference_refusal(&format!(
            "holds about {} MB of data and indexes, more than sharding.reference_max_mb ({max_mb} MB)",
            bytes.div_ceil(1 << 20)
        ))
    })
}

/// 39471 for a table whose shape a reference table can't have (SE2562),
/// else `None`: one split into shard units (`split`), one with a search or
/// vector index (its index files stay beside the tenant's unit), a
/// partitioned one.
#[must_use]
pub(crate) fn shape_refusal(
    def: &crate::engine::table::TableDef,
    split: bool,
) -> Option<SprigError> {
    let why = if split {
        "is split into shard units (merge its shards first)".to_owned()
    } else if let Some(kind) = super::splits::index_files_kind(def) {
        format!("has a {kind} index, whose index files stay beside the tenant's unit")
    } else if def.partition.is_some() {
        "is partitioned (PARTITION BY)".to_owned()
    } else {
        return None;
    };
    Some(crate::engine::define::reference_refusal(&why))
}

/// 39471 for foreign key `fk` of a reference table whose parent `parent` is
/// not one (SE2562): every copy of the reference unit must find the
/// parent's rows beside it.
#[must_use]
pub(crate) fn parent_refusal(fk: &str, parent: &str) -> SprigError {
    crate::engine::define::reference_refusal(&format!(
        "has foreign key '{fk}' to '{parent}', which isn't a reference table (make the parent one first)"
    ))
}

/// 39471 for `REFERENCE = OFF` on a table that reference table `child`
/// references (SE2562).
#[must_use]
pub(crate) fn child_refusal(child: &str) -> SprigError {
    SprigError::new(
        SprigCode::SplitNotAllowed,
        format!(
            "This table must stay a reference table: reference table '{child}' has a foreign key to it (take '{child}' out first)"
        ),
    )
}

/// 39960 for a `REFERENCE` change among other changes of one `ALTER TABLE`.
#[must_use]
pub(crate) fn alone_refusal() -> SprigError {
    crate::engine::not_on_engine(
        "ALTER TABLE ... REFERENCE = ON|OFF with other changes (change REFERENCE in a statement of its own)",
    )
}

/// [`size_refusal`] for table `object` of `tenant`, as this node's copy of
/// the tenant's unit holds it (the estimate `sizes` reports).
///
/// # Errors
/// 39471 past the limit; 39301 when the tenant's settings can't be read.
pub(crate) async fn check_size(tenant: u64, object: u32) -> Result<()> {
    let e = node_engine::engine()?;
    let bytes = e.store().approx_size_all(
        sprig_engine::Cf::Data,
        &keys::object_range(tenant, 0, object),
    );
    let max = crate::reader::tenant_value_latest(&REFERENCE_MAX_MB, tenant).await?;
    size_refusal(bytes, max).map_or(Ok(()), Err)
}

/// Whether `object` of `tenant` is placed in the reference unit here.
#[must_use]
pub(crate) fn placed(e: &Engine, tenant: u64, object: u32) -> bool {
    e.object_map(tenant, object)
        .is_some_and(|m| m.ranges == [(0, REFERENCE_SHARD)])
}

/// The objects of `tenant` placed in its reference unit here.
#[must_use]
pub(crate) fn objects(e: &Engine, tenant: u64) -> Vec<u32> {
    let mut out: Vec<u32> = e
        .split_states(UnitId(tenant))
        .iter()
        .filter(|s| {
            s.spec.is_reference() || s.spec.targets.iter().any(|t| t.shard == REFERENCE_SHARD)
        })
        .flat_map(|s| s.spec.objects.iter().copied())
        .filter(|o| placed(e, tenant, *o))
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// Waits up to [`PLACE_WAIT`] for `object` of `tenant` to be placed as its
/// definition says (`reference`: in the reference unit; else at home):
/// whether it is.
pub(crate) async fn await_placed(tenant: u64, object: u32, reference: bool) -> bool {
    let Ok(e) = node_engine::engine() else {
        return false;
    };
    let t0 = Instant::now();
    loop {
        let at = e.object_map(tenant, object);
        let done = if reference {
            placed(&e, tenant, object)
        } else {
            at.is_none_or(|m| !m.ranges.contains(&(0, REFERENCE_SHARD)))
        };
        if done {
            return true;
        }
        if t0.elapsed() > PLACE_WAIT {
            tracing::warn!(
                tenant,
                object,
                reference,
                "reference: the table isn't placed as its definition says yet; it goes on in the background"
            );
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// SE2563: before a write to `def` of `tenant`, when its definition says
/// it is a reference table and it isn't placed there yet, waits up to
/// [`WRITE_WAIT`] for the placement, so no row of it is ever written in the
/// tenant's unit.
///
/// # Errors
/// 39110 (retryable) when it still isn't placed.
pub(crate) async fn writable(tenant: u64, object: u32) -> Result<()> {
    let e = node_engine::engine()?;
    if placed(&e, tenant, object) {
        return Ok(());
    }
    let t0 = Instant::now();
    while t0.elapsed() < WRITE_WAIT {
        tokio::time::sleep(Duration::from_millis(20)).await;
        if placed(&e, tenant, object) {
            return Ok(());
        }
    }
    Err(SprigError::new(
        SprigCode::ShardMoved,
        format!(
            "table {object} is being placed in its tenant's reference unit; it takes writes once \
             it is there: retry"
        ),
    ))
}

// ----- the reconciler --------------------------------------------------

fn looked() -> std::sync::MutexGuard<'static, Option<HashMap<u64, Instant>>> {
    static L: Mutex<Option<HashMap<u64, Instant>>> = Mutex::new(None);
    L.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Every tenant whose own unit this node leads, at most every
/// [`CHECK_EVERY`]: a table whose placement doesn't follow its definition
/// gets a job (`splits::tick` calls it).
pub(crate) fn tick(e: &Engine, rt: &tokio::runtime::Handle) {
    let now = Instant::now();
    for (u, _) in e.units() {
        let t = u.0;
        if t == 0
            || t >= shards::MAX_SHARDED_TENANT
            || shards::shard_of_unit(u).is_some()
            || e.leader_epoch(u) == 0
        {
            continue;
        }
        {
            let mut g = looked();
            let m = g.get_or_insert_with(HashMap::new);
            if m.get(&t)
                .is_some_and(|at| now.duration_since(*at) < CHECK_EVERY)
            {
                continue;
            }
            m.insert(t, now);
        }
        let e = e.clone();
        rt.spawn(async move { reconcile(e, t).await });
    }
}

/// The tables of `tenant` whose placement differs from their definition:
/// `(object, reference)` per table.
fn out_of_place(e: &Engine, tenant: u64, cat: &sprig_catalog::TenantCatalog) -> Vec<(u32, bool)> {
    let Some(ec) = crate::engine::catalog::of(cat) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (oid, p) in &ec.tables {
        let Ok(def) = p.as_ref().as_ref() else {
            continue;
        };
        let Ok(object) = u32::try_from(oid.0) else {
            continue;
        };
        if ec.temps.contains(oid) {
            continue;
        }
        let here = placed(e, tenant, object);
        if def.reference != here {
            out.push((object, def.reference));
        }
    }
    out.sort_unstable();
    out
}

async fn reconcile(e: Engine, tenant: u64) {
    let Some(cat) = crate::reader::tenant_catalog_latest(tenant).await else {
        return;
    };
    let todo = out_of_place(&e, tenant, &cat);
    if todo.is_empty() {
        return;
    }
    if let Err(err) = allowed(tenant).await {
        tracing::debug!(tenant, error = %err, "reference: tables wait for their placement");
        return;
    }
    // One job at a time per tenant: the reference unit takes one.
    if busy(&e, tenant) {
        return;
    }
    let (object, into) = todo[0];
    let job = e.clone();
    let r = tokio::task::spawn_blocking(move || start(&job, tenant, object, into)).await;
    match r {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            tracing::info!(tenant, object, into, error = %err, "reference: a job didn't start now; tried again");
        }
        Err(j) => tracing::warn!(tenant, object, error = %j, "reference: a start failed"),
    }
}

/// Whether a job of `tenant` touching its reference shard is building
/// here.
fn busy(e: &Engine, tenant: u64) -> bool {
    e.split_sources().iter().any(|(_, s)| {
        s.phase == Phase::Building
            && s.spec.tenant == tenant
            && (s.spec.is_reference() || s.spec.targets.iter().any(|t| t.shard == REFERENCE_SHARD))
    })
}

/// Whether `tenant`'s reference unit was born (as this node's copy of the
/// tenant's unit has it).
fn born(e: &Engine, tenant: u64) -> bool {
    e.split_states(UnitId(tenant)).iter().any(|s| {
        s.phase == Phase::Retired
            && !s.spec.is_reference()
            && s.spec.targets.iter().any(|t| t.shard == REFERENCE_SHARD)
    })
}

/// Starts the job placing `object` of `tenant` as its definition says.
fn start(e: &Engine, tenant: u64, object: u32, into: bool) -> Result<()> {
    let at = super::splits::now_ms();
    if into && !born(e, tenant) {
        // The first reference table makes the unit: a split of shard 0
        // (its rows copied with every version, its writes mirrored).
        let spec = SplitSpec {
            job: at,
            tenant,
            sources: vec![0],
            objects: vec![object],
            targets: vec![Target {
                lo: 0,
                shard: REFERENCE_SHARD,
            }],
            dist: Vec::new(),
        };
        super::splits::start_job(e, &spec, &[object])?;
        tracing::info!(
            tenant,
            object,
            job = spec.job,
            "reference: the tenant's first reference table makes its reference unit"
        );
        return Ok(());
    }
    let spec = if into {
        SplitSpec::join(at, tenant, object)
    } else {
        SplitSpec::leave(at, tenant, object)
    };
    start_reference(e, &spec)?;
    tracing::info!(tenant, object, job = spec.job, mode = ?spec.mode(), "reference: a job started");
    Ok(())
}

/// Asks for the leadership of every unit of `units` not led here, and
/// waits up to [`GATHER_WAIT`] for them.
fn gather(e: &Engine, units: &[UnitId]) -> Result<()> {
    let away: Vec<UnitId> = units
        .iter()
        .copied()
        .filter(|u| e.leader_epoch(*u) == 0)
        .collect();
    if away.is_empty() {
        return Ok(());
    }
    for u in &away {
        node_engine::shard_leaders::ask_leadership(u.0);
    }
    let deadline = Instant::now() + GATHER_WAIT;
    while !away.iter().all(|u| e.leader_epoch(*u) > 0) {
        if Instant::now() >= deadline {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "units {:?} are led on other nodes; their leadership is moving here",
                    away.iter().map(|u| u.0).collect::<Vec<_>>()
                ),
            ));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

/// Starts reference job `spec`: its Build in both units' logs, both led
/// here.
fn start_reference(e: &Engine, spec: &SplitSpec) -> Result<()> {
    spec.validate()?;
    let units = spec.reference_units();
    gather(e, &units)?;
    for u in &units {
        if e.split_state(*u)
            .is_some_and(|s| s.phase == Phase::Building)
        {
            return Err(SprigError::new(
                SprigCode::ShardBusy,
                "a split, merge or reference job already holds that unit",
            ));
        }
    }
    super::splits::ddl_busy(spec.tenant, &spec.objects)?;
    for u in &units {
        e.propose_split(*u, &SplitCmd::Build(spec.clone()), Durability::Strict)?
            .wait_applied()?;
    }
    Ok(())
}

// ----- the job ---------------------------------------------------------

/// `unit`'s state of `job`.
fn state_of(e: &Engine, unit: UnitId, job: u64) -> Option<Phase> {
    e.split_states(unit)
        .into_iter()
        .find(|s| s.spec.job == job)
        .map(|s| s.phase)
}

/// The key range of the table in `shard`.
fn range_in(spec: &SplitSpec, shard: u32) -> KeyRange {
    keys::object_range(spec.tenant, shard, spec.objects[0])
}

/// The shard a reference job takes the table out of, and the one it puts
/// it in.
fn shards_of(spec: &SplitSpec) -> (u32, u32) {
    (spec.sources[0], spec.targets[0].shard)
}

/// Carries reference job `spec` on, on the node leading its units
/// (`splits::drive` for a reference job): `true` once it is done here.
///
/// # Errors
/// A step failed; the job is tried again on the next pass.
pub(crate) fn drive(e: &Engine, spec: &SplitSpec) -> Result<bool> {
    let units = spec.reference_units();
    let (src, dst) = (units[0], units[1]);
    if units.iter().any(|u| e.leader_epoch(*u) == 0) {
        // The node leading the tenant's unit carries it out.
        if e.leader_epoch(UnitId(spec.tenant)) > 0 {
            for u in &units {
                if e.leader_epoch(*u) == 0 {
                    node_engine::shard_leaders::ask_leadership(u.0);
                }
            }
        }
        return Ok(false);
    }
    let job = spec.job;
    match (state_of(e, src, job), state_of(e, dst, job)) {
        // The source never built it (or gave it up): the target's record
        // goes too.
        (None, Some(Phase::Building)) => {
            e.propose_split(dst, &SplitCmd::Abort { job }, Durability::Strict)?
                .wait_applied()?;
            Ok(false)
        }
        (None, _) => Ok(false),
        // The target's build was lost (a leadership change).
        (Some(Phase::Building), None) => {
            e.propose_split(dst, &SplitCmd::Build(spec.clone()), Durability::Strict)?
                .wait_applied()?;
            Ok(false)
        }
        (Some(Phase::Building), Some(_)) => {
            let copied = copy(e, spec, src)?;
            e.propose_reference_cutover(src, job, copied, Durability::Strict)?
                .wait_applied()?;
            if state_of(e, dst, job) == Some(Phase::Building) {
                e.propose_reference_cutover(dst, job, copied, Durability::Strict)?
                    .wait_applied()?;
            }
            tracing::info!(tenant = spec.tenant, object = spec.objects[0], job, mode = ?spec.mode(), "reference: a table moved");
            Ok(true)
        }
        // The target's newest version covers the copy it holds.
        (Some(Phase::Retired), Some(Phase::Building)) => {
            e.propose_reference_cutover(dst, job, 0, Durability::Strict)?
                .wait_applied()?;
            Ok(true)
        }
        (Some(Phase::Retired), _) => Ok(true),
    }
}

/// The copy of a building reference job: behind a barrier, once nothing
/// holds the frozen table on the source, the target's range of the table
/// is cleared and the source's newest rows written there. The last copy
/// transaction's commit timestamp: the move's cut (SE2561).
fn copy(e: &Engine, spec: &SplitSpec, src: UnitId) -> Result<u64> {
    let job = spec.job;
    // Every write admitted before the build applied is queued ahead of
    // this entry (a reference job's chunk copies nothing).
    e.propose_split(
        src,
        &SplitCmd::Chunk {
            job,
            from: Vec::new(),
            to: Vec::new(),
        },
        Durability::Strict,
    )?
    .wait_applied()?;
    let deadline = Instant::now() + DRAIN_WAIT;
    while let Some(held) = e.reference_span_held(src, job) {
        if Instant::now() >= deadline {
            give_up(e, spec)?;
            return Err(SprigError::new(
                SprigCode::ShardBusy,
                format!(
                    "{held} still holds the table; the job was given up and starts again later"
                ),
            ));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let (from, to) = shards_of(spec);
    let mut last_ts = clear(e, &range_in(spec, to))?;
    // The source's own keys, read as they are (not through the map).
    let mut read = e.begin(TxnOptions::default())?;
    read.set_unplaced();
    let span = range_in(spec, from);
    let mut start = span.start.clone();
    loop {
        let rows = read.scan(
            &KeyRange::new(start.clone(), span.end.clone().unwrap_or_default()),
            Dir::Forward,
            BATCH,
            ReadMode::Snapshot,
        )?;
        let Some((last, _)) = rows.last() else {
            break;
        };
        start = after(last);
        let mut t = e.begin(TxnOptions::default())?;
        t.set_unplaced();
        let got = rows.len();
        for (k, v) in rows {
            if shards::meta_stays_home(&k) {
                continue;
            }
            t.put(shards::with_shard(&k, to), v)?;
        }
        let ticket = t.commit()?;
        last_ts = last_ts.max(ticket.cts().0);
        ticket.wait()?;
        if got < BATCH {
            break;
        }
    }
    Ok(last_ts)
}

/// The first key after `k`.
fn after(k: &[u8]) -> Vec<u8> {
    let mut n = k.to_vec();
    n.push(0);
    n
}

/// Deletes every live key of `range` (one table in one shard) but the
/// table's `META` keys, which never move; the last commit's timestamp.
fn clear(e: &Engine, range: &KeyRange) -> Result<u64> {
    let mut start = range.start.clone();
    let mut last_ts = 0;
    loop {
        let mut t = e.begin(TxnOptions::default())?;
        t.set_unplaced();
        let rows = t.scan(
            &KeyRange::new(start.clone(), range.end.clone().unwrap_or_default()),
            Dir::Forward,
            BATCH,
            ReadMode::Snapshot,
        )?;
        let Some((last, _)) = rows.last() else {
            return Ok(last_ts);
        };
        start = after(last);
        let n = rows.len();
        for (k, _) in rows {
            if !shards::meta_stays_home(&k) {
                t.delete(k)?;
            }
        }
        let c = t.commit()?;
        last_ts = last_ts.max(c.cts().0);
        c.wait()?;
        if n < BATCH {
            return Ok(last_ts);
        }
    }
}

/// Gives job `spec` up: what it copied goes, then its records in both
/// units.
fn give_up(e: &Engine, spec: &SplitSpec) -> Result<()> {
    let units = spec.reference_units();
    let (_, to) = shards_of(spec);
    clear(e, &range_in(spec, to))?;
    for u in units.iter().rev() {
        e.propose_split(*u, &SplitCmd::Abort { job: spec.job }, Durability::Strict)?
            .wait_applied()?;
    }
    tracing::info!(
        tenant = spec.tenant,
        object = spec.objects[0],
        job = spec.job,
        "reference: a job was given up"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SE2640 (review19 L4): below the cluster-version flip no reference
    /// table is made (39960 naming the version); once the DC's version is
    /// this build's, the check passes.
    #[tokio::test]
    async fn reference_tables_wait_for_the_cluster_version() {
        use sprig_common::ids::DcId;
        use sprig_meta::{MemStore, Tier};
        let dc = MemStore::new(Tier::Dc(DcId::new("dc-a").unwrap()));
        let e = version_allows(&dc)
            .await
            .expect_err("no cluster version yet");
        assert_eq!(e.protocol().mysql_errno, 39960, "{}", e.message);
        assert!(
            e.message.contains(env!("CARGO_PKG_VERSION")),
            "{}",
            e.message
        );
        assert!(
            e.message.contains("sprigctl node finalize"),
            "{}",
            e.message
        );
        sprig_catalog::cluster_version::finalize(&dc, env!("CARGO_PKG_VERSION"), "test")
            .await
            .unwrap();
        version_allows(&dc).await.expect("at this build's version");
    }

    /// SE2562 (R2): past `sharding.reference_max_mb` a table is refused
    /// with 39471 naming the size and the setting; at or below it, not.
    #[test]
    fn a_table_past_the_size_limit_is_refused() {
        let e = size_refusal(65 << 20, 64).expect("65 MB is past a 64 MB limit");
        assert_eq!(e.protocol().mysql_errno, 39471, "{}", e.message);
        assert!(e.message.contains("65 MB"), "{}", e.message);
        assert!(
            e.message.contains("sharding.reference_max_mb (64 MB)"),
            "{}",
            e.message
        );
        assert!(size_refusal(64 << 20, 64).is_none(), "at the limit");
        assert!(size_refusal(0, 1).is_none(), "an empty table");
    }

    /// `sql` as the engine serves it: read, stored, parsed back.
    fn parsed(sql: &str) -> std::sync::Arc<crate::engine::table::TableDef> {
        use crate::engine::define;
        let cx = define::Ctx {
            mysql: false,
            db_cs: ("utf8mb4".into(), "utf8mb4_uca1400_ai_ci".into()),
        };
        let Ok(define::Created::Def(d)) = define::create(sql, &cx) else {
            panic!("{sql}")
        };
        let text = define::render(&d);
        crate::engine::table::parse(
            sprig_common::ids::ObjectId(9),
            1,
            sprig_common::ids::DbId(1),
            &text,
        )
        .unwrap_or_else(|e| panic!("{text}: {e}"))
    }

    /// SE2562 (R2): the shapes a reference table can't have are refused
    /// with 39471 naming the cause; a plain table isn't.
    #[test]
    fn shapes_a_reference_table_cant_have_are_refused() {
        let plain = parsed("CREATE TABLE `t` (`id` int NOT NULL, PRIMARY KEY (`id`))");
        assert!(shape_refusal(&plain, false).is_none());
        let split = shape_refusal(&plain, true).expect("a split table");
        assert_eq!(split.protocol().mysql_errno, 39471);
        assert!(
            split.message.contains("split into shard units"),
            "{}",
            split.message
        );
        // A FULLTEXT key is fine: each unit holds its own index files.
        let ft = parsed(
            "CREATE TABLE `t` (`id` int NOT NULL, `b` text, PRIMARY KEY (`id`), FULLTEXT KEY `f` (`b`))",
        );
        assert!(shape_refusal(&ft, false).is_none());
        let vk = parsed(
            "create table t (id int primary key, v vector(3) not null, vector index iv (v))",
        );
        let e = shape_refusal(&vk, false).expect("a VECTOR key");
        assert!(e.message.contains("VECTOR index"), "{}", e.message);
        let part = parsed(
            "CREATE TABLE `t` (`id` int NOT NULL, PRIMARY KEY (`id`)) PARTITION BY HASH (`id`) PARTITIONS 4",
        );
        let e = shape_refusal(&part, false).expect("partitioned");
        assert!(e.message.contains("PARTITION BY"), "{}", e.message);
        let e = parent_refusal("fk_c", "country");
        assert_eq!(e.protocol().mysql_errno, 39471);
        assert!(
            e.message
                .contains("'country', which isn't a reference table"),
            "{}",
            e.message
        );
        let e = child_refusal("city");
        assert_eq!(e.protocol().mysql_errno, 39471);
        assert!(
            e.message
                .contains("reference table 'city' has a foreign key to it"),
            "{}",
            e.message
        );
        assert_eq!(alone_refusal().protocol().mysql_errno, 39960);
    }

    /// R5: the three settings, with LLD 15's defaults and scopes (no node
    /// class scope in the registry: tenant, dc and global).
    #[test]
    fn the_settings_are_registered_with_lld_15s_scopes() {
        use sprig_settings::ScopeKind;
        let reg = sprig_settings::Registry::global().unwrap();
        let get = |k: &str| reg.get(k).unwrap_or_else(|| panic!("{k} isn't registered"));
        let mb = get("sharding.reference_max_mb");
        assert_eq!(mb.default_value(), sprig_settings::Value::Int(64));
        assert!(mb.scopes().contains(ScopeKind::Tenant) && mb.scopes().contains(ScopeKind::Global));
        assert!(!mb.scopes().contains(ScopeKind::Database));
        let lag = get("sharding.reference_max_lag_ms");
        assert_eq!(lag.default_value(), sprig_settings::Value::Int(2_000));
        assert!(lag.scopes().contains(ScopeKind::Dc) && lag.scopes().contains(ScopeKind::Tenant));
        let reads = get("sharding.reference_reads");
        assert_eq!(
            reads.default_value(),
            sprig_settings::Value::Str("local".into())
        );
        assert!(
            reads.scopes().contains(ScopeKind::Object)
                && reads.scopes().contains(ScopeKind::Database)
        );
        assert_eq!(reads.hard().allowed, Some(&["local", "primary"][..]));
    }
}
