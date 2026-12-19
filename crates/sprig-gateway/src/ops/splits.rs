//! Shard splits and merges, carried out by the node that leads the sources.
//!
//! A job starts with its `Build` entry in each source's log
//! (`POST /admin/v1/engine/shards:split` or `:merge`, on the node leading
//! the tenant's units); from then on the job's state is the sources'
//! replicated split state (`sprig_engine::shards`), so whichever node leads
//! the sources next carries on from it:
//!
//! ```text
//! every half second, for each source led here with a job building:
//!   copy the source's span in slices (Chunk entries, paced)
//!   once every source of the job is copied (a merge: both, led here):
//!     cutover on each source, under its fence (writes into the span
//!     wait for the cutover's commit, then go to the new shards)
//!   start the new shards' Raft groups here (they follow the descriptor
//!   their source follows, and are led on its home; with
//!   SPRIGDB_ENGINE_SHARD_LEADERS=spread, spread over its voters once
//!   born, SE1600)
//!   with SPRIGDB_ENGINE_SHARD_PLACEMENT=own (S1b), once cut over: each new
//!   shard gets a descriptor of its own (a copy of its source's), and a
//!   retired shard source loses its own; from then on re-replication, read
//!   copies and the balancer treat a new shard as a unit of its own
//! ```
//!
//! A merge needs both sources on one set of replicas, led on one node
//! (SE581). With shards placed on their own they may not be: the merge
//! request then first moves one replica of the second source onto the
//! first's voters (a normal replica move), or names the first's home its
//! home, and answers 39470 (retry the merge once that is done).
//!
//! A copy cut short by a leadership change starts over on the next leader
//! (copying a slice twice writes the same versions again). A table's rows
//! move as the engine routes them: by the hash of each entry's key.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys;
use sprig_engine::keys::typed::KeyColumn;
use sprig_engine::shards::{self, DistKey, Phase, SplitCmd, SplitSpec, Target};
use sprig_engine::{Durability, Engine, UnitId};
use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use crate::node_engine;

/// The admin path prefix: `POST /admin/v1/engine/shards:<action>`.
pub const SHARDS_PATH: &str = "/admin/v1/engine/shards:";
/// Bytes of stored entries per copied slice.
const CHUNK_BYTES: usize = 256 << 10;
/// The copy's pace, per source (keeps the Raft driver's apply stalls short
/// and leaves the disk to the writers).
const COPY_BYTES_PER_SECOND: u64 = 96 << 20;
/// Most children one split makes.
const MAX_WAYS: u64 = 4;

/// What the tenant's catalog says each object is: its kind's name
/// (`table`, `collection`, `graph`, ...) by engine object id. Only SQL
/// tables split (SE585, SE1691); `None` when the catalog couldn't be read.
pub type Models = HashMap<u32, &'static str>;

/// Each SQL table's primary key by engine object id: its columns' names
/// (as defined; a hidden key has none) and its parts as the table's keys
/// encode them. A split's `by` names leading columns of it (N2P-12).
pub type PrimaryKeys = HashMap<u32, (Vec<String>, Vec<KeyColumn>)>;

/// What a split needs from the tenant's catalog, read before [`handle`].
#[derive(Debug, Default)]
pub struct SplitCatalog {
    /// Each object's model.
    pub models: Models,
    /// Each SQL table's primary key.
    pub keys: PrimaryKeys,
    /// The tables keeping index files beside the tenant's unit (a search
    /// index or a `VECTOR` key), with the kind of the first: they don't
    /// split until those files follow shard units (SE1654).
    pub index_files: HashMap<u32, &'static str>,
    /// The tables defined as reference tables (SE2466): they live whole in
    /// the tenant's reference unit, and never split.
    pub reference: std::collections::HashSet<u32>,
}

/// The kind of the first index of `def` whose files live beside its unit
/// (SE1654): search (`CREATE SEARCH INDEX` over its columns) or `VECTOR`;
/// `None` when it has none.
///
/// A `FULLTEXT` key doesn't keep a table whole any more: each shard unit
/// holds its own index files, and `MATCH` ranks every shard's rows with the
/// statistics summed over all of them (SE1655).
pub(crate) fn index_files_kind(def: &crate::engine::table::TableDef) -> Option<&'static str> {
    if !def.search.is_empty() {
        Some("search")
    } else if !def.vectors.is_empty() {
        Some("VECTOR")
    } else {
        None
    }
}

/// SE1654: search and vector index files live beside the tenant's unit
/// (`idx/u<unit>/...`, built from that unit's log) and don't follow a
/// split, so a table with one doesn't split, and a split table (or one
/// being split) gets none. `FULLTEXT` keys follow shard units since SE1655.
/// `subject` names the table as the error shows it; `has` says what it has
/// or would get.
pub(crate) fn index_files_refusal(subject: &str, has: &str) -> SprigError {
    SprigError::new(
        SprigCode::SplitNotAllowed,
        format!(
            "{subject} {has}: SprigDB keeps search and vector index files beside the tenant's \
             unit and doesn't spread them over shard units yet, so a table with one doesn't \
             split, and a split table can't get one"
        ),
    )
}

/// The distribution keys a split request names: `"by"` is either the
/// leading primary-key columns of every table split (`["w_id"]`) or the
/// same per table (`{"12": ["o_w_id"], "13": ["ol_w_id"]}`). Without
/// `by` a table splits by its whole key, as before; a table group (more
/// than one object) needs one, and its tables' keys must be of the same
/// types so equal values hash alike (SE1617).
fn dist_keys(
    by: Option<&Value>,
    objects: &[u32],
    pks: &PrimaryKeys,
) -> Result<Vec<(u32, DistKey)>> {
    let refuse = |m: String| SprigError::new(SprigCode::SplitNotAllowed, m);
    let Some(by) = by else {
        if objects.len() > 1 {
            return Err(bad(
                "a table group ('with') needs 'by': the distribution key columns its tables share",
            ));
        }
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(objects.len());
    for &o in objects {
        let names = match by {
            Value::Array(a) => a,
            Value::Object(m) => m
                .get(&o.to_string())
                .and_then(Value::as_array)
                .ok_or_else(|| bad(format!("'by' names no columns for object {o}")))?,
            _ => return Err(bad("'by' is a list of column names, or one per object id")),
        };
        let names: Vec<&str> = names
            .iter()
            .map(|n| n.as_str().ok_or_else(|| bad("'by' holds column names")))
            .collect::<Result<_>>()?;
        if names.is_empty() {
            return Err(bad("'by' names no columns"));
        }
        let (cols, parts) = pks.get(&o).ok_or_else(|| {
            refuse(format!(
                "object {o} has no primary key in the tenant's catalog to distribute by"
            ))
        })?;
        for (i, n) in names.iter().enumerate() {
            if !cols.get(i).is_some_and(|c| c.eq_ignore_ascii_case(n)) {
                return Err(refuse(format!(
                    "'by' must name the leading columns of object {o}'s primary key ({}), in \
                     order: {n} is not its column {}",
                    if cols.is_empty() {
                        "hidden".to_owned()
                    } else {
                        cols.join(", ")
                    },
                    i + 1
                )));
            }
        }
        out.push((
            o,
            DistKey {
                cols: parts[..names.len()].to_vec(),
            },
        ));
    }
    if let Some(((first, d0), rest)) = out.split_first().map(|(f, r)| ((f.0, &f.1), r))
        && let Some((o, _)) = rest.iter().find(|(_, d)| !d0.same_domain(d))
    {
        return Err(refuse(format!(
            "the tables of a group need distribution keys of the same types: object {o}'s \
             differ from object {first}'s"
        )));
    }
    Ok(out)
}

/// The model an engine object id belongs to by its range, for the ids
/// other models take (`None`: a catalog object's id, counted up from 1).
fn model_of_id(object: u32) -> Option<&'static str> {
    use sprig_doc::docstore::layout::{CATALOG, MAX_COLLECTION};
    use sprig_graph::engine_keys::{GRAPH_OBJECT_BASE, MAX_GRAPH_ID};
    let graphs = u64::from(GRAPH_OBJECT_BASE)..=u64::from(GRAPH_OBJECT_BASE) + MAX_GRAPH_ID;
    if (CATALOG..=CATALOG.saturating_add(MAX_COLLECTION)).contains(&object) {
        Some("collection")
    } else if graphs.contains(&u64::from(object)) {
        Some("graph")
    } else if object == sprig_streams::seg::records::OBJECT {
        Some("stream")
    } else if keys::REDIS_OBJECTS.contains(&object) {
        Some("redis")
    } else if object == keys::QUEUES_OBJECT {
        Some("queues")
    } else {
        None
    }
}

/// Why `object` may not split, naming its model: only SQL tables (the
/// catalog's tables, outside the other models' id ranges) leave the
/// tenant's unit until N2 M15 shards the other models (SE585, SE1691).
fn not_a_table(object: u32, catalog: Option<&str>) -> Option<SprigError> {
    let model = model_of_id(object).or(catalog);
    let what = match model {
        // A Redis database splits by hash slot (SE1646), a graph's data by
        // graph slot (SE1651), the tenant's queues by queue slot (SE1653).
        Some("table" | "redis" | "graph" | "queues") => return None,
        // A collection splits through MongoDB's `shardCollection`, which
        // sees its indexes (SE1649).
        Some("collection") => {
            return Some(SprigError::new(
                SprigCode::SplitNotAllowed,
                format!(
                    "object {object} is a MongoDB collection: shard it with MongoDB's \
                     shardCollection (key {{_id: \"hashed\"}}), which checks its indexes"
                ),
            ));
        }
        Some("stream") => "the tenant's streams (Kafka topics and offsets)".to_owned(),
        Some("kv_namespace") => "a key-value namespace".to_owned(),
        Some(m) => format!("a {m}, not a table"),
        None => "not a SQL table of the tenant's catalog".to_owned(),
    };
    Some(SprigError::new(
        SprigCode::SplitNotAllowed,
        format!(
            "object {object} is {what}: only SQL tables, Redis databases, graphs, the queues and \
             MongoDB collections (through shardCollection) split into shard units; streams stay in the \
             tenant's unit until N2 M15 shards them"
        ),
    ))
}

/// Jobs being carried out here.
static RUNNING: Mutex<Option<HashSet<u64>>> = Mutex::new(None);

fn running() -> std::sync::MutexGuard<'static, Option<HashSet<u64>>> {
    RUNNING.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Jobs whose cutovers this node's runner proposes now, and jobs an
/// operator's abort takes down now (SE2363): the two exclude each other,
/// so an abort's look at the sources' states holds until its `Abort`s
/// applied.
#[derive(Default)]
struct Latch {
    cutting: HashSet<u64>,
    aborting: HashSet<u64>,
}

static LATCH: Mutex<Option<Latch>> = Mutex::new(None);

fn latch() -> std::sync::MutexGuard<'static, Option<Latch>> {
    LATCH.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A job's mark in the [`Latch`]; dropping it lifts the mark.
struct Latched {
    job: u64,
    abort: bool,
}

impl Drop for Latched {
    fn drop(&mut self) {
        if let Some(l) = latch().as_mut() {
            if self.abort {
                l.aborting.remove(&self.job);
            } else {
                l.cutting.remove(&self.job);
            }
        }
    }
}

/// The runner's mark before it proposes a job's cutovers; `None` while an
/// abort of the job is under way (the pass ends; the abort gives it up).
fn begin_cutting(job: u64) -> Option<Latched> {
    let mut g = latch();
    let l = g.get_or_insert_with(Latch::default);
    if l.aborting.contains(&job) {
        return None;
    }
    l.cutting.insert(job);
    Some(Latched { job, abort: false })
}

/// How long an abort waits for the runner's cutovers of its job (a few
/// fenced proposals) before it answers 39470.
const ABORT_WAIT: Duration = Duration::from_secs(10);

/// An abort's mark: waits up to `wait` while the runner proposes the
/// job's cutovers here. 39470 (retryable) past it, or while another abort
/// of the job is under way.
fn begin_aborting(job: u64, wait: Duration) -> Result<Latched> {
    let t0 = Instant::now();
    loop {
        {
            let mut g = latch();
            let l = g.get_or_insert_with(Latch::default);
            if l.aborting.contains(&job) {
                return Err(SprigError::new(
                    SprigCode::ShardBusy,
                    format!("an abort of job {job} is under way"),
                ));
            }
            if !l.cutting.contains(&job) {
                l.aborting.insert(job);
                return Ok(Latched { job, abort: true });
            }
        }
        if t0.elapsed() >= wait {
            return Err(SprigError::new(
                SprigCode::ShardBusy,
                format!("job {job} is cutting over now; retry the abort shortly"),
            ));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `shards:abort`: gives up the job the shard builds, on every source of
/// the job that builds it (its targets' copies go; the sources serve as
/// before). Refused with 39471 once a source of the job cut over (SE2363):
/// a merge whose other source is retired would lose the rows that source
/// moved into the target (the `Abort` deletes the targets' ranges), so it
/// finishes instead. Runs on the node leading every source, where the
/// sources' states are their logs' and this node's runner is the only one
/// that can cut them over; the [`Latch`] holds that runner off meanwhile.
fn abort(e: &Engine, tenant: u64, body: &Value) -> Result<Value> {
    let shard = body.get("shard").and_then(Value::as_u64).unwrap_or(0);
    let unit =
        shards::shard_unit(tenant, u32::try_from(shard).unwrap_or(0)).unwrap_or(UnitId(tenant));
    let st = e
        .split_state(unit)
        .filter(|s| s.phase == Phase::Building)
        .ok_or_else(|| bad("that shard has no split building"))?;
    let job = st.spec.job;
    let sources = st.spec.source_units();
    if sources.iter().any(|u| e.leader_epoch(*u) == 0) {
        return Err(SprigError::new(
            SprigCode::ShardMoved,
            "this node doesn't lead every source shard of the job; send the request to the tenant's home",
        ));
    }
    let _mark = begin_aborting(job, ABORT_WAIT)?;
    let phases: Vec<Option<Phase>> = sources
        .iter()
        .map(|u| {
            e.split_states(*u)
                .into_iter()
                .find(|s| s.spec.job == job)
                .map(|s| s.phase)
        })
        .collect();
    if let Some(i) = phases.iter().position(|p| *p == Some(Phase::Retired)) {
        return Err(SprigError::new(
            SprigCode::SplitNotAllowed,
            format!(
                "source shard {} of job {job} already cut over: the job finishes, it can't be aborted \
                 (its new shards hold that shard's rows)",
                st.spec.sources[i]
            ),
        ));
    }
    for (u, p) in sources.iter().zip(&phases) {
        if *p == Some(Phase::Building) {
            e.propose_split(*u, &SplitCmd::Abort { job }, Durability::Strict)?
                .wait_applied()?;
        }
    }
    Ok(json!({"aborted": job}))
}

fn bad(m: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::AdminRequestInvalid, m.into())
}

/// Starts the loop that carries out jobs whose sources are led here.
pub fn start(stop: sprig_common::CancellationToken) {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
            tick();
        }
    });
}

fn tick() {
    let Ok(e) = node_engine::engine() else {
        return;
    };
    let rt = tokio::runtime::Handle::current();
    // Reference tables placed as their definitions say (SE2560).
    super::reference::tick(&e, &rt);
    for (unit, st) in e.split_sources() {
        // A reference job gives birth to nothing, and its source (the
        // reference unit, for a leave) keeps its descriptor.
        if st.phase == Phase::Retired
            && !st.spec.is_reference()
            && e.leader_epoch(unit) != 0
            && node_engine::shard_placement_own()
            && !adopted()
                .get_or_insert_with(HashSet::new)
                .contains(&st.spec.job)
        {
            let spec = st.spec.clone();
            rt.spawn(async move { adopt(&spec).await });
            continue;
        }
        if st.phase != Phase::Building || e.leader_epoch(unit) == 0 {
            continue;
        }
        let job = st.spec.job;
        if !running().get_or_insert_with(HashSet::new).insert(job) {
            continue;
        }
        let e = e.clone();
        let spec = st.spec.clone();
        let spawned = std::thread::Builder::new()
            .name(format!("sprig-split-{job}"))
            .spawn(move || {
                match drive(&e, &spec) {
                    Ok(true) => {
                        metrics::counter!("sprig_shard_jobs_total", "outcome" => "done").increment(1);
                    }
                    Ok(false) => {}
                    Err(err) => {
                        metrics::counter!("sprig_shard_jobs_total", "outcome" => "retry").increment(1);
                        tracing::warn!(job, error = %err, "split: a pass of the job failed; it is tried again");
                    }
                }
                if let Some(r) = running().as_mut() {
                    r.remove(&job);
                }
            });
        if spawned.is_err()
            && let Some(r) = running().as_mut()
        {
            r.remove(&job);
        }
    }
}

/// Whether source `unit`'s membership lets it cut over (SE2300): its
/// learners are the read copies and standbys its descriptor keeps (or it has
/// none), no joint configuration and no move under way. Before SE2300 any
/// learner held the cutover, so a unit with a read copy (SE2101) or a
/// standby (SE2102) could never split.
fn cutover_settled(unit: u64, learners: &[u64], outgoing: &[u64]) -> bool {
    let dir = crate::node_engine::unit_directory();
    let desc = dir
        .as_deref()
        .and_then(|d| crate::node_engine::descriptor_of(d, unit));
    sprig_catalog::units::membership_settled(learners, outgoing, desc.as_ref())
}

/// Since when each job has been half started here (see [`half_started`];
/// SE2330).
static HALF: Mutex<Option<HashMap<u64, Instant>>> = Mutex::new(None);

fn half() -> std::sync::MutexGuard<'static, Option<HashMap<u64, Instant>>> {
    HALF.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How long a job stays half started before its runner aborts it: past
/// any leader's catch-up on the sources' logs.
const HALF_WAIT: Duration = Duration::from_secs(30);

/// Whether a job is half started: a source builds it while another
/// source has no state of it, and no source cut over. A start whose
/// `Build` reached only some sources leaves this (a leadership that moved
/// between the start's check and its proposal), and no pass can finish
/// it: the source without the job answers 39471 at every copy, and the
/// sources that build it refuse every other job (39470) for good.
fn half_started(job: u64, states: &[Option<(u64, Phase)>]) -> bool {
    let of_job = |s: &Option<(u64, Phase)>, p: Option<Phase>| {
        s.is_some_and(|(j, ph)| j == job && p.is_none_or(|p| p == ph))
    };
    states.iter().any(|s| of_job(s, Some(Phase::Building)))
        && states.iter().any(|s| !of_job(s, None))
        && !states.iter().any(|s| of_job(s, Some(Phase::Retired)))
}

/// Puts the job's `Build` into every source in turn. If one fails (its
/// leadership moved since the start's check), the job is aborted again on
/// every source it reached, that one included (its `Build` may be in
/// although the wait failed), so no source is left half started.
fn build_sources(
    spec: &SplitSpec,
    mut propose: impl FnMut(UnitId, &SplitCmd) -> Result<()>,
) -> Result<()> {
    let sources = spec.source_units();
    for (i, &u) in sources.iter().enumerate() {
        if let Err(err) = propose(u, &SplitCmd::Build(spec.clone())) {
            for &v in &sources[..=i] {
                if let Err(e2) = propose(v, &SplitCmd::Abort { job: spec.job }) {
                    tracing::warn!(job = spec.job, unit = v.0, error = %e2, "split: a job whose start failed wasn't aborted on this source; its runner aborts it");
                }
            }
            return Err(err);
        }
    }
    Ok(())
}

/// A half-started job's pass: aborts it on its sources once it has been
/// half started for [`HALF_WAIT`]. `Ok(true)` while it is half started.
fn abort_if_half(e: &Engine, spec: &SplitSpec, sources: &[UnitId]) -> Result<bool> {
    let states: Vec<Option<(u64, Phase)>> = sources
        .iter()
        .map(|u| e.split_state(*u).map(|s| (s.spec.job, s.phase)))
        .collect();
    if !half_started(spec.job, &states) {
        if let Some(h) = half().as_mut() {
            h.remove(&spec.job);
        }
        return Ok(false);
    }
    let since = *half()
        .get_or_insert_with(HashMap::new)
        .entry(spec.job)
        .or_insert_with(Instant::now);
    if since.elapsed() < HALF_WAIT {
        return Ok(true);
    }
    for &u in sources {
        e.propose_split(u, &SplitCmd::Abort { job: spec.job }, Durability::Strict)?
            .wait_applied()?;
    }
    metrics::counter!("sprig_shard_jobs_total", "outcome" => "half_aborted").increment(1);
    tracing::warn!(job = spec.job, tenant = spec.tenant, sources = ?spec.sources, waited_s = since.elapsed().as_secs(), "split: a job only some of its sources started was aborted (SE2330)");
    if let Some(h) = half().as_mut() {
        h.remove(&spec.job);
    }
    Ok(true)
}

/// One pass of a job: copies, then cutovers once every source is copied.
/// `Ok(true)` once every source cut over here.
#[allow(clippy::too_many_lines)]
fn drive(e: &Engine, spec: &SplitSpec) -> Result<bool> {
    if spec.is_reference() {
        return super::reference::drive(e, spec);
    }
    let sources = spec.source_units();
    // Every source of the job must be led here (a tenant's units are led
    // on its home); else the node that leads them carries it out.
    if sources.iter().any(|u| e.leader_epoch(*u) == 0) {
        return Ok(false);
    }
    if abort_if_half(e, spec, &sources)? {
        return Ok(false);
    }
    let started = Instant::now();
    let mut copied = 0u64;
    for &u in &sources {
        if e.split_state(u)
            .is_some_and(|s| s.spec.job == spec.job && s.phase == Phase::Retired)
        {
            continue;
        }
        let mut after = Vec::new();
        let t0 = Instant::now();
        let mut bytes = 0u64;
        while let Some((from, to)) = e.next_split_chunk(u, &after, CHUNK_BYTES)? {
            if e.leader_epoch(u) == 0 {
                return Ok(false);
            }
            let cmd = SplitCmd::Chunk {
                job: spec.job,
                from,
                to: to.clone(),
            };
            e.propose_split(u, &cmd, Durability::Strict)?
                .wait_applied()?;
            after = to;
            bytes += CHUNK_BYTES as u64;
            copied += 1;
            // Pace: no faster than the copy rate.
            let due = Duration::from_millis(bytes.saturating_mul(1000) / COPY_BYTES_PER_SECOND);
            if let Some(wait) = due.checked_sub(t0.elapsed()) {
                std::thread::sleep(wait);
            }
        }
    }
    let copy_s = started.elapsed().as_secs_f64();
    let raft = node_engine::engine_raft()
        .ok_or_else(|| SprigError::internal("split: this node's engine doesn't replicate"))?;
    // The new shards' groups start here before the cutover, with the
    // sources' voters, and elect this node: they take no writes until they
    // are born, and then take them at once (no election in the pause).
    let voters = raft
        .node()
        .status(sources[0].0)
        .map(|s| {
            let mut v = s.voters;
            v.sort_unstable();
            v
        })
        .unwrap_or_default();
    let t0 = Instant::now();
    for t in spec.target_units() {
        if let Err(err) = raft.start_unit(t, &voters) {
            tracing::warn!(unit = t.0, error = %err, "split: a new shard's group didn't start here");
        }
    }
    for t in spec.target_units() {
        while e.leader_epoch(t) == 0 && t0.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(2));
        }
        if e.leader_epoch(t) == 0 {
            // Another replica won; the preferred-leader thread brings it
            // home. Cut over anyway: the pause then includes the transfer.
            tracing::info!(unit = t.0, "split: a new shard isn't led here yet");
        }
    }
    let led_ms = t0.elapsed().as_secs_f64() * 1000.0;
    // A prepared XA branch holding rows of a source's span holds the job's
    // cutovers back (SE2195): look at every source before the first one
    // cuts over, so a merge is never left half done waiting for one.
    for &u in &sources {
        if let Some(xid) = e.xa_holds_cutover(u, spec.job) {
            let waited = e
                .cutover_xa_hold(u, spec.job)
                .map_or(Duration::ZERO, |(_, w)| w);
            return xa_wait(e, spec, u, &xid, waited);
        }
    }
    // Cut every source over, back to back (a merge's second source closes
    // the gap where the first is retired and its target not yet born).
    // An operator's abort of the job under way here: the pass ends (SE2363).
    let Some(_cutting) = begin_cutting(spec.job) else {
        return Ok(false);
    };
    let mut fence_ms = Vec::new();
    for &u in &sources {
        if e.split_state(u)
            .is_some_and(|s| s.spec.job == spec.job && s.phase == Phase::Retired)
        {
            continue;
        }
        let st = raft
            .node()
            .status(u.0)
            .ok_or_else(|| SprigError::internal("split: the source's group isn't here"))?;
        if !st.is_leader || !cutover_settled(u.0, &st.learners, &st.voters_outgoing) {
            // A membership change is under way: wait for it.
            return Ok(false);
        }
        let mut voters = st.voters.clone();
        voters.sort_unstable();
        // A cutover that found a commit across units still prepared on the
        // source applies as nothing: propose it again shortly.
        let retired = |e: &Engine| {
            e.split_state(u)
                .is_some_and(|s| s.spec.job == spec.job && s.phase == Phase::Retired)
        };
        let mut held = Duration::ZERO;
        for _ in 0..100 {
            let t0 = Instant::now();
            let ticket = match e.propose_cutover(
                u,
                spec.job,
                voters.clone(),
                sprig_raft::INIT_INDEX,
                Durability::Strict,
            ) {
                Ok(t) => t,
                Err(err) => {
                    // A branch prepared after the look above.
                    if let Some((xid, waited)) = e.cutover_xa_hold(u, spec.job) {
                        return xa_wait(e, spec, u, &xid, waited);
                    }
                    return Err(err);
                }
            };
            if let Err(err) = ticket.wait_applied() {
                e.lift_cutover_fence(u);
                return Err(err);
            }
            held = t0.elapsed();
            if retired(e) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        if !retired(e) {
            return Ok(false);
        }
        metrics::histogram!("sprig_shard_cutover_seconds").record(held.as_secs_f64());
        fence_ms.push(held.as_secs_f64() * 1000.0);
    }

    tracing::info!(
        job = spec.job,
        tenant = spec.tenant,
        sources = ?spec.sources,
        targets = ?spec.targets.iter().map(|t| t.shard).collect::<Vec<_>>(),
        chunks = copied,
        copy_seconds = copy_s,
        cutover_fence_ms = ?fence_ms,
        new_shards_led_ms = led_ms,
        "split: the job cut over"
    );
    Ok(true)
}

/// How long a job's cutover waits for prepared XA branches holding rows of
/// a source's span before the job is given up (SE2195):
/// [`shards::XA_CUTOVER_WAIT`], or on a test cluster
/// (`SPRIGDB_ENGINE_INSECURE_CLUSTER=true`) `SPRIGDB_TEST_XA_CUTOVER_WAIT_MS`.
fn xa_cutover_wait() -> Duration {
    let test = std::env::var(node_engine::INSECURE_CLUSTER_VAR)
        .is_ok_and(|v| v.trim().eq_ignore_ascii_case("true"));
    test.then(|| std::env::var(XA_WAIT_VAR).ok())
        .flatten()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map_or(shards::XA_CUTOVER_WAIT, Duration::from_millis)
}

/// The test override of [`xa_cutover_wait`].
pub const XA_WAIT_VAR: &str = "SPRIGDB_TEST_XA_CUTOVER_WAIT_MS";

/// Jobs given up here because a prepared XA branch held their cutover past
/// [`xa_cutover_wait`] (SE2195): job -> what `shards:list` reports.
static GIVEN_UP: Mutex<Option<HashMap<u64, Value>>> = Mutex::new(None);

/// Jobs whose XA wait was logged, this process.
static XA_LOGGED: Mutex<Option<HashSet<u64>>> = Mutex::new(None);

/// A pass of `spec` whose cutover of `unit` a prepared XA branch (`xid`)
/// holds back, `waited` so far (SE2195). Inside [`xa_cutover_wait`] the
/// pass ends and the job is tried again at the next tick; past it the job
/// is given up while no source has cut over: aborted on its sources
/// (targets dropped, the sources serve on), counted as `xa_gave_up`, and
/// logged and listed with 39470 naming the XID. It never cuts over under
/// the branch. A merge one of whose sources already cut over keeps
/// waiting (aborting it would leave that source retired with no target).
fn xa_wait(
    e: &Engine,
    spec: &SplitSpec,
    unit: UnitId,
    xid: &[u8],
    waited: Duration,
) -> Result<bool> {
    let xid_s = shards::xid_text(xid);
    let limit = xa_cutover_wait();
    if XA_LOGGED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert_with(HashSet::new)
        .insert(spec.job)
    {
        tracing::info!(
            job = spec.job,
            unit = unit.0,
            xid = %xid_s,
            limit_s = limit.as_secs(),
            "split: a prepared XA transaction holds rows the cutover would move; the job waits for its XA COMMIT or XA ROLLBACK"
        );
    }
    let sources = spec.source_units();
    let any_cut = sources.iter().any(|u| {
        e.split_state(*u)
            .is_some_and(|s| s.spec.job == spec.job && s.phase == Phase::Retired)
    });
    if waited < limit || any_cut {
        metrics::counter!("sprig_shard_jobs_total", "outcome" => "xa_wait").increment(1);
        return Ok(false);
    }
    for &u in &sources {
        if e.split_state(u)
            .is_some_and(|s| s.spec.job == spec.job && s.phase == Phase::Building)
        {
            e.propose_split(u, &SplitCmd::Abort { job: spec.job }, Durability::Strict)?
                .wait_applied()?;
        }
    }
    metrics::counter!("sprig_shard_jobs_total", "outcome" => "xa_gave_up").increment(1);
    let err = SprigError::new(
        SprigCode::ShardBusy,
        format!(
            "split job {} of tenant {} was given up after {} s: a prepared XA transaction (XID {xid_s}) \
             holds rows its cutover would move; XA COMMIT or XA ROLLBACK it, then split again",
            spec.job,
            spec.tenant,
            waited.as_secs()
        ),
    );
    tracing::error!(job = spec.job, tenant = spec.tenant, code = 39470, error = %err, "split: a job given up");
    GIVEN_UP
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert_with(HashMap::new)
        .insert(
            spec.job,
            json!({"job": spec.job, "tenant": spec.tenant, "code": 39470, "xid": xid_s, "message": err.to_string()}),
        );
    Ok(false)
}

/// Jobs whose new shards have their own descriptors (S1b), this process.
static ADOPTED: Mutex<Option<HashSet<u64>>> = Mutex::new(None);

fn adopted() -> std::sync::MutexGuard<'static, Option<HashSet<u64>>> {
    ADOPTED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether job `spec`'s new shards hold objects whose leader serves
/// clients through the tenant's catalog and the tenant unit's maps: the
/// job moves the queues object or a Redis database (SE2392: a Redis
/// Cluster client sent to a node that can't read them was answered
/// `MOVED` to that node forever), or (a re-split or merge of shards,
/// whose job names no object) the queues' map here names one of its
/// shards. A re-split of a Redis database's shard follows its source's
/// mark.
fn holds_tenant_served(spec: &SplitSpec) -> bool {
    const QUEUES: u32 = sprig_engine::keys::QUEUES_OBJECT;
    if spec
        .objects
        .iter()
        .any(|o| *o == QUEUES || sprig_engine::keys::REDIS_OBJECTS.contains(o))
    {
        return true;
    }
    node_engine::engine()
        .ok()
        .and_then(|e| e.object_map(spec.tenant, QUEUES))
        .is_some_and(|m| {
            let shards = m.shards();
            spec.targets.iter().any(|t| shards.contains(&t.shard))
        })
}

/// S1b, after a job cut over: each new shard gets a descriptor of its own,
/// a copy of the one its first source follows (the voters its group
/// started with), written once (an existing one wins); each retired source
/// that is a shard unit with a descriptor of its own loses it. Run by the
/// sources' leader; reruns write nothing new. A shard of the tenant's
/// queues or of a Redis database is marked `with_tenant` (led where a
/// copy of the tenant's unit is, SE2390, SE2392), also when its
/// descriptor was written before the mark existed (each process reruns
/// this once per retired job).
async fn adopt(spec: &SplitSpec) {
    let (Some(dc), Some(dir)) = (super::dc(), node_engine::unit_directory()) else {
        return;
    };
    let Some(first) = spec.source_units().first().copied() else {
        return;
    };
    let Some(from) = node_engine::descriptor_of(&dir, first.0) else {
        return;
    };
    let mut ok = true;
    let with_tenant = from.with_tenant || holds_tenant_served(spec);
    for t in spec.target_units() {
        // The tenant's reference unit (SE2466): marked `reference`, and
        // led where a copy of the tenant's unit is.
        let reference = shards::is_reference_unit(t);
        if let Some(have) = dir.get(t.0).filter(|d| d.unit == t.0) {
            if reference && !(have.reference && have.with_tenant) {
                match sprig_catalog::units::mark_reference(dc.as_ref(), spec.tenant, t.0).await {
                    Ok(Some(stored)) => dir.put(stored),
                    Ok(None) => {}
                    Err(e) => {
                        ok = false;
                        tracing::debug!(unit = t.0, error = %e, "split: the reference unit's descriptor wasn't marked now");
                    }
                }
            } else if with_tenant && !have.with_tenant {
                match sprig_catalog::units::mark_with_tenant(dc.as_ref(), spec.tenant, t.0).await {
                    Ok(Some(stored)) => dir.put(stored),
                    Ok(None) => {}
                    Err(e) => {
                        ok = false;
                        tracing::debug!(unit = t.0, error = %e, "split: a queue shard's descriptor wasn't marked now");
                    }
                }
            }
            continue;
        }
        let mut d = from.clone();
        d.unit = t.0;
        d.moving = None;
        d.last_move = None;
        d.learners.clear();
        d.with_tenant = with_tenant || reference;
        d.reference = reference;
        match sprig_catalog::units::place_once(dc.as_ref(), &d, &[]).await {
            Ok(stored) => {
                tracing::info!(tenant = spec.tenant, unit = t.0, voters = ?stored.voters, home = stored.home, "split: a new shard is placed on its own");
                dir.put(stored);
            }
            Err(e) => {
                ok = false;
                tracing::debug!(unit = t.0, error = %e, "split: a new shard's descriptor wasn't written now");
            }
        }
    }
    for u in spec.source_units() {
        if u.0 == spec.tenant || dir.get(u.0).is_none_or(|d| d.unit != u.0) {
            continue;
        }
        match sprig_catalog::units::remove_unit(dc.as_ref(), spec.tenant, u.0).await {
            Ok(()) => dir.forget(u.0),
            Err(e) => {
                ok = false;
                tracing::debug!(unit = u.0, error = %e, "split: a retired shard's descriptor wasn't removed now");
            }
        }
    }
    if ok {
        adopted().get_or_insert_with(HashSet::new).insert(spec.job);
    }
}

pub(super) fn now_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(0)
}

/// Every shard id `tenant`'s jobs known here use, but the reference shard
/// (SE2466), which is the last id and is never handed out.
fn used_shards(e: &Engine, tenant: u64) -> BTreeSet<u32> {
    let mut used = BTreeSet::new();
    for (_, st) in e.split_sources() {
        if st.spec.tenant == tenant {
            used.extend(st.spec.sources.iter().copied());
            used.extend(st.spec.targets.iter().map(|t| t.shard));
        }
    }
    used.remove(&shards::REFERENCE_SHARD);
    used
}

fn fresh_shards(e: &Engine, tenant: u64, n: u64) -> Vec<u32> {
    let next = used_shards(e, tenant)
        .last()
        .map_or(shards::FIRST_UNIT_SHARD, |m| {
            (*m + 1).max(shards::FIRST_UNIT_SHARD)
        });
    (0..n)
        .filter_map(|i| u32::try_from(u64::from(next) + i).ok())
        .collect()
}

/// The objects of `tenant`'s shard 0 with their approximate sizes.
fn shard0_objects(e: &Engine, tenant: u64) -> Vec<(u32, u64)> {
    let mut out = Vec::new();
    let mut object = 1u32;
    loop {
        let start = keys::object_range(tenant, 0, object).start;
        let end = keys::shard_range(tenant, 0).end.unwrap_or_default();
        let mut it = e.store().iter(
            sprig_engine::Cf::Data,
            sprig_engine::store::IterOpts {
                lower: Some(start.clone()),
                upper: Some(end),
                ..sprig_engine::store::IterOpts::default()
            },
        );
        it.seek(&start);
        if !it.valid() || it.key().len() < 16 {
            return out;
        }
        let o = u32::from_be_bytes(it.key()[12..16].try_into().unwrap_or([0; 4]));
        if o >= keys::UNVERSIONED_OBJECT_MIN {
            return out;
        }
        let size = e
            .store()
            .approx_size(sprig_engine::Cf::Data, &keys::object_range(tenant, 0, o));
        out.push((o, size));
        object = match o.checked_add(1) {
            Some(n) => n,
            None => return out,
        };
    }
}

/// `n` equal hash ranges of `[lo, hi)` (`hi` = `None`: 2^64): their starts.
fn points(lo: u64, hi: Option<u64>, n: u64) -> Vec<u64> {
    let hi = hi.map_or(1u128 << 64, u128::from);
    let lo128 = u128::from(lo);
    (0..n)
        .map(|i| {
            u64::try_from(lo128 + (hi - lo128) * u128::from(i) / u128::from(n)).unwrap_or(u64::MAX)
        })
        .collect()
}

/// The split points of `[lo, hi)` for `object`: `n` equal ranges, on slot
/// boundaries for a Redis database (SE1646), so every slot stays in one
/// shard and `CLUSTER SLOTS` lists whole slots.
fn points_for(object: u32, lo: u64, hi: Option<u64>, n: u64) -> Result<Vec<u64>> {
    let p = points(lo, hi, n);
    if shards::rules::GRAPH_OBJECTS.contains(&object) {
        return graph_points(lo, p, n);
    }
    if object == keys::QUEUES_OBJECT {
        return queue_points(lo, p, n);
    }
    if !keys::REDIS_OBJECTS.contains(&object) {
        return Ok(p);
    }
    let first = shards::rules::slot_of_hash(lo);
    let mut out: Vec<u64> = p
        .into_iter()
        .map(|h| shards::rules::slot_hash(shards::rules::slot_of_hash(h)))
        .collect();
    out[0] = lo;
    out.dedup();
    if u64::try_from(out.len()).ok() != Some(n) || out.windows(2).any(|w| w[0] >= w[1]) {
        return Err(bad(format!(
            "this shard's slots (from {first}) are too few to split {n} ways"
        )));
    }
    Ok(out)
}

/// [`points_for`] of a graph: `p` moved down onto graph-slot boundaries
/// (SE1651), so each graph slot stays in one shard.
fn graph_points(lo: u64, p: Vec<u64>, n: u64) -> Result<Vec<u64>> {
    use shards::rules::{graph_slot_hash, graph_slot_of_hash};
    let mut out: Vec<u64> = p
        .into_iter()
        .map(|h| graph_slot_hash(graph_slot_of_hash(h)))
        .collect();
    out[0] = lo;
    out.dedup();
    if u64::try_from(out.len()).ok() != Some(n) || out.windows(2).any(|w| w[0] >= w[1]) {
        return Err(bad(format!(
            "this shard's graph slots (from {}) are too few to split {n} ways",
            graph_slot_of_hash(lo)
        )));
    }
    Ok(out)
}

/// [`points_for`] of the queues: `p` moved down onto queue-slot
/// boundaries (SE1653), so each queue stays in one shard.
fn queue_points(lo: u64, p: Vec<u64>, n: u64) -> Result<Vec<u64>> {
    use shards::rules::{queue_slot_hash, queue_slot_of_hash};
    let mut out: Vec<u64> = p
        .into_iter()
        .map(|h| queue_slot_hash(queue_slot_of_hash(h)))
        .collect();
    out[0] = lo;
    out.dedup();
    if u64::try_from(out.len()).ok() != Some(n) || out.windows(2).any(|w| w[0] >= w[1]) {
        return Err(bad(format!(
            "this shard's queue slots (from {}) are too few to split {n} ways",
            queue_slot_of_hash(lo)
        )));
    }
    Ok(out)
}

/// The engine object of the graph with catalog id `id` (`sprig-graph`'s
/// `GRAPH_OBJECT_BASE` + the id).
fn graph_object(id: u64) -> Result<u32> {
    use sprig_graph::engine_keys::{GRAPH_OBJECT_BASE, MAX_GRAPH_ID};
    if id == 0 || id > MAX_GRAPH_ID {
        return Err(bad(format!(
            "graph {id} is outside the storage engine's graph range"
        )));
    }
    u32::try_from(id)
        .ok()
        .and_then(|i| GRAPH_OBJECT_BASE.checked_add(i))
        .ok_or_else(|| {
            bad(format!(
                "graph {id} is outside the storage engine's graph range"
            ))
        })
}

/// `placement.presplit` for a graph `tenant` just created (graph `graph_id`,
/// still empty): its data splits out of shard 1 into `ways` shards by graph
/// slot (SE1651), and this waits up to [`PRESPLIT_WAIT`] for the cutover.
/// Fewer than 2 ways: nothing. More than [`MAX_WAYS`]: that many.
pub(crate) async fn presplit_graph(tenant: u64, graph_id: u64, ways: u64) -> Result<()> {
    if ways < 2 {
        return Ok(());
    }
    let object = graph_object(graph_id)?;
    let e = node_engine::engine()?;
    if e.object_map(tenant, object).is_some() {
        return Ok(());
    }
    let ways = ways.min(MAX_WAYS);
    leads_tenant(&e, tenant)?;
    let spec = SplitSpec {
        job: now_ms(),
        tenant,
        sources: vec![shards::rules::GRAPH_DATA_SHARD],
        objects: vec![object],
        dist: vec![(object, shards::Placement::GraphVertex)],
        targets: graph_points(0, points(0, None, ways), ways)?
            .into_iter()
            .zip(fresh_shards(&e, tenant, ways))
            .map(|(lo, shard)| Target { lo, shard })
            .collect(),
    };
    let job = e.clone();
    tokio::task::spawn_blocking(move || start_job(&job, &spec, &[object]).map(drop))
        .await
        .map_err(|j| SprigError::internal(format!("presplit: {j}")))??;
    let t0 = Instant::now();
    while e.object_map(tenant, object).is_none() {
        if t0.elapsed() > PRESPLIT_WAIT {
            tracing::warn!(
                tenant,
                graph = graph_id,
                ways,
                "presplit: the graph isn't cut over yet; it is served meanwhile and the split goes on"
            );
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tracing::info!(
        tenant,
        graph = graph_id,
        ways,
        "presplit: a new graph split by graph slot"
    );
    Ok(())
}

/// `placement.presplit` for `tenant`'s queues (SE1658): when its first
/// durable queue is declared and the queues object isn't split yet, the
/// object splits out of the tenant's unit into `ways` shards by queue slot
/// (SE1653), and this waits up to [`PRESPLIT_WAIT`] for the cutover. The
/// queues already there move with it. Fewer than 2 ways: nothing. More
/// than [`MAX_WAYS`]: that many. `false` when there was nothing to do.
pub(crate) async fn presplit_queues(tenant: u64, ways: u64) -> Result<bool> {
    if ways < 2 {
        return Ok(false);
    }
    let object = keys::QUEUES_OBJECT;
    let e = node_engine::engine()?;
    if e.object_map(tenant, object).is_some()
        || e.split_state(sprig_engine::UnitId(tenant))
            .is_some_and(|s| s.phase == shards::Phase::Building)
    {
        return Ok(false);
    }
    let ways = ways.min(MAX_WAYS);
    leads_tenant(&e, tenant)?;
    let spec = SplitSpec {
        job: now_ms(),
        tenant,
        sources: vec![0],
        objects: vec![object],
        dist: vec![(object, shards::Placement::QueueName)],
        targets: queue_points(0, points(0, None, ways), ways)?
            .into_iter()
            .zip(fresh_shards(&e, tenant, ways))
            .map(|(lo, shard)| Target { lo, shard })
            .collect(),
    };
    let job = e.clone();
    tokio::task::spawn_blocking(move || start_job(&job, &spec, &[object]).map(drop))
        .await
        .map_err(|j| SprigError::internal(format!("presplit: {j}")))??;
    let t0 = Instant::now();
    while e.object_map(tenant, object).is_none() {
        if t0.elapsed() > PRESPLIT_WAIT {
            tracing::warn!(
                tenant,
                ways,
                "presplit: the queues aren't cut over yet; they are served meanwhile and the split goes on"
            );
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tracing::info!(
        tenant,
        ways,
        "presplit: the tenant's queues split by queue slot"
    );
    Ok(true)
}

/// The graphs of `tenant` whose data a job took out of shard 1 (SE1651).
fn sharded_graphs(e: &Engine, tenant: u64) -> Vec<u32> {
    let mut out: Vec<u32> = e
        .split_sources()
        .into_iter()
        .filter(|(_, s)| {
            s.spec.tenant == tenant && s.spec.sources == [shards::rules::GRAPH_DATA_SHARD]
        })
        .flat_map(|(_, s)| s.spec.objects)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// The objects of the tenant's Redis databases that a split may have
/// sharded (databases 0 to 255; Redis's default is 16).
fn redis_databases() -> impl Iterator<Item = u32> {
    (0..256).map(|n| keys::REDIS_OBJECTS.start + n)
}

/// The node must lead `shard` of `tenant` (a shard placed on its own may be
/// led away from the tenant's home).
fn leads_shard(e: &Engine, tenant: u64, shard: u32) -> Result<()> {
    let unit = shards::shard_unit(tenant, shard).unwrap_or(UnitId(tenant));
    if e.leader_epoch(unit) == 0 {
        return Err(SprigError::new(
            SprigCode::ShardMoved,
            format!(
                "this node doesn't lead shard {shard}; send the request to the node leading it"
            ),
        ));
    }
    Ok(())
}

/// Whether this node gathers a job's sources led elsewhere (SE1600,
/// SE2033): shard leaders spread and it leads the tenant's unit (its home).
fn gathers_here(e: &Engine, tenant: u64) -> bool {
    node_engine::shard_leaders::mode() == node_engine::shard_leaders::ShardLeaders::Spread
        && e.leader_epoch(UnitId(tenant)) > 0
}

fn leads_tenant(e: &Engine, tenant: u64) -> Result<()> {
    if e.leader_epoch(UnitId(tenant)) == 0 {
        return Err(SprigError::new(
            SprigCode::ShardMoved,
            "this node doesn't lead the tenant's unit; send the request to the tenant's home",
        ));
    }
    Ok(())
}

/// The tenant a request body names, if it parses (the HTTP route reads the
/// tenant's catalog for a split before [`handle`] runs).
#[must_use]
pub fn tenant_of(body: &[u8]) -> Option<u64> {
    serde_json::from_slice::<Value>(body)
        .ok()?
        .get("tenant")
        .and_then(Value::as_u64)
}

/// Handles `POST /admin/v1/engine/shards:<action>` (`split`, `merge`,
/// `list`, `abort`). `cat` is the tenant's catalog's view of its objects
/// and their primary keys, which a split needs (`None`: not readable now).
///
/// # Errors
/// A bad request, the node doesn't lead the units, the object isn't a SQL
/// table (39471), or the engine refused.
pub fn handle(path: &str, body: &[u8], cat: Option<&SplitCatalog>) -> Result<Value> {
    let action = path.strip_prefix(SHARDS_PATH).unwrap_or("");
    let body: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|e| bad(format!("the body isn't JSON: {e}")))?
    };
    let e = node_engine::engine()?;
    let tenant = body
        .get("tenant")
        .and_then(Value::as_u64)
        .ok_or_else(|| bad("'tenant' (a tenant id) is required"))?;
    match action {
        "list" => Ok(list(&e, tenant)),
        "split" => split(
            &e,
            tenant,
            &body,
            cat.ok_or_else(|| {
                crate::tenant::settings_unavailable(
                    &"the tenant's catalog can't be read to check the object",
                )
            })?,
        ),
        "merge" => merge(&e, tenant, &body),
        "abort" => abort(&e, tenant, &body),
        _ => Err(bad(format!("unknown shards action '{action}'"))),
    }
}

/// `tenant`'s jobs given up because a prepared XA branch held them past
/// [`xa_cutover_wait`] (SE2195).
fn given_up(tenant: u64) -> Vec<Value> {
    GIVEN_UP
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .map(|m| {
            m.values()
                .filter(|v| v["tenant"].as_u64() == Some(tenant))
                .cloned()
                .collect()
        })
        .unwrap_or_default()
}

#[allow(clippy::too_many_lines)] // one block per kind of map
fn list(e: &Engine, tenant: u64) -> Value {
    let given_up = given_up(tenant);
    let jobs: Vec<Value> = e
        .split_sources()
        .into_iter()
        .filter(|(_, s)| s.spec.tenant == tenant)
        .map(|(u, s)| {
            json!({
                "unit": u.0,
                "source_shard": s.shard,
                "job": s.spec.job,
                "phase": match s.phase { Phase::Building => "building", Phase::Retired => "retired" },
                "objects": s.spec.objects,
                "targets": s.spec.targets.iter().map(|t| json!({"shard": t.shard, "lo": format!("{:#018x}", t.lo)})).collect::<Vec<_>>(),
                "cut_ts": s.cut_ts,
                // A prepared XA branch holding the cutover back (SE2195).
                "xa_hold": e.cutover_xa_hold(u, s.spec.job).map(|(x, w)| json!({"xid": shards::xid_text(&x), "waited_s": w.as_secs()})),
            })
        })
        .collect();
    let mut maps = Vec::new();
    // Reference tables (SE2466) keep only their `META` keys in shard 0.
    let mut listed = shard0_objects(e, tenant);
    for o in super::reference::objects(e, tenant) {
        if !listed.iter().any(|(l, _)| *l == o) {
            listed.push((o, 0));
        }
    }
    for (o, size) in listed {
        let map = e.object_map(tenant, o);
        maps.push(json!({
            "object": o,
            "shard0_bytes": size,
            "reference": map.as_ref().is_some_and(|m| m.ranges == [(0, shards::REFERENCE_SHARD)]),
            "map": map.map(|m| m.ranges.iter().map(|(lo, s)| json!({
                "lo": format!("{lo:#018x}"),
                "shard": s,
                "unit": shards::shard_unit(tenant, *s).map(|u| u.0),
                "bytes": e.store().approx_size(sprig_engine::Cf::Data, &keys::shard_range(tenant, *s)),
            })).collect::<Vec<_>>()),
        }));
    }
    // Sharded Redis databases (SE1646), with each shard's slots.
    for o in redis_databases() {
        let Some(m) = e.object_map(tenant, o) else {
            continue;
        };
        let ends = m.ranges.iter().skip(1).map(|r| Some(r.0)).chain([None]);
        maps.push(json!({
            "object": o,
            "redis_db": o - keys::REDIS_OBJECTS.start,
            "map": m.ranges.iter().zip(ends).map(|((lo, s), hi)| json!({
                "lo": format!("{lo:#018x}"),
                "slots": [shards::rules::slot_of_hash(*lo), hi.map_or(16_383, |h| shards::rules::slot_of_hash(h) - 1)],
                "shard": s,
                "unit": shards::shard_unit(tenant, *s).map(|u| u.0),
            })).collect::<Vec<_>>(),
        }));
    }
    // The tenant's queues (SE1653), once split: each shard's queue slots.
    if let Some(m) = e.object_map(tenant, keys::QUEUES_OBJECT) {
        let ends = m.ranges.iter().skip(1).map(|r| Some(r.0)).chain([None]);
        maps.push(json!({
            "object": keys::QUEUES_OBJECT,
            "queues": true,
            "map": m.ranges.iter().zip(ends).map(|((lo, s), hi)| json!({
                "lo": format!("{lo:#018x}"),
                "queue_slots": [
                    shards::rules::queue_slot_of_hash(*lo),
                    hi.map_or(shards::rules::QUEUE_SLOTS - 1, |h| shards::rules::queue_slot_of_hash(h) - 1),
                ],
                "shard": s,
                "unit": shards::shard_unit(tenant, *s).map(|u| u.0),
                "bytes": e.store().approx_size(sprig_engine::Cf::Data, &keys::shard_range(tenant, *s)),
            })).collect::<Vec<_>>(),
        }));
    }
    // Graphs (SE1651): data in shard 1 until a split, then by graph slot.
    let mut graphs: Vec<u32> = shard0_objects(e, tenant)
        .into_iter()
        .map(|(o, _)| o)
        .filter(|o| shards::rules::GRAPH_OBJECTS.contains(o))
        .chain(sharded_graphs(e, tenant))
        .collect();
    graphs.sort_unstable();
    graphs.dedup();
    for o in graphs {
        let m = e.object_map(tenant, o);
        maps.retain(|v| v.get("object").and_then(Value::as_u64) != Some(u64::from(o)));
        maps.push(json!({
            "object": o,
            "graph_id": o - shards::rules::GRAPH_OBJECTS.start,
            "shard1_bytes": e.store().approx_size(
                sprig_engine::Cf::Data,
                &keys::object_range(tenant, shards::rules::GRAPH_DATA_SHARD, o),
            ),
            "map": m.map(|m| {
                let ends: Vec<Option<u64>> =
                    m.ranges.iter().skip(1).map(|r| Some(r.0)).chain([None]).collect();
                m.ranges.iter().zip(ends).map(|((lo, s), hi)| json!({
                    "lo": format!("{lo:#018x}"),
                    "graph_slots": [
                        shards::rules::graph_slot_of_hash(*lo),
                        hi.map_or(shards::rules::GRAPH_SLOTS - 1, |h| shards::rules::graph_slot_of_hash(h) - 1),
                    ],
                    "shard": s,
                    "unit": shards::shard_unit(tenant, *s).map(|u| u.0),
                    "bytes": e.store().approx_size(sprig_engine::Cf::Data, &keys::shard_range(tenant, *s)),
                })).collect::<Vec<_>>()
            }),
        }));
    }
    json!({"tenant": tenant, "jobs": jobs, "objects": maps, "given_up": given_up})
}

/// `placement.presplit`: the shards each SQL table (and graph, SE1651) of
/// the tenant is split into when it is created (N2P-12), and its queues
/// at a durable queue's declare while they aren't split (SE1658). For
/// tests that run a suite over shards; 0 or 1, none.
pub static PRESPLIT: Setting<u64> = Setting {
    key: "placement.presplit",
    default: 0,
    scopes: Scopes::TREE,
    // 0..=MAX_WAYS (HardBounds takes i64).
    hard: HardBounds::range(0, 4),
    apply: Apply::Live,
    operator_only: false,
    owner: 61,
    doc: "Shards each new SQL table or graph of the tenant is split into when it is created, and its queues when a durable queue is declared while they aren't split (0 or 1: none); for running test suites over shards",
};
sprig_settings::register!(PRESPLIT);

/// How long `CREATE TABLE` waits for a presplit to cut over before it
/// answers anyway (the split goes on in the background).
const PRESPLIT_WAIT: Duration = Duration::from_secs(30);

/// The shards a table `tenant` creates is split into: its `SHARDS` table
/// option, else the tenant's `placement.presplit` (0: none; unreadable
/// settings, none).
pub(crate) async fn presplit_ways(tenant: u64, option: Option<u64>) -> u64 {
    if let Some(n) = option {
        return n;
    }
    crate::reader::tenant_value_latest(&PRESPLIT, tenant)
        .await
        .unwrap_or(0)
}

/// Splits table `object` of `tenant`, created by the statement that just
/// published it and still empty, into `ways` shards by its whole primary
/// key (N2P-12's presplit), and waits up to [`PRESPLIT_WAIT`] for the
/// cutover. Fewer than 2 ways: nothing. More than [`MAX_WAYS`]: that many.
pub(crate) async fn presplit(tenant: u64, object: u32, ways: u64) -> Result<()> {
    if presplit_start(tenant, object, ways).await? {
        cutover_wait(tenant, object, ways).await?;
    }
    Ok(())
}

/// Starts splitting `object` of `tenant` into `ways` shards by its whole
/// key (at most [`MAX_WAYS`]): `false` when there is nothing to do (fewer
/// than 2 ways, or the object is sharded already). The object may hold
/// data: the job copies it, as any split's does. The node must lead the
/// tenant's unit.
pub(crate) async fn presplit_start(tenant: u64, object: u32, ways: u64) -> Result<bool> {
    if ways < 2 {
        return Ok(false);
    }
    let e = node_engine::engine()?;
    if e.object_map(tenant, object).is_some() {
        return Ok(false);
    }
    let ways = ways.min(MAX_WAYS);
    leads_tenant(&e, tenant)?;
    let spec = SplitSpec {
        job: now_ms(),
        tenant,
        sources: vec![0],
        objects: vec![object],
        dist: Vec::new(),
        targets: points(0, None, ways)
            .into_iter()
            .zip(fresh_shards(&e, tenant, ways))
            .map(|(lo, shard)| Target { lo, shard })
            .collect(),
    };
    let job = e.clone();
    tokio::task::spawn_blocking(move || start_job(&job, &spec, &[object]).map(drop))
        .await
        .map_err(|j| SprigError::internal(format!("presplit: {j}")))??;
    Ok(true)
}

/// Waits up to [`PRESPLIT_WAIT`] for a split of `object` started by
/// [`presplit_start`] to cut over; past it the object is served meanwhile
/// and the split goes on.
pub(crate) async fn cutover_wait(tenant: u64, object: u32, ways: u64) -> Result<()> {
    let e = node_engine::engine()?;
    let t0 = Instant::now();
    while e.object_map(tenant, object).is_none() {
        if t0.elapsed() > PRESPLIT_WAIT {
            tracing::warn!(
                tenant,
                object,
                ways,
                "presplit: not cut over yet; the object is served meanwhile and the split goes on"
            );
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tracing::info!(
        tenant,
        object,
        ways,
        elapsed_ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX),
        "presplit: an object split into shards"
    );
    Ok(())
}

/// Whether `object` of `tenant` is split into shard units, or a split of it
/// out of the tenant's unit is being built here.
#[must_use]
pub(crate) fn sharded_or_splitting(e: &Engine, tenant: u64, object: u32) -> bool {
    e.object_map(tenant, object).is_some()
        || e.split_sources().into_iter().any(|(_, s)| {
            s.spec.tenant == tenant
                && s.phase == Phase::Building
                && s.spec.objects.contains(&object)
        })
}

#[allow(clippy::too_many_lines)]
fn split(e: &Engine, tenant: u64, body: &Value, cat: &SplitCatalog) -> Result<Value> {
    let models = &cat.models;
    match body
        .get("shard")
        .and_then(Value::as_u64)
        .and_then(|s| u32::try_from(s).ok())
    {
        // With shard leaders spread the shard may be led on another voter:
        // the tenant's home takes the split anyway and gathers its
        // leadership first (`start_job`), as a merge's (SE2033, SE2281).
        Some(shard) if !gathers_here(e, tenant) => leads_shard(e, tenant, shard)?,
        Some(_) => {}
        None => leads_tenant(e, tenant)?,
    }
    let ways = body.get("ways").and_then(Value::as_u64).unwrap_or(2);
    if !(2..=MAX_WAYS).contains(&ways) {
        return Err(bad(format!("'ways' must be 2 to {MAX_WAYS}")));
    }
    let job = now_ms();
    let tables: Vec<u32>;
    let spec = if let Some(shard) = body.get("shard").and_then(Value::as_u64) {
        // A shard of a sharded table splits again.
        let shard = u32::try_from(shard).map_err(|_| bad("'shard' is too large"))?;
        let (object, lo, hi, rule) = shard0_objects(e, tenant)
            .into_iter()
            .map(|(o, _)| o)
            .chain(redis_databases())
            .chain(sharded_graphs(e, tenant))
            .chain([keys::QUEUES_OBJECT])
            .filter_map(|o| Some((o, e.object_map(tenant, o)?)))
            .find_map(|(o, m)| {
                let i = m.ranges.iter().position(|(_, s)| *s == shard)?;
                Some((
                    o,
                    m.ranges[i].0,
                    m.ranges.get(i + 1).map(|r| r.0),
                    m.rule.clone(),
                ))
            })
            .ok_or_else(|| bad(format!("shard {shard} serves no table here")))?;
        tables = vec![object];
        let ids = fresh_shards(e, tenant, ways);
        let pts = points_for(object, lo, hi, ways)?;
        SplitSpec {
            job,
            tenant,
            sources: vec![shard],
            objects: Vec::new(),
            targets: pts
                .into_iter()
                .zip(ids)
                .map(|(lo, shard)| Target { lo, shard })
                .collect(),
            // The table's placement rule (its distribution key, or its
            // model's), recorded in this job too: every replica copies by
            // the job's own record, even one whose map of the table isn't
            // derived yet when it applies the job.
            dist: rule.map(|r| vec![(object, r)]).unwrap_or_default(),
        }
    } else {
        // A table leaves the tenant's unit.
        let object = match body.get("object") {
            Some(Value::String(s)) if s.starts_with("redis:") => s["redis:".len()..]
                .parse::<u32>()
                .ok()
                .and_then(|db| keys::REDIS_OBJECTS.start.checked_add(db))
                .filter(|o| keys::REDIS_OBJECTS.contains(o))
                .ok_or_else(|| bad("'redis:<n>' names a Redis database by its number"))?,
            Some(Value::String(s)) if s.starts_with("graph:") => graph_object(
                s["graph:".len()..]
                    .parse::<u64>()
                    .map_err(|_| bad("'graph:<id>' names a graph by its catalog id"))?,
            )?,
            // Every vhost's queues of the tenant: one engine object, split
            // by queue slot (SE1653).
            Some(Value::String(s)) if s == "queues" => keys::QUEUES_OBJECT,
            Some(Value::String(s)) if s == "largest" => shard0_objects(e, tenant)
                .into_iter()
                .filter(|(o, _)| {
                    e.object_map(tenant, *o).is_none()
                        && !cat.reference.contains(o)
                        && model_of_id(*o) != Some("graph")
                        && not_a_table(*o, models.get(o).copied()).is_none()
                        && !cat.index_files.contains_key(o)
                })
                .max_by_key(|(_, size)| *size)
                .map(|(o, _)| o)
                .ok_or_else(|| bad("the tenant has no SQL table to split"))?,
            Some(v) => v
                .as_u64()
                .and_then(|o| u32::try_from(o).ok())
                .ok_or_else(|| {
                    bad("'object' is a table's object id, \"largest\", \"queues\", \"redis:<n>\" or \"graph:<id>\"")
                })?,
            None => return Err(bad("'object' or 'shard' is required")),
        };
        // A graph named by its catalog id splits as its engine object
        // (`sprig-graph`'s `GRAPH_OBJECT_BASE` + the id, SE1651).
        let object = match models.get(&object) {
            Some(&"graph") if model_of_id(object).is_none() => graph_object(u64::from(object))?,
            _ => object,
        };
        // A table group: more tables split with it, by one distribution key
        // (N2P-12), so equal key values land in one shard in every table.
        let mut objects = vec![object];
        for v in body
            .get("with")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let o = v
                .as_u64()
                .and_then(|o| u32::try_from(o).ok())
                .ok_or_else(|| bad("'with' holds tables' object ids"))?;
            if objects.contains(&o) {
                return Err(bad(format!("object {o} is named twice")));
            }
            objects.push(o);
        }
        for &object in &objects {
            if object == 0
                || (object >= keys::UNVERSIONED_OBJECT_MIN
                    && !keys::REDIS_OBJECTS.contains(&object)
                    && object != keys::QUEUES_OBJECT)
            {
                return Err(SprigError::new(
                    SprigCode::SplitNotAllowed,
                    "only tables split into shards",
                ));
            }
            if let Some(refused) = not_a_table(object, models.get(&object).copied()) {
                return Err(refused);
            }
            if let Some(kind) = cat.index_files.get(&object) {
                return Err(index_files_refusal(
                    &format!("object {object}"),
                    &format!("has a {kind} index"),
                ));
            }
            if cat.reference.contains(&object) {
                return Err(SprigError::new(
                    SprigCode::SplitNotAllowed,
                    format!(
                        "object {object} is a reference table: it lives whole in its tenant's reference unit (ALTER TABLE ... REFERENCE = OFF first)"
                    ),
                ));
            }
            if e.object_map(tenant, object).is_some() {
                return Err(SprigError::new(
                    SprigCode::SplitNotAllowed,
                    format!("object {object} is sharded already: split one of its shards"),
                ));
            }
        }
        // Placement rules (SE1645): the distribution keys 'by' names, and
        // each model's own rule from the engine's registry.
        let dist = dist_keys(body.get("by"), &objects, &cat.keys)?
            .into_iter()
            .map(|(o, d)| (o, shards::Placement::Dist(d)))
            .chain(
                objects
                    .iter()
                    .filter_map(|o| Some((*o, shards::rules::default_rule(*o)?))),
            )
            .collect();
        if objects.len() > 1 && objects.iter().any(|o| keys::REDIS_OBJECTS.contains(o)) {
            return Err(bad(
                "a Redis database splits on its own, not in a table group",
            ));
        }
        let graph = objects
            .iter()
            .any(|o| shards::rules::GRAPH_OBJECTS.contains(o));
        if objects.len() > 1 && graph {
            return Err(bad("a graph splits on its own, not in a table group"));
        }
        if objects.len() > 1 && objects.contains(&keys::QUEUES_OBJECT) {
            return Err(bad("the queues split on their own, not in a table group"));
        }
        tables = objects.clone();
        let ids = fresh_shards(e, tenant, ways);
        let pts = points_for(objects[0], 0, None, ways)?;
        SplitSpec {
            job,
            tenant,
            // A graph's data leaves shard 1 (SE1651), a table shard 0.
            sources: vec![if graph {
                shards::rules::GRAPH_DATA_SHARD
            } else {
                0
            }],
            objects,
            targets: pts
                .into_iter()
                .zip(ids)
                .map(|(lo, shard)| Target { lo, shard })
                .collect(),
            dist,
        }
    };
    start_job(e, &spec, &tables)
}

fn merge(e: &Engine, tenant: u64, body: &Value) -> Result<Value> {
    let want: Vec<u32> = body
        .get("shards")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_u64().and_then(|x| u32::try_from(x).ok()))
                .collect()
        })
        .unwrap_or_default();
    let [a, b] = want.as_slice() else {
        return Err(bad("'shards' must name two neighbouring shards"));
    };
    let (object, lo, ok) = shard0_objects(e, tenant)
        .into_iter()
        .map(|(o, _)| o)
        .chain(sharded_graphs(e, tenant))
        .chain([keys::QUEUES_OBJECT])
        .filter_map(|o| Some((o, e.object_map(tenant, o)?)))
        .find_map(|(o, m)| {
            let i = m.ranges.iter().position(|(_, s)| s == a || s == b)?;
            let next = m.ranges.get(i + 1)?;
            let pair =
                (m.ranges[i].1 == *a && next.1 == *b) || (m.ranges[i].1 == *b && next.1 == *a);
            Some((o, m.ranges[i].0, pair))
        })
        .ok_or_else(|| bad("those shards serve no table here"))?;
    if !ok {
        return Err(SprigError::new(
            SprigCode::SplitNotAllowed,
            "only neighbouring shards of one table merge",
        ));
    }
    colocate(tenant, *a, *b)?;
    // SE2033: with shard leaders spread the sources may be led on two other
    // nodes. The tenant's home takes the merge anyway: `start_job` asks for
    // every source's leadership here and answers 39110 until they came (a
    // building job's sources then prefer the home, so they stay). Without
    // this the home refused it for the first source, and that source's
    // leader for the second, for good.
    if !gathers_here(e, tenant) {
        leads_shard(e, tenant, *a)?;
    }
    let id = fresh_shards(e, tenant, 1)[0];
    let spec = SplitSpec {
        job: now_ms(),
        tenant,
        sources: vec![*a, *b],
        objects: Vec::new(),
        targets: vec![Target { lo, shard: id }],
        dist: Vec::new(),
    };
    start_job(e, &spec, &[object])
}

/// A merge's sources must share one set of replicas led on one node
/// (SE581). When `b` follows other voters than `a` (shards placed on their
/// own, S1b), one replica of `b` moves onto `a`'s voters first (`b` gets a
/// descriptor of its own for the move if it had none); when only the homes
/// differ, `b` takes `a`'s home. Either way 39470: retry the merge once it
/// is done.
fn colocate(tenant: u64, a: u32, b: u32) -> Result<()> {
    let (Some(dir), Some(dc)) = (node_engine::unit_directory(), super::dc()) else {
        return Ok(());
    };
    let unit = |s: u32| shards::shard_unit(tenant, s).map_or(tenant, |u| u.0);
    let (ua, ub) = (unit(a), unit(b));
    let (Some(da), Some(db)) = (
        node_engine::descriptor_of(&dir, ua),
        node_engine::descriptor_of(&dir, ub),
    ) else {
        return Ok(());
    };
    let plan = colocation(&da, &db);
    if plan == Colocate::Ready {
        return Ok(());
    }
    let rt = tokio::runtime::Handle::current();
    rt.block_on(async {
        if db.unit != ub {
            let mut own = db.clone();
            own.unit = ub;
            own.moving = None;
            own.last_move = None;
            own.learners.clear();
            sprig_catalog::units::place_once(dc.as_ref(), &own, &[]).await?;
        }
        match plan {
            Colocate::Move { from, to } => sprig_catalog::units::start_move_unit(
                dc.as_ref(),
                tenant,
                ub,
                from,
                to,
                &format!("merge: shard {b} onto shard {a}'s voters"),
            )
            .await
            .map(|_| ()),
            Colocate::Home(h) => sprig_catalog::units::set_home_unit(dc.as_ref(), tenant, ub, h)
                .await
                .map(|_| ()),
            Colocate::Ready | Colocate::Busy => Ok(()),
        }
    })?;
    Err(SprigError::new(
        SprigCode::ShardBusy,
        format!(
            "shard {b} is being placed with shard {a} first (both must share one set of replicas \
             and one leader to merge); retry the merge once it is done"
        ),
    ))
}

/// What a merge of `a`'s and `b`'s units needs first.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Colocate {
    /// Nothing: one set of voters, one home.
    Ready,
    /// A move of `b` is under way already.
    Busy,
    /// One replica of `b` moves from `from` to `to` (a voter of `a`).
    Move { from: u64, to: u64 },
    /// `b` takes `a`'s home.
    Home(u64),
}

fn colocation(
    a: &sprig_catalog::units::UnitDescriptor,
    b: &sprig_catalog::units::UnitDescriptor,
) -> Colocate {
    if b.moving.is_some() || a.moving.is_some() {
        return Colocate::Busy;
    }
    let from = b.voters.iter().copied().find(|v| !a.voters.contains(v));
    let to = a.voters.iter().copied().find(|v| !b.voters.contains(v));
    match (from, to) {
        (Some(from), Some(to)) => Colocate::Move { from, to },
        _ if a.home != b.home => Colocate::Home(a.home),
        _ => Colocate::Ready,
    }
}

/// 39470 when one of `tables` of `tenant` has an online schema change in
/// flight (SE1660): a split or merge waits for it; the change, for its
/// part, waits for a split building over its table.
pub(super) fn ddl_busy(tenant: u64, tables: &[u32]) -> Result<()> {
    let Ok(g) = crate::engine::engine() else {
        return Ok(());
    };
    if let Some(j) = g
        .ddl_jobs(tenant)?
        .into_iter()
        .find(|j| tables.contains(&j.object))
    {
        return Err(SprigError::new(
            SprigCode::ShardBusy,
            format!(
                "an online schema change of that table ({}, job {}) is running; retry the split after it",
                j.kind.name(),
                j.job
            ),
        ));
    }
    Ok(())
}

/// The answer when the leaderships a job's start asked for didn't come in
/// [`GATHER_WAIT`] (retryable).
fn gathering(away: &[UnitId]) -> SprigError {
    SprigError::new(
        SprigCode::ShardMoved,
        format!(
            "source shards {:?} are led on other nodes (shard leaders spread); their \
             leadership is moving here; retry in a few seconds",
            away.iter().map(|u| u.0).collect::<Vec<_>>()
        ),
    )
}

/// How long a job's start on the tenant's home waits for the leaderships
/// of sources led elsewhere that it asked for (SE2281).
const GATHER_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// The pause between looks at those leaderships.
const GATHER_PAUSE: std::time::Duration = std::time::Duration::from_millis(50);

pub(super) fn start_job(e: &Engine, spec: &SplitSpec, tables: &[u32]) -> Result<Value> {
    spec.validate()?;
    ddl_busy(spec.tenant, tables)?;
    // SE1600: with shard leaders spread a source shard may be led by
    // another of the tenant's voters. On the tenant's home its leadership
    // is asked here (a source of a building job prefers the home, so it
    // stays), and the start waits for it.
    let away: Vec<UnitId> = spec
        .source_units()
        .into_iter()
        .filter(|u| e.leader_epoch(*u) == 0)
        .collect();
    if !away.is_empty() && gathers_here(e, spec.tenant) {
        for u in &away {
            node_engine::shard_leaders::ask_leadership(u.0);
        }
        // A transfer takes about a second: the request waits for it
        // (bounded) rather than sending every client back to retry
        // (SE2281). `handle` runs off the runtime's workers.
        let deadline = std::time::Instant::now() + GATHER_WAIT;
        while !away.iter().all(|u| e.leader_epoch(*u) > 0) {
            if std::time::Instant::now() >= deadline {
                return Err(gathering(&away));
            }
            std::thread::sleep(GATHER_PAUSE);
        }
    }
    for u in spec.source_units() {
        if e.leader_epoch(u) == 0 {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                "this node doesn't lead every source shard; send the request to the tenant's home",
            ));
        }
        if e.split_state(u).is_some_and(|s| s.phase == Phase::Building) {
            return Err(SprigError::new(
                SprigCode::ShardBusy,
                "a split or merge already holds that shard",
            ));
        }
    }
    build_sources(spec, |u, cmd| {
        e.propose_split(u, cmd, Durability::Strict)?.wait_applied()
    })?;
    // A change that started between the check and the build: it records
    // its job before it looks for splits, so one of the two sees the
    // other. The split gives way.
    if let Err(busy) = ddl_busy(spec.tenant, tables) {
        for u in spec.source_units() {
            if let Err(e2) = e
                .propose_split(u, &SplitCmd::Abort { job: spec.job }, Durability::Strict)
                .and_then(|t| t.wait_applied())
            {
                tracing::warn!(job = spec.job, unit = u.0, error = %e2, "split: a job given way to a schema change wasn't aborted; the next leader aborts or finishes it");
            }
        }
        return Err(busy);
    }
    tracing::info!(job = spec.job, tenant = spec.tenant, sources = ?spec.sources, targets = ?spec.targets, "split: a job started");
    Ok(json!({
        "job": spec.job,
        "sources": spec.sources,
        "objects": spec.objects,
        "targets": spec.targets.iter().map(|t| json!({"shard": t.shard, "lo": format!("{:#018x}", t.lo)})).collect::<Vec<_>>(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(unit: u64, voters: &[u64], home: u64) -> sprig_catalog::units::UnitDescriptor {
        sprig_catalog::units::UnitDescriptor {
            tenant: 9,
            unit,
            voters: voters.to_vec(),
            learners: Vec::new(),
            home,
            generation: 1,
            moving: None,
            last_move: None,
            ..Default::default()
        }
    }

    /// SE2300: a split's source cuts over with the learners its descriptor
    /// keeps (a standby, a read copy); a replica move's new learner, a move
    /// under way, or a joint configuration still hold it.
    #[test]
    fn a_source_with_a_standby_or_a_read_copy_cuts_over_but_a_moving_learner_waits() {
        use sprig_catalog::units::{ReplicaDc, UnitMove, membership_settled};
        let mut sb = d(5, &[1, 2, 3], 1);
        sb.standby = vec![ReplicaDc {
            node: 4,
            dc: "dc-b".into(),
        }];
        // A standby learner (SE2102): before SE2300 this waited for ever.
        assert!(membership_settled(&[4], &[], Some(&sb)));
        // A read copy learner (placement.read_copies, SE2101): the same.
        let mut rc = d(6, &[1, 2, 3], 1);
        rc.learners = vec![7];
        assert!(membership_settled(&[7], &[], Some(&rc)));
        // A learner the descriptor doesn't keep is a move's new copy: wait.
        assert!(!membership_settled(&[8], &[], Some(&rc)));
        assert!(!membership_settled(&[7, 8], &[], Some(&rc)));
        // A joint configuration (the move's promotion) waits.
        assert!(!membership_settled(&[7], &[3], Some(&rc)));
        // A move whose target is the read copy's own node: the learner is
        // wanted, but the move under way holds the cutover until it ends.
        let mut mv = rc.clone();
        mv.moving = Some(UnitMove {
            from: 3,
            to: 7,
            since_ms: 0,
            home_was: 1,
            reason: "balancer: test".into(),
        });
        assert!(!membership_settled(&[7], &[], Some(&mv)));
        mv.moving = None;
        mv.voters = vec![1, 2, 7];
        mv.learners.clear();
        assert!(membership_settled(&[], &[], Some(&mv)));
        // No descriptor known: any learner waits, as before.
        assert!(!membership_settled(&[4], &[], None));
        assert!(membership_settled(&[], &[], None));
    }

    #[test]
    fn a_start_that_fails_on_a_later_source_aborts_the_job_where_it_reached() {
        let spec = SplitSpec {
            job: 77,
            tenant: 9,
            sources: vec![2, 3],
            objects: Vec::new(),
            targets: vec![Target { lo: 0, shard: 6 }],
            dist: Vec::new(),
        };
        let units = spec.source_units();
        let mut sent: Vec<(UnitId, &'static str)> = Vec::new();
        let r = build_sources(&spec, |u, cmd| {
            let kind = match cmd {
                SplitCmd::Build(_) => "build",
                SplitCmd::Abort { job } => {
                    assert_eq!(*job, 77);
                    "abort"
                }
                _ => "other",
            };
            sent.push((u, kind));
            if u == units[1] && kind == "build" {
                return Err(SprigError::new(SprigCode::ShardMoved, "not the leader"));
            }
            Ok(())
        });
        assert!(r.is_err());
        assert_eq!(
            sent,
            vec![
                (units[0], "build"),
                (units[1], "build"),
                (units[0], "abort"),
                (units[1], "abort"),
            ]
        );
        // All in: no abort.
        let mut n = 0;
        build_sources(&spec, |_, cmd| {
            assert!(matches!(cmd, SplitCmd::Build(_)));
            n += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(n, 2);
    }

    #[test]
    fn a_job_is_half_started_only_while_a_source_lacks_it_and_none_cut_over() {
        let b = Some((5, Phase::Building));
        let r = Some((5, Phase::Retired));
        let other = Some((4, Phase::Building));
        assert!(half_started(5, &[b, None]));
        assert!(half_started(5, &[None, b]));
        assert!(half_started(5, &[b, other]));
        assert!(!half_started(5, &[b, b]), "both build it");
        assert!(!half_started(5, &[r, None]), "one cut over: never aborted");
        assert!(!half_started(5, &[b, r]));
        assert!(!half_started(5, &[None, None]), "nothing to abort");
        assert!(!half_started(5, &[b]), "a split");
        assert!(!half_started(5, &[other, None]));
    }

    #[test]
    fn a_merge_places_its_sources_together_first() {
        let a = d(1, &[1, 2, 3], 1);
        assert_eq!(colocation(&a, &d(2, &[1, 2, 3], 1)), Colocate::Ready);
        assert_eq!(colocation(&a, &d(2, &[1, 2, 3], 2)), Colocate::Home(1));
        assert_eq!(
            colocation(&a, &d(2, &[2, 3, 4], 2)),
            Colocate::Move { from: 4, to: 1 }
        );
        // One replica at a time: the next pass moves the next one.
        assert_eq!(
            colocation(&a, &d(2, &[4, 5, 6], 4)),
            Colocate::Move { from: 4, to: 1 }
        );
        let mut busy = d(2, &[2, 3, 4], 2);
        busy.moving = Some(sprig_catalog::units::UnitMove {
            from: 4,
            to: 1,
            since_ms: 0,
            home_was: 2,
            reason: String::new(),
        });
        assert_eq!(colocation(&a, &busy), Colocate::Busy);
    }

    /// SE1617: `by` names leading primary-key columns; a table group's keys
    /// share one domain.
    #[test]
    fn distribution_keys_come_from_leading_primary_key_columns() {
        use sprig_engine::row::ColumnType;
        let int = KeyColumn::new(ColumnType::Int {
            bytes: 4,
            unsigned: false,
        });
        let big = KeyColumn::new(ColumnType::Int {
            bytes: 8,
            unsigned: false,
        });
        let names = |v: &[&str]| v.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
        let pks: PrimaryKeys = [
            (12, (names(&["o_w_id", "o_id"]), vec![int, int])),
            (
                13,
                (
                    names(&["ol_w_id", "ol_o_id", "ol_number"]),
                    vec![int, int, int],
                ),
            ),
            (14, (names(&["id"]), vec![big])),
            (15, (Vec::new(), vec![big])),
        ]
        .into_iter()
        .collect();
        // No `by`: one table splits by its whole key, as before.
        assert!(dist_keys(None, &[12], &pks).unwrap().is_empty());
        // A group needs one.
        assert!(dist_keys(None, &[12, 13], &pks).is_err());
        let one = dist_keys(Some(&json!(["O_W_ID"])), &[12], &pks).unwrap();
        assert_eq!(one, vec![(12, DistKey { cols: vec![int] })]);
        let group = dist_keys(
            Some(&json!({"12": ["o_w_id"], "13": ["ol_w_id"]})),
            &[12, 13],
            &pks,
        )
        .unwrap();
        assert_eq!(group.len(), 2);
        assert!(group[0].1.same_domain(&group[1].1));
        let refused = |by: Value, objects: &[u32], says: &str| {
            let e = dist_keys(Some(&by), objects, &pks).expect_err(says);
            assert!(e.to_string().contains(says), "{e}");
        };
        // Not the leading columns, or out of order.
        refused(json!(["o_id"]), &[12], "is not its column 1");
        refused(json!(["o_w_id", "x"]), &[12], "is not its column 2");
        // A hidden primary key has no column to name.
        refused(json!(["id"]), &[15], "hidden");
        // Keys of different types don't hash alike.
        refused(
            json!({"12": ["o_w_id"], "14": ["id"]}),
            &[12, 14],
            "same types",
        );
        refused(
            json!({"12": ["o_w_id"]}),
            &[12, 13],
            "no columns for object 13",
        );
        refused(json!(["o_w_id"]), &[99], "no primary key");
    }

    /// SE1691: only SQL tables split; the refusal names the model and M15.
    #[test]
    fn only_tables_split() {
        assert!(not_a_table(7, Some("table")).is_none());
        // Redis databases split by hash slot (SE1646).
        assert!(not_a_table(keys::REDIS_OBJECTS.start, None).is_none());
        assert!(not_a_table(keys::REDIS_OBJECTS.start + 15, None).is_none());
        // A graph's data splits by graph slot (SE1651).
        assert!(not_a_table(7, Some("graph")).is_none());
        assert!(not_a_table(0x4752_0001, None).is_none());
        // A collection: through MongoDB's shardCollection only (SE1649).
        for (object, model) in [
            (7, Some("collection")),
            (0x4D00_0000, None),
            (0x4D00_0001, Some("table")),
        ] {
            let e = not_a_table(object, model).expect("refused");
            assert_eq!(e.code(), Some(SprigCode::SplitNotAllowed), "{model:?}");
            let m = e.to_string();
            assert!(
                m.contains("MongoDB collection")
                    && m.contains("shardCollection")
                    && m.contains(&format!("object {object}")),
                "{m}"
            );
        }
        for (object, model, says) in [
            (7, Some("kv_namespace"), "key-value namespace"),
            (7, Some("view"), "a view, not a table"),
            (7, None, "not a SQL table"),
            // By id, whatever the catalog says (the ids live runs saw).
            (0x4B00_0000, None, "streams"),
        ] {
            let e = not_a_table(object, model).expect("refused");
            assert_eq!(e.code(), Some(SprigCode::SplitNotAllowed), "{model:?}");
            let m = e.to_string();
            assert!(
                m.contains(says) && m.contains("M15") && m.contains(&format!("object {object}")),
                "{m}"
            );
        }
    }

    /// SE1654: the refusal of tables with index files names the table, the
    /// index's kind and why, as 39471.
    #[test]
    fn tables_with_index_files_dont_split() {
        let e = index_files_refusal("object 12", "has a VECTOR index");
        assert_eq!(e.code(), Some(SprigCode::SplitNotAllowed));
        let m = e.to_string();
        assert!(
            m.contains("object 12 has a VECTOR index")
                && m.contains("index files")
                && m.contains("doesn't split"),
            "{m}"
        );
    }

    #[test]
    fn redis_points_fall_on_slot_boundaries() {
        use shards::rules::{slot_hash, slot_of_hash};
        let db = keys::REDIS_OBJECTS.start;
        let p = points_for(db, 0, None, 4).unwrap();
        assert_eq!(
            p,
            vec![0, slot_hash(4_096), slot_hash(8_192), slot_hash(12_288)]
        );
        let p = points_for(db, 0, None, 3).unwrap();
        assert!(p.iter().all(|h| slot_hash(slot_of_hash(*h)) == *h), "{p:?}");
        // A shard of slots 100..=101 splits two ways, not three.
        let (lo, hi) = (slot_hash(100), Some(slot_hash(102)));
        assert_eq!(points_for(db, lo, hi, 2).unwrap(), vec![lo, slot_hash(101)]);
        assert!(points_for(db, lo, hi, 3).is_err());
        // A table's points are unchanged.
        assert_eq!(points_for(7, 0, None, 3).unwrap(), points(0, None, 3));
    }

    #[test]
    fn queue_points_fall_on_queue_slot_boundaries() {
        let q = keys::QUEUES_OBJECT;
        let p = points_for(q, 0, None, 3).unwrap();
        assert_eq!(p[0], 0);
        assert!(
            p.iter().all(
                |h| shards::rules::queue_slot_hash(shards::rules::queue_slot_of_hash(*h)) == *h
            )
        );
        let lo = shards::rules::queue_slot_hash(10);
        let hi = shards::rules::queue_slot_hash(11);
        assert!(points_for(q, lo, Some(hi), 2).is_err());
        assert_eq!(model_of_id(q), Some("queues"));
        assert!(not_a_table(q, None).is_none());
    }

    #[test]
    fn graph_points_fall_on_graph_slot_boundaries() {
        use shards::rules::{graph_slot_hash, graph_slot_of_hash};
        let g = shards::rules::GRAPH_OBJECTS.start + 3;
        assert_eq!(
            points_for(g, 0, None, 4).unwrap(),
            vec![
                0,
                graph_slot_hash(256),
                graph_slot_hash(512),
                graph_slot_hash(768)
            ]
        );
        let p = points_for(g, 0, None, 3).unwrap();
        assert!(
            p.iter()
                .all(|h| graph_slot_hash(graph_slot_of_hash(*h)) == *h),
            "{p:?}"
        );
        // A shard of graph slots 10..=11 splits two ways, not three.
        let (lo, hi) = (graph_slot_hash(10), Some(graph_slot_hash(12)));
        assert_eq!(
            points_for(g, lo, hi, 2).unwrap(),
            vec![lo, graph_slot_hash(11)]
        );
        assert!(points_for(g, lo, hi, 3).is_err());
        assert_eq!(graph_object(3).unwrap(), g);
        assert!(graph_object(0).is_err());
        assert!(graph_object(0x1_0000).is_err());
    }

    #[test]
    fn equal_points_cover_the_range() {
        assert_eq!(points(0, None, 2), vec![0, 1 << 63]);
        assert_eq!(points(0, None, 4), vec![0, 1 << 62, 1 << 63, 3 << 62]);
        assert_eq!(points(1 << 63, None, 2), vec![1 << 63, 3 << 62]);
        assert_eq!(points(0, Some(1 << 62), 2), vec![0, 1 << 61]);
    }

    /// SE2363: a plain engine (every unit led here) with table 1 of tenant
    /// `ABORT_T` split out of shard 0 into shards 2 and 3, and a merge of
    /// 2 and 3 into 6 (job 2) built and copied on both sources.
    mod aborts {
        use std::path::PathBuf;
        use std::sync::atomic::{AtomicU64, Ordering};

        use sprig_engine::keys::{KeyPrefix, kind, memcmp};
        use sprig_engine::txn::{ReadMode, TxnOptions};
        use sprig_engine::{EngineConfig, StoreKind};

        use super::*;

        const ABORT_T: u64 = 61_306_002_363;
        const ROWS: i32 = 32;
        const N: usize = 32;

        struct TempDir(PathBuf);

        impl TempDir {
            fn new() -> Self {
                static N: AtomicU64 = AtomicU64::new(0);
                let p = std::env::temp_dir().join(format!(
                    "sprig-gw-split-abort-{}-{}",
                    std::process::id(),
                    N.fetch_add(1, Ordering::Relaxed)
                ));
                let _ = std::fs::remove_dir_all(&p);
                std::fs::create_dir_all(&p).unwrap();
                Self(p)
            }
        }

        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        fn open(dir: &std::path::Path) -> Engine {
            let mut c = EngineConfig::new(dir);
            c.store = StoreKind::Rocks;
            c.checkpoint_interval = Duration::ZERO;
            c.log.sync = sprig_engine::log::SyncMode::Off;
            c.budget.engine_mb = 64;
            Engine::open(c).unwrap()
        }

        fn key(shard: u32, id: i32) -> Vec<u8> {
            let mut k = KeyPrefix {
                tenant: ABORT_T,
                shard,
                object: 1,
                kind: kind::PRIMARY,
                index: 0,
            }
            .to_vec();
            memcmp::put_i32(&mut k, id);
            k
        }

        fn unit(shard: u32) -> UnitId {
            shards::shard_unit(ABORT_T, shard).unwrap_or(UnitId(ABORT_T))
        }

        fn step(e: &Engine, u: UnitId, cmd: &SplitCmd) {
            e.propose_split(u, cmd, Durability::Local)
                .unwrap()
                .wait_applied()
                .unwrap();
        }

        fn copy(e: &Engine, u: UnitId, job: u64) {
            let mut after = Vec::new();
            while let Some((from, to)) = e.next_split_chunk(u, &after, 1 << 20).unwrap() {
                step(
                    e,
                    u,
                    &SplitCmd::Chunk {
                        job,
                        from,
                        to: to.clone(),
                    },
                );
                after = to;
            }
        }

        fn cutover(e: &Engine, u: UnitId, job: u64) {
            e.propose_cutover(u, job, vec![1], 0, Durability::Local)
                .unwrap()
                .wait_applied()
                .unwrap();
        }

        /// How many of the table's rows read back from `shard`'s keys.
        fn rows_in(e: &Engine, shard: u32) -> usize {
            let mut t = e.begin(TxnOptions::default()).unwrap();
            (0..ROWS)
                .filter(|i| {
                    t.get(&key(shard, *i), ReadMode::Snapshot)
                        .unwrap()
                        .expect_ready()
                        .unwrap()
                        .is_some()
                })
                .count()
        }

        fn merge_spec(job: u64) -> SplitSpec {
            SplitSpec {
                job,
                tenant: ABORT_T,
                sources: vec![2, 3],
                objects: vec![],
                targets: vec![Target { lo: 0, shard: 6 }],
                dist: Vec::new(),
            }
        }

        /// `job`: the merge's id, one per test (the [`Latch`] is the process's).
        fn setup(e: &Engine, job: u64) {
            for i in 0..ROWS {
                let mut t = e.begin(TxnOptions::default()).unwrap();
                t.put(key(0, i), b"v".to_vec()).unwrap();
                t.commit().unwrap().wait().unwrap();
            }
            let split = SplitSpec {
                job: 1,
                tenant: ABORT_T,
                sources: vec![0],
                objects: vec![1],
                targets: vec![
                    Target { lo: 0, shard: 2 },
                    Target {
                        lo: 1 << 63,
                        shard: 3,
                    },
                ],
                dist: Vec::new(),
            };
            step(e, unit(0), &SplitCmd::Build(split));
            copy(e, unit(0), 1);
            cutover(e, unit(0), 1);
            assert_eq!(rows_in(e, 2) + rows_in(e, 3), N);
            for s in [2, 3] {
                step(e, unit(s), &SplitCmd::Build(merge_spec(job)));
                copy(e, unit(s), job);
            }
        }

        fn phase(e: &Engine, shard: u32, job: u64) -> Option<Phase> {
            e.split_states(unit(shard))
                .into_iter()
                .find(|s| s.spec.job == job)
                .map(|s| s.phase)
        }

        /// An operator's abort that names the merge's source still building
        /// after the other source cut over is refused (39471): the target
        /// keeps the rows the retired source moved into it, and the job
        /// then finishes. Before, the abort deleted the target's whole
        /// range, those rows with it, and nothing served them any more.
        #[test]
        fn an_abort_after_a_merge_source_cut_over_is_refused_and_the_target_keeps_its_rows() {
            let dir = TempDir::new();
            let e = open(&dir.0);
            let job = 2_363_001;
            setup(&e, job);
            let from3 = rows_in(&e, 3);
            assert!(from3 > 0 && from3 < N, "{from3}");
            cutover(&e, unit(3), job);
            assert_eq!(phase(&e, 3, job), Some(Phase::Retired));
            assert_eq!(rows_in(&e, 6), N, "both sources copied");
            let err = abort(&e, ABORT_T, &json!({"tenant": ABORT_T, "shard": 2})).unwrap_err();
            assert_eq!(err.code(), Some(SprigCode::SplitNotAllowed), "{err:?}");
            assert!(err.message.contains("source shard 3"), "{err:?}");
            assert_eq!(phase(&e, 2, job), Some(Phase::Building));
            assert_eq!(rows_in(&e, 6), N, "the target kept its rows");
            cutover(&e, unit(2), job);
            assert_eq!(phase(&e, 2, job), Some(Phase::Retired));
            assert_eq!(rows_in(&e, 6), N);
        }

        /// An abort before any cutover gives the job up on every source,
        /// not only the one it names (a merge left building on the other
        /// would be half started), and drops the target's copies.
        #[test]
        fn an_abort_before_any_cutover_gives_up_the_job_on_every_source() {
            let dir = TempDir::new();
            let e = open(&dir.0);
            let job = 2_363_002;
            setup(&e, job);
            assert_eq!(rows_in(&e, 6), N);
            let v = abort(&e, ABORT_T, &json!({"tenant": ABORT_T, "shard": 3})).unwrap();
            assert_eq!(v, json!({"aborted": job}));
            assert_eq!((phase(&e, 2, job), phase(&e, 3, job)), (None, None));
            assert_eq!(rows_in(&e, 6), 0);
            assert_eq!(rows_in(&e, 2) + rows_in(&e, 3), N);
            // Nothing builds now.
            let err = abort(&e, ABORT_T, &json!({"tenant": ABORT_T, "shard": 2})).unwrap_err();
            assert_eq!(err.code(), Some(SprigCode::AdminRequestInvalid), "{err:?}");
        }

        /// The runner's cutovers and an abort of the same job exclude each
        /// other: the abort waits for the cutovers (39470 past its wait),
        /// and a pass finds the abort's mark and cuts nothing over.
        #[test]
        fn cutovers_and_an_abort_of_one_job_exclude_each_other() {
            let job = 9_002_363;
            let cutting = begin_cutting(job).unwrap();
            let err = begin_aborting(job, Duration::from_millis(60))
                .err()
                .unwrap();
            assert_eq!(err.code(), Some(SprigCode::ShardBusy), "{err:?}");
            drop(cutting);
            let mark = begin_aborting(job, Duration::ZERO).unwrap();
            assert!(begin_cutting(job).is_none());
            let err = begin_aborting(job, Duration::ZERO).err().unwrap();
            assert_eq!(err.code(), Some(SprigCode::ShardBusy), "{err:?}");
            drop(mark);
            assert!(begin_cutting(job).is_some());
            // Another job is free meanwhile.
            let _c = begin_cutting(job + 1).unwrap();
            assert!(begin_aborting(job, Duration::ZERO).is_ok());
        }
    }
}
