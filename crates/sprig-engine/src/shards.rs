//! Shards as units: a table group's shards on Raft groups of their own,
//! and the splits and merges that make them.
//!
//! **Units of shards.** Shard `s >= 2` of tenant `t` is always unit
//! `2^61 | t << 20 | s` ([`shard_unit`]); shards 0 (the catalog and
//! unsharded objects) and 1 (graph data) stay in the tenant's own unit `t`.
//! So the unit of a key is still read off the key itself, with no table:
//! a shard exists once some group's map names it, and only then does
//! anything write under it.
//!
//! **Splits and merges happen at apply, in the source's log.** A job turns
//! one source (a split) or two (a merge) into new shards (targets), each
//! covering a range of the routing hash. Every step is an entry in each
//! source's own log, so every replica does the same thing at the same
//! index, from its own copy, and nothing travels between nodes:
//!
//! ```text
//! Build{spec}        the source starts building: from now on each write
//!                    the apply step makes under the source's span is also
//!                    made under the target its hash routes to (same
//!                    version, same value), in the same store batch
//! Chunk{from, to}    the apply step copies every stored version of that
//!                    slice of the source's span into the targets (small
//!                    slices, so the apply stalls for a few milliseconds)
//! Cutover{voters}    the source's span retires (read-only); each target
//!                    is born once every source of the job has cut over:
//!                    its bookkeeping starts at the given index, and the
//!                    node creates its Raft group with these voters
//! Abort              the targets' keys go; the source serves as before
//! ```
//!
//! Until the cutover the targets' keys belong to the source: its snapshot
//! carries them and its removal drops them, so a replica restored from a
//! snapshot in the middle of a build is whole.
//!
//! **Routing.** An entry of a source's span goes to the target whose range
//! holds [`entry_hash`] of its key: the hash of the key after the
//! `tenant | shard | object | kind | index` prefix, without the version.
//! A row's primary key and each index entry route on their own bytes.
//!
//! **The fence.** The cutover is proposed under the source's gate: a
//! proposal that writes into the source's span waits from the cutover's
//! proposal until its apply, then fails as retryable naming the targets
//! ([`Engine::successors`]), so no write can land in a retired span and
//! the pause is one commit of a small entry.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use sprig_common::{Result, SprigCode, SprigError};

use crate::keys::typed::{KeyColumn, decode_column};
use crate::keys::{self, KeyRange};
use crate::log::UnitId;
use crate::store::{BatchOp, Cf, IterOpts, SortedStore, StoreBatch, WalMode};

pub mod rules;
pub use rules::{Placement, redis_slot};

/// Marks a shard's unit (bit 61). Partition groups use bit 62.
pub const SHARD_UNIT: u64 = 1 << 61;
/// The first shard that is a unit of its own: shard 0 holds the catalog
/// and unsharded objects, shard 1 graph data, both in the tenant's unit.
pub const FIRST_UNIT_SHARD: u32 = 2;
/// Bits of the shard in a shard's unit id.
pub const SHARD_BITS: u32 = 20;
/// Tenants from this id up can't have shard units (their id doesn't fit).
pub const MAX_SHARDED_TENANT: u64 = 1 << 40;
/// The bookkeeping field prefix of a source's split states (then the job
/// id).
const SPLIT: &[u8] = b"split/";
/// The bookkeeping field of a target's birth record.
const BORN: &[u8] = b"born";
/// The bookkeeping field a split command is written under (the apply step
/// reads it instead of storing it).
const SPLIT_CMD: &[u8] = b"split-cmd";
/// The bookkeeping field marking a job aborted on a unit (SE2330): a
/// `Build` of it applied after the abort (a start's proposal still in
/// flight when the start gave up) is skipped, so no unit is left building
/// a job its start and its runner gave up.
const SPLIT_ABORTED: &[u8] = b"split-aborted/";
/// How long a proposal waits on a fenced span before it gives up.
const FENCE_WAIT: Duration = Duration::from_secs(10);
/// The longest a cutover keeps its fence closed while commits across units
/// prepared on the source finish.
const FENCE_HOLD: Duration = Duration::from_secs(2);
/// How long a job's cutover waits for prepared XA branches holding rows of
/// its source's span (written or exclusively locked) to be committed or
/// rolled back, before its runner gives the job up (SE2195): a branch its
/// transaction manager forgot must not hold a split forever.
pub const XA_CUTOVER_WAIT: Duration = Duration::from_secs(300);

/// The unit of shard `shard` of `tenant`: `None` for the shards that stay
/// in the tenant's unit, and for tenants or shards too large to number.
#[must_use]
pub fn shard_unit(tenant: u64, shard: u32) -> Option<UnitId> {
    ((FIRST_UNIT_SHARD..1 << SHARD_BITS).contains(&shard) && tenant < MAX_SHARDED_TENANT)
        .then(|| UnitId(SHARD_UNIT | (tenant << SHARD_BITS) | u64::from(shard)))
}

/// Marks a reference job's id (SE2466 (A), SE2560): a table moving into
/// its tenant's reference unit, or back out of it. Below 2^53, so the id
/// stays exact in JSON; a job id is the start's Unix milliseconds, far
/// below it.
pub const REFERENCE_JOB: u64 = 1 << 50;

/// What a job does (SE2560).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobMode {
    /// A split or merge: new shard units, copied at apply (the targets
    /// are born at the cutover).
    Split,
    /// A table moves from the tenant's unit into its reference unit,
    /// which exists already.
    Join,
    /// A table moves from the reference unit back to the tenant's unit.
    Leave,
}

/// A job's start time (its id without the [`REFERENCE_JOB`] mark): jobs
/// of one object are ordered by it.
#[must_use]
pub const fn job_time(job: u64) -> u64 {
    job & !REFERENCE_JOB
}

/// The tenant and shard of a shard's unit; `None` for any other unit.
#[must_use]
pub fn shard_of_unit(unit: UnitId) -> Option<(u64, u32)> {
    let u = unit.0;
    (u >> 61 == 1).then(|| {
        (
            (u & !SHARD_UNIT) >> SHARD_BITS,
            u32::try_from(u & ((1 << SHARD_BITS) - 1)).unwrap_or(0),
        )
    })
}

/// The shard of a tenant's reference unit (SE2466): the unit its reference
/// tables live in, one per tenant, the last shard number.
pub const REFERENCE_SHARD: u32 = (1 << SHARD_BITS) - 1;

/// `tenant`'s reference unit; `None` for a tenant too large to number.
#[must_use]
pub fn reference_unit(tenant: u64) -> Option<UnitId> {
    shard_unit(tenant, REFERENCE_SHARD)
}

/// Whether `unit` is a tenant's reference unit (by its id alone).
#[must_use]
pub fn is_reference_unit(unit: UnitId) -> bool {
    shard_of_unit(unit).is_some_and(|(_, s)| s == REFERENCE_SHARD)
}

/// The tenant a tenant's or shard's unit belongs to (a unit that is neither
/// is returned as it is).
#[must_use]
pub fn unit_tenant(unit: UnitId) -> u64 {
    shard_of_unit(unit).map_or(unit.0, |(t, _)| t)
}

/// The unit of a key of `tenant` (not the reserved tenant): its shard's
/// unit when the shard is one, else the tenant's.
#[must_use]
pub(crate) fn unit_of_tenant_key(tenant: u64, key: &[u8]) -> UnitId {
    if let Some(s) = key.get(8..12) {
        let shard = u32::from_be_bytes(s.try_into().unwrap_or([0; 4]));
        if let Some(u) = shard_unit(tenant, shard) {
            return u;
        }
    }
    UnitId(tenant)
}

/// The key range a unit owns by its id: a shard unit its shard; a tenant's
/// unit its shards below [`FIRST_UNIT_SHARD`] (the whole tenant when the
/// tenant can't have shard units).
#[must_use]
pub fn unit_data_range(unit: UnitId) -> KeyRange {
    if let Some((t, s)) = shard_of_unit(unit) {
        return keys::shard_range(t, s);
    }
    if unit.0 >= MAX_SHARDED_TENANT {
        return keys::tenant_range(unit.0);
    }
    let mut start = unit.0.to_be_bytes().to_vec();
    start.extend_from_slice(&0u32.to_be_bytes());
    let mut end = unit.0.to_be_bytes().to_vec();
    end.extend_from_slice(&FIRST_UNIT_SHARD.to_be_bytes());
    KeyRange::new(start, end)
}

/// The routing hash of a key's bytes after its prefix: FNV-1a over the
/// bytes, then the splitmix64 finalizer. Frozen: stored rows are placed by
/// it (golden values in the tests).
#[must_use]
pub fn route_hash(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// The logical key of a stored key: without its version suffix when it
/// has one.
#[must_use]
pub fn logical_of(stored: &[u8]) -> &[u8] {
    if stored.len() >= keys::PREFIX_LEN + keys::VERSION_LEN && !keys::is_unversioned(stored) {
        &stored[..stored.len() - keys::VERSION_LEN]
    } else {
        stored
    }
}

/// The routing hash of a stored (or logical) key of a sharded object: of
/// its bytes after the prefix, without the version. `None` for a key
/// shorter than the prefix.
#[must_use]
pub fn entry_hash(stored: &[u8]) -> Option<u64> {
    let l = logical_of(stored);
    l.get(keys::PREFIX_LEN..).map(route_hash)
}

/// The same key under another shard.
#[must_use]
pub fn with_shard(key: &[u8], shard: u32) -> Vec<u8> {
    let mut k = key.to_vec();
    if k.len() >= 12 {
        k[8..12].copy_from_slice(&shard.to_be_bytes());
    }
    k
}

/// One target of a job: the shard it creates and the first hash it covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target {
    /// The first routing hash of its range (its range ends at the next
    /// target's).
    pub lo: u64,
    /// The new shard.
    pub shard: u32,
}

/// A split or merge job, as every source's log carries it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitSpec {
    /// The job's id (unique per tenant).
    pub job: u64,
    /// The tenant.
    pub tenant: u64,
    /// Every source's shard (0: the tenant's unit), one for a split, more
    /// for a merge.
    pub sources: Vec<u32>,
    /// The objects that move, for a source in shard 0; empty for a shard
    /// unit's source (all of it moves).
    pub objects: Vec<u32>,
    /// The targets, by `lo` ascending.
    pub targets: Vec<Target>,
    /// Placement rules (SE1645, [`rules`]) of objects that leave shard 0
    /// in this job. A distribution key (N2P-12) places a table's rows by
    /// the hash of its leading primary-key columns instead of the whole
    /// key; objects split together with equal keys form a table group, so
    /// one key value's rows share a shard. A Redis database is placed by
    /// hash slot. An object without one: by its whole key (SE582).
    pub dist: Vec<(u32, Placement)>,
}

/// A table's distribution key (N2P-12): the leading columns of its primary
/// key, as the key encodes them. A row (a `PRIMARY` entry) is placed by the
/// routing hash of those columns' bytes; index entries keep their own key's
/// hash (SE582).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DistKey {
    /// The leading primary-key columns, in key order.
    pub cols: Vec<KeyColumn>,
}

impl DistKey {
    /// The bytes of `user_key` (a primary key's encoding) its columns
    /// cover; `None` when they don't read (then the whole key places it).
    #[must_use]
    pub fn prefix<'a>(&self, user_key: &'a [u8]) -> Option<&'a [u8]> {
        if self.cols.is_empty() {
            return None;
        }
        let mut rest = user_key;
        for c in &self.cols {
            rest = decode_column(rest, c).ok()?.1;
        }
        Some(&user_key[..user_key.len() - rest.len()])
    }

    /// Whether two keys share a domain (a table group): the same column
    /// types in the same order.
    #[must_use]
    pub fn same_domain(&self, other: &DistKey) -> bool {
        self.cols.len() == other.cols.len()
            && self.cols.iter().zip(&other.cols).all(|(a, b)| {
                a.ty == b.ty && a.desc == b.desc && a.nullable == b.nullable && a.prefix == b.prefix
            })
    }
}

/// The routing hash of a stored key of `(tenant, object)` placed by `dist`
/// when it is a row (`PRIMARY`) entry; else of its whole key after the
/// prefix ([`entry_hash`]).
#[must_use]
pub fn entry_hash_by(stored: &[u8], dist: Option<&DistKey>) -> Option<u64> {
    logical_hash_by(logical_of(stored), dist)
}

/// The routing hash of a stored key placed by `rule` ([`rules`], SE1645);
/// by its whole key without one.
#[must_use]
pub fn entry_hash_ruled(stored: &[u8], rule: Option<&Placement>) -> Option<u64> {
    logical_hash_ruled(logical_of(stored), rule)
}

/// Whether `key` (of a sharded object, any shard) is one of the keys a
/// split leaves in the tenant's unit (SE1672 (a)): a table's `META` keys
/// (its index record, layout record and row format marker), which every
/// schema change writes from the node running it. Only objects without a
/// model's rule: a Redis database's `META` keys are its keys' own
/// metadata, placed by hash slot like the rest (`rules::default_rule`).
/// Also a vhost's queue outbox and delayed messages (SE1653,
/// [`rules::queue_stays_home`]): only each queue's own entries move.
#[must_use]
pub fn meta_stays_home(key: &[u8]) -> bool {
    (key.get(16) == Some(&keys::kind::META)
        && key
            .get(12..16)
            .and_then(|b| b.try_into().ok())
            .map(u32::from_be_bytes)
            .is_some_and(|o| rules::default_rule(o).is_none()))
        || rules::queue_stays_home(key)
}

/// [`entry_hash_ruled`] of a logical key (no version suffix).
#[must_use]
pub fn logical_hash_ruled(l: &[u8], rule: Option<&Placement>) -> Option<u64> {
    match rule {
        Some(r) => r.hash(l),
        None => l.get(keys::PREFIX_LEN..).map(route_hash),
    }
}

/// [`entry_hash_by`] of a logical key (no version suffix): what a write
/// is placed by. A logical key must not go through [`logical_of`], which
/// would take its last 8 bytes for a version.
#[must_use]
pub fn logical_hash_by(l: &[u8], dist: Option<&DistKey>) -> Option<u64> {
    let user = l.get(keys::PREFIX_LEN..)?;
    if l.get(16) == Some(&keys::kind::PRIMARY)
        && let Some(p) = dist.and_then(|d| d.prefix(user))
    {
        return Some(route_hash(p));
    }
    Some(route_hash(user))
}

impl SplitSpec {
    /// A reference job moving table `object` of `tenant` into its
    /// reference unit (SE2560): one log entry of each unit, started at
    /// `at_ms`.
    #[must_use]
    pub fn join(at_ms: u64, tenant: u64, object: u32) -> SplitSpec {
        SplitSpec {
            job: job_time(at_ms) | REFERENCE_JOB,
            tenant,
            sources: vec![0],
            objects: vec![object],
            targets: vec![Target {
                lo: 0,
                shard: REFERENCE_SHARD,
            }],
            dist: Vec::new(),
        }
    }

    /// A reference job moving table `object` of `tenant` out of its
    /// reference unit, home (SE2560).
    #[must_use]
    pub fn leave(at_ms: u64, tenant: u64, object: u32) -> SplitSpec {
        SplitSpec {
            job: job_time(at_ms) | REFERENCE_JOB,
            tenant,
            sources: vec![REFERENCE_SHARD],
            objects: vec![object],
            targets: vec![Target { lo: 0, shard: 0 }],
            dist: Vec::new(),
        }
    }

    /// What the job does.
    #[must_use]
    pub fn mode(&self) -> JobMode {
        if self.job & REFERENCE_JOB == 0 {
            JobMode::Split
        } else if self.sources == [REFERENCE_SHARD] {
            JobMode::Leave
        } else {
            JobMode::Join
        }
    }

    /// Whether it is a reference job ([`JobMode::Join`] or
    /// [`JobMode::Leave`]): both its units exist; nothing is born, copied
    /// at apply or mirrored.
    #[must_use]
    pub fn is_reference(&self) -> bool {
        self.job & REFERENCE_JOB != 0
    }

    /// The units a reference job's entries go to: its source's and its
    /// target's (each records the job; empty for a split or merge).
    #[must_use]
    pub fn reference_units(&self) -> Vec<UnitId> {
        if !self.is_reference() {
            return Vec::new();
        }
        let unit = |s: u32| shard_unit(self.tenant, s).unwrap_or(UnitId(self.tenant));
        self.sources
            .iter()
            .chain(self.targets.iter().map(|t| &t.shard))
            .map(|s| unit(*s))
            .collect()
    }

    /// The distribution key this job gives `object`, if any.
    #[must_use]
    pub fn dist_of(&self, object: u32) -> Option<&DistKey> {
        self.rule_of(object).and_then(Placement::dist)
    }

    /// The placement rule this job gives `object`, if any (SE1645).
    #[must_use]
    pub fn rule_of(&self, object: u32) -> Option<&Placement> {
        self.dist.iter().find(|(o, _)| *o == object).map(|(_, d)| d)
    }

    /// The target an entry with routing hash `h` goes to.
    #[must_use]
    pub fn route(&self, h: u64) -> u32 {
        let i = self
            .targets
            .partition_point(|t| t.lo <= h)
            .saturating_sub(1);
        self.targets.get(i).map_or(0, |t| t.shard)
    }

    /// Whether `key` lies in the span `source` (a shard) gives up.
    #[must_use]
    pub fn in_span(&self, source: u32, key: &[u8]) -> bool {
        if key.len() < keys::PREFIX_LEN || key[..8] != self.tenant.to_be_bytes() {
            return false;
        }
        if key[8..12] != source.to_be_bytes() {
            return false;
        }
        // The tenant's unit gives up the objects named (shard 0's tables,
        // shard 1's graphs, SE1651); a shard unit all of itself, but the
        // reference unit only the table a reference job names (SE2560).
        if self.objects.is_empty() || (source >= FIRST_UNIT_SHARD && !self.is_reference()) {
            return true;
        }
        let object = u32::from_be_bytes(key[12..16].try_into().unwrap_or([0; 4]));
        // A table's META keys stay in the tenant's unit (SE1672 (a)).
        self.objects.contains(&object) && !meta_stays_home(key)
    }

    /// The key ranges `source`'s span covers.
    #[must_use]
    pub fn span_ranges(&self, source: u32) -> Vec<KeyRange> {
        if self.objects.is_empty() || (source >= FIRST_UNIT_SHARD && !self.is_reference()) {
            return vec![keys::shard_range(self.tenant, source)];
        }
        self.objects
            .iter()
            .map(|o| keys::object_range(self.tenant, source, *o))
            .collect()
    }

    /// The units the job gives birth to: none for a reference job, whose
    /// target exists already.
    #[must_use]
    pub fn target_units(&self) -> Vec<UnitId> {
        if self.is_reference() {
            return Vec::new();
        }
        self.targets
            .iter()
            .filter_map(|t| shard_unit(self.tenant, t.shard))
            .collect()
    }

    /// The units of the sources.
    #[must_use]
    pub fn source_units(&self) -> Vec<UnitId> {
        self.sources
            .iter()
            .map(|s| shard_unit(self.tenant, *s).unwrap_or(UnitId(self.tenant)))
            .collect()
    }

    /// Checks the shape: one or more sources, targets that are shard units
    /// and distinct from the sources, `lo` strictly rising.
    ///
    /// # Errors
    /// 39471 when the job doesn't fit.
    pub fn validate(&self) -> Result<()> {
        let bad = |m: &str| SprigError::new(SprigCode::SplitNotAllowed, m.to_owned());
        if self.sources.is_empty() || self.targets.is_empty() {
            return Err(bad("a split or merge needs a source and a target"));
        }
        if self.tenant >= MAX_SHARDED_TENANT {
            return Err(bad("this tenant's id is too large for shard units"));
        }
        if self.is_reference() {
            return self.validate_reference();
        }
        if self.sources.contains(&REFERENCE_SHARD) {
            return Err(bad("the reference unit doesn't split or merge"));
        }
        if self.targets.iter().any(|t| t.shard == REFERENCE_SHARD)
            && (self.sources != [0] || self.targets.len() != 1 || self.objects.len() != 1)
        {
            return Err(bad(
                "the reference unit is made only by its tenant's first reference table, \
                 split out of shard 0 whole",
            ));
        }
        for w in self.targets.windows(2) {
            if w[0].lo >= w[1].lo {
                return Err(bad("the targets' ranges must rise"));
            }
        }
        for t in &self.targets {
            if shard_unit(self.tenant, t.shard).is_none() || self.sources.contains(&t.shard) {
                return Err(bad("a target must be a new shard of its own unit"));
            }
        }
        if self.sources.len() > 1 && self.targets.len() != 1 {
            return Err(bad("a merge makes one shard"));
        }
        if self.sources.len() > 1 && self.sources.iter().any(|s| *s < FIRST_UNIT_SHARD) {
            return Err(bad("this shard can't be a source"));
        }
        // Graph data (shard 1) leaves the tenant's unit graph by graph
        // (SE1651); shard 0 gives up no graph.
        let graph = |o: &u32| rules::GRAPH_OBJECTS.contains(o);
        if self.sources == [rules::GRAPH_DATA_SHARD]
            && (self.objects.is_empty() || !self.objects.iter().all(graph))
        {
            return Err(bad("shard 1 holds graph data: a split of it names graphs"));
        }
        if self.sources == [0] && self.objects.iter().any(graph) {
            return Err(bad("a graph's data splits out of shard 1, not shard 0"));
        }
        if let Some(o) = self
            .objects
            .iter()
            .find(|o| !rules::fits(**o, self.rule_of(**o)))
        {
            return Err(bad(&format!(
                "object {o} needs its model's placement rule (a Redis database splits by hash \
                 slot, a graph by graph slot, the queues by queue slot)"
            )));
        }
        Ok(())
    }

    /// [`SplitSpec::validate`] for a reference job: one SQL table, from
    /// shard 0 to the reference shard (a join) or back (a leave), its
    /// target covering the whole routing hash.
    fn validate_reference(&self) -> Result<()> {
        let bad = |m: &str| Err(SprigError::new(SprigCode::SplitNotAllowed, m.to_owned()));
        let [object] = self.objects[..] else {
            return bad("a reference job moves one table");
        };
        if rules::default_rule(object).is_some()
            || rules::GRAPH_OBJECTS.contains(&object)
            || object == keys::QUEUES_OBJECT
        {
            return bad("only SQL tables are reference tables");
        }
        let fits = match (&self.sources[..], &self.targets[..]) {
            ([0], [t]) => t.lo == 0 && t.shard == REFERENCE_SHARD,
            ([REFERENCE_SHARD], [t]) => t.lo == 0 && t.shard == 0,
            _ => false,
        };
        if !fits || !self.dist.is_empty() {
            return bad("a reference job moves a table between shard 0 and the reference shard");
        }
        Ok(())
    }
}

/// One step of a job in a source's log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SplitCmd {
    /// The source starts building the targets.
    Build(SplitSpec),
    /// Copy the source's entries in `[from, to)` into the targets.
    Chunk {
        /// The job.
        job: u64,
        /// First key (inclusive).
        from: Vec<u8>,
        /// Last key (exclusive).
        to: Vec<u8>,
    },
    /// The source's span retires; the targets are born with `voters` at
    /// `init_index` once every source cut over.
    Cutover {
        /// The job.
        job: u64,
        /// The targets' first voters (the source's).
        voters: Vec<u64>,
        /// The index the targets' logs start after.
        init_index: u64,
        /// A timestamp at or above every version the span holds, taken by the
        /// leader once the fence closed: the same on every replica, however
        /// it replays.
        cut_ts: u64,
    },
    /// The job is given up: the targets' keys go.
    Abort {
        /// The job.
        job: u64,
    },
    /// An online schema change's backfill (N2 M16, SE1663): write each
    /// entry as a version at `at_ts`, under any newer version of its key.
    /// Applied like a [`SplitCmd::Chunk`]'s copies: idempotent, mirrored
    /// into a split's targets. Skipped whole when the unit's split epoch
    /// ([`Engine::split_epoch`]) is no longer `split_epoch`, or a split is
    /// building over it; entries outside the unit are skipped.
    Ingest {
        /// The schema change's job.
        job: u64,
        /// The version every entry is written at.
        at_ts: u64,
        /// The unit's split epoch as the job saw it.
        split_epoch: u64,
        /// Logical keys (no version) and values.
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    },
}

/// Where a source stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Copying, and mirroring writes.
    Building,
    /// Cut over: the span is retired.
    Retired,
}

/// A source's split state (its bookkeeping, and in memory).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceState {
    /// The job.
    pub spec: SplitSpec,
    /// This source's shard.
    pub shard: u32,
    /// Where it stands.
    pub phase: Phase,
    /// Once retired: every write the span ever took has a timestamp at or
    /// below this (the highest version applied here at the cutover).
    pub cut_ts: u64,
}

/// A unit born at a cutover here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Born {
    /// The new unit.
    pub unit: UnitId,
    /// Its first voters.
    pub voters: Vec<u64>,
    /// The job.
    pub job: u64,
    /// The source whose cutover completed it.
    pub source: UnitId,
    /// Every version it holds is at or below this: writes to it must take
    /// later timestamps (the node's clock moves above it at the birth).
    pub ts: u64,
}

// ----- encoding -------------------------------------------------------------

struct Enc(Vec<u8>);

impl Enc {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn bytes(&mut self, b: &[u8]) {
        self.u32(u32::try_from(b.len()).unwrap_or(u32::MAX));
        self.0.extend_from_slice(b);
    }
    fn spec(&mut self, s: &SplitSpec) {
        self.u64(s.job);
        self.u64(s.tenant);
        self.u32(len32(s.sources.len()));
        for x in &s.sources {
            self.u32(*x);
        }
        self.u32(len32(s.objects.len()));
        for x in &s.objects {
            self.u32(*x);
        }
        self.u32(len32(s.targets.len()));
        for t in &s.targets {
            self.u64(t.lo);
            self.u32(t.shard);
        }
    }
    /// Distribution keys: written after a spec only where the record had
    /// room for more (a `Build` command's end, a version-2 source state),
    /// so records without them read as before.
    fn dist(&mut self, d: &[(u32, Placement)]) {
        let keys: Vec<(u32, &DistKey)> = d
            .iter()
            .filter_map(|(o, p)| Some((*o, p.dist()?)))
            .collect();
        self.u32(len32(keys.len()));
        for (object, k) in keys {
            self.u32(object);
            self.u32(len32(k.cols.len()));
            for c in &k.cols {
                self.key_column(c);
            }
        }
    }
    /// Model rules (SE1645), after the distribution keys: written only when
    /// there are any, so records without them read as before.
    fn rules(&mut self, d: &[(u32, Placement)]) {
        let n = d.iter().filter(|(_, p)| p.dist().is_none()).count();
        self.u32(len32(n));
        for (object, p) in d.iter().filter(|(_, p)| p.dist().is_none()) {
            self.u32(*object);
            self.u8(p.tag());
        }
    }
    fn key_column(&mut self, c: &KeyColumn) {
        use crate::row::ColumnType as T;
        self.u8(u8::from(c.nullable)
            | (u8::from(c.desc) << 1)
            | (u8::from(c.prefix.is_some()) << 2));
        self.u32(c.prefix.unwrap_or(0));
        let lob = |s: crate::row::LobSize| match s {
            crate::row::LobSize::Tiny => 0,
            crate::row::LobSize::Normal => 1,
            crate::row::LobSize::Medium => 2,
            crate::row::LobSize::Long => 3,
        };
        match c.ty {
            T::Int { bytes, unsigned } => {
                self.u8(1);
                self.u8(bytes);
                self.u8(u8::from(unsigned));
            }
            T::Bit { bits } => {
                self.u8(2);
                self.u8(bits);
            }
            T::Decimal { precision, scale } => {
                self.u8(3);
                self.u8(precision);
                self.u8(scale);
            }
            T::Float => self.u8(4),
            T::Double => self.u8(5),
            T::Date => self.u8(6),
            T::Time { fsp } => {
                self.u8(7);
                self.u8(fsp);
            }
            T::DateTime { fsp } => {
                self.u8(8);
                self.u8(fsp);
            }
            T::Timestamp { fsp } => {
                self.u8(9);
                self.u8(fsp);
            }
            T::Year => self.u8(10),
            T::Char { chars, collation } => {
                self.u8(11);
                self.u32(u32::from(chars));
                self.bytes(collation.name().as_bytes());
            }
            T::VarChar { chars, collation } => {
                self.u8(12);
                self.u32(chars);
                self.bytes(collation.name().as_bytes());
            }
            T::Text { size, collation } => {
                self.u8(13);
                self.u8(lob(size));
                self.bytes(collation.name().as_bytes());
            }
            T::Binary { bytes } => {
                self.u8(14);
                self.u32(u32::from(bytes));
            }
            T::VarBinary { bytes } => {
                self.u8(15);
                self.u32(bytes);
            }
            T::Blob { size } => {
                self.u8(16);
                self.u8(lob(size));
            }
            T::Enum { members } => {
                self.u8(17);
                self.u32(u32::from(members));
            }
            T::Set { members } => {
                self.u8(18);
                self.u8(members);
            }
            T::Json => self.u8(19),
            T::Fbt(f) => {
                self.u8(20);
                self.u8(match f {
                    crate::row::Fbt::Uuid => 0,
                    crate::row::Fbt::Inet4 => 1,
                    crate::row::Fbt::Inet6 => 2,
                });
            }
            // Never a key column (SE1850); coded for completeness.
            T::Geometry => self.u8(21),
        }
    }
}

fn len32(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

struct Dec<'a>(&'a [u8]);

fn corrupt() -> SprigError {
    SprigError::internal("shards: a split record is corrupt")
}

impl<'a> Dec<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.0.len() < n {
            return Err(corrupt());
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().map_err(|_| corrupt())?,
        ))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().map_err(|_| corrupt())?,
        ))
    }
    fn bytes(&mut self) -> Result<Vec<u8>> {
        let n = self.u32()? as usize;
        Ok(self.take(n)?.to_vec())
    }
    fn count(&mut self) -> Result<usize> {
        let n = self.u32()? as usize;
        if n > self.0.len() {
            return Err(corrupt());
        }
        Ok(n)
    }
    fn spec(&mut self) -> Result<SplitSpec> {
        let job = self.u64()?;
        let tenant = self.u64()?;
        let n = self.count()?;
        let sources = (0..n).map(|_| self.u32()).collect::<Result<_>>()?;
        let n = self.count()?;
        let objects = (0..n).map(|_| self.u32()).collect::<Result<_>>()?;
        let n = self.count()?;
        let targets = (0..n)
            .map(|_| {
                Ok(Target {
                    lo: self.u64()?,
                    shard: self.u32()?,
                })
            })
            .collect::<Result<_>>()?;
        Ok(SplitSpec {
            job,
            tenant,
            sources,
            objects,
            targets,
            dist: Vec::new(),
        })
    }
    fn dist(&mut self) -> Result<Vec<(u32, Placement)>> {
        let n = self.count()?;
        (0..n)
            .map(|_| {
                let object = self.u32()?;
                let m = self.count()?;
                let cols = (0..m).map(|_| self.key_column()).collect::<Result<_>>()?;
                Ok((object, Placement::Dist(DistKey { cols })))
            })
            .collect()
    }
    fn rules(&mut self) -> Result<Vec<(u32, Placement)>> {
        let n = self.count()?;
        (0..n)
            .map(|_| {
                let object = self.u32()?;
                let rule = Placement::of_tag(self.u8()?).ok_or_else(corrupt)?;
                Ok((object, rule))
            })
            .collect()
    }
    fn key_column(&mut self) -> Result<KeyColumn> {
        use crate::row::ColumnType as T;
        let flags = self.u8()?;
        let prefix = self.u32()?;
        let lob = |b: u8| -> Result<crate::row::LobSize> {
            Ok(match b {
                0 => crate::row::LobSize::Tiny,
                1 => crate::row::LobSize::Normal,
                2 => crate::row::LobSize::Medium,
                3 => crate::row::LobSize::Long,
                _ => return Err(corrupt()),
            })
        };
        let collation = |b: Vec<u8>| -> Result<crate::keys::collation::Collation> {
            let name = String::from_utf8(b).map_err(|_| corrupt())?;
            crate::keys::collation::Collation::all()
                .iter()
                .copied()
                .find(|c| c.name() == name)
                .ok_or_else(corrupt)
        };
        let ty = match self.u8()? {
            1 => T::Int {
                bytes: self.u8()?,
                unsigned: self.u8()? != 0,
            },
            2 => T::Bit { bits: self.u8()? },
            3 => T::Decimal {
                precision: self.u8()?,
                scale: self.u8()?,
            },
            4 => T::Float,
            5 => T::Double,
            6 => T::Date,
            7 => T::Time { fsp: self.u8()? },
            8 => T::DateTime { fsp: self.u8()? },
            9 => T::Timestamp { fsp: self.u8()? },
            10 => T::Year,
            11 => {
                let chars = u16::try_from(self.u32()?).map_err(|_| corrupt())?;
                T::Char {
                    chars,
                    collation: collation(self.bytes()?)?,
                }
            }
            12 => {
                let chars = self.u32()?;
                T::VarChar {
                    chars,
                    collation: collation(self.bytes()?)?,
                }
            }
            13 => {
                let size = lob(self.u8()?)?;
                T::Text {
                    size,
                    collation: collation(self.bytes()?)?,
                }
            }
            14 => T::Binary {
                bytes: u16::try_from(self.u32()?).map_err(|_| corrupt())?,
            },
            15 => T::VarBinary { bytes: self.u32()? },
            16 => T::Blob {
                size: lob(self.u8()?)?,
            },
            17 => T::Enum {
                members: u16::try_from(self.u32()?).map_err(|_| corrupt())?,
            },
            18 => T::Set {
                members: self.u8()?,
            },
            19 => T::Json,
            20 => T::Fbt(match self.u8()? {
                0 => crate::row::Fbt::Uuid,
                1 => crate::row::Fbt::Inet4,
                2 => crate::row::Fbt::Inet6,
                _ => return Err(corrupt()),
            }),
            21 => T::Geometry,
            _ => return Err(corrupt()),
        };
        Ok(KeyColumn {
            ty,
            nullable: flags & 1 != 0,
            desc: flags & 2 != 0,
            prefix: (flags & 4 != 0).then_some(prefix),
        })
    }
}

impl SplitCmd {
    /// The command's bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc(Vec::with_capacity(64));
        match self {
            // A reference job's build has a tag of its own (SE2560): a
            // build that doesn't know it skips it, instead of taking it
            // for a split whose abort would delete the reference unit's
            // keys.
            SplitCmd::Build(s) if s.is_reference() => {
                e.u8(6);
                e.spec(s);
            }
            SplitCmd::Build(s) => {
                e.u8(1);
                e.spec(s);
                if !s.dist.is_empty() {
                    e.dist(&s.dist);
                }
                if s.dist.iter().any(|(_, p)| p.dist().is_none()) {
                    e.rules(&s.dist);
                }
            }
            SplitCmd::Chunk { job, from, to } => {
                e.u8(2);
                e.u64(*job);
                e.bytes(from);
                e.bytes(to);
            }
            SplitCmd::Cutover {
                job,
                voters,
                init_index,
                cut_ts,
            } => {
                e.u8(3);
                e.u64(*job);
                e.u64(*init_index);
                e.u64(*cut_ts);
                e.u32(len32(voters.len()));
                for v in voters {
                    e.u64(*v);
                }
            }
            SplitCmd::Abort { job } => {
                e.u8(4);
                e.u64(*job);
            }
            SplitCmd::Ingest {
                job,
                at_ts,
                split_epoch,
                entries,
            } => {
                e.u8(5);
                e.u64(*job);
                e.u64(*at_ts);
                e.u64(*split_epoch);
                e.u32(len32(entries.len()));
                for (k, v) in entries {
                    e.bytes(k);
                    e.bytes(v);
                }
            }
        }
        e.0
    }

    /// Parses a command.
    ///
    /// # Errors
    /// The bytes aren't a command.
    pub fn decode(b: &[u8]) -> Result<SplitCmd> {
        let mut d = Dec(b);
        let c = match d.u8()? {
            1 => {
                let mut s = d.spec()?;
                if s.is_reference() {
                    return Err(corrupt());
                }
                if !d.0.is_empty() {
                    s.dist = d.dist()?;
                }
                if !d.0.is_empty() {
                    s.dist.extend(d.rules()?);
                }
                SplitCmd::Build(s)
            }
            6 => {
                let s = d.spec()?;
                if !s.is_reference() {
                    return Err(corrupt());
                }
                SplitCmd::Build(s)
            }
            2 => SplitCmd::Chunk {
                job: d.u64()?,
                from: d.bytes()?,
                to: d.bytes()?,
            },
            3 => {
                let job = d.u64()?;
                let init_index = d.u64()?;
                let cut_ts = d.u64()?;
                let n = d.count()?;
                let voters = (0..n).map(|_| d.u64()).collect::<Result<_>>()?;
                SplitCmd::Cutover {
                    job,
                    voters,
                    init_index,
                    cut_ts,
                }
            }
            4 => SplitCmd::Abort { job: d.u64()? },
            5 => {
                let job = d.u64()?;
                let at_ts = d.u64()?;
                let split_epoch = d.u64()?;
                let n = d.count()?;
                let entries = (0..n)
                    .map(|_| Ok((d.bytes()?, d.bytes()?)))
                    .collect::<Result<_>>()?;
                SplitCmd::Ingest {
                    job,
                    at_ts,
                    split_epoch,
                    entries,
                }
            }
            _ => return Err(corrupt()),
        };
        Ok(c)
    }

    /// The command as a log payload for `unit` (one put the apply step
    /// recognizes).
    #[must_use]
    pub fn payload(&self, unit: UnitId) -> Vec<u8> {
        let mut p = crate::log::payload::Payload::new();
        p.put(
            Cf::Data,
            &keys::unit_meta_key(unit.0, SPLIT_CMD),
            &self.encode(),
        );
        p.into_bytes()
    }

    /// The job the command belongs to.
    #[must_use]
    pub fn job(&self) -> u64 {
        match self {
            SplitCmd::Build(s) => s.job,
            SplitCmd::Chunk { job, .. }
            | SplitCmd::Cutover { job, .. }
            | SplitCmd::Abort { job }
            | SplitCmd::Ingest { job, .. } => *job,
        }
    }
}

impl SourceState {
    /// Whether this unit is the job's target, not its source: a reference
    /// job's target records it too (SE2560), and takes the table's keys.
    #[must_use]
    pub fn receives(&self) -> bool {
        self.spec.is_reference() && !self.spec.sources.contains(&self.shard)
    }

    fn encode(&self) -> Vec<u8> {
        let mut e = Enc(Vec::with_capacity(64));
        // Version 2 only with distribution keys, 3 with model rules
        // (SE1645), so states written without them stay readable by builds
        // that don't know them.
        let ruled = self.spec.dist.iter().any(|(_, p)| p.dist().is_none());
        // Version 4: a reference job's state (SE2560), laid out as version
        // 1, which a build that doesn't know it refuses to read.
        e.u8(
            match (self.spec.is_reference(), self.spec.dist.is_empty(), ruled) {
                (true, _, _) => 4,
                (false, true, _) => 1,
                (false, false, false) => 2,
                (false, false, true) => 3,
            },
        );
        e.spec(&self.spec);
        e.u32(self.shard);
        e.u8(match self.phase {
            Phase::Building => 1,
            Phase::Retired => 2,
        });
        e.u64(self.cut_ts);
        if !self.spec.dist.is_empty() {
            e.dist(&self.spec.dist);
        }
        if ruled {
            e.rules(&self.spec.dist);
        }
        e.0
    }

    fn decode(b: &[u8]) -> Result<SourceState> {
        let mut d = Dec(b);
        let version = d.u8()?;
        if !matches!(version, 1..=4) {
            return Err(corrupt());
        }
        let mut spec = d.spec()?;
        if spec.is_reference() != (version == 4) {
            return Err(corrupt());
        }
        let shard = d.u32()?;
        let phase = match d.u8()? {
            1 => Phase::Building,
            2 => Phase::Retired,
            _ => return Err(corrupt()),
        };
        let cut_ts = d.u64()?;
        if matches!(version, 2 | 3) {
            spec.dist = d.dist()?;
        }
        if version == 3 {
            spec.dist.extend(d.rules()?);
        }
        Ok(SourceState {
            spec,
            shard,
            phase,
            cut_ts,
        })
    }
}

/// A target's birth record: which sources have cut over, and the voters.
#[derive(Debug, Clone, PartialEq, Eq)]
struct BornRecord {
    job: u64,
    cut: Vec<u32>,
    voters: Vec<u64>,
    init_index: u64,
}

impl BornRecord {
    fn encode(&self) -> Vec<u8> {
        let mut e = Enc(Vec::with_capacity(48));
        e.u8(1);
        e.u64(self.job);
        e.u64(self.init_index);
        e.u32(len32(self.cut.len()));
        for c in &self.cut {
            e.u32(*c);
        }
        e.u32(len32(self.voters.len()));
        for v in &self.voters {
            e.u64(*v);
        }
        e.0
    }

    fn decode(b: &[u8]) -> Result<BornRecord> {
        let mut d = Dec(b);
        if d.u8()? != 1 {
            return Err(corrupt());
        }
        let job = d.u64()?;
        let init_index = d.u64()?;
        let n = d.count()?;
        let cut = (0..n).map(|_| d.u32()).collect::<Result<_>>()?;
        let n = d.count()?;
        let voters = (0..n).map(|_| d.u64()).collect::<Result<_>>()?;
        Ok(BornRecord {
            job,
            cut,
            voters,
            init_index,
        })
    }
}

/// A unit bookkeeping value moved from tenant `from` to tenant `to`, for a
/// restore into another tenant (SE1675): `field` is the bookkeeping key
/// after [`keys::unit_meta_key`]'s prefix. A split state (`split/<job>`)
/// and a split command (`split-cmd`, in archived log entries) name their
/// tenant, and a chunk command's bounds are its keys. `None` when the value
/// needs no change (any other field, or one that doesn't parse, which the
/// apply step then refuses as it would have anyway).
#[must_use]
pub fn retenant_value(field: &[u8], value: &[u8], from: u64, to: u64) -> Option<Vec<u8>> {
    let move_spec = |s: &mut SplitSpec| {
        if s.tenant == from {
            s.tenant = to;
        }
    };
    let move_key = |k: &mut Vec<u8>| {
        if k.len() >= 8 && k[..8] == from.to_be_bytes() {
            k[..8].copy_from_slice(&to.to_be_bytes());
        }
    };
    if from == to {
        return None;
    }
    if field.starts_with(SPLIT) {
        let mut st = SourceState::decode(value).ok()?;
        move_spec(&mut st.spec);
        return Some(st.encode());
    }
    if field == SPLIT_CMD {
        let mut c = SplitCmd::decode(value).ok()?;
        match &mut c {
            SplitCmd::Build(s) => move_spec(s),
            SplitCmd::Chunk {
                from: lo, to: hi, ..
            } => {
                move_key(lo);
                move_key(hi);
            }
            SplitCmd::Ingest { entries, .. } => {
                for (k, _) in entries.iter_mut() {
                    move_key(k);
                }
            }
            SplitCmd::Cutover { .. } | SplitCmd::Abort { .. } => return None,
        }
        return Some(c.encode());
    }
    None
}

/// The bookkeeping key of `unit`'s state of `job`.
/// A unit's split states (`split/<job>` under its bookkeeping keys).
#[must_use]
pub fn split_states_range(unit: UnitId) -> KeyRange {
    KeyRange::prefix(&keys::unit_meta_key(unit.0, SPLIT))
}

/// Whether a restore through the log carries `unit`'s bookkeeping key
/// `key` = `value` (SE1685): only the state of a split that cut over
/// (retired), which the sharded table's map comes from. Applied, it
/// reloads the unit's split states on every replica. A split still
/// building, its commands and every other bookkeeping key stay behind.
#[must_use]
pub fn restore_carries(unit: UnitId, key: &[u8], value: &[u8]) -> bool {
    let head = keys::unit_meta_key(unit.0, SPLIT);
    key.len() == head.len() + 8
        && key.starts_with(&head)
        && SourceState::decode(value).is_ok_and(|s| s.phase == Phase::Retired)
}

fn split_key(unit: UnitId, job: u64) -> Vec<u8> {
    let mut f = SPLIT.to_vec();
    f.extend_from_slice(&job.to_be_bytes());
    keys::unit_meta_key(unit.0, &f)
}

fn aborted_key(unit: UnitId, job: u64) -> Vec<u8> {
    let mut f = SPLIT_ABORTED.to_vec();
    f.extend_from_slice(&job.to_be_bytes());
    keys::unit_meta_key(unit.0, &f)
}

/// A sharded object's map: which shard each range of the routing hash is
/// in, derived from the jobs that cut over on this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMap {
    /// `(lo, shard)` by `lo`; the first `lo` is 0.
    pub ranges: Vec<(u64, u32)>,
    /// One per job that shaped it.
    pub epoch: u64,
    /// Its placement rule (SE1645), set by the job that took it out of
    /// shard 0: a distribution key (N2P-12) or a model's rule; `None`:
    /// entries are placed by their whole key.
    pub rule: Option<Placement>,
    /// A read view older than this reads none of the object (39424): the
    /// cutover timestamp of the reference job that placed it last
    /// (SE2561), which copied only its newest rows. 0 for a split's map,
    /// whose copy kept every version.
    pub since_ts: u64,
}

impl ObjectMap {
    /// The shard holding routing hash `h`.
    #[must_use]
    pub fn route(&self, h: u64) -> u32 {
        let i = self
            .ranges
            .partition_point(|(lo, _)| *lo <= h)
            .saturating_sub(1);
        self.ranges.get(i).map_or(0, |r| r.1)
    }

    /// Its shards, by `lo`.
    #[must_use]
    pub fn shards(&self) -> Vec<u32> {
        self.ranges.iter().map(|r| r.1).collect()
    }

    /// Its distribution key, when its rule is one.
    #[must_use]
    pub fn dist(&self) -> Option<&DistKey> {
        self.rule.as_ref().and_then(Placement::dist)
    }

    /// The keyspace shard its entries are written under before placement
    /// (their logical shard): 1 for a graph's data (SE1651), else 0.
    #[must_use]
    pub fn logical_shard(&self) -> u32 {
        self.rule.as_ref().map_or(0, Placement::logical_shard)
    }
}

/// The shard field of a key, when it is a logical shard (0, or 1 for graph
/// data): `None` for a shard unit's key, which is its own physical key.
fn logical_shard_at(key: &[u8]) -> Option<u32> {
    let s = u32::from_be_bytes(key.get(8..12)?.try_into().ok()?);
    (s < FIRST_UNIT_SHARD).then_some(s)
}

/// One unit's share of a batch of index entries
/// ([`crate::Engine::ingest_groups`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestGroup {
    /// The unit the entries land in.
    pub unit: UnitId,
    /// The unit's split epoch when they were grouped.
    pub split_epoch: u64,
    /// Physical keys and values.
    pub entries: Vec<(Vec<u8>, Vec<u8>)>,
}

fn read_u64(store: &dyn SortedStore, key: &[u8]) -> Result<u64> {
    Ok(
        match store
            .get(Cf::Data, key, crate::store::ReadTier::All)?
            .expect_ready()?
        {
            Some(b) if b.len() == 8 => u64::from_be_bytes(b.as_ref().try_into().unwrap_or([0; 8])),
            _ => 0,
        },
    )
}

/// The split command `data` (a log payload of `unit`) carries, if it is one.
#[must_use]
pub(crate) fn command_of(unit: UnitId, data: &[u8]) -> Option<SplitCmd> {
    // A command is one put under the unit's bookkeeping: a cheap look at
    // the first key's leading bytes rules out every data write.
    if data.len() < 12 || data[1] != 1 || data[4..12] != [0xFF; 8] {
        return None;
    }
    let (_, k, v) = crate::log::payload::single_put(data)?;
    if k != keys::unit_meta_key(unit.0, SPLIT_CMD).as_slice() {
        return None;
    }
    SplitCmd::decode(v).ok()
}

/// The split command `data` (a log payload of `unit`) carries, if it is
/// one: for readers of archived logs, such as a restore's replay, which
/// gives each kind its place in time (SE2350).
#[must_use]
pub fn split_command(unit: UnitId, data: &[u8]) -> Option<SplitCmd> {
    command_of(unit, data)
}

/// The cut timestamp of `data`, a log payload of `unit`, when it is a
/// cutover ([`SplitCmd::Cutover`]): taken from the clock once the fence
/// closed, so it is above every version in the span and the entry's place
/// in time. A restore to a moment places the entry there (SE2296): it has
/// no versioned write of its own.
#[must_use]
pub fn cutover_ts(unit: UnitId, data: &[u8]) -> Option<u64> {
    match command_of(unit, data)? {
        SplitCmd::Cutover { cut_ts, .. } => Some(cut_ts),
        _ => None,
    }
}

// ----- the registry ------------------------------------------------------------

/// A source's gate: proposals into its span count themselves in while
/// they are queued; a cutover sets `fenced`, waits for the count to drop to
/// zero, and is proposed before anything else gets in.
#[derive(Default)]
struct Gate {
    st: Mutex<GateState>,
    cv: Condvar,
}

#[derive(Default)]
struct GateState {
    inflight: usize,
    fenced: bool,
    /// When the fence closed: a fence held this long with no cutover on its
    /// way (its job runner gone) no longer holds writes back.
    fenced_at: Option<Instant>,
    /// The job whose cutover a prepared XA branch holds back, since when,
    /// and the first such branch's XID (SE2195).
    xa_held: Option<(u64, Instant, Vec<u8>)>,
}

/// What a proposal holds while it is queued (counted in its source's gate).
pub(crate) struct Admitted(Option<Arc<Gate>>);

impl Drop for Admitted {
    fn drop(&mut self) {
        if let Some(g) = self.0.take() {
            let mut st = lock(&g.st);
            st.inflight = st.inflight.saturating_sub(1);
            if st.inflight == 0 {
                g.cv.notify_all();
            }
        }
    }
}

/// Sharded objects' maps by (tenant, object); `None`: not sharded.
type MapsCache = HashMap<(u64, u32), Option<Arc<ObjectMap>>>;

/// Each source unit's job states, by job.
type SourcesMap = HashMap<UnitId, Vec<Arc<SourceState>>>;

/// What is told about each unit born here.
pub type BornListener = Arc<dyn Fn(&Born) + Send + Sync>;

/// Moves a node's clock to at least a timestamp (SE2362).
pub(crate) type ClockUp = Arc<dyn Fn(u64) + Send + Sync>;

/// Who hears of the units born here, and every birth told since the engine
/// opened: a listener that registers later hears those first (SE2221). A
/// node registers the backup service after the engine's open (and its Raft
/// start), so the births a restart's replay tells reached only the engine's
/// own observer, and the archive never held those units' logs from their
/// birth. One record per split target, so the list stays small.
#[derive(Default)]
struct BornLog {
    listeners: Vec<BornListener>,
    told: Vec<Born>,
}

/// The splits this node knows: each source's state, its gate, and who to
/// tell about born units.
#[derive(Default)]
pub(crate) struct Shards {
    /// Per source unit, its jobs' states by job id (at most one building;
    /// a tenant's unit keeps one retired state per table split out of it).
    sources: RwLock<SourcesMap>,
    /// Sharded objects' maps, derived from the retired states (cleared on
    /// every change): `None` for an object that isn't sharded.
    maps: RwLock<MapsCache>,
    /// How many sources (read without the lock on every apply and
    /// proposal).
    n: AtomicUsize,
    /// Moves on every change of the sources, with `maps` cleared under the
    /// same latches: a map derived under an older count isn't cached, and
    /// a transaction that checked its maps at this count needn't again
    /// until it moves (SE2190, SE2191).
    changes: AtomicU64,
    /// How many sources are building (read without the lock on every
    /// commit that holds locks, [`Shards::hold_cutovers`]).
    building_n: AtomicUsize,
    /// How many reference job states there are (read without the lock on
    /// every snapshot read, [`Shards::placement_since`]; SE2561).
    reference_n: AtomicUsize,
    /// Per source with a job: its gate.
    gates: RwLock<HashMap<UnitId, Arc<Gate>>>,
    /// Called (after the batch is in the store) with each unit born here;
    /// a listener that registers later hears every birth since open first.
    born: Mutex<BornLog>,
    /// Targets of building sources: not born yet, so they take no writes.
    targets: RwLock<HashMap<UnitId, UnitId>>,
    /// Targets (to their job) whose birth record here names only some of
    /// their job's sources (SE2360): a merge's source cut over here while
    /// another hasn't even started building here (this replica is behind
    /// on its log). Not born here, so they take no writes and aren't whole:
    /// this node's clock hasn't been moved above the other source's
    /// versions, and its copy lacks that source's keys.
    half_born: RwLock<HashMap<UnitId, u64>>,
    /// Held by a cutover's apply from reading its targets' birth records
    /// to writing them (SE2364): a merge's sources are separate groups, and
    /// a replica or a restart's replay may apply their cutovers at once on
    /// two apply threads. Each read the record before the other wrote it,
    /// named only its own source, and the target stayed half born for good.
    cutovers: Mutex<()>,
    /// Targets born here since the engine opened, with their birth's
    /// timestamp (SE2362). A commit on another thread takes its timestamp
    /// before `admit`: one taken before the birth moved this node's clock
    /// but admitted after the target took writes would sit below the
    /// sources' versions. A commit to one at or below it is refused
    /// (39110, retry). In memory only: after a restart every timestamp is
    /// above the store's `max_ts`.
    born_at: RwLock<HashMap<UnitId, u64>>,
    /// Moves this node's clock to at least a timestamp: set at the
    /// engine's open. A birth moves it inside the cutover's apply, before
    /// the target takes writes (SE2362); a birth replayed before it is set
    /// is covered by the open's own move above the store's `max_ts`.
    clock: std::sync::OnceLock<ClockUp>,
    /// Never block a thread on a fence (a stepped engine, the simulator):
    /// refuse as retryable instead.
    no_wait: std::sync::atomic::AtomicBool,
    /// A birth writes a log floor of its own for the new unit in the
    /// cutover's batch (SE2225, [`crate::EngineConfig::hold_born_logs`]).
    hold_born: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for Shards {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shards")
            .field("sources", &self.n.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

fn read<T>(l: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    l.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(l: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    l.write().unwrap_or_else(PoisonError::into_inner)
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shards {
    /// Whether any source has a job here.
    pub(crate) fn any(&self) -> bool {
        self.n.load(Ordering::Acquire) > 0
    }

    /// `unit`'s building job, else its latest retired one.
    pub(crate) fn source(&self, unit: UnitId) -> Option<Arc<SourceState>> {
        if !self.any() {
            return None;
        }
        let m = read(&self.sources);
        let v = m.get(&unit)?;
        v.iter()
            .find(|s| s.phase == Phase::Building)
            .or_else(|| v.last())
            .cloned()
    }

    /// `unit`'s building job.
    pub(crate) fn building(&self, unit: UnitId) -> Option<Arc<SourceState>> {
        self.source(unit).filter(|s| s.phase == Phase::Building)
    }

    /// `unit`'s split epoch: the newest split or merge it was a source of
    /// (0: none). An index backfill's entries carry the epoch they were
    /// routed under (SE1663).
    pub(crate) fn epoch_of(&self, unit: UnitId) -> u64 {
        self.states(unit)
            .iter()
            .map(|s| s.spec.job)
            .max()
            .unwrap_or(0)
    }

    /// Every job state of `unit`, by job.
    pub(crate) fn states(&self, unit: UnitId) -> Vec<Arc<SourceState>> {
        if !self.any() {
            return Vec::new();
        }
        read(&self.sources).get(&unit).cloned().unwrap_or_default()
    }

    /// Refuses, instead of waiting, while a fence is closed (for engines
    /// whose threads the caller steps).
    pub(crate) fn set_no_wait(&self, on: bool) {
        self.no_wait.store(on, Ordering::Release);
    }

    /// Whether a birth holds its unit's log from its birth (SE2225).
    pub(crate) fn set_hold_born(&self, on: bool) {
        self.hold_born.store(on, Ordering::Release);
    }

    /// Records `st` as `unit`'s state of its job (replacing an older one of
    /// the same job).
    fn set_source(&self, unit: UnitId, st: SourceState) {
        let mut m = write(&self.sources);
        let v = m.entry(unit).or_default();
        v.retain(|x| x.spec.job != st.spec.job);
        v.push(Arc::new(st));
        v.sort_by_key(|x| x.spec.job);
        write(&self.gates).entry(unit).or_default();
        self.changed(&m);
    }

    /// Forgets `unit`'s state of `job` (every job when `None`).
    fn drop_source(&self, unit: UnitId, job: Option<u64>) {
        let mut m = write(&self.sources);
        if let Some(v) = m.get_mut(&unit) {
            v.retain(|x| job.is_some_and(|j| x.spec.job != j));
            if v.is_empty() {
                m.remove(&unit);
                write(&self.gates).remove(&unit);
            }
        }
        self.changed(&m);
    }

    /// After any change of the sources: counts, unborn targets, maps.
    fn changed(&self, m: &SourcesMap) {
        let mut t = write(&self.targets);
        t.clear();
        let mut building = 0;
        let mut reference = 0;
        for (u, v) in m {
            reference += v.iter().filter(|x| x.spec.is_reference()).count();
            for st in v.iter().filter(|x| x.phase == Phase::Building) {
                building += 1;
                for target in st.spec.target_units() {
                    t.insert(target, *u);
                }
            }
        }
        self.building_n.store(building, Ordering::Release);
        self.reference_n.store(reference, Ordering::Release);
        let mut maps = write(&self.maps);
        maps.clear();
        self.changes.fetch_add(1, Ordering::AcqRel);
        drop(maps);
        self.n.store(m.len(), Ordering::Release);
    }

    /// The count of source changes ([`Shards::changes`]): a map read after
    /// this was read is at least as new as every change it counts.
    pub(crate) fn map_gen(&self) -> u64 {
        self.changes.load(Ordering::Acquire)
    }

    /// Every source's state, read back from the store (at open, and after
    /// a snapshot of `only` was ingested).
    pub(crate) fn load(&self, store: &dyn SortedStore, only: Option<UnitId>) -> Result<()> {
        let all = keys::unit_meta_key(0, b"");
        let head = all[..all.len() - 8].to_vec();
        let mut found: Vec<(UnitId, SourceState)> = Vec::new();
        let mut births: Vec<(UnitId, BornRecord)> = Vec::new();
        let range = match only {
            Some(u) => KeyRange::prefix(&keys::unit_meta_key(u.0, SPLIT)),
            None => KeyRange::prefix(&head),
        };
        let mut it = store.iter(Cf::Data, IterOpts::range(&range));
        it.seek(&range.start);
        while it.valid() {
            let rest = &it.key()[head.len()..];
            let unit = || UnitId(u64::from_be_bytes(rest[..8].try_into().unwrap_or([0; 8])));
            if rest.len() == 8 + SPLIT.len() + 8 && rest[8..].starts_with(SPLIT) {
                found.push((unit(), SourceState::decode(it.value())?));
            } else if rest.len() == 8 + BORN.len() && &rest[8..] == BORN {
                births.push((unit(), BornRecord::decode(it.value())?));
            }
            it.next();
        }
        it.status()?.expect_ready()?;
        if let Some(u) = only {
            self.drop_source(u, None);
        }
        for (u, s) in found {
            self.set_source(u, s);
        }
        match only {
            None => {
                write(&self.half_born).clear();
                for (t, rec) in births {
                    self.note_birth(store, t, Some(&rec))?;
                }
            }
            // The unit itself (a target ingested from a snapshot), and the
            // targets of its jobs.
            Some(u) => {
                let mut units = vec![u];
                for st in self.states(u) {
                    units.extend(st.spec.target_units());
                }
                for t in units {
                    let rec = match store
                        .get(
                            Cf::Data,
                            &keys::unit_meta_key(t.0, BORN),
                            crate::store::ReadTier::All,
                        )?
                        .expect_ready()?
                    {
                        Some(b) => Some(BornRecord::decode(&b)?),
                        None => None,
                    };
                    self.note_birth(store, t, rec.as_ref())?;
                }
            }
        }
        Ok(())
    }

    /// Whether `unit` is a target whose job's sources have cut over here
    /// only in part (SE2360).
    pub(crate) fn half_born(&self, unit: UnitId) -> bool {
        self.any() && read(&self.half_born).contains_key(&unit)
    }

    /// Records target `t`'s birth record as read back from the store: half
    /// born while it names only some of the sources of its job (known
    /// here from a source's state); born, or no birth here, otherwise. A
    /// job aborted on a source that never cut over here leaves no half
    /// birth (SE2330's abort mark, read back): that source's cutover never
    /// comes, and the job's targets are born nowhere.
    ///
    /// # Errors
    /// The store failed.
    fn note_birth(
        &self,
        store: &dyn SortedStore,
        t: UnitId,
        rec: Option<&BornRecord>,
    ) -> Result<()> {
        let spec = rec.and_then(|rec| {
            let m = read(&self.sources);
            let spec = m
                .values()
                .flatten()
                .find(|s| s.spec.job == rec.job && s.spec.target_units().contains(&t))
                .map(|s| s.spec.clone());
            drop(m);
            spec.filter(|sp| !sp.sources.iter().all(|x| rec.cut.contains(x)))
        });
        let mut partial = None;
        if let (Some(sp), Some(rec)) = (spec, rec) {
            partial = Some(rec.job);
            for (x, u) in sp.sources.iter().zip(sp.source_units()) {
                if !rec.cut.contains(x)
                    && store
                        .get(
                            Cf::Data,
                            &aborted_key(u, rec.job),
                            crate::store::ReadTier::All,
                        )?
                        .expect_ready()?
                        .is_some()
                {
                    partial = None;
                    break;
                }
            }
        }
        let mut h = write(&self.half_born);
        match partial {
            Some(job) => {
                h.insert(t, job);
            }
            None => {
                h.remove(&t);
            }
        }
        Ok(())
    }

    /// The sharded object `(tenant, object)`'s map: `None` when it isn't
    /// sharded here (no table split out of shard 0 has cut over, or a
    /// reference table went home, SE2560).
    pub(crate) fn object_map(&self, tenant: u64, object: u32) -> Option<Arc<ObjectMap>> {
        self.placement(tenant, object)
            .filter(|m| !m.ranges.is_empty())
    }

    /// `(tenant, object)`'s placement: its map, or (no ranges) the epoch
    /// and cut of the leave that took it home (SE2560); `None` when no job
    /// placed it.
    pub(crate) fn placement(&self, tenant: u64, object: u32) -> Option<Arc<ObjectMap>> {
        if !self.any() {
            return None;
        }
        let changes = self.map_gen();
        if let Some(m) = read(&self.maps).get(&(tenant, object)) {
            return m.clone();
        }
        let m = self.derive_map(tenant, object).map(Arc::new);
        self.cache_map(changes, tenant, object, m.clone());
        m
    }

    /// [`crate::txn::CommitPath::placement_since`]: for a logical key of a
    /// tenant's object placed last by a reference job (SE2561), that job's
    /// cut; 0 for any other key, and for a table's `META` keys, which stay
    /// home.
    pub(crate) fn placement_since(&self, key: &[u8]) -> u64 {
        if self.reference_n.load(Ordering::Acquire) == 0
            || key.len() < keys::PREFIX_LEN
            || logical_shard_at(key).is_none()
        {
            return 0;
        }
        if meta_stays_home(key) {
            return 0;
        }
        let (Ok(t), Ok(o)) = (key[..8].try_into(), key[12..16].try_into()) else {
            return 0;
        };
        self.placement(u64::from_be_bytes(t), u32::from_be_bytes(o))
            .map_or(0, |m| m.since_ts)
    }

    /// Caches a map derived from the sources as they were at `changes`, unless
    /// they changed since: a map derived just before a cutover and cached
    /// just after it would place keys by the old map until the next change
    /// (SE2191).
    fn cache_map(&self, changes: u64, tenant: u64, object: u32, m: Option<Arc<ObjectMap>>) {
        let mut maps = write(&self.maps);
        if self.map_gen() == changes {
            maps.insert((tenant, object), m);
        }
    }

    /// The routing-hash range `[lo, end)` (`end` `None`: to the top) that
    /// shard `shard` of `tenant` holds in a map here; `None` when no map
    /// here names it.
    fn shard_hash_range(&self, tenant: u64, shard: u32) -> Option<(u64, Option<u64>)> {
        let objects: Vec<u32> = read(&self.sources)
            .get(&UnitId(tenant))
            .map(|v| {
                v.iter()
                    .filter(|x| x.phase == Phase::Retired)
                    .flat_map(|x| x.spec.objects.iter().copied())
                    .collect()
            })
            .unwrap_or_default();
        for o in objects {
            if let Some(m) = self.object_map(tenant, o)
                && let Some(i) = m.ranges.iter().position(|r| r.1 == shard)
            {
                return Some((m.ranges[i].0, m.ranges.get(i + 1).map(|r| r.0)));
            }
        }
        None
    }

    /// Whether job `spec`'s targets cover exactly its sources' part of the
    /// routing hash (SE2141): a split out of shard 0 starts at 0; a split
    /// or merge of shards starts at its sources' first `lo` and stays below
    /// their end, and a merge's sources are neighbours. Targets outside
    /// would overlap other shards in the map once the job cut over. A
    /// source no map here names is not checked.
    ///
    /// # Errors
    /// 39471 when the targets don't fit.
    pub(crate) fn fits_map(&self, spec: &SplitSpec) -> Result<()> {
        let bad = |m: String| Err(SprigError::new(SprigCode::SplitNotAllowed, m));
        let Some(first) = spec.targets.first() else {
            return Ok(());
        };
        // A reference job covers the whole hash by its shape (validated).
        if spec.is_reference() {
            return Ok(());
        }
        if spec.sources == [0] {
            if first.lo != 0 {
                return bad(format!(
                    "a split out of shard 0 covers the whole routing hash: its first target \
                     must start at 0, not {:#018x}",
                    first.lo
                ));
            }
            return Ok(());
        }
        let mut ranges = Vec::with_capacity(spec.sources.len());
        for s in &spec.sources {
            match self.shard_hash_range(spec.tenant, *s) {
                Some(r) => ranges.push((*s, r)),
                None => return Ok(()),
            }
        }
        ranges.sort_by_key(|(_, (lo, _))| *lo);
        for w in ranges.windows(2) {
            if w[0].1.1 != Some(w[1].1.0) {
                return bad(format!(
                    "shards {} and {} aren't neighbours in the routing hash: only neighbours merge",
                    w[0].0, w[1].0
                ));
            }
        }
        let lo = ranges[0].1.0;
        let end = ranges[ranges.len() - 1].1.1;
        if first.lo != lo {
            return bad(format!(
                "the job's first target starts at {:#018x}, but its sources start at {lo:#018x}",
                first.lo
            ));
        }
        if let Some(end) = end
            && spec.targets.iter().any(|t| t.lo >= end)
        {
            return bad(format!(
                "a target starts at or past the end of its sources' range ({end:#018x})"
            ));
        }
        Ok(())
    }

    /// Where `(tenant, object)` is placed, from the tenant unit's newest
    /// retired job naming it: a split's map, followed through later splits
    /// and merges of its shards; a join's (SE2560), the reference shard;
    /// a leave's, home (no ranges, with the leave's epoch and cut).
    fn derive_map(&self, tenant: u64, object: u32) -> Option<ObjectMap> {
        let m = read(&self.sources);
        let retired = |unit: UnitId, job: u64| {
            m.get(&unit).is_some_and(|v| {
                v.iter()
                    .any(|x| x.spec.job == job && x.phase == Phase::Retired)
            })
        };
        let first = m
            .get(&UnitId(tenant))?
            .iter()
            .filter(|x| {
                x.phase == Phase::Retired
                    && x.spec.tenant == tenant
                    && x.spec.objects.contains(&object)
            })
            .max_by_key(|x| job_time(x.spec.job))?;
        if first.spec.is_reference() {
            // Epochs of reference placements are their jobs' times: never
            // a split map's count, and never repeated, so a transaction
            // that locked the object under one placement sees any later
            // one as a change (SE2140), home again included.
            return Some(ObjectMap {
                ranges: if first.receives() {
                    Vec::new()
                } else {
                    vec![(0, REFERENCE_SHARD)]
                },
                epoch: job_time(first.spec.job),
                rule: None,
                since_ts: first.cut_ts,
            });
        }
        let mut map = ObjectMap {
            ranges: first.spec.targets.iter().map(|t| (t.lo, t.shard)).collect(),
            epoch: 1,
            rule: first.spec.rule_of(object).cloned(),
            since_ts: 0,
        };
        // Follow later jobs on its shards, each once all its sources cut
        // over.
        loop {
            let mut next = None;
            'find: for (u, v) in m.iter() {
                let Some((t, s)) = shard_of_unit(*u) else {
                    continue;
                };
                if t != tenant || !map.ranges.iter().any(|(_, x)| *x == s) {
                    continue;
                }
                for st in v
                    .iter()
                    .filter(|x| x.phase == Phase::Retired && !x.spec.is_reference())
                {
                    let whole = st
                        .spec
                        .source_units()
                        .iter()
                        .all(|su| retired(*su, st.spec.job));
                    let mine = st
                        .spec
                        .sources
                        .iter()
                        .all(|x| map.ranges.iter().any(|(_, y)| y == x));
                    if whole && mine {
                        next = Some(st.spec.clone());
                        break 'find;
                    }
                }
            }
            let Some(spec) = next else {
                return Some(map);
            };
            map.ranges.retain(|(_, x)| !spec.sources.contains(x));
            map.ranges
                .extend(spec.targets.iter().map(|t| (t.lo, t.shard)));
            map.ranges.sort_unstable();
            map.epoch += 1;
        }
    }

    /// The routing hash a job `spec` gives a stored key in its span: by the
    /// key's object's placement rule (the job's own, for an object that
    /// leaves shard 0 now; else the object's map's), else by the whole key.
    fn hash_in(&self, spec: &SplitSpec, key: &[u8]) -> Option<u64> {
        let object = u32::from_be_bytes(key.get(12..16)?.try_into().ok()?);
        // A shard unit's own queue outbox and delayed rows (dead letters
        // of its queues, SE1657) belong to no queue: a re-split or merge
        // of the shard gives them all to its first target, so they stay
        // together (forwarded in order there) and none is dropped.
        if object == keys::QUEUES_OBJECT
            && logical_shard_at(key).is_none()
            && rules::queue_stays_home(key)
        {
            return spec.targets.first().map(|t| t.lo);
        }
        if let Some(r) = spec.rule_of(object) {
            return entry_hash_ruled(key, Some(r));
        }
        // A model's object has its model's rule, whatever this replica's
        // map says: a shard's job may apply here before the tenant unit's
        // log replayed the job that gave the map its rule (each unit
        // replays on its own after a restart), and a Redis database is
        // only ever placed by slot (`rules::fits`).
        if let Some(r) = rules::default_rule(object) {
            return entry_hash_ruled(key, Some(&r));
        }
        // A table's META keys stay in the tenant's unit (SE1672 (a)): no
        // target takes them.
        if meta_stays_home(key) {
            return None;
        }
        // A PRIMARY entry may follow a distribution key (the split route
        // records it in a shard's job too).
        if key.get(16) != Some(&keys::kind::PRIMARY) {
            return entry_hash(key);
        }
        let map = self.object_map(spec.tenant, object);
        entry_hash_ruled(key, map.as_ref().and_then(|m| m.rule.as_ref()))
    }

    /// The physical key of `key` (a logical key of a sharded object, under
    /// its logical shard: 0, or 1 for a graph's data, SE1651): the same key
    /// under the shard its map routes it to. `None` for any other key (it
    /// is its own physical key).
    pub(crate) fn place(&self, key: &[u8]) -> Option<Vec<u8>> {
        if !self.any() || key.len() < keys::PREFIX_LEN {
            return None;
        }
        let shard = logical_shard_at(key)?;
        // A table's META keys stay in the tenant's unit (SE1672 (a)).
        if meta_stays_home(key) {
            return None;
        }
        let tenant = u64::from_be_bytes(key[..8].try_into().ok()?);
        let object = u32::from_be_bytes(key[12..16].try_into().ok()?);
        let map = self.object_map(tenant, object)?;
        if map.logical_shard() != shard {
            return None;
        }
        let h = logical_hash_ruled(key, map.rule.as_ref())?;
        Some(with_shard(key, map.route(h)))
    }

    /// The physical ranges of `range` (a logical range inside one sharded
    /// object): one per shard of its map. `None` when the range isn't inside
    /// a sharded object.
    pub(crate) fn place_range(&self, range: &KeyRange) -> Option<Vec<KeyRange>> {
        if !self.any() || range.start.len() < 16 {
            return None;
        }
        let shard = logical_shard_at(&range.start)?;
        let head = &range.start[..16];
        let end = range.end.as_deref()?;
        // The end must stay inside the object (or be the object's own end).
        let obj_end = keys::prefix_end(head)?;
        let inside = end.len() >= 16 && end[..16] == *head;
        if !inside && end != obj_end.as_slice() {
            return None;
        }
        let tenant = u64::from_be_bytes(head[..8].try_into().ok()?);
        let object = u32::from_be_bytes(head[12..16].try_into().ok()?);
        let map = self.object_map(tenant, object)?;
        if map.logical_shard() != shard {
            return None;
        }
        // A table's META keys stay in the tenant's unit (SE1672 (a)): a
        // range of them alone is its own physical range there; a range
        // that covers them and more gets their part there too.
        let home = if rules::default_rule(object).is_none() {
            let mut lo = head.to_vec();
            lo.push(keys::kind::META);
            let hi = keys::prefix_end(&lo)?;
            if range.start.as_slice() >= lo.as_slice() && end <= hi.as_slice() {
                return None;
            }
            let (a, b) = (
                range.start.as_slice().max(lo.as_slice()),
                end.min(hi.as_slice()),
            );
            (a < b).then(|| KeyRange::new(a.to_vec(), b.to_vec()))
        } else if object == keys::QUEUES_OBJECT {
            // A vhost's outbox and delayed messages (`E,1`, `E,2`) stay in
            // the tenant's unit (SE1653) likewise.
            let mut lo = head.to_vec();
            lo.push(keys::kind::ELEMENTS);
            let mut hi = lo.clone();
            lo.extend_from_slice(&1u16.to_be_bytes());
            hi.extend_from_slice(&3u16.to_be_bytes());
            if range.start.as_slice() >= lo.as_slice() && end <= hi.as_slice() {
                return None;
            }
            let (a, b) = (
                range.start.as_slice().max(lo.as_slice()),
                end.min(hi.as_slice()),
            );
            (a < b).then(|| KeyRange::new(a.to_vec(), b.to_vec()))
        } else {
            None
        };
        // A range its rule places whole (one Redis collection's elements)
        // is in one shard.
        if inside
            && let Some(h) = map
                .rule
                .as_ref()
                .and_then(|r| r.range_hash(&range.start, end))
        {
            let s = map.route(h);
            return Some(vec![KeyRange::new(
                with_shard(&range.start, s),
                with_shard(end, s),
            )]);
        }
        Some(
            home.into_iter()
                .chain(map.shards().into_iter().map(|s| {
                    let end = if inside {
                        with_shard(end, s)
                    } else {
                        keys::prefix_end(&with_shard(head, s)).unwrap_or_default()
                    };
                    KeyRange::new(with_shard(&range.start, s), end)
                }))
                .collect(),
        )
    }

    /// The extra data ranges `unit` owns while it builds: its targets'
    /// shards, except a target whose own replica already runs here (it
    /// heard from the target's leader first; its keys are its own).
    pub(crate) fn building_ranges(&self, store: &dyn SortedStore, unit: UnitId) -> Vec<KeyRange> {
        match self.building(unit) {
            Some(s) if !s.spec.is_reference() => s
                .spec
                .targets
                .iter()
                .filter(|t| {
                    shard_unit(s.spec.tenant, t.shard).is_some_and(|u| {
                        read_u64(store, &keys::unit_meta_key(u.0, b"applied")).unwrap_or(0) == 0
                    })
                })
                .map(|t| keys::shard_range(s.spec.tenant, t.shard))
                .collect(),
            _ => Vec::new(),
        }
    }

    // ----- apply ---------------------------------------------------------

    /// Adds, for every write `batch.ops()[from..]` makes under a building
    /// source's span, the same write under its target.
    pub(crate) fn mirror(&self, unit: UnitId, batch: &mut StoreBatch, from: usize) {
        let Some(s) = self.building(unit) else {
            return;
        };
        // A reference job copies by transactions, into a unit with a log of
        // its own: nothing is mirrored (SE2560).
        if s.phase != Phase::Building || s.spec.is_reference() {
            return;
        }
        let mut extra: Vec<BatchOp> = Vec::new();
        for o in &batch.ops()[from..] {
            match o {
                BatchOp::Put {
                    cf: Cf::Data,
                    key,
                    value,
                } if s.spec.in_span(s.shard, key) => {
                    if let Some(h) = self.hash_in(&s.spec, key) {
                        extra.push(BatchOp::Put {
                            cf: Cf::Data,
                            key: with_shard(key, s.spec.route(h)),
                            value: value.clone(),
                        });
                    }
                }
                BatchOp::Delete { cf: Cf::Data, key } if s.spec.in_span(s.shard, key) => {
                    if let Some(h) = self.hash_in(&s.spec, key) {
                        extra.push(BatchOp::Delete {
                            cf: Cf::Data,
                            key: with_shard(key, s.spec.route(h)),
                        });
                    }
                }
                BatchOp::DeleteRange {
                    cf: Cf::Data,
                    start,
                    end,
                } => {
                    // A range inside the span is deleted under every target
                    // too; a range around the whole tenant already covers
                    // the targets.
                    let inside = s.spec.in_span(s.shard, start)
                        && end.len() >= 12
                        && end[..12] == start[..12];
                    if inside {
                        for t in &s.spec.targets {
                            extra.push(BatchOp::DeleteRange {
                                cf: Cf::Data,
                                start: with_shard(start, t.shard),
                                end: with_shard(end, t.shard),
                            });
                        }
                    }
                }
                _ => {}
            }
        }
        let extra = self.propagate(extra);
        for o in extra {
            match o {
                BatchOp::Put { cf, key, value } => batch.put(cf, key, value),
                BatchOp::Delete { cf, key } => batch.delete(cf, key),
                BatchOp::DeleteRange { cf, start, end } => batch.delete_range(cf, start, end),
            }
        }
    }

    /// `ops` (writes a source makes into its targets' shards), plus the same
    /// writes carried on through any job those targets already have here.
    /// On the first run a target has no job of its own before it is born,
    /// so this adds nothing; it matters when a node replays its logs and a
    /// target's own log (its later split or merge) is applied before its
    /// source's: the keys its source copies in later must still reach the
    /// target's own targets, as they did the first time.
    fn propagate(&self, ops: Vec<BatchOp>) -> Vec<BatchOp> {
        let mut out = ops;
        let mut from = 0;
        for _ in 0..8 {
            let mut next = Vec::new();
            for o in &out[from..] {
                let key = match o {
                    BatchOp::Put { key, .. } | BatchOp::Delete { key, .. } => key,
                    BatchOp::DeleteRange { start, .. } => start,
                };
                let unit = crate::engine::unit_of_key(key);
                if shard_of_unit(unit).is_none() {
                    continue;
                }
                for st in self.states(unit) {
                    if !st.spec.in_span(st.shard, key) {
                        continue;
                    }
                    match o {
                        BatchOp::Put { cf, key, value } => {
                            if let Some(h) = self.hash_in(&st.spec, key) {
                                next.push(BatchOp::Put {
                                    cf: *cf,
                                    key: with_shard(key, st.spec.route(h)),
                                    value: value.clone(),
                                });
                            }
                        }
                        BatchOp::Delete { cf, key } => {
                            if let Some(h) = self.hash_in(&st.spec, key) {
                                next.push(BatchOp::Delete {
                                    cf: *cf,
                                    key: with_shard(key, st.spec.route(h)),
                                });
                            }
                        }
                        BatchOp::DeleteRange { cf, start, end } => {
                            for t in &st.spec.targets {
                                next.push(BatchOp::DeleteRange {
                                    cf: *cf,
                                    start: with_shard(start, t.shard),
                                    end: with_shard(end, t.shard),
                                });
                            }
                        }
                    }
                }
            }
            if next.is_empty() {
                break;
            }
            from = out.len();
            out.extend(next);
        }
        out
    }

    /// Applies one command of `unit`'s log. The store holds everything
    /// applied before it; what it writes goes into `batch`. Returns the
    /// units it gives birth to (told once the batch is in the store).
    ///
    /// # Errors
    /// The store failed.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn apply(
        &self,
        store: &dyn SortedStore,
        unit: UnitId,
        cmd: &SplitCmd,
        batch: &mut StoreBatch,
        max_ts: u64,
    ) -> Result<Vec<Born>> {
        let shard = shard_of_unit(unit).map_or(0, |(_, s)| s);
        match cmd {
            SplitCmd::Build(spec) => {
                // The tenant's unit gives up shard 0's objects or shard 1's
                // graphs (SE1651): the job's source in it says which.
                let shard = if shard_of_unit(unit).is_none() {
                    spec.sources
                        .iter()
                        .copied()
                        .find(|s| *s < FIRST_UNIT_SHARD)
                        .unwrap_or(0)
                } else {
                    shard
                };
                // A reference job is recorded by its target too (SE2560).
                let fits = spec.validate().is_ok()
                    && spec.tenant == unit_tenant(unit)
                    && (spec.sources.contains(&shard)
                        || (spec.is_reference() && spec.targets.iter().any(|t| t.shard == shard)));
                if !fits {
                    tracing::warn!(
                        unit = unit.0,
                        job = spec.job,
                        "shards: a split's build doesn't fit this unit; skipped"
                    );
                    return Ok(Vec::new());
                }
                if store
                    .get(
                        Cf::Data,
                        &aborted_key(unit, spec.job),
                        crate::store::ReadTier::All,
                    )?
                    .expect_ready()?
                    .is_some()
                {
                    tracing::warn!(
                        unit = unit.0,
                        job = spec.job,
                        "shards: a build of a job aborted on this unit; skipped"
                    );
                    return Ok(Vec::new());
                }
                if let Some(cur) = self.building(unit) {
                    if cur.spec.job != spec.job {
                        tracing::warn!(
                            unit = unit.0,
                            job = spec.job,
                            running = cur.spec.job,
                            "shards: the unit already has a split; build skipped"
                        );
                    }
                    return Ok(Vec::new());
                }
                if self.states(unit).iter().any(|x| x.spec.job == spec.job) {
                    return Ok(Vec::new());
                }
                if shard >= FIRST_UNIT_SHARD
                    && !spec.is_reference()
                    && !self.states(unit).is_empty()
                {
                    tracing::warn!(
                        unit = unit.0,
                        job = spec.job,
                        "shards: a shard's unit splits or merges once; build skipped"
                    );
                    return Ok(Vec::new());
                }
                // The reference unit is born once, by the tenant's first
                // reference table; a join moves a table into it only once
                // it was (SE2560). Every replica of the tenant's unit reads
                // the same retired states.
                if shard == 0 {
                    let born = self.states(unit).iter().any(|x| {
                        x.phase == Phase::Retired
                            && !x.spec.is_reference()
                            && x.spec.targets.iter().any(|t| t.shard == REFERENCE_SHARD)
                    });
                    let makes = spec.targets.iter().any(|t| t.shard == REFERENCE_SHARD);
                    if makes && born != (spec.mode() == JobMode::Join) {
                        tracing::warn!(
                            unit = unit.0,
                            job = spec.job,
                            born,
                            "shards: a job into the reference unit doesn't fit its state here; build skipped"
                        );
                        return Ok(Vec::new());
                    }
                }
                let st = SourceState {
                    spec: spec.clone(),
                    shard,
                    phase: Phase::Building,
                    cut_ts: 0,
                };
                batch.put(Cf::Data, split_key(unit, spec.job), st.encode());
                self.set_source(unit, st);
                Ok(Vec::new())
            }
            SplitCmd::Chunk { job, from, to } => {
                let Some(s) = self.building(unit) else {
                    return Ok(Vec::new());
                };
                // A reference job's chunk copies nothing: its runner
                // proposes one as a barrier behind the writes admitted
                // before the build (SE2560).
                if s.spec.job != *job || s.phase != Phase::Building || s.spec.is_reference() {
                    return Ok(Vec::new());
                }
                let mut copied: Vec<BatchOp> = Vec::new();
                for r in s.spec.span_ranges(s.shard) {
                    let lo = if from.as_slice() > r.start.as_slice() {
                        from.clone()
                    } else {
                        r.start.clone()
                    };
                    let hi = match &r.end {
                        Some(e) if e.as_slice() < to.as_slice() => e.clone(),
                        _ => to.clone(),
                    };
                    if lo >= hi {
                        continue;
                    }
                    let mut it = store.iter(
                        Cf::Data,
                        IterOpts {
                            lower: Some(lo.clone()),
                            upper: Some(hi.clone()),
                            ..IterOpts::default()
                        },
                    );
                    it.seek(&lo);
                    while it.valid() {
                        let k = it.key();
                        if s.spec.in_span(s.shard, k)
                            && let Some(h) = self.hash_in(&s.spec, k)
                        {
                            copied.push(BatchOp::Put {
                                cf: Cf::Data,
                                key: with_shard(k, s.spec.route(h)),
                                value: it.value().to_vec(),
                            });
                        }
                        it.next();
                    }
                    it.status()?.expect_ready()?;
                }
                for o in self.propagate(copied) {
                    if let BatchOp::Put { cf, key, value } = o {
                        batch.put(cf, key, value);
                    }
                }
                Ok(Vec::new())
            }
            SplitCmd::Ingest {
                job,
                at_ts,
                split_epoch,
                entries,
            } => {
                if self.building(unit).is_some() || self.epoch_of(unit) != *split_epoch {
                    tracing::warn!(
                        unit = unit.0,
                        job = *job,
                        "shards: an index backfill's entries meet a changed split state; skipped"
                    );
                    return Ok(Vec::new());
                }
                let tenant = unit_tenant(unit);
                let ts = keys::Ts(*at_ts);
                let mut ops: Vec<BatchOp> = Vec::with_capacity(entries.len());
                for (k, v) in entries {
                    if unit_of_tenant_key(tenant, k) != unit {
                        continue;
                    }
                    let mut value = Vec::with_capacity(v.len() + 1);
                    crate::txn::mvcc::encode_value_into(&mut value, Some(v));
                    ops.push(BatchOp::Put {
                        cf: Cf::Data,
                        key: keys::versioned(k, ts),
                        value,
                    });
                }
                for o in self.propagate(ops) {
                    if let BatchOp::Put { cf, key, value } = o {
                        batch.put(cf, key, value);
                    }
                }
                Ok(Vec::new())
            }
            SplitCmd::Cutover {
                job,
                voters,
                init_index,
                cut_ts,
            } => {
                let max_ts = max_ts.max(*cut_ts);
                let Some(s) = self.building(unit) else {
                    return Ok(Vec::new());
                };
                if s.spec.job != *job || s.phase != Phase::Building {
                    return Ok(Vec::new());
                }
                // A commit across units still prepared here would write the
                // span after it retired: the cutover waits (the job proposes
                // it again), every replica deciding alike from its store.
                let pr = KeyRange::prefix(&keys::unit_meta_key(unit.0, crate::txn::CROSS_PREPARE));
                let mut it = store.iter(Cf::Data, IterOpts::range(&pr));
                it.seek(&pr.start);
                let prepared = it.valid();
                it.status()?.expect_ready()?;
                drop(it);
                // A reference job's target gives nothing up (SE2560).
                if prepared && !s.receives() {
                    tracing::info!(
                        unit = unit.0,
                        job = *job,
                        "shards: a cutover waits for a commit across units prepared on its source"
                    );
                    self.unfence(unit);
                    return Ok(Vec::new());
                }
                let mut st = (*s).clone();
                st.phase = Phase::Retired;
                st.cut_ts = max_ts;
                // The targets' records are read and written under the
                // latch, and written before it is let go (SE2364): another
                // source's cutover then reads this one's cut. The batch
                // holds only this cutover's writes (`apply_split` wrote
                // what came before); it goes in ahead of the source's
                // applied index, as a large entry's parts do, and a replay
                // of the entry finds the source retired and does nothing.
                let one_at_a_time = lock(&self.cutovers);
                batch.put(Cf::Data, split_key(unit, *job), st.encode());
                let mut born = Vec::new();
                for t in st.spec.target_units() {
                    let key = keys::unit_meta_key(t.0, BORN);
                    let mut rec = match store
                        .get(Cf::Data, &key, crate::store::ReadTier::All)?
                        .expect_ready()?
                    {
                        Some(b) => BornRecord::decode(&b)?,
                        None => BornRecord {
                            job: *job,
                            cut: Vec::new(),
                            voters: voters.clone(),
                            init_index: *init_index,
                        },
                    };
                    #[cfg(test)]
                    tests::cutover_pause(*job);
                    if rec.job != *job {
                        continue;
                    }
                    if !rec.cut.contains(&st.shard) {
                        rec.cut.push(st.shard);
                    }
                    let whole = st.spec.sources.iter().all(|x| rec.cut.contains(x));
                    batch.put(Cf::Data, key, rec.encode());
                    // Half born until every source cut over here (SE2360):
                    // until then this replica may lack another source's
                    // keys, and its clock may be below that source's
                    // versions, so the target takes no writes here.
                    if !whole {
                        write(&self.half_born).insert(t, *job);
                    }
                    if whole {
                        // A replica whose copy of the target already runs
                        // (it heard from the target's leader before its own
                        // source caught up) keeps its own bookkeeping.
                        let applied_key = keys::unit_meta_key(t.0, b"applied");
                        if read_u64(store, &applied_key)? == 0 {
                            batch.put(Cf::Data, applied_key, rec.init_index.to_be_bytes());
                        }
                        let ts_key = keys::unit_meta_key(t.0, b"max_ts");
                        let top = read_u64(store, &ts_key)?.max(max_ts);
                        batch.put(Cf::Data, ts_key, top.to_be_bytes());
                        // SE2362: this node's clock goes above the birth,
                        // and the birth is noted, before the target takes
                        // writes in memory (it leaves `half_born` here and
                        // the source's `targets` below). A timestamp taken
                        // from now on is above the sources' versions; one
                        // taken before is refused by `admit`.
                        self.clock_up(top);
                        write(&self.born_at).insert(t, top);
                        write(&self.half_born).remove(&t);
                        // The new unit's log is held from its birth in the
                        // same batch, so no checkpoint trims an entry
                        // before an archiver holds it, even one between a
                        // restart's replay and the backup service's open
                        // (SE2225). The archiver releases it.
                        if self.hold_born.load(Ordering::Acquire) {
                            batch.put(
                                Cf::Local,
                                crate::engine::floor_key(t, crate::Engine::BORN_FLOOR),
                                rec.init_index.to_be_bytes(),
                            );
                        }
                        born.push(Born {
                            unit: t,
                            voters: rec.voters.clone(),
                            job: *job,
                            source: unit,
                            ts: top,
                        });
                    }
                }
                store.write(batch, WalMode::Off)?;
                *batch = StoreBatch::new();
                drop(one_at_a_time);
                self.set_source(unit, st);
                self.unfence(unit);
                Ok(born)
            }
            SplitCmd::Abort { job } => {
                // Marked first, built here or not: a late build of the job
                // is skipped (SE2330).
                batch.put(Cf::Data, aborted_key(unit, *job), Vec::new());
                // A given-up job's targets are born nowhere: none stays half
                // born, built here or not (SE2360).
                write(&self.half_born).retain(|_, j| *j != *job);
                let Some(s) = self.building(unit) else {
                    return Ok(Vec::new());
                };
                if s.spec.job != *job || s.phase != Phase::Building {
                    return Ok(Vec::new());
                }
                // A reference job's target exists apart from the job: its
                // runner deletes what it copied there (SE2560).
                for t in s.spec.targets.iter().filter(|_| !s.spec.is_reference()) {
                    let r = keys::shard_range(s.spec.tenant, t.shard);
                    batch.delete_range(Cf::Data, r.start, r.end.unwrap_or_default());
                    if let Some(u) = shard_unit(s.spec.tenant, t.shard) {
                        batch.delete(Cf::Data, keys::unit_meta_key(u.0, BORN));
                    }
                }
                batch.delete(Cf::Data, split_key(unit, *job));
                self.unfence(unit);
                self.drop_source(unit, Some(*job));
                Ok(Vec::new())
            }
        }
    }

    /// Tells the listeners about born units (after their batch is in the
    /// store).
    pub(crate) fn tell_born(&self, born: Vec<Born>) {
        if born.is_empty() {
            return;
        }
        #[cfg(test)]
        tests::birth_pause(&born);
        // Kept for later listeners, and the listeners read, under one
        // latch: each listener hears each birth once, whichever of the two
        // comes first.
        let ls = {
            let mut g = lock(&self.born);
            g.told.extend(born.iter().cloned());
            g.listeners.clone()
        };
        for b in born {
            tracing::info!(
                unit = b.unit.0,
                job = b.job,
                source = b.source.0,
                "shards: a unit was born at a cutover"
            );
            for l in &ls {
                l(&b);
            }
        }
    }

    /// Sets how a birth moves this node's clock (once, at the engine's
    /// open; SE2362).
    pub(crate) fn set_clock(&self, f: ClockUp) {
        let _ = self.clock.set(f);
    }

    fn clock_up(&self, ts: u64) {
        if let Some(f) = self.clock.get() {
            f(ts);
        }
    }

    pub(crate) fn on_born(&self, l: &BornListener) {
        let told = {
            let mut g = lock(&self.born);
            g.listeners.push(Arc::clone(l));
            g.told.clone()
        };
        for b in &told {
            l(b);
        }
    }

    // ----- the fence -----------------------------------------------------

    fn gate(&self, unit: UnitId) -> Option<Arc<Gate>> {
        read(&self.gates).get(&unit).cloned()
    }

    fn unfence(&self, unit: UnitId) {
        if let Some(g) = self.gate(unit) {
            let mut st = lock(&g.st);
            st.fenced = false;
            st.fenced_at = None;
            drop(st);
            g.cv.notify_all();
        }
    }

    /// Admits a proposal to `unit`: refused (retryable, naming the
    /// targets) when it writes into a retired span, or while the span's
    /// cutover is on its way. It never waits: the caller holds its units'
    /// commit latches and an unpublished commit timestamp, which every
    /// later commit on the node waits behind ([`Shards::wait_unfenced`]
    /// waits before any of that). The returned hold keeps a cutover from
    /// being proposed until this proposal is queued.
    ///
    /// # Errors
    /// 39110 when the payload writes into a retired or fenced span.
    pub(crate) fn admit(&self, unit: UnitId, payload: &[u8]) -> Result<Admitted> {
        if !self.any() {
            return Ok(Admitted(None));
        }
        if (read(&self.targets).contains_key(&unit) || self.half_born(unit))
            && command_of(unit, payload).is_none()
        {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                "the shard is still being built; retry",
            ));
        }
        // Read after the targets above, which the cutover's apply changes
        // after it notes the birth: a target found born here has its note.
        if let Some(at) = read(&self.born_at).get(&unit).copied()
            && commit_ts(payload).is_some_and(|ts| ts <= at)
            && command_of(unit, payload).is_none()
            && !finishes_prepare(unit, payload)
        {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                "the shard was born after this commit took its timestamp; retry",
            ));
        }
        let states = self.states(unit);
        if states.is_empty() || command_of(unit, payload).is_some() {
            return Ok(Admitted(None));
        }
        // A commit across units that prepared here before the fence closed
        // finishes, whatever the fence: the cutover waits for it.
        if finishes_prepare(unit, payload) {
            return Ok(Admitted(None));
        }
        let mut building = false;
        for s in deciding(&states) {
            if !writes_span(s, unit, payload) {
                continue;
            }
            if s.phase == Phase::Retired {
                return Err(moved(s));
            }
            // A reference job's source takes no write into the table while
            // its rows are copied (SE2560): the copy reads them once.
            if s.spec.is_reference() {
                return Err(frozen(s));
            }
            building = true;
        }
        if !building {
            return Ok(Admitted(None));
        }
        let Some(g) = self.gate(unit) else {
            return Ok(Admitted(None));
        };
        let mut st = lock(&g.st);
        if st.fenced && st.fenced_at.is_some_and(|t| t.elapsed() > FENCE_HOLD * 3) {
            // Nobody carried this cutover through: writes go on.
            st.fenced = false;
            st.fenced_at = None;
        }
        if st.fenced {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                "the shard is being split; retry",
            ));
        }
        st.inflight += 1;
        drop(st);
        Ok(Admitted(Some(g)))
    }

    /// For a commit whose transaction locked or wrote rows of `held`'s
    /// `(tenant, object, shard)` (shard 0: a key placed by the object's
    /// map, so any shard the map names; else that shard unit's rows):
    /// holds back the cutover of every source building here that may move
    /// some of those rows, until the
    /// returned holds drop (after the commit took its timestamp), so no
    /// such cutover lands between the commit's check of its shard maps and
    /// its timestamp. A writer that locks a moved row in its new shard
    /// after the cutover then commits above this commit (SE2190). Sources
    /// whose span one of `writes` is in are left out: that proposal's own
    /// admission holds them ([`Shards::admit`]), and the commit waits for
    /// their fences ([`Shards::wait_unfenced`]). `None` while one of the
    /// fences is closed: a cutover is on its way.
    pub(crate) fn hold_cutovers(
        &self,
        held: &[(u64, u32, u32)],
        writes: &mut dyn Iterator<Item = &[u8]>,
    ) -> Option<Vec<Admitted>> {
        if self.building_n.load(Ordering::Acquire) == 0 {
            return Some(Vec::new());
        }
        let building: Vec<(UnitId, Arc<SourceState>)> = read(&self.sources)
            .iter()
            .filter_map(|(u, v)| {
                v.iter()
                    .find(|s| s.phase == Phase::Building && !s.receives())
                    .map(|s| (*u, Arc::clone(s)))
            })
            .filter(|(_, s)| held.iter().any(|(t, _, _)| *t == s.spec.tenant))
            .collect();
        if building.is_empty() {
            return Some(Vec::new());
        }
        // Only the jobs that may move rows held: shard 0's (and 1's) name
        // their objects; a shard unit's take every object its shard holds
        // rows of. A key placed in a shard unit by name is that unit's.
        let mut units: Vec<UnitId> = building
            .iter()
            .filter(|(_, s)| {
                held.iter().any(|(t, o, sh)| {
                    *t == s.spec.tenant
                        && if *sh >= FIRST_UNIT_SHARD {
                            *sh == s.shard
                        } else if s.shard < FIRST_UNIT_SHARD {
                            s.spec.objects.contains(o)
                        } else {
                            self.object_map(*t, *o)
                                .is_some_and(|m| m.ranges.iter().any(|(_, x)| *x == s.shard))
                        }
                })
            })
            .map(|(u, _)| *u)
            .collect();
        for k in writes {
            if units.is_empty() {
                break;
            }
            let unit = crate::engine::unit_of_key(k);
            if let Some((_, s)) = building.iter().find(|(u, _)| *u == unit)
                && s.spec.in_span(s.shard, k)
            {
                units.retain(|u| *u != unit);
            }
        }
        let mut out = Vec::with_capacity(units.len());
        for unit in units {
            let Some(g) = self.gate(unit) else {
                continue;
            };
            let mut st = lock(&g.st);
            if st.fenced && st.fenced_at.is_some_and(|t| t.elapsed() > FENCE_HOLD * 3) {
                // Nobody carried this cutover through (as in `admit`).
                st.fenced = false;
                st.fenced_at = None;
            }
            if st.fenced {
                return None;
            }
            st.inflight += 1;
            drop(st);
            out.push(Admitted(Some(g)));
        }
        Some(out)
    }

    /// For an `XA PREPARE` whose branch wrote or exclusively locked `keys`
    /// (physical): holds back the cutover of every source building here
    /// whose span one of them is in, until the returned holds drop (after
    /// the branch is listed as prepared, where a cutover looks for it), so
    /// no such cutover lands between the branch's check of its shard maps
    /// and its listing (SE2195). Refused (39424, retryable) while one of
    /// the fences is closed (a cutover is on its way), or when a key is in
    /// a span retired already (a key placed by a map older than this
    /// node's: its XA COMMIT could never apply it).
    ///
    /// Also refused while the cutover of a key's span waits for prepared XA
    /// branches already there (SE2293): those drain, and the cutover goes.
    /// Before, a stream of new branches kept the span held, and the job was
    /// given up after `XA_CUTOVER_WAIT` though no branch stayed prepared
    /// for long.
    pub(crate) fn hold_spans(
        &self,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> Result<Vec<Admitted>> {
        if !self.any() {
            return Ok(Vec::new());
        }
        let changed = crate::txn::errors::map_changed;
        let mut gates: Vec<(Arc<Gate>, u64)> = Vec::new();
        for k in keys {
            let unit = crate::engine::unit_of_key(k);
            let states = self.states(unit);
            for s in deciding(&states) {
                if !s.spec.in_span(s.shard, k) {
                    continue;
                }
                if s.phase == Phase::Retired || s.spec.is_reference() {
                    return Err(changed());
                }
                // A merge one of whose sources cut over already: its other
                // sources follow at once, so a branch prepared now would
                // hold the merge half done.
                if s.spec.source_units().iter().any(|u| {
                    *u != unit
                        && self
                            .states(*u)
                            .iter()
                            .any(|x| x.spec.job == s.spec.job && x.phase == Phase::Retired)
                }) {
                    return Err(changed());
                }
                if let Some(g) = self.gate(unit)
                    && !gates.iter().any(|(x, _)| Arc::ptr_eq(x, &g))
                {
                    gates.push((g, s.spec.job));
                }
            }
        }
        let mut out = Vec::with_capacity(gates.len());
        for (g, job) in gates {
            let mut st = lock(&g.st);
            if st.fenced && st.fenced_at.is_some_and(|t| t.elapsed() > FENCE_HOLD * 3) {
                // Nobody carried this cutover through (as in `admit`).
                st.fenced = false;
                st.fenced_at = None;
            }
            if st.fenced {
                return Err(changed());
            }
            if let Some((j, _, xid)) = &st.xa_held
                && *j == job
            {
                return Err(SprigError::new(
                    SprigCode::ShardBusy,
                    format!(
                        "a split's or merge's cutover of a span this transaction wrote or locked \
                         waits for a prepared XA transaction (XID {}) there; new ones wait for \
                         the cutover: retry",
                        xid_text(xid)
                    ),
                ));
            }
            st.inflight += 1;
            drop(st);
            out.push(Admitted(Some(g)));
        }
        Ok(out)
    }

    /// Notes what the last look for prepared XA branches in `unit`'s span
    /// found for `job`'s cutover: `Some(xid)` keeps (or starts) the time it
    /// has been held back since; `None` clears it.
    fn note_xa(&self, unit: UnitId, job: u64, xid: Option<&[u8]>) {
        let Some(g) = self.gate(unit) else {
            return;
        };
        let mut st = lock(&g.st);
        match xid {
            None => st.xa_held = None,
            Some(x) => match &mut st.xa_held {
                Some((j, _, held)) if *j == job => x.clone_into(held),
                other => *other = Some((job, Instant::now(), x.to_vec())),
            },
        }
    }

    /// The prepared XA branch holding back `unit`'s cutover of `job`, if
    /// the last look found one: its XID and how long the cutover has
    /// waited for such branches.
    fn xa_hold(&self, unit: UnitId, job: u64) -> Option<(Vec<u8>, Duration)> {
        let g = self.gate(unit)?;
        let st = lock(&g.st);
        match &st.xa_held {
            Some((j, since, xid)) if *j == job => Some((xid.clone(), since.elapsed())),
            _ => None,
        }
    }

    /// Before a commit takes its latches and timestamp: waits while a
    /// cutover is on its way for a source whose span one of `keys` is in
    /// (up to a bound; never on a stepped engine).
    pub(crate) fn wait_unfenced(&self, keys: &mut dyn Iterator<Item = &[u8]>) {
        if !self.any() || self.no_wait.load(Ordering::Acquire) {
            return;
        }
        let mut gates: Vec<Arc<Gate>> = Vec::new();
        let mut frozen: Vec<(UnitId, u64)> = Vec::new();
        for k in keys {
            let unit = crate::engine::unit_of_key(k);
            if let Some(s) = self.building(unit)
                && s.phase == Phase::Building
                && !s.receives()
                && s.spec.in_span(s.shard, k)
            {
                // A reference job's source takes no write into the table
                // until its cutover (SE2560): wait for it, as for a fence.
                if s.spec.is_reference() {
                    if !frozen.contains(&(unit, s.spec.job)) {
                        frozen.push((unit, s.spec.job));
                    }
                } else if let Some(g) = self.gate(unit)
                    && !gates.iter().any(|x| Arc::ptr_eq(x, &g))
                {
                    gates.push(g);
                }
            }
        }
        let deadline = Instant::now() + FENCE_WAIT;
        while frozen.iter().any(|(u, job)| {
            self.building(*u)
                .is_some_and(|s| s.spec.job == *job && s.phase == Phase::Building)
        }) {
            if Instant::now() >= deadline {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        for g in gates {
            let mut st = lock(&g.st);
            while st.fenced {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return;
                }
                st =
                    g.cv.wait_timeout(st, left)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0;
            }
        }
    }

    /// Fences `unit` and runs `propose` (the cutover) once every proposal
    /// already admitted into the span is queued; nothing else gets in
    /// between. The fence lifts when the cutover applies, or at once when
    /// `propose` fails.
    ///
    /// # Errors
    /// `unit` isn't building `job`, or `propose` failed.
    pub(crate) fn fenced_propose<T>(
        &self,
        unit: UnitId,
        job: u64,
        prepared: &dyn Fn() -> bool,
        xa_held: &dyn Fn() -> Option<Vec<u8>>,
        propose: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let s = self.building(unit).ok_or_else(|| not_building(unit))?;
        if s.spec.job != job || s.phase != Phase::Building {
            return Err(not_building(unit));
        }
        let g = self.gate(unit).ok_or_else(|| not_building(unit))?;
        let mut st = lock(&g.st);
        st.fenced = true;
        if st.fenced_at.is_none() {
            st.fenced_at = Some(Instant::now());
        }
        let deadline = Instant::now() + FENCE_WAIT;
        while st.inflight > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() || self.no_wait.load(Ordering::Acquire) {
                st.fenced = false;
                g.cv.notify_all();
                return Err(SprigError::new(
                    SprigCode::ShardBusy,
                    "writes into the shard kept coming; the cutover will be tried again",
                ));
            }
            st =
                g.cv.wait_timeout(st, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
        }
        // An XA branch that was preparing when the fence closed is listed
        // now (its hold kept `inflight` up until then): if one holds rows
        // of the span, the fence opens again and the cutover waits for its
        // XA COMMIT or XA ROLLBACK (SE2195). The latch is let go for the
        // look, which takes the prepared list's (an XA PREPARE takes that
        // one first, then a gate's); the closed fence keeps others out.
        drop(st);
        let branch = xa_held();
        st = lock(&g.st);
        if let Some(xid) = branch {
            st.fenced = false;
            st.fenced_at = None;
            drop(st);
            g.cv.notify_all();
            self.note_xa(unit, job, Some(&xid));
            return Err(xa_holds(unit, &xid));
        }
        // Commits across units prepared on the source finish first (their
        // finishing entries pass the fence; new ones are refused).
        let hold = st.fenced_at.map_or(Instant::now(), |t| t + FENCE_HOLD);
        while prepared() {
            if self.no_wait.load(Ordering::Acquire) {
                // A stepped engine: the fence stays closed, the job tries
                // again on its next pass.
                return Err(SprigError::new(
                    SprigCode::ShardBusy,
                    "a commit across units is still prepared on the shard",
                ));
            }
            if Instant::now() >= hold {
                st.fenced = false;
                st.fenced_at = None;
                g.cv.notify_all();
                return Err(SprigError::new(
                    SprigCode::ShardBusy,
                    "commits across units on the shard kept it from cutting over; it is tried again",
                ));
            }
            st =
                g.cv.wait_timeout(st, Duration::from_millis(2))
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
        }
        let r = propose();
        if r.is_err() {
            st.fenced = false;
            st.fenced_at = None;
            g.cv.notify_all();
        }
        r
    }

    /// Whether `unit`'s cutover was proposed here and isn't applied yet.
    pub(crate) fn is_fenced(&self, unit: UnitId) -> bool {
        self.gate(unit).is_some_and(|g| lock(&g.st).fenced)
    }

    /// Lifts a fence whose cutover was lost (a leadership change dropped
    /// the entry).
    pub(crate) fn lift(&self, unit: UnitId) {
        self.unfence(unit);
    }
}

impl crate::Engine {
    /// The unit a logical key is placed in: its shard's unit when its
    /// object is sharded here (by the object's placement rule, SE1645),
    /// else the unit the key names.
    #[must_use]
    pub fn placed_unit(&self, key: &[u8]) -> UnitId {
        match self.shards().place(key) {
            Some(p) => crate::unit_of_key(&p),
            None => crate::unit_of_key(key),
        }
    }

    /// The physical key of logical key `key`: the same key under the shard
    /// its object's map routes it to when the object is sharded here (by
    /// its placement rule, SE1645), else `key` itself. For stores that
    /// write a model's keys outside transactions (queue messages, SE1653).
    #[must_use]
    pub fn placed_key(&self, key: &[u8]) -> Vec<u8> {
        self.shards().place(key).unwrap_or_else(|| key.to_vec())
    }

    /// `unit`'s split state, when it is the source of a job: its building
    /// job, else its latest retired one.
    #[must_use]
    pub fn split_state(&self, unit: UnitId) -> Option<SourceState> {
        self.shards().source(unit).map(|s| (*s).clone())
    }

    /// Every source of a job known here, with its state.
    #[must_use]
    pub fn split_sources(&self) -> Vec<(UnitId, SourceState)> {
        if !self.shards().any() {
            return Vec::new();
        }
        let mut v: Vec<(UnitId, SourceState)> = read(&self.shards().sources)
            .iter()
            .flat_map(|(u, s)| s.iter().map(|x| (*u, (**x).clone())))
            .collect();
        v.sort_by_key(|(u, s)| (*u, s.spec.job));
        v
    }

    /// Every job state of `unit` (a tenant's unit keeps one per table split
    /// out of it), by job.
    #[must_use]
    pub fn split_states(&self, unit: UnitId) -> Vec<SourceState> {
        self.shards()
            .states(unit)
            .iter()
            .map(|s| (**s).clone())
            .collect()
    }

    /// The map of a sharded object of `tenant` (a table split out of its
    /// unit), as the jobs applied here shaped it.
    #[must_use]
    pub fn object_map(&self, tenant: u64, object: u32) -> Option<ObjectMap> {
        self.shards()
            .object_map(tenant, object)
            .map(|m| (*m).clone())
    }

    /// Proposes a split step (`Build`, `Chunk` or `Abort`) to `unit`'s
    /// log; the unit must be led here. `Cutover` goes through
    /// [`crate::Engine::propose_cutover`].
    ///
    /// # Errors
    /// Not led here (retryable), the log refused, or a cutover passed here.
    pub fn propose_split(
        &self,
        unit: UnitId,
        cmd: &SplitCmd,
        durability: crate::Durability,
    ) -> Result<crate::log::Ticket> {
        if matches!(cmd, SplitCmd::Cutover { .. }) {
            return Err(SprigError::internal(
                "shards: a cutover is proposed under its fence",
            ));
        }
        if let SplitCmd::Build(spec) = cmd
            && spec.is_reference()
            && !spec.reference_units().contains(&unit)
        {
            return Err(SprigError::internal(
                "shards: a reference job's build goes to its two units",
            ));
        }
        if let SplitCmd::Build(spec) = cmd {
            spec.validate()?;
            self.shards().fits_map(spec)?;
        }
        self.consensus()
            .propose(unit, cmd.payload(unit), durability)
    }

    /// Proposes the cutover of reference job `job` (SE2560) on `unit`,
    /// led here: on its source under the fence, as a split's (the table's
    /// span there retires, and on the tenant's unit its map changes); on
    /// its target as it is (the job's record there ends). `copied_ts` is
    /// the commit timestamp of the job's last copy transaction: the cut is
    /// at least that and the unit's newest version, and a read view older
    /// than the cut of the tenant unit's state gets 39424 (SE2561), so a
    /// view that may miss copied rows is never served. Not the clock's
    /// now: a view opened just after the move would be older than it.
    ///
    /// # Errors
    /// Not led here, `unit` isn't building `job`, or the log refused.
    pub fn propose_reference_cutover(
        &self,
        unit: UnitId,
        job: u64,
        copied_ts: u64,
        durability: crate::Durability,
    ) -> Result<crate::log::Ticket> {
        let s = self
            .shards()
            .building(unit)
            .filter(|s| s.spec.job == job && s.spec.is_reference())
            .ok_or_else(|| not_building(unit))?;
        if !s.receives() {
            return self.propose_cutover_at(unit, job, Vec::new(), 0, Some(copied_ts), durability);
        }
        let cmd = SplitCmd::Cutover {
            job,
            voters: Vec::new(),
            init_index: 0,
            cut_ts: copied_ts,
        };
        self.consensus()
            .propose(unit, cmd.payload(unit), durability)
    }

    /// What still holds rows of reference job `job`'s span on its source
    /// `unit` (SE2560), which its copy must wait for: a commit across units
    /// prepared there with writes into the span (it finishes through the
    /// frozen span), or a prepared XA branch holding rows of it (its XA
    /// COMMIT would be refused: the job gives way to it). `None` once
    /// neither does; also when `unit` isn't building `job` here.
    #[must_use]
    pub fn reference_span_held(&self, unit: UnitId, job: u64) -> Option<String> {
        let s = self.shards().building(unit)?;
        if s.spec.job != job || s.receives() {
            return None;
        }
        if let Some(xid) = self
            .txn_shared()
            .xa_holding(self, &|k| s.spec.in_span(s.shard, k))
        {
            return Some(format!(
                "a prepared XA transaction (XID {})",
                xid_text(&xid)
            ));
        }
        let pr = KeyRange::prefix(&keys::unit_meta_key(unit.0, crate::txn::CROSS_PREPARE));
        let mut it = self.store().iter(Cf::Data, IterOpts::range(&pr));
        it.seek(&pr.start);
        while it.valid() {
            if crate::txn::prepared_write_keys(it.value())
                .iter()
                .any(|k| s.spec.in_span(s.shard, k))
            {
                return Some("a commit across units prepared with writes into the table".into());
            }
            it.next();
        }
        None
    }

    /// `(tenant, object)`'s placement as the jobs applied here shaped it:
    /// its map, or, with no ranges, the epoch and cut of the reference
    /// job that took it home (SE2560); `None` when no job placed it.
    #[must_use]
    pub fn placement_of(&self, tenant: u64, object: u32) -> Option<ObjectMap> {
        self.shards()
            .placement(tenant, object)
            .map(|m| (*m).clone())
    }

    /// `unit`'s split epoch (SE1663): the newest split or merge job it was a
    /// source of, 0 when none.
    #[must_use]
    pub fn split_epoch(&self, unit: UnitId) -> u64 {
        self.shards().epoch_of(unit)
    }

    /// Proposes an index backfill's entries to `unit`, led here: one log
    /// entry writing each as a version at `at_ts` ([`SplitCmd::Ingest`]).
    ///
    /// # Errors
    /// 39470 when the unit's split epoch isn't `split_epoch` or a split is
    /// building over it; 39110 when this node doesn't lead it; the log's.
    pub fn propose_ingest(
        &self,
        unit: UnitId,
        job: u64,
        at_ts: u64,
        split_epoch: u64,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        durability: crate::Durability,
    ) -> Result<crate::log::Ticket> {
        if self.leader_epoch(unit) == 0 {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                "this node doesn't lead the index entries' unit; retry on its leader",
            ));
        }
        let sh = self.shards();
        if sh.building(unit).is_some() || sh.epoch_of(unit) != split_epoch {
            return Err(SprigError::new(
                SprigCode::ShardBusy,
                "the unit's shards changed since the schema change started",
            ));
        }
        // The entries' versions sit at `at_ts`, a snapshot taken on the
        // source shard's leader, whose clock may be ahead of this node's:
        // this node's clock and views move past it first, so its later
        // commits come after the entries and a read view opened once they
        // apply sees them (found by `sim_ddl`: a roll back's delete read
        // below the entries and left them behind).
        self.txn_shared().observe(keys::Ts(at_ts));
        let cmd = SplitCmd::Ingest {
            job,
            at_ts,
            split_epoch,
            entries,
        };
        self.consensus()
            .propose(unit, cmd.payload(unit), durability)
    }

    /// Index entries `entries` (logical keys of `tenant`, with their
    /// values) by the unit each lands in (N2 M16 step 4): each key placed
    /// on the shard its object's map routes it to, then grouped by that
    /// shard's unit, with the unit's split epoch now. Units in id order.
    #[must_use]
    pub fn ingest_groups(&self, tenant: u64, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Vec<IngestGroup> {
        type Entries = Vec<(Vec<u8>, Vec<u8>)>;
        let mut per: std::collections::BTreeMap<u64, Entries> = std::collections::BTreeMap::new();
        let sh = self.shards();
        for (k, v) in entries {
            let p = sh.place(&k).unwrap_or(k);
            per.entry(unit_of_tenant_key(tenant, &p).0)
                .or_default()
                .push((p, v));
        }
        per.into_iter()
            .map(|(unit, entries)| {
                let unit = UnitId(unit);
                IngestGroup {
                    unit,
                    split_epoch: sh.epoch_of(unit),
                    entries,
                }
            })
            .collect()
    }

    /// Writes index entries `entries` (logical keys of `tenant`, with their
    /// values) as versions at `at_ts` for schema change `job` (SE1663,
    /// N2 M16 step 3): one [`SplitCmd::Ingest`] per unit of
    /// [`Self::ingest_groups`], at the unit's split epoch, each waited for
    /// until it applies. Gives the number of entries. Blocks while the log
    /// applies (call it off the async workers).
    ///
    /// # Errors
    /// 39110 when this node doesn't lead a unit the entries fall in (the
    /// gateway sends those to their leaders), 39470 when a unit's shards
    /// changed, or the log's.
    pub fn ingest_logical(
        &self,
        tenant: u64,
        job: u64,
        at_ts: u64,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<usize> {
        let n = entries.len();
        let mut tickets = Vec::new();
        for g in self.ingest_groups(tenant, entries) {
            tickets.push(self.propose_ingest(
                g.unit,
                job,
                at_ts,
                g.split_epoch,
                g.entries,
                crate::Durability::Strict,
            )?);
        }
        for t in tickets {
            t.wait_applied()?;
        }
        Ok(n)
    }

    /// Proposes `job`'s cutover to `unit` under the source's fence: writes
    /// into the source's span wait from now until the cutover applies
    /// (then fail as retryable, naming the targets).
    ///
    /// # Errors
    /// `unit` isn't building `job` here, writes kept the fence from closing
    /// (39470, retry later), or the log refused (the fence lifts).
    pub fn propose_cutover(
        &self,
        unit: UnitId,
        job: u64,
        voters: Vec<u64>,
        init_index: u64,
        durability: crate::Durability,
    ) -> Result<crate::log::Ticket> {
        self.propose_cutover_at(unit, job, voters, init_index, None, durability)
    }

    /// [`Engine::propose_cutover`], with the cut at `cut` when given (a
    /// reference job's: its copy's last commit), else from the clock.
    fn propose_cutover_at(
        &self,
        unit: UnitId,
        job: u64,
        voters: Vec<u64>,
        init_index: u64,
        cut: Option<u64>,
        durability: crate::Durability,
    ) -> Result<crate::log::Ticket> {
        let store = Arc::clone(self.store());
        let prepared = move || {
            let pr = KeyRange::prefix(&keys::unit_meta_key(unit.0, crate::txn::CROSS_PREPARE));
            let mut it = store.iter(Cf::Data, IterOpts::range(&pr));
            it.seek(&pr.start);
            it.valid()
        };
        // A prepared XA branch holding rows of the span would be left with
        // writes its XA COMMIT can't apply, and locks that no longer keep
        // writers of those rows out: the cutover waits for it, without
        // closing the fence while it does (SE2195).
        let xa_held = || self.xa_in_span(unit, job);
        if let Some(xid) = xa_held() {
            self.shards().note_xa(unit, job, Some(&xid));
            return Err(xa_holds(unit, &xid));
        }
        self.shards().note_xa(unit, job, None);
        self.shards()
            .fenced_propose(unit, job, &prepared, &xa_held, || {
                // Every write into the span was given its timestamp before the
                // fence closed: a timestamp from the clock now is above them all.
                let cmd = SplitCmd::Cutover {
                    job,
                    voters,
                    init_index,
                    cut_ts: cut.unwrap_or_else(|| self.txn_shared().now().0),
                };
                self.consensus()
                    .propose(unit, cmd.payload(unit), durability)
            })
    }

    /// Whether this replica holds all of `unit`'s keys: true for any unit
    /// but a shard's unit, which is whole here once it was born here (its
    /// sources cut over here) or restored from a snapshot. A replica of a
    /// target that started before its own source caught up has the
    /// target's later writes but not yet all its copied keys: reads that
    /// don't go to the leader must not be served from it.
    #[must_use]
    pub fn unit_whole(&self, unit: UnitId) -> bool {
        if shard_of_unit(unit).is_none() {
            return true;
        }
        if self.shards().half_born(unit) {
            return false;
        }
        !self
            .split_sources()
            .iter()
            .any(|(_, s)| s.phase == Phase::Building && s.spec.target_units().contains(&unit))
    }

    /// Whether `unit` is a shard's unit a split gives birth to here: born
    /// at a cutover applied here, or the target of a source building here.
    /// Its keys are in the store already, so a new Raft group of it starts
    /// on them instead of emptying it.
    #[must_use]
    pub fn unit_born_here(&self, unit: UnitId) -> bool {
        if shard_of_unit(unit).is_none() {
            return false;
        }
        if read(&self.shards().targets).contains_key(&unit) {
            return true;
        }
        matches!(
            self.store()
                .get(
                    Cf::Data,
                    &keys::unit_meta_key(unit.0, BORN),
                    crate::store::ReadTier::All
                )
                .ok()
                .and_then(|r| r.expect_ready().ok()),
            Some(Some(_))
        )
    }

    /// Whether a prepared XA branch holds back `job`'s cutover of `unit`
    /// now (SE2195): its XID, noted as [`Self::cutover_xa_hold`] reports
    /// it. A job's runner looks at every source of a merge before it cuts
    /// the first one over.
    #[must_use]
    pub fn xa_holds_cutover(&self, unit: UnitId, job: u64) -> Option<Vec<u8>> {
        let xid = self.xa_in_span(unit, job);
        self.shards().note_xa(unit, job, xid.as_deref());
        xid
    }

    /// The XID of a prepared XA branch that wrote or exclusively locked a
    /// row of the span `unit` is moving for `job`, if one is listed here
    /// or recorded in this node's store (SE2195).
    fn xa_in_span(&self, unit: UnitId, job: u64) -> Option<Vec<u8>> {
        let s = self.shards().building(unit)?;
        if s.spec.job != job || s.phase != Phase::Building {
            return None;
        }
        self.txn_shared()
            .xa_holding(self, &|k| s.spec.in_span(s.shard, k))
    }

    /// When `job`'s cutover of `unit` was last refused because a prepared
    /// XA branch holds rows of the span (SE2195): that branch's XID and
    /// how long the cutover has been held back. `None` once a look found
    /// no such branch. The job's runner gives the job up past
    /// [`XA_CUTOVER_WAIT`].
    #[must_use]
    pub fn cutover_xa_hold(&self, unit: UnitId, job: u64) -> Option<(Vec<u8>, Duration)> {
        self.shards().xa_hold(unit, job)
    }

    /// Whether `unit`'s cutover was proposed here and hasn't applied.
    #[must_use]
    pub fn cutover_pending(&self, unit: UnitId) -> bool {
        self.shards().is_fenced(unit)
    }

    /// Lifts the fence of a cutover whose entry was lost (its ticket
    /// failed): writes into the span flow again.
    pub fn lift_cutover_fence(&self, unit: UnitId) {
        self.shards().lift(unit);
    }

    /// Calls `f` with every unit born here at a cutover (after its keys and
    /// bookkeeping are in the store), including those born before the
    /// call.
    pub fn on_unit_born(&self, f: &BornListener) {
        self.shards().on_born(f);
    }

    /// The next slice of `unit`'s split span to copy, starting at `after`
    /// (inclusive; empty for the start), holding about `max_bytes` of
    /// stored entries: `(from, to)`, or `None` once the span is done.
    ///
    /// # Errors
    /// `unit` isn't building a split, or the store failed.
    pub fn next_split_chunk(
        &self,
        unit: UnitId,
        after: &[u8],
        max_bytes: usize,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let s = self
            .shards()
            .source(unit)
            .ok_or_else(|| not_building(unit))?;
        for r in s.spec.span_ranges(s.shard) {
            let end = r.end.clone().unwrap_or_default();
            if !after.is_empty() && after >= end.as_slice() {
                continue;
            }
            let from = if after > r.start.as_slice() {
                after.to_vec()
            } else {
                r.start.clone()
            };
            let mut it = self.store().iter(
                Cf::Data,
                IterOpts {
                    lower: Some(from.clone()),
                    upper: r.end.clone(),
                    ..IterOpts::default()
                },
            );
            it.seek(&from);
            let mut bytes = 0usize;
            while it.valid() {
                if bytes >= max_bytes {
                    let to = it.key().to_vec();
                    return Ok(Some((from, to)));
                }
                bytes += it.key().len() + it.value().len();
                it.next();
            }
            it.status()?.expect_ready()?;
            return Ok(Some((from, end)));
        }
        Ok(None)
    }
}

/// 39470: a prepared XA branch holds rows of the span (SE2195).
fn xa_holds(unit: UnitId, xid: &[u8]) -> SprigError {
    SprigError::new(
        SprigCode::ShardBusy,
        format!(
            "unit {}: a prepared XA transaction (XID {}) holds rows the cutover would move; it \
             waits for its XA COMMIT or XA ROLLBACK",
            unit.0,
            xid_text(xid)
        ),
    )
}

/// An XID for a message: as text when it is printable, else in hex.
#[must_use]
pub fn xid_text(xid: &[u8]) -> String {
    if !xid.is_empty() && xid.iter().all(|b| b.is_ascii_graphic() || *b == b' ') {
        format!("'{}'", String::from_utf8_lossy(xid))
    } else {
        let mut s = String::from("0x");
        for b in xid {
            use std::fmt::Write as _;
            let _ = write!(s, "{b:02x}");
        }
        s
    }
}

fn not_building(unit: UnitId) -> SprigError {
    SprigError::new(
        SprigCode::SplitNotAllowed,
        format!("unit {} has no split building here", unit.0),
    )
}

/// The refusal for a write into a retired span: retryable, naming where
/// the span's keys went.
fn moved(s: &SourceState) -> SprigError {
    if s.spec.is_reference() {
        return SprigError::new(
            SprigCode::ShardMoved,
            format!(
                "table {} of tenant {} moved {} its reference unit (job {}); retry",
                s.spec.objects.first().copied().unwrap_or(0),
                s.spec.tenant,
                if s.spec.mode() == JobMode::Join {
                    "into"
                } else {
                    "out of"
                },
                s.spec.job
            ),
        );
    }
    let targets: Vec<String> = s
        .spec
        .targets
        .iter()
        .map(|t| format!("{}@{:#018x}", t.shard, t.lo))
        .collect();
    SprigError::new(
        SprigCode::ShardMoved,
        format!(
            "shard {} of tenant {} was split (job {}) into shards {}; retry",
            s.shard,
            s.spec.tenant,
            s.spec.job,
            targets.join(",")
        ),
    )
}

/// A commit's timestamp, from its payload: the version of its first
/// versioned data write (a commit writes all its versions at its
/// timestamp). `None` when it writes none (SE2362).
fn commit_ts(payload: &[u8]) -> Option<u64> {
    let k = crate::log::payload::find_put(payload, Cf::Data, |k| !keys::is_unversioned(k))?;
    keys::split_version(k).map(|(_, ts)| ts.0)
}

/// Whether a payload writes into `s`'s span.
/// Whether a payload finishes a commit across units on `unit` (it deletes
/// one of the unit's prepare records): it may write the span while a
/// cutover waits for exactly that.
fn finishes_prepare(unit: UnitId, payload: &[u8]) -> bool {
    let mut b = StoreBatch::new();
    if crate::log::payload::decode_into(payload, &mut b).is_err() {
        return false;
    }
    let tp = keys::unit_meta_key(unit.0, crate::txn::CROSS_PREPARE);
    b.ops()
        .iter()
        .any(|o| matches!(o, BatchOp::Delete { cf: Cf::Data, key } if key.starts_with(&tp)))
}

/// Whether a later job state of the same unit naming one of `s`'s
/// objects decides those keys instead (SE2560): a reference table moved
/// out and back again, whose older retired state would refuse it.
fn superseded(s: &SourceState, all: &[Arc<SourceState>]) -> bool {
    !s.spec.objects.is_empty()
        && all.iter().any(|x| {
            job_time(x.spec.job) > job_time(s.spec.job)
                && x.spec.is_reference()
                && x.spec.objects.iter().any(|o| s.spec.objects.contains(o))
        })
}

/// The states of a unit that decide its keys' admission: not a
/// reference job's target (it takes the table's keys) and not superseded.
fn deciding(all: &[Arc<SourceState>]) -> impl Iterator<Item = &Arc<SourceState>> {
    all.iter().filter(|s| !s.receives() && !superseded(s, all))
}

/// A write into the span of a reference job building on its source
/// (SE2560): its rows are being copied to the other unit.
fn frozen(s: &SourceState) -> SprigError {
    SprigError::new(
        SprigCode::ShardMoved,
        format!(
            "table {} of tenant {} is moving {} its reference unit (job {}); retry",
            s.spec.objects.first().copied().unwrap_or(0),
            s.spec.tenant,
            if s.spec.mode() == JobMode::Join {
                "into"
            } else {
                "out of"
            },
            s.spec.job
        ),
    )
}

/// Whether a payload of `unit` writes into `s`'s span: directly, or by a
/// prepare record (a commit across units) whose writes land there when it
/// finishes.
fn writes_span(s: &SourceState, unit: UnitId, payload: &[u8]) -> bool {
    let mut b = StoreBatch::new();
    if crate::log::payload::decode_into(payload, &mut b).is_err() {
        return false;
    }
    let tp = keys::unit_meta_key(unit.0, crate::txn::CROSS_PREPARE);
    b.ops().iter().any(|o| match o {
        BatchOp::Put {
            cf: Cf::Data,
            key,
            value,
        } if key.starts_with(&tp) => crate::txn::prepared_write_keys(value)
            .iter()
            .any(|k| s.spec.in_span(s.shard, k)),
        BatchOp::Put {
            cf: Cf::Data, key, ..
        }
        | BatchOp::Delete { cf: Cf::Data, key } => s.spec.in_span(s.shard, key),
        BatchOp::DeleteRange {
            cf: Cf::Data,
            start,
            end,
        } => s.spec.span_ranges(s.shard).iter().any(|r| {
            r.end.as_deref().is_none_or(|e| start.as_slice() < e)
                && end.as_slice() > r.start.as_slice()
        }),
        _ => false,
    })
}

#[cfg(test)]
mod tests;
