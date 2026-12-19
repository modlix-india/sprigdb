//! Restore to a moment: the newest backup at or before `T`, then the
//! archived log entries up to `T`.
//!
//! The state is rebuilt in a scratch engine of its own (a directory under
//! the work directory), never in place: the backup's chunks are ingested
//! there in the stream form, then archived entries are applied in index
//! order through the scratch engine's state machine, exactly as the live
//! engine applied them, up to the first entry whose commit timestamp is
//! above `T`. A prefix of a unit's log is always a state the unit was in,
//! so the result is the unit as it stood after its last commit at or
//! before `T`.
//!
//! **Into another tenant** ([`restore_into`]): keys are moved to the
//! target tenant id as they're read. Then, in one of two ways:
//! - the target holds nothing on the engine (no keys, no log): the scratch
//!   unit is exported as files and ingested in one step (on RocksDB, one
//!   atomic SST ingest), with the tenant's stream and change-log files;
//! - the target already exists (a tenant just created for the restore,
//!   whose catalog bootstrap wrote into it; `replace` must be set): the
//!   rebuilt keys go through the target unit's own commit log, as entries
//!   of raw store writes: the first removes the target's data range, the
//!   rest put each key's newest version as rebuilt, at the restore's own
//!   timestamp ([`Restamp`], SE2152). The unit's log and applied index stay
//!   its own. Stream files are not carried this way.
//!
//! A marker file names the target while either runs; after a crash,
//! [`recover`] empties the half-restored target before anything else uses
//! it (a retried restore then finishes).
//!
//! **A check** ([`verify`]): the same rebuild under the tenant's own id,
//! returning the restored span checksum, for scheduled restore tests and
//! the gates.
//!
//! **One cut for every unit (SE2080).** A tenant's units (its own, its
//! shard units, its partition groups) are each replayed to the same commit
//! timestamp: the moment asked, or for the newest state the lowest
//! timestamp every unit's archive is complete through (each archive head
//! says it: [`crate::archive`]). A moment some unit's archive isn't complete
//! through yet is refused: as retryable (39470) on the engine holding the
//! tenant, whose units' closed timestamps are asked for and archived
//! within `close_after`; as invalid for a tenant not on the engine, whose
//! archive won't grow. Units whose head doesn't say (written before
//! SE2080) are left out of the cut there and replay to their archive's end.

use std::io::{Read, Write as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys::{self, Ts};
use sprig_engine::log::{LogEntry, Payload, SyncMode};
use sprig_engine::snapshot::SpanChecksum;
use sprig_engine::store::{Cf, StoreBatch, WalMode};
use sprig_engine::{Engine, EngineConfig, StoreKind, UnitId};

use crate::archive::{decode_segment, segments};
use crate::backup::{BackupManifest, UnitBackup, list};
use crate::crypt::DataKey;
use crate::payload::{Rekey, rekey_payload};
use crate::target::BackupTarget;
use crate::{chunk_name, now_ms};

const MAGIC: &[u8; 8] = b"SPRIGUS1";
const END: u32 = u32::MAX;

fn err(m: impl Into<String>) -> SprigError {
    SprigError::internal(format!("restore: {}", m.into()))
}

fn invalid(m: impl Into<String>) -> SprigError {
    SprigError::new(
        SprigCode::AdminRequestInvalid,
        format!("restore: {}", m.into()),
    )
}

/// What a restore did.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RestoreReport {
    /// The tenant restored from.
    pub tenant: u64,
    /// The tenant restored into.
    pub into: u64,
    /// The moment asked for, ms since the epoch (`None`: the newest state
    /// the archive holds).
    pub to_ms: Option<u64>,
    /// The backup it started from (its `taken_ms`).
    pub backup: u64,
    /// The backup's log index.
    pub backup_index: u64,
    /// Archived entries applied after the backup.
    pub replayed: u64,
    /// The log index the restored state stands at.
    pub index: u64,
    /// The commit timestamp of the last change in it (physical ms in the
    /// high 48 bits).
    pub ts: u64,
    /// Whether the archive reached past `to_ms` (an entry after it was
    /// seen). `false`: the archive ends earlier, so the state is the
    /// newest one archived; changes after that weren't archived yet.
    pub reached: bool,
    /// Span checksum of the restored data: entries.
    pub entries: u64,
    /// ... bytes.
    pub bytes: u64,
    /// ... CRC-32.
    pub crc: u32,
    /// Milliseconds it took.
    pub took_ms: u64,
    /// How the target was written: `ingest` (one step, into a target that
    /// held nothing) or `log` (through the target's commit log, replacing
    /// what it held).
    #[serde(default)]
    pub mode: String,
    /// Every unit restored (renumbered for `into`): its own, its shard units
    /// and its partition groups (SE1676), each replayed to the same commit
    /// timestamp; a commit across units comes back whole (SE1940).
    #[serde(default)]
    pub units: Vec<u64>,
    /// The commit timestamp every unit was restored to (SE2080): the moment
    /// asked, or for the newest state the lowest one every unit's archive
    /// is complete through. `None`: some unit's archive didn't say (written
    /// before SE2080, of a tenant not on this engine), so each unit went to
    /// its archive's end as before.
    #[serde(default)]
    pub cut: Option<u64>,
}

/// The newest backup of `tenant` whose state is at or before `to_ts`.
///
/// # Errors
/// None qualifies, or the storage failed.
pub fn choose(
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    to_ts: u64,
) -> Result<BackupManifest> {
    choose_in(list(target, key, tenant)?, target, tenant, to_ts)
}

/// [`choose`] among `all` (oldest first).
fn choose_in(
    all: Vec<BackupManifest>,
    target: &dyn BackupTarget,
    tenant: u64,
    to_ts: u64,
) -> Result<BackupManifest> {
    if all.is_empty() {
        return Err(invalid(format!(
            "tenant {tenant} has no backups in {}",
            target.describe()
        )));
    }
    all.into_iter()
        .rev()
        .find(|m| m.ts <= to_ts)
        .ok_or_else(|| {
            invalid(format!(
                "tenant {tenant} has no backup at or before that moment"
            ))
        })
}

/// Builds the stream form of a backed-up unit, moving keys to `rekey`'s
/// tenant, and checking every chunk's name and the stream's checksum.
struct Assembly<'a> {
    target: &'a dyn BackupTarget,
    key: &'a DataKey,
    tenant: u64,
    unit: &'a UnitBackup,
    rekey: Option<&'a Rekey>,
    /// A parts section to end the stream with (a scratch engine running
    /// the parts, SE1679); `None`: an empty one.
    parts: Option<&'a [u8]>,
    next: usize,
    out: Vec<u8>,
    pos: usize,
    entries: u64,
    crc_in: flate2::Crc,
    crc_out: flate2::Crc,
    done: bool,
}

fn len32(n: usize) -> [u8; 4] {
    u32::try_from(n).unwrap_or(u32::MAX).to_be_bytes()
}

impl Assembly<'_> {
    fn fill(&mut self) -> Result<()> {
        self.out.clear();
        self.pos = 0;
        if self.next == 0 && self.entries == 0 && !self.done && self.crc_in.amount() == 0 {
            self.out.extend_from_slice(MAGIC);
        }
        let Some(name) = self.unit.chunks.get(self.next) else {
            if !self.done {
                if self.entries != self.unit.entries || self.crc_in.sum() != self.unit.crc {
                    return Err(err(format!(
                        "the backup of unit {} doesn't add up: {} entries (expected {})",
                        self.unit.unit, self.entries, self.unit.entries
                    )));
                }
                self.out.extend_from_slice(&END.to_be_bytes());
                self.out.extend_from_slice(&self.entries.to_be_bytes());
                self.out
                    .extend_from_slice(&self.crc_out.sum().to_be_bytes());
                match self.parts {
                    Some(p) if !p.is_empty() => self.out.extend_from_slice(p),
                    // No parts here: they are carried separately.
                    _ => self.out.extend_from_slice(&END.to_be_bytes()),
                }
                self.done = true;
            }
            return Ok(());
        };
        self.next += 1;
        let plain = fetch_chunk(self.target, self.key, self.tenant, name)?;
        let mut at = 0usize;
        while at < plain.len() {
            let h = |i: usize| -> Result<usize> {
                plain
                    .get(i..i + 4)
                    .and_then(|b| b.try_into().ok())
                    .map(|b: [u8; 4]| u32::from_be_bytes(b) as usize)
                    .ok_or_else(|| err(format!("chunk {name} is malformed")))
            };
            let kl = h(at)?;
            let vl = h(at + 4 + kl)?;
            let end = at + 8 + kl + vl;
            if end > plain.len() {
                return Err(err(format!("chunk {name} is malformed")));
            }
            let frame = &plain[at..end];
            self.crc_in.update(frame);
            self.entries += 1;
            match self.rekey {
                None => {
                    self.crc_out.update(frame);
                    self.out.extend_from_slice(frame);
                }
                Some(rk) => {
                    let old = &frame[4..4 + kl];
                    let moved = rk.key(old);
                    let start = self.out.len();
                    self.out.extend_from_slice(&len32(moved.len()));
                    self.out.extend_from_slice(&moved);
                    match rk.value(old, &frame[8 + kl..]) {
                        Some(nv) => {
                            self.out.extend_from_slice(&len32(nv.len()));
                            self.out.extend_from_slice(&nv);
                        }
                        None => self.out.extend_from_slice(&frame[4 + kl..]),
                    }
                    let (_, new) = self.out.split_at(start);
                    self.crc_out.update(new);
                }
            }
            at = end;
        }
        Ok(())
    }
}

impl Read for Assembly<'_> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        while self.pos >= self.out.len() {
            if self.done {
                return Ok(0);
            }
            self.fill()
                .map_err(|e| std::io::Error::other(e.to_string()))?;
        }
        let n = b.len().min(self.out.len() - self.pos);
        b[..n].copy_from_slice(&self.out[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// Fetches and opens a chunk, checking it is the content its name says.
fn fetch_chunk(
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    name: &str,
) -> Result<Vec<u8>> {
    let obj = chunk_name(tenant, name);
    let sealed = target
        .get(&obj)?
        .ok_or_else(|| err(format!("chunk {obj} is missing from the backup storage")))?;
    let plain = key.open(&obj, &sealed)?;
    if key.chunk_name(&plain) != name {
        return Err(err(format!("chunk {obj} doesn't hold what its name says")));
    }
    Ok(plain)
}

/// A rebuilt unit in a scratch engine.
pub struct Rebuilt {
    /// The scratch engine (closed when dropped).
    pub engine: Engine,
    /// The unit in it.
    pub unit: UnitId,
    /// The parts section of the backup (`(name ...)* END`).
    pub parts: Vec<u8>,
    /// The report so far (checksum filled in).
    pub report: RestoreReport,
    /// Every rebuilt unit (renumbered) with its parts section, the
    /// tenant's own first.
    pub units: Vec<(UnitId, Vec<u8>)>,
    /// Whether the parts are the scratch engine's, rebuilt to the moment
    /// and already the target tenant's (SE1679); else the backup's, still
    /// the source tenant's.
    pub moved: bool,
    /// What keeps the scratch engine's parts running.
    pub keep: Option<Box<dyn std::any::Any + Send>>,
}

impl std::fmt::Debug for Rebuilt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rebuilt")
            .field("report", &self.report)
            .finish_non_exhaustive()
    }
}

/// Sets up a scratch engine's parts (the stream log), so a rebuild applies
/// archived stream appends as the live engine did (SE1679): returns what
/// must stay alive while the scratch engine is used.
pub type ScratchSetup =
    std::sync::Arc<dyn Fn(&Engine, &Path) -> Result<Box<dyn std::any::Any + Send>> + Send + Sync>;

static SCRATCH_SETUP: std::sync::OnceLock<ScratchSetup> = std::sync::OnceLock::new();

/// Sets the scratch engines' parts setup (the gateway, at start).
pub fn set_scratch_setup(f: ScratchSetup) {
    let _ = SCRATCH_SETUP.set(f);
}

static BEFORE_WRITE: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>> = std::sync::OnceLock::new();

/// A test hook (the kill -9 tests, SE1941): called once a restore's rebuild
/// is done, just before it marks and writes its target, so a test can stop
/// the process inside the write on any machine. Set once per process.
pub fn set_before_write(f: Box<dyn Fn() + Send + Sync>) {
    let _ = BEFORE_WRITE.set(f);
}

/// What a restore waits for once its target is marked, before its first
/// write (SE2713): the gateway refuses the target tenant's open sessions on
/// this node at once (not at the restore guard's next look) and waits until
/// none of them runs a statement. Called with the target tenant's id; an
/// error stops the restore before it writes (its mark is removed).
pub type Quiesce = std::sync::Arc<dyn Fn(u64) -> Result<()> + Send + Sync>;

static QUIESCE: std::sync::OnceLock<Quiesce> = std::sync::OnceLock::new();

/// Sets what restores wait for before their first write (the gateway, once
/// per process).
pub fn set_quiesce(f: Quiesce) {
    let _ = QUIESCE.set(f);
}

/// The scratch engine's settings. Its files are sealed with `keyring`
/// (the live engine's, so the SST files it exports ingest there, SE2023), or
/// with a keyring that lives only in memory (SE2028); plaintext only when
/// encryption is off.
fn scratch_cfg(
    dir: &Path,
    store: StoreKind,
    keyring: Option<std::sync::Arc<sprig_engine::crypt::Keyring>>,
) -> EngineConfig {
    let mut c = EngineConfig::new(dir);
    c.store = store;
    c.encryption = match keyring.or_else(sprig_engine::crypt::ephemeral_keyring) {
        Some(k) => sprig_engine::crypt::Choice::With(k),
        None => sprig_engine::crypt::Choice::Off,
    };
    c.checkpoint_interval = std::time::Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.budget.engine_mb = 256;
    c
}

/// The commit timestamp bound of a moment in ms: every commit in that
/// millisecond is included.
#[must_use]
pub fn ts_of_ms(ms: u64) -> u64 {
    Ts::from_parts(ms, u16::MAX).0
}

/// Rebuilds every unit of `tenant` as of `to_ms` (the newest state every
/// unit's archive holds when `None`: one cut, SE2080) in a scratch engine
/// at `dir`, renumbered for tenant `into` (SE1676): its own unit, its shard
/// units and its partition groups, each from the backup's export of it
/// (or, for a unit born after the backup, from nothing) and its own
/// archive up to the cut. Units are rebuilt in id order, so a split's
/// source applies its cutover (which gives birth to the targets) before a
/// target's own entries; a commit across units comes back whole (SE1940).
/// `live`: the engine holding `tenant`, when it is on this node (its
/// units' archives still grow: a moment they don't hold yet is refused as
/// retryable).
///
/// # Errors
/// No backup qualifies, a unit's archive isn't complete through the moment
/// (SE2081), the storage failed, a chunk or segment is damaged, or the
/// archive skips entries.
#[allow(clippy::too_many_arguments)] // the source, the moment, the scratch place and its keys
pub fn rebuild(
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    into: u64,
    to_ms: Option<u64>,
    store: StoreKind,
    dir: &Path,
    keyring: Option<std::sync::Arc<sprig_engine::crypt::Keyring>>,
    live: Option<&Engine>,
) -> Result<Rebuilt> {
    let started = Instant::now();
    let all = list(target, key, tenant)?;
    if all.is_empty() {
        return Err(choose_in(all, target, tenant, 0)
            .err()
            .unwrap_or_else(|| err("no backups")));
    }
    let plan = plan_cut(target, key, tenant, to_ms, &all, live)?;
    let bound = plan.bound;
    let m = choose_in(all, target, tenant, bound)?;
    let own = Engine::unit_of_tenant(tenant).0;
    if !m.units.iter().any(|u| u.unit == own) {
        return Err(err(format!("backup {} has no unit {own}", m.taken_ms)));
    }
    // The backup's units, and units born after it (archived only).
    let mut order: Vec<u64> = m.units.iter().map(|u| u.unit).collect();
    for u in crate::archive::archived_units(target, tenant)? {
        if !order.contains(&u) && crate::units::renumber(u, tenant, tenant).is_ok() {
            order.push(u);
        }
    }
    order.sort_unstable();
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).map_err(|e| err(format!("create {}: {e}", dir.display())))?;
    let engine = Engine::open(scratch_cfg(dir, store, keyring))?;
    let keep = SCRATCH_SETUP.get().map(|f| f(&engine, dir)).transpose()?;
    let moved = engine.has_snapshot_parts();
    let mut units = Vec::with_capacity(order.len());
    let mut report = RestoreReport {
        tenant,
        into,
        to_ms,
        backup: m.taken_ms,
        backup_index: 0,
        replayed: 0,
        index: 0,
        ts: 0,
        reached: false,
        entries: 0,
        bytes: 0,
        crc: 0,
        took_ms: 0,
        mode: String::new(),
        units: Vec::new(),
        cut: plan.cut,
    };
    // Every unit's base goes in before any replay: replayed entries are
    // applied without a commit log, and a stream log taking in a later
    // unit's base refuses to flush past what that log made durable.
    let mut bases = Vec::with_capacity(order.len());
    for u in order {
        let nu = crate::units::renumber(u, tenant, into)?;
        // A unit listed at index 0 holds nothing of its own log: a split's
        // target its node knew before its own cutover gave birth to it (a
        // Raft group can start ahead of the source's cutover on a replica,
        // or for a job aborted after). Restored as born after the backup
        // (SE2078): its keys, if any, are in its source's export (a source
        // that builds carries its targets' spans) or come with the replay.
        let ub = m
            .units
            .iter()
            .find(|b| b.unit == u)
            .filter(|b| b.index > 0 || b.unit == own);
        let base = ingest_base(&engine, target, key, tenant, into, ub, u, nu, moved)?;
        bases.push((u, nu, ub.is_none(), base));
    }
    for (u, nu, born, base) in bases {
        let r = replay_unit(
            &engine, target, key, tenant, into, base, born, u, nu, to_ms, bound, moved,
        )?;
        if u == own {
            report.backup_index = r.backup_index;
            report.index = r.index;
            report.ts = r.ts;
            report.reached = r.reached;
        }
        report.replayed += r.replayed;
        report.units.push(nu);
        units.push((UnitId(nu), r.parts));
    }
    finish_cross(&engine, &units, bound)?;
    let into_unit = Engine::unit_of_tenant(into);
    let sum: SpanChecksum = engine.unit_checksum(into_unit)?;
    report.entries = sum.entries;
    report.bytes = sum.bytes;
    report.crc = sum.crc;
    report.took_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let parts = units
        .iter()
        .find(|(u, _)| *u == into_unit)
        .map(|(_, p)| p.clone())
        .unwrap_or_default();
    Ok(Rebuilt {
        report,
        engine,
        unit: into_unit,
        parts,
        units,
        moved,
        keep,
    })
}

/// How far every unit of a restore replays (SE2080).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cut {
    /// The commit timestamp each unit replays to (`u64::MAX`: its archive's
    /// end).
    bound: u64,
    /// The single cut, when every unit's archive said how far it is
    /// complete.
    cut: Option<u64>,
}

/// What a unit's archive is complete through, by unit, for the cut.
#[derive(Debug, Default)]
struct Completes {
    /// Units whose archive head says it (`u64::MAX`: every timestamp).
    known: Vec<(u64, u64)>,
    /// Units whose head doesn't say, held by the live engine (their closed
    /// timestamps can still be archived).
    unknown_held: Vec<u64>,
    /// Units whose head doesn't say and that the engine doesn't hold.
    unknown_away: Vec<u64>,
}

/// Reads every unit's archive head of `tenant`: its archived units, the
/// newest backup's, and those `live` holds (SE2080).
fn completes(
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    all: &[BackupManifest],
    live: Option<&Engine>,
) -> Result<Completes> {
    let held: std::collections::HashSet<u64> = live
        .map(|e| e.units().into_iter().map(|(u, _)| u.0).collect())
        .unwrap_or_default();
    let mut units = crate::archive::archived_units(target, tenant)?;
    if let Some(m) = all.last() {
        units.extend(m.units.iter().map(|u| u.unit));
    }
    if let Some(e) = live {
        units.extend(
            crate::units::units_of(e, tenant)
                .into_iter()
                .map(|u| u.0)
                .filter(|u| held.contains(u)),
        );
    }
    units.sort_unstable();
    units.dedup();
    let mut out = Completes::default();
    for u in units {
        match crate::archive::head_with(target, key, UnitId(u))?.and_then(|(_, c)| c) {
            Some(c) => out.known.push((u, c)),
            None if held.contains(&u) => out.unknown_held.push(u),
            None => out.unknown_away.push(u),
        }
    }
    Ok(out)
}

/// The cut a restore of `tenant` as of `to_ms` replays every unit to
/// (SE2080), or the refusal when a unit's archive isn't complete through
/// it (SE2081): retryable when `live` holds the tenant.
fn plan_cut(
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    to_ms: Option<u64>,
    all: &[BackupManifest],
    live: Option<&Engine>,
) -> Result<Cut> {
    let c = completes(target, key, tenant, all, live)?;
    let own = Engine::unit_of_tenant(tenant);
    let growing = live.is_some_and(|e| e.units().iter().any(|(u, _)| *u == own));
    let all_known = c.unknown_held.is_empty() && c.unknown_away.is_empty();
    if growing && !c.unknown_held.is_empty() {
        return Err(busy(&format!(
            "tenant {tenant}'s units {:?} have no closed timestamp in their archive yet, so it \
             doesn't say how far they are complete; they were asked for one, which their leaders \
             archive within the backup's close-after time (30 s by default)",
            c.unknown_held
        )));
    }
    let lowest = c.known.iter().min_by_key(|(_, t)| *t).copied();
    let Some(ms) = to_ms else {
        // The newest state: the lowest complete-through over the units.
        let Some((u, low)) = lowest.filter(|(_, t)| *t != u64::MAX) else {
            return Ok(Cut {
                bound: u64::MAX,
                cut: None,
            });
        };
        let newest = all.last().map_or(0, |m| m.ts);
        if growing && newest > low {
            return Err(busy(&format!(
                "unit {u} of tenant {tenant} is archived complete through {} only, before the \
             tenant's newest backup ({}); its leader archives the closed timestamp it was \
             asked for within the backup's close-after time (30 s by default)",
                when(low),
                when(newest)
            )));
        }
        tracing::info!(
            tenant,
            cut = low,
            unit = u,
            "restore: the newest state every unit's archive holds"
        );
        return Ok(Cut {
            bound: low,
            cut: all_known.then_some(low),
        });
    };
    let bound = ts_of_ms(ms);
    if let Some((u, low)) = lowest.filter(|(_, t)| *t < bound) {
        let msg = format!(
            "unit {u} of tenant {tenant} is archived complete through {} only, before the moment \
             asked ({})",
            when(low),
            when(bound)
        );
        return Err(if growing {
            busy(&format!(
                "{msg}; its leader archives the closed timestamp it was asked for within the \
             backup's close-after time (30 s by default), or choose a moment at or before {}",
                when(low)
            ))
        } else {
            invalid(format!(
                "{msg}, and the tenant isn't on this engine, so its archive won't grow: choose a \
             moment at or before {}",
                when(low)
            ))
        });
    }
    Ok(Cut {
        bound,
        cut: all_known.then_some(bound),
    })
}

/// A refusal that a retry soon passes (39470, SE2081).
fn busy(m: &str) -> SprigError {
    let m = format!("restore: {m}; retry");
    tracing::info!("{m}");
    SprigError::new(SprigCode::ShardBusy, m)
}

/// A commit timestamp for people: its UTC time to the millisecond, and the
/// timestamp itself (milliseconds since the epoch, then the logical count).
fn when(ts: u64) -> String {
    let stamp = Ts(ts);
    let ms = stamp.physical_ms();
    let days = i64::try_from(ms / 86_400_000).unwrap_or(0);
    let rem = ms % 86_400_000;
    // Days since 1970-01-01 to a civil date (H. Hinnant's algorithm).
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let doe = shifted.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{:03} UTC (commit timestamp {stamp})",
        rem / 3_600_000,
        rem / 60_000 % 60,
        rem / 1000 % 60,
        rem % 1000
    )
}

/// Finishes the commits across units the replay left half-done (SE1940,
/// SE2199). The replay leaves every participant's share to this step
/// unless its finishing entry carried versioned writes at or below
/// `bound`: it applies every prepare record, never a finishing entry
/// without a timestamp of its own, and never a transaction record's
/// deletion. So each prepare record left in a rebuilt unit is decided by
/// its anchor's rebuilt record, as at a restart: applied at its commit
/// timestamp when that says committed at or below `bound`; dropped when it
/// says committed above `bound` (the commit point was in the backup, or a
/// late part of the anchor's log, but the moment is before it), aborted,
/// pending, or isn't there (the commit point isn't at or before the
/// moment). Every share of a commit across units is decided by the same
/// record, so the commit comes back on every unit or on none. The records
/// left go too: the restored tenant starts with no commit across units
/// under way.
///
/// # Errors
/// The store failed, a record doesn't decode, or applying failed.
fn finish_cross(engine: &Engine, units: &[(UnitId, Vec<u8>)], bound: u64) -> Result<()> {
    // Every unit's prepare records are decided before any record goes.
    let mut all = Vec::with_capacity(units.len());
    for (u, _) in units {
        let fixes = sprig_engine::txn::finish_prepared(engine.store().as_ref(), u.0)?;
        all.push((*u, fixes));
    }
    let mut counts = Vec::with_capacity(all.len());
    for (u, fixes) in all {
        let mut index = engine.last_applied_of(u);
        let mut entries = Vec::with_capacity(fixes.len());
        let (mut applied, mut dropped, mut later) = (0u64, 0u64, 0u64);
        for (payload, at) in fixes {
            let payload = match at {
                Some(cts) if cts <= bound => {
                    applied += 1;
                    payload
                }
                Some(_) => {
                    // Committed after the moment: its delete alone.
                    later += 1;
                    let mut b = StoreBatch::new();
                    sprig_engine::log::payload::decode_into(&payload, &mut b)?;
                    let mut p = Payload::with_capacity(64);
                    for o in b.ops() {
                        if let sprig_engine::store::BatchOp::Delete { cf, key } = o {
                            p.delete(*cf, key);
                        }
                    }
                    p.into_bytes()
                }
                None => {
                    dropped += 1;
                    payload
                }
            };
            index += 1;
            entries.push(LogEntry::new(1, index, payload));
        }
        if !entries.is_empty() {
            engine.state_machine().apply(u, &entries)?;
        }
        counts.push((u, index, applied, dropped, later));
    }
    // The records go once every share is applied: a share applied above
    // can put an XA record (an `XA PREPARE` across units puts its share
    // record through one, SE2331), and listed before it, that record
    // stayed in the restored tenant (SE2430).
    for (u, index, applied, dropped, later) in counts {
        let mut records = sprig_engine::txn::transaction_records(engine.store().as_ref(), u.0)?;
        // An XA branch prepared before the moment and still open at it is
        // restored as rolled back (SE2354): its prepare record goes, with
        // the writes it held back. Its outcome is its resource manager's,
        // and a restored copy is another database the manager never sees;
        // whether the record came back depended on the entries after it.
        let xa = xa_records(engine, u)?;
        if !xa.is_empty() {
            tracing::info!(
                unit = u.0,
                branches = xa.len(),
                "restore: XA branches open at the moment are rolled back"
            );
        }
        records.extend(xa);
        if applied + dropped + later == 0 && records.is_empty() {
            continue;
        }
        if !records.is_empty() {
            let mut p = Payload::with_capacity(records.iter().map(Vec::len).sum::<usize>() + 16);
            for k in &records {
                p.delete(Cf::Data, k);
            }
            engine
                .state_machine()
                .apply(u, &[LogEntry::new(1, index + 1, p.into_bytes())])?;
        }
        tracing::info!(
            unit = u.0,
            applied,
            dropped,
            later,
            records = records.len(),
            "restore: commits across units finished at the moment"
        );
    }
    Ok(())
}

/// The keys of the XA prepare records (`xa:`, and a share's `xs:`) left in
/// rebuilt unit `u` (SE2354).
///
/// # Errors
/// The store failed.
fn xa_records(engine: &Engine, u: UnitId) -> Result<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    for field in [&b"xa:"[..], &b"xs:"[..]] {
        let r = keys::KeyRange::prefix(&keys::unit_meta_key(u.0, field));
        let store = engine.store();
        let mut it = store.iter(Cf::Data, sprig_engine::store::IterOpts::range(&r));
        it.seek(&r.start);
        while it.valid() {
            out.push(it.key().to_vec());
            it.next();
        }
        it.status()?.expect_ready()?;
    }
    Ok(out)
}

/// What rebuilding one unit gave.
struct UnitReplay {
    backup_index: u64,
    index: u64,
    ts: u64,
    reached: bool,
    replayed: u64,
    parts: Vec<u8>,
}

/// Where a unit's replay starts in the scratch engine.
struct UnitBase {
    index: u64,
    ts: u64,
    parts: Vec<u8>,
}

/// Takes the backup's export of unit `u` of `tenant` (`ub`; none for a
/// unit born after the backup) into `engine` as unit `nu` of `into`.
#[allow(clippy::too_many_arguments)]
fn ingest_base(
    engine: &Engine,
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    into: u64,
    ub: Option<&UnitBackup>,
    u: u64,
    nu: u64,
    live_parts: bool,
) -> Result<UnitBase> {
    let rekey = Rekey::for_unit(tenant, into, u, nu);
    let into_unit = UnitId(nu);
    let mut parts = Vec::new();
    if let Some(ub) = ub {
        for p in &ub.parts {
            parts.extend_from_slice(&fetch_chunk(target, key, tenant, p)?);
        }
    }
    // A scratch engine running the parts takes them in (moved to the
    // target tenant) and applies archived appends to them (SE1679).
    let ingest_parts = if live_parts {
        Some(engine.retenant_known_parts(&parts, tenant, into)?)
    } else {
        None
    };
    let (start_index, start_ts) = match ub {
        Some(ub) => {
            let mut asm = Assembly {
                target,
                key,
                tenant,
                unit: ub,
                rekey: rekey.as_ref(),
                parts: ingest_parts.as_deref(),
                next: 0,
                out: Vec::new(),
                pos: 0,
                entries: 0,
                crc_in: flate2::Crc::new(),
                crc_out: flate2::Crc::new(),
                done: false,
            };
            let index = engine.ingest_unit_from(
                into_unit,
                &mut std::io::BufReader::with_capacity(1 << 20, &mut asm),
            )?;
            if index != ub.index {
                return Err(err(format!(
                    "the backup's unit {u} stands at index {index}, its manifest says {}",
                    ub.index
                )));
            }
            (ub.index, ub.max_ts)
        }
        // Born after the backup: its log starts where its archive does.
        None => (0, 0),
    };
    Ok(UnitBase {
        index: start_index,
        ts: start_ts,
        parts,
    })
}

/// How far past the moment a replay looks for late parts of commits across
/// units (their outcome comes within the resolution time, SE402).
const LATE_PART_MS: u64 = 60_000;

/// Replays unit `u`'s archived entries up to `bound` onto its base in
/// `engine` (as unit `nu` of `into`). `born`: the unit came after the
/// backup.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn replay_unit(
    engine: &Engine,
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    into: u64,
    base: UnitBase,
    born: bool,
    u: u64,
    nu: u64,
    to_ms: Option<u64>,
    bound: u64,
    live_parts: bool,
) -> Result<UnitReplay> {
    let rekey = Rekey::for_unit(tenant, into, u, nu);
    let into_unit = UnitId(nu);
    let UnitBase {
        index: start_index,
        ts: start_ts,
        mut parts,
    } = base;
    // Replay. An entry without versioned writes (queue messages only) has
    // no commit timestamp of its own: it is held and applied with the next
    // versioned entry at or before the bound, and dropped if none follows
    // (so a moment never takes changes that may come after it).
    let mut need = start_index + 1;
    let mut applied_to = start_index;
    let mut last_ts = start_ts;
    let mut reached = false;
    // Past the first entry above the bound, until this: only late parts of
    // commits across units at or below it are applied (SE1940).
    let late_until = bound.saturating_add(ts_of_ms(LATE_PART_MS) - ts_of_ms(0));
    let mut gap: Option<u64> = None;
    let mut replayed = 0u64;
    let mut batch: Vec<LogEntry> = Vec::new();
    // Entries without a timestamp waiting for one, and whether each writes
    // a prepare record (those are applied even when the rest is dropped).
    let mut held: Vec<(LogEntry, bool)> = Vec::new();
    // What the moment left out of `held`, by kind (SE2352).
    let mut left_out = LeftOut::default();
    // Finishing entries without a timestamp left to the finish, kept for a
    // cutover of this unit after them (SE2430).
    let mut deferred: Vec<LogEntry> = Vec::new();
    let mut batch_bytes = 0usize;
    let flush = |batch: &mut Vec<LogEntry>, bytes: &mut usize| -> Result<()> {
        if !batch.is_empty() {
            engine.state_machine().apply(into_unit, batch)?;
            batch.clear();
            *bytes = 0;
        }
        Ok(())
    };
    let segs = segments(target, tenant, u)?;
    // A unit born after the backup (or listed in it at index 0, SE2078):
    // its log starts after its birth index, where the replay of its
    // source's cutover put it; else (born past the moment, or in no
    // replayed entry) at its first archived segment.
    if born {
        let birth = engine.state_machine().applied_index(into_unit)?;
        if birth > start_index {
            need = birth + 1;
            applied_to = birth;
        } else if let Some((first, _, _)) = segs.first() {
            need = *first;
            applied_to = first.saturating_sub(1);
        }
    }
    'segs: for (first, last, name) in segs {
        if last < need {
            continue;
        }
        if first > need {
            // The archive holds nothing for `need`, but later entries.
            gap = Some(need);
            break;
        }
        let sealed = target
            .get(&name)?
            .ok_or_else(|| err(format!("segment {name} vanished")))?;
        for a in decode_segment(u, &key.open(&name, &sealed)?)? {
            if a.index < need {
                continue;
            }
            // Inside a segment's range, a skipped index is a replicated
            // log's entry without a payload (SE762): nothing to apply.
            need = a.index;
            // An entry without versioned writes may still be a step of a
            // commit across units (SE2199): a commit point whose anchor
            // share wrote no versioned key has its commit timestamp only in
            // its record; a prepare record is applied whatever comes after
            // it (the finish below decides it); a finishing entry without
            // versioned writes and a record's deletion are left to the
            // finish, which reads the record, unless the entry only deletes
            // prepare records (its outcome is the same either way, and a
            // cutover after it needs its source without them, SE2297).
            // A split's or merge's cutover is placed at its cut timestamp
            // (SE2296): its source writes nothing after it, so held for a
            // later versioned entry it was dropped, and the restore kept
            // the source's span as of the cutover while the other units
            // went on to the moment. An online schema change's backfill
            // is placed at its snapshot, where its versions are (SE2350),
            // and an entry of stream notes at when they were proposed
            // (SE2351).
            let (x, cut, notes) = if a.ts == 0 {
                let cut = split_place(u, &a.data);
                let notes = match cut {
                    None => crate::payload::notes_ms(&a.data).map(ts_of_ms),
                    Some(_) => None,
                };
                (sprig_engine::txn::cross_entry(u, &a.data), cut, notes)
            } else {
                (sprig_engine::txn::CrossEntry::default(), None, None)
            };
            let ts = x.committed.or(cut).or(notes).unwrap_or(a.ts);
            if x.forgets || (x.finishes && ts == 0 && !x.bare) {
                // Left to the finish, unless a cutover of this unit comes
                // after it: live, a cutover applies only once its source
                // holds no prepare record, so every finishing entry before
                // it in the log applied first, and its commit, finished
                // before the cutover's timestamp was taken, is at or below
                // it (the source's clock moved past the commit). Replayed
                // without them, the cutover found their prepare records
                // and waited for a re-proposal no replay makes: the job
                // never cut over in the restored tenant, and a merge's
                // target was never born (SE2430). A record's deletion
                // stays left out: other units' finish reads the record.
                if !x.forgets {
                    let data = match &rekey {
                        None => a.data,
                        Some(r) => rekey_payload(&a.data, r).ok_or_else(|| {
                            err(format!("entry {} in {name} is malformed", a.index))
                        })?,
                    };
                    deferred.push(LogEntry::new(1, a.index, data));
                }
                need += 1;
                continue;
            }
            if ts > bound {
                // Entries without a timestamp held so far may come after
                // the moment: dropped, as at a stop (only late parts of
                // commits across units go on, and prepare records).
                if !reached {
                    keep_prepares(
                        &mut held,
                        &mut batch,
                        &mut batch_bytes,
                        &mut applied_to,
                        &mut replayed,
                        &mut left_out,
                    );
                }
                reached = true;
                if ts > late_until {
                    break 'segs;
                }
                need += 1;
                continue;
            }
            // Past the moment: a commit across units whose part (its
            // outcome record, or a participant's finishing entry) came
            // after a later commit in this log is still at or before it,
            // and so are a cutover and a backfill at or before it (a
            // shard's backfill reads at one pinned snapshot for its whole
            // run, so its entries keep coming after the moment, SE2350).
            if reached
                && !x.prepares
                && cut.is_none()
                && (ts == 0 || !sprig_engine::txn::is_cross_part(u, &a.data))
            {
                need += 1;
                continue;
            }
            let cutover = cut.is_some() && is_cutover(u, &a.data);
            let data = match &rekey {
                None => a.data,
                Some(r) => rekey_payload(&a.data, r)
                    .ok_or_else(|| err(format!("entry {} in {name} is malformed", a.index)))?,
            };
            need += 1;
            let e = LogEntry::new(1, a.index, data);
            if ts == 0 && to_ms.is_some() && !(x.prepares && held.is_empty()) {
                held.push((e, x.prepares));
                continue;
            }
            if ts > 0 {
                last_ts = last_ts.max(ts);
            }
            let mut before: Vec<LogEntry> = held.drain(..).map(|(h, _)| h).collect();
            if cutover && !deferred.is_empty() {
                // The source's finishing entries go before its cutover, in
                // log order with the entries held (SE2430).
                before.append(&mut deferred);
                before.sort_by_key(|h| h.index);
            }
            for h in before.into_iter().chain(std::iter::once(e)) {
                batch_bytes += h.data.len();
                applied_to = h.index;
                batch.push(h);
                replayed += 1;
            }
            if batch.len() >= 512 || batch_bytes >= 8 << 20 {
                flush(&mut batch, &mut batch_bytes)?;
            }
        }
        // The segment covers its whole range.
        need = need.max(last + 1);
    }
    if let Some(at) = gap
        && !reached
    {
        return Err(err(format!(
            "the archive of tenant {tenant}'s unit {u} has a gap at log entry {at} (retention, or archiving was off or failed), so that moment can't be rebuilt from this backup; choose a moment before the gap or at a later backup"
        )));
    }
    // The archive ends: held prepare records are applied, the rest dropped.
    keep_prepares(
        &mut held,
        &mut batch,
        &mut batch_bytes,
        &mut applied_to,
        &mut replayed,
        &mut left_out,
    );
    left_out.report(u, nu);
    flush(&mut batch, &mut batch_bytes)?;
    if live_parts {
        parts = engine.unit_parts(into_unit)?;
    }
    Ok(UnitReplay {
        backup_index: start_index,
        index: applied_to,
        ts: last_ts,
        reached,
        replayed,
        parts,
    })
}

/// Drops the entries `held` without a timestamp, except those that write a
/// prepare record: those go into `batch` (in log order, after everything
/// in it), for [`finish_cross`] to decide (SE2199). Each one dropped is
/// counted in `left_out` by its kind (SE2352).
fn keep_prepares(
    held: &mut Vec<(LogEntry, bool)>,
    batch: &mut Vec<LogEntry>,
    batch_bytes: &mut usize,
    applied_to: &mut u64,
    replayed: &mut u64,
    left_out: &mut LeftOut,
) {
    for (h, prepares) in held.drain(..) {
        if prepares {
            *batch_bytes += h.data.len();
            *applied_to = h.index;
            batch.push(h);
            *replayed += 1;
        } else {
            left_out.add(&h);
        }
    }
}

/// Where a split command without versioned writes stands in time in a
/// moment replay (SE2350), `None` for every other entry. Every kind is
/// named here, so a new one must be given its place:
/// - a cutover: its cut timestamp, above every version in the span
///   (SE2296);
/// - an online schema change's backfill (`Ingest`): its snapshot, the
///   timestamp its versions are written at;
/// - a job's start, copy steps and abort: none. They are held, and applied
///   with the next entry placed at or below the moment (the job's own
///   cutover, a backfill after an abort, a mirrored write), or left out.
///   Left out, the source stands as before the job, which no timed state
///   at or below the moment depends on: the targets' keys come only with
///   the cutover, which brings these back with it.
fn split_place(u: u64, data: &[u8]) -> Option<u64> {
    use sprig_engine::shards::SplitCmd;
    match sprig_engine::shards::split_command(UnitId(u), data)? {
        SplitCmd::Cutover { cut_ts, .. } => Some(cut_ts),
        SplitCmd::Ingest { at_ts, .. } => Some(at_ts),
        SplitCmd::Build(_) | SplitCmd::Chunk { .. } | SplitCmd::Abort { .. } => None,
    }
}

/// Whether `data`, an entry of unit `u`'s log, is a split's or merge's
/// cutover (SE2430).
fn is_cutover(u: u64, data: &[u8]) -> bool {
    matches!(
        sprig_engine::shards::split_command(UnitId(u), data),
        Some(sprig_engine::shards::SplitCmd::Cutover { .. })
    )
}

/// Entries no replay rule places in time that moment replays left out,
/// since the process started (SE2352).
static UNPLACED_LEFT_OUT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many entries without versioned writes that no rule of the replay
/// places in time moment replays left out since the process started
/// (SE2352): entries of a kind it doesn't know
/// ([`crate::payload::Untimed::Unknown`]), and entries of notes that should
/// carry a time and carry none (no note-time hook registered, or notes of
/// an owner the replay doesn't know: [`crate::payload::Untimed::Notes`]).
/// The engine's observation notes are left out by design and not counted.
/// Anything but 0 is a kind of log entry that needs its place in time; a
/// debug build panics on an unknown kind as well.
#[must_use]
pub fn unplaced_left_out() -> u64 {
    UNPLACED_LEFT_OUT.load(std::sync::atomic::Ordering::Relaxed)
}

/// The entries without a timestamp one unit's moment replay left out, by
/// kind (SE2352).
#[derive(Debug, Default)]
struct LeftOut(std::collections::BTreeMap<crate::payload::Untimed, u64>);

impl LeftOut {
    /// Counts `e`, left out. An entry of no known kind, or of notes without
    /// a time, is also counted in [`unplaced_left_out`] and logged as an
    /// error; one of no known kind, in a debug build, stops the replay:
    /// every kind of entry a unit's log can hold must have its place in a
    /// moment replay (SE2350).
    fn add(&mut self, e: &LogEntry) {
        use crate::payload::Untimed;
        let kind = crate::payload::untimed_kind(&e.data);
        *self.0.entry(kind).or_default() += 1;
        if matches!(kind, Untimed::Unknown | Untimed::Notes) {
            UNPLACED_LEFT_OUT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let head: Vec<u8> = e.data.iter().copied().take(48).collect();
            tracing::error!(
                index = e.index,
                bytes = e.data.len(),
                kind = kind.name(),
                head = ?head,
                "restore: a moment replay left out a log entry no rule places in time; it needs its place"
            );
            debug_assert!(
                kind != Untimed::Unknown,
                "a moment replay left out log entry {} of no known kind (no versioned write; its first bytes {head:?}): give it its place in time (SE2350)",
                e.index
            );
        }
    }

    /// Logs what unit `u` (restored as `nu`) left out, if anything.
    fn report(&self, u: u64, nu: u64) {
        if self.0.is_empty() {
            return;
        }
        let kinds: Vec<String> = self
            .0
            .iter()
            .map(|(k, n)| format!("{}={n}", k.name()))
            .collect();
        tracing::info!(
            unit = u,
            into = nu,
            left_out = %kinds.join(" "),
            "restore: entries without a timestamp left out at the moment"
        );
    }
}

/// A restore check: rebuilds `tenant` as of `to_ms` in a scratch engine
/// under its own id and returns the report with the span checksum. The
/// scratch directory is removed afterwards.
///
/// # Errors
/// As [`rebuild`].
pub fn verify(
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    to_ms: Option<u64>,
    work: &Path,
) -> Result<RestoreReport> {
    verify_in(None, target, key, tenant, to_ms, work)
}

/// [`verify`] on the engine holding `tenant` (`live`): a moment its units'
/// archives don't hold yet is refused as retryable (SE2081).
///
/// # Errors
/// As [`rebuild`].
pub fn verify_in(
    live: Option<&Engine>,
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    to_ms: Option<u64>,
    work: &Path,
) -> Result<RestoreReport> {
    let dir = work.join(format!("verify-t{tenant}-{}", now_ms()));
    let r = rebuild(
        target,
        key,
        tenant,
        tenant,
        to_ms,
        StoreKind::Rocks,
        &dir,
        None,
        live,
    )
    .and_then(|b| {
        check_covered(target, key, tenant, tenant, to_ms, &b)?;
        Ok(b.report)
    });
    let _ = std::fs::remove_dir_all(&dir);
    r
}

fn marker(work: &Path, into: u64) -> PathBuf {
    work.join(format!("restoring-t{into}.json"))
}

/// Whether `unit` holds keys here (its log aside: a one-step ingest a
/// kill stopped leaves a log over no keys once recovered, SE1941).
fn unit_holds_keys(engine: &Engine, unit: UnitId) -> Result<bool> {
    Ok(engine.unit_checksum(unit)?.entries > 0)
}

/// Whether `unit` holds keys once every entry proposed to it so far is in
/// the store (SE2712): a commit still in the overlay or the log counts, as
/// its client was or will be told it committed. Waits for those entries.
fn unit_holds_data(engine: &Engine, unit: UnitId) -> Result<bool> {
    let c = engine.consensus();
    let proposed = c.proposed_index(unit);
    if c.applied_index(unit) < proposed {
        c.wait_applied(unit, proposed)?;
    }
    unit_holds_keys(engine, unit)
}

/// Whether `unit` holds nothing on `engine`: no keys, no log, no applied
/// index.
fn unit_is_empty(engine: &Engine, unit: UnitId) -> Result<bool> {
    // The engine's own test for an ingest (snapshot.rs `check_empty`): a
    // log the ingest started counts even before its applied index reached
    // the store (SE1941).
    if engine.log_first_index_of(unit).is_some()
        || engine.last_applied_of(unit) > 0
        || engine.consensus().applied_index(unit) > 0
    {
        return Ok(false);
    }
    Ok(engine.unit_checksum(unit)?.entries == 0)
}

/// Restores `tenant` as of `to_ms` into tenant `into` on `engine`. When
/// `into` holds nothing on the engine it is ingested in one step;
/// otherwise `replace` must be set, and what `into` held is replaced
/// through its commit log (see the module docs). `work` holds the scratch
/// engine, the exported files and the marker; everything but the result
/// is removed afterwards.
///
/// # Errors
/// `into` holds data and `replace` isn't set, or as [`rebuild`]. On an
/// error after its mark the target is left empty and stays marked
/// ([`crate::unfinished`], SE1960).
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub fn restore_into(
    engine: &Engine,
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    into: u64,
    to_ms: Option<u64>,
    replace: bool,
    work: &Path,
) -> Result<RestoreReport> {
    if into == keys::META_TENANT || Engine::unit_of_tenant(into) == sprig_engine::NODE_UNIT {
        return Err(invalid("can't restore into the engine's own unit"));
    }
    if into == tenant {
        return Err(invalid(
            "restore into another tenant, not the tenant itself",
        ));
    }
    let into_unit = Engine::unit_of_tenant(into);
    if !replace && unit_holds_data(engine, into_unit)? {
        return Err(invalid(format!(
            "tenant {into} already holds data on this engine (replace it explicitly)"
        )));
    }
    // A replicated unit is written through its log, so every replica gets
    // the restored data; only its leader proposes to it (SE762). A restore
    // reaches a node that doesn't lead it when no node did (an election
    // after a restart): it asks for the unit here (SE1683).
    let replicated = engine.is_replicated_unit(into_unit);
    if replicated {
        lead_here(engine, &[into_unit])?;
    }
    std::fs::create_dir_all(work).map_err(|e| err(format!("create {}: {e}", work.display())))?;
    let mark = marker(work, into);
    let stamp = now_ms();
    let scratch = work.join(format!("scratch-t{into}-{stamp}"));
    let export = work.join(format!("export-t{into}-{stamp}"));
    // The rebuild touches only the scratch engine: an error there (no
    // backup at that moment, a gap, a unit it lacks) leaves the target as
    // it was.
    let built = rebuild(
        target,
        key,
        tenant,
        into,
        to_ms,
        engine.config().store,
        &scratch,
        // The live engine's keys: the scratch engine's export ingests here.
        (engine.config().store == StoreKind::Rocks)
            .then(|| engine.keyring().cloned())
            .flatten(),
        Some(engine),
    )
    .and_then(|b| {
        check_covered(target, key, tenant, into, to_ms, &b)?;
        Ok(b)
    });
    let mut built = match built {
        Ok(b) => b,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&scratch);
            return Err(e);
        }
    };
    let units: Vec<UnitId> = built.units.iter().map(|(u, _)| *u).collect();
    let empty = match check_target(engine, &mut built, tenant, into, replace, replicated) {
        Ok(e) => e,
        Err(e) => {
            drop(built);
            let _ = std::fs::remove_dir_all(&scratch);
            return Err(e);
        }
    };
    let mode = if empty { "ingest" } else { "log" };
    if let Some(f) = BEFORE_WRITE.get() {
        f();
    }
    // The target refuses clients from before the first write until a
    // restore finishes or an operator cancels (SE1960).
    let unfinished = crate::unfinished::Mark::new(tenant, into, to_ms, stamp, mode, &units);
    // A retry finds the mark of the restore it retries: a refusal below
    // keeps it, as the target still holds neither its old data nor the
    // restored data.
    let had_mark = crate::unfinished::get(engine, into)?.is_some();
    if let Err(e) = crate::unfinished::begin(engine, &unfinished, empty) {
        drop(built);
        let _ = std::fs::remove_dir_all(&scratch);
        return Err(e);
    }
    // Nothing written yet but the mark: a refusal here takes it away (one a
    // retried restore left stays) and leaves the target as it was (SE2713).
    if let Err(e) = quiesce_target(engine, &units, into, replace, empty) {
        drop(built);
        let _ = std::fs::remove_dir_all(&scratch);
        if had_mark {
            return Err(e);
        }
        if let Err(undo) = crate::unfinished::finish(engine, into) {
            tracing::warn!(tenant = into, error = %undo, "a refused restore's mark can't be removed");
        }
        return Err(e);
    }
    write_synced(
        &mark,
        &serde_json::json!({"tenant": tenant, "into": into, "to_ms": to_ms, "started_ms": stamp,
            "mode": mode, "units": units.iter().map(|u| u.0).collect::<Vec<_>>()})
        .to_string(),
    )?;
    let (scratch_in, export_in, units_in) = (scratch.clone(), export.clone(), units.clone());
    let r = (move || -> Result<RestoreReport> {
        let (scratch, export, units) = (scratch_in, export_in, units_in);
        let mut report = built.report.clone();
        mode.clone_into(&mut report.mode);
        let started = Instant::now();
        let want: Vec<(UnitId, SpanChecksum)> = units
            .iter()
            .map(|u| Ok((*u, built.engine.unit_checksum(*u)?)))
            .collect::<Result<_>>()?;
        let mut puts = Vec::new();
        if empty {
            ingest_files(engine, built, &export)?;
        } else {
            puts = write_through_logs(engine, &built)?;
            drop(built);
        }
        let _ = std::fs::remove_dir_all(&scratch);
        check_written(engine, &want, empty, into, &puts)?;
        crate::unfinished::finish(engine, into)?;
        report.took_ms += u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(report)
    })();
    let _ = std::fs::remove_dir_all(&scratch);
    let _ = std::fs::remove_dir_all(&export);
    match &r {
        Ok(_) => {
            let _ = std::fs::remove_file(&mark);
        }
        Err(_) => {
            // Undo whatever reached the live engine, then drop the marker.
            if units.iter().all(|u| empty_target(engine, *u, mode).is_ok()) {
                let _ = std::fs::remove_file(&mark);
            }
        }
    }
    r
}

/// Refuses a rebuilt state that lacks units of the tenant (SE1676): a
/// split's targets its states name as cut over, or partition groups the
/// tenant's markers name, that neither the backup nor the archive held.
fn check_covered(
    target: &dyn BackupTarget,
    key: &DataKey,
    tenant: u64,
    into: u64,
    to_ms: Option<u64>,
    built: &Rebuilt,
) -> Result<()> {
    let mut covered = Vec::new();
    let mut cut = Vec::new();
    for (u, _) in &built.units {
        for st in built.engine.split_states(*u) {
            if st.phase == sprig_engine::shards::Phase::Retired {
                cut.extend(st.spec.target_units().into_iter().map(|t| t.0));
            }
        }
    }
    // In the source's numbering, as markers and units name them.
    let back = |u: u64| crate::units::renumber(u, into, tenant).unwrap_or(u);
    for (u, _) in &built.units {
        covered.push(back(u.0));
    }
    let cut: Vec<u64> = cut
        .into_iter()
        .filter(|t| !built.units.iter().any(|(u, _)| u.0 == *t))
        .map(back)
        .collect();
    crate::units::refuse_uncovered(target, key, tenant, to_ms, &covered, &cut)
}

/// Checks each written unit against the rebuilt state: equal after an
/// ingest; after the log form at most what was rebuilt (one version of
/// each key it kept, [`Restamp`]), and something wherever the log form put
/// something (`puts`, per unit).
fn check_written(
    engine: &Engine,
    want: &[(UnitId, SpanChecksum)],
    empty: bool,
    into: u64,
    puts: &[(UnitId, u64)],
) -> Result<()> {
    for (u, w) in want {
        let live = engine.unit_checksum(*u)?;
        let same = if empty {
            (live.entries, live.bytes, live.crc) == (w.entries, w.bytes, w.crc)
        } else {
            let put = puts.iter().find(|(p, _)| p == u).map_or(0, |(_, n)| *n);
            live.entries <= w.entries && (live.entries > 0 || put == 0)
        };
        if !same {
            return Err(err(format!(
                "tenant {into}'s unit {} after the restore doesn't match the rebuilt state \
                 ({} entries, expected {})",
                u.0, live.entries, w.entries
            )));
        }
    }
    Ok(())
}

/// Checks the target's units before anything is written: holding data
/// needs `replace`; returns whether it is ingested in one step (it holds
/// nothing and isn't replicated), after preparing the parts for the form
/// it takes.
fn check_target(
    engine: &Engine,
    built: &mut Rebuilt,
    tenant: u64,
    into: u64,
    replace: bool,
    replicated: bool,
) -> Result<bool> {
    if replicated {
        let units: Vec<UnitId> = built.units.iter().map(|(u, _)| *u).collect();
        lead_here(engine, &units)?;
    }
    // Keys need `replace`; a log over no keys (a one-step ingest a kill
    // stopped, emptied by the recovery) is written through, as a replace
    // would be, losing nothing (SE1941).
    let (mut has_keys, mut has_log) = (false, false);
    for (u, _) in &built.units {
        has_keys |= if replace {
            unit_holds_keys(engine, *u)?
        } else {
            unit_holds_data(engine, *u)?
        };
        has_log |= !unit_is_empty(engine, *u)?;
    }
    if has_keys && !replace {
        return Err(invalid(format!(
            "tenant {into} already holds data on this engine (replace it explicitly)"
        )));
    }
    let empty = !has_log && !replicated;
    prepare_parts(engine, built, tenant, into, empty)?;
    Ok(empty)
}

/// After the mark, before the first write (SE2713): the target's sessions
/// on this node are refused and their running statements drained
/// ([`set_quiesce`]); then the target is checked again, as a write may have
/// reached it since [`check_target`]. Without `replace` it must still hold
/// no data; a one-step ingest's target must still hold nothing at all (an
/// ingest refuses a unit with a log, and its undo would empty it).
fn quiesce_target(
    engine: &Engine,
    units: &[UnitId],
    into: u64,
    replace: bool,
    empty: bool,
) -> Result<()> {
    if let Some(q) = QUIESCE.get() {
        q(into)?;
    }
    for u in units {
        if !replace && unit_holds_data(engine, *u)? {
            return Err(invalid(format!(
                "tenant {into} took a write as the restore started, so it holds data on this \
                 engine now; nothing was restored (replace it explicitly)"
            )));
        }
        if empty && !unit_is_empty(engine, *u)? {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "tenant {into} took a write as the restore started; nothing was restored; \
                     retry"
                ),
            ));
        }
    }
    Ok(())
}

/// Every unit a restore writes through its log is led here before
/// anything is written (SE1683): a unit nobody wrote yet (a shard unit or
/// partition group the target tenant never had) starts here, and one led
/// by another node is asked to move here. Waits up to 30 s, then refuses
/// as retryable.
fn lead_here(engine: &Engine, units: &[UnitId]) -> Result<()> {
    lead_here_within(engine, units, Duration::from_secs(30))
}

/// [`lead_here`], waiting up to `wait`.
fn lead_here_within(engine: &Engine, units: &[UnitId], wait: Duration) -> Result<()> {
    let Some(log) = engine.replicated_log() else {
        return Ok(());
    };
    let deadline = Instant::now() + wait;
    loop {
        let away: Vec<u64> = units
            .iter()
            .filter(|u| engine.leader_epoch(**u) == 0)
            .map(|u| u.0)
            .collect();
        if away.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "the restore's units {away:?} aren't led by this node yet (their leadership \
                     is moving here); retry"
                ),
            ));
        }
        for u in &away {
            log.request_lead(UnitId(*u));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Moves every rebuilt unit's parts to the target tenant (SE1675): state
/// kept beside the store names its tenant. Before anything is written: a
/// restore through the logs (`empty` false) checks every part holding
/// records can be carried (SE1678).
fn prepare_parts(
    engine: &Engine,
    built: &mut Rebuilt,
    tenant: u64,
    into: u64,
    empty: bool,
) -> Result<()> {
    if !built.moved {
        for (_, parts) in &mut built.units {
            *parts = engine.retenant_parts(parts, tenant, into)?;
        }
        built.moved = true;
    }
    if !empty {
        for (u, parts) in &built.units {
            engine.check_carry(parts, *u)?;
        }
    }
    built.parts = built
        .units
        .iter()
        .find(|(u, _)| *u == built.unit)
        .map(|(_, p)| p.clone())
        .unwrap_or_default();
    Ok(())
}

/// The log form (SE1676, SE1678): every unit through its own log. Shard
/// units' and partition groups' keys first, then every unit's stream
/// records (moved to the target tenant, carried by each part through the
/// unit's log at the offsets they had), then the tenant's own unit last, so
/// its consumer-group offsets land after the records they point into.
/// Every unit's keys go at one timestamp taken here, above every version
/// the units hold ([`Restamp`]); once they are in, the node's read views
/// move to it. Returns how many keys each unit got.
fn write_through_logs(engine: &Engine, built: &Rebuilt) -> Result<Vec<(UnitId, u64)>> {
    let at = engine.txn_shared().now();
    let mut puts = Vec::new();
    for (u, _) in &built.units {
        if *u != built.unit {
            puts.push((*u, replace_through_log(engine, built, *u, at)?));
        }
    }
    for (u, parts) in &built.units {
        engine.carry_parts(parts, *u)?;
    }
    puts.push((
        built.unit,
        replace_through_log(engine, built, built.unit, at)?,
    ));
    // Read views opened from now on are at or above `at`, so they see the
    // restored keys (raw log writes move no read view by themselves).
    engine.txn_shared().observe(at);
    Ok(puts)
}

/// Writes restored keys at the restore's own timestamp (SE2152): the newest
/// version of each logical key as rebuilt goes under one timestamp `at`,
/// taken above every version the target holds; older versions, and keys
/// deleted at the moment restored, are left out; unversioned keys go as
/// they are.
///
/// The versions as rebuilt (the source's commit timestamps) could sit below
/// a version of the same key the target held before (a tenant created for
/// the restore holds its bootstrap's catalog records, the newer ones). The
/// restore removes those with a range delete, but RocksDB runs the version
/// GC's compaction filter on keys a range delete covers too: the filter
/// took the covered version as the newest one at its watermark and dropped
/// the restored ones below it, so a replica lost the key (a restored
/// tenant's `sprig.catalog_format`: 39070 on loading its catalog there).
/// Above everything the target held, a restored version is always the one
/// GC keeps. Its history before the moment restored isn't kept: readers of
/// the target read it as of the restore.
pub(crate) struct Restamp {
    at: Ts,
    last: Vec<u8>,
    seen: bool,
}

impl Restamp {
    /// Versions at `at`.
    pub(crate) fn new(at: Ts) -> Self {
        Self {
            at,
            last: Vec::new(),
            seen: false,
        }
    }

    /// The stored key to write for the stored entry `k`, `v`, or `None` to
    /// leave it out. Entries come in stored-key order: each logical key's
    /// newest version first.
    pub(crate) fn key(&mut self, k: &[u8], v: &[u8]) -> Option<Vec<u8>> {
        if keys::is_unversioned(k) {
            return Some(k.to_vec());
        }
        let Some((logical, _)) = keys::split_version(k) else {
            return Some(k.to_vec());
        };
        if self.seen && self.last == logical {
            return None;
        }
        self.last.clear();
        self.last.extend_from_slice(logical);
        self.seen = true;
        if sprig_engine::txn::mvcc::is_tombstone(v) {
            return None;
        }
        Some(keys::versioned(logical, self.at))
    }
}

/// The one-step form: export the rebuilt unit as files, put the backup's
/// parts in, ingest.
fn ingest_files(engine: &Engine, built: Rebuilt, export: &Path) -> Result<()> {
    // Every unit exported first: the scratch engine closes before the
    // live engine ingests.
    let mut all = Vec::with_capacity(built.units.len());
    for (u, parts) in &built.units {
        let dir = export.join(format!("u{}", u.0));
        let x = built.engine.export_unit(*u, &dir, 64 << 20)?;
        all.push((*u, parts.clone(), x.files));
    }
    drop(built.keep);
    drop(built.engine);
    for (u, parts, xfiles) in all {
        // The backup's parts replace the scratch engine's (it runs none).
        let mut files = Vec::new();
        for f in xfiles {
            let n = f
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default()
                .to_owned();
            if n == "parts.snap" {
                std::fs::write(&f, &parts)
                    .map_err(|e| err(format!("write {}: {e}", f.display())))?;
            } else if n == "unit.snap" {
                // The stream form ends with an empty parts section.
                let mut b =
                    std::fs::read(&f).map_err(|e| err(format!("read {}: {e}", f.display())))?;
                if b.len() < 4 || b[b.len() - 4..] != END.to_be_bytes() {
                    return Err(err("the scratch export doesn't end as expected"));
                }
                b.truncate(b.len() - 4);
                b.extend_from_slice(&parts);
                std::fs::write(&f, &b).map_err(|e| err(format!("write {}: {e}", f.display())))?;
            }
            files.push(f);
        }
        engine.ingest_unit(u, &files)?;
    }
    engine.checkpoint()?;
    Ok(())
}

/// Bytes of raw writes per log entry of a replace.
const ENTRY_BYTES: usize = 4 << 20;

/// Reads a unit's export stream and proposes its data keys to `unit`'s
/// log as raw writes, in entries of about [`ENTRY_BYTES`].
struct LogWriter<'a> {
    engine: &'a Engine,
    unit: UnitId,
    meta: Vec<u8>,
    pending: Vec<u8>,
    started: bool,
    ended: bool,
    payload: Payload,
    first: bool,
    tickets: Vec<sprig_engine::log::Ticket>,
    error: Option<SprigError>,
    stamp: Restamp,
    puts: u64,
}

impl LogWriter<'_> {
    fn propose(&mut self) -> Result<()> {
        if self.payload.is_empty() && !self.first {
            return Ok(());
        }
        if self.first {
            // A target holding split states (an earlier restore into it,
            // stopped by a kill, carried the source's) refuses writes into
            // the spans they retired: they go first, alone (a write outside
            // every span), and are gone once that entry applies (SE1940).
            if !self.engine.split_states(self.unit).is_empty() {
                let s = sprig_engine::shards::split_states_range(self.unit);
                let mut p = Payload::new();
                p.delete_range(Cf::Data, &s.start, s.end.as_deref().unwrap_or_default());
                // Placed by its time in a later restore to a moment (SE2353).
                sprig_engine::log::payload::stamp(&mut p);
                self.engine
                    .consensus()
                    .propose(self.unit, p.into_bytes(), sprig_engine::Durability::Local)?
                    .wait_applied()?;
            }
            // The first entry removes what the target unit held (its own
            // key range: a tenant's unit doesn't own its shard units' keys),
            // and its split states (the backup's come with its keys, SE1685).
            let r = sprig_engine::shards::unit_data_range(self.unit);
            let mut p = Payload::new();
            p.delete_range(Cf::Data, &r.start, r.end.as_deref().unwrap_or_default());
            let s = sprig_engine::shards::split_states_range(self.unit);
            p.delete_range(Cf::Data, &s.start, s.end.as_deref().unwrap_or_default());
            // A restore of nothing writes no version here: the entry is
            // placed by its time in a later restore to a moment (SE2353).
            sprig_engine::log::payload::stamp(&mut p);
            let body = std::mem::replace(&mut self.payload, Payload::new()).into_bytes();
            // Append the puts gathered so far after the range delete.
            let mut bytes = p.into_bytes();
            bytes.extend_from_slice(&body[1..]);
            self.first = false;
            return self.send(bytes);
        }
        let body = std::mem::replace(&mut self.payload, Payload::new()).into_bytes();
        self.send(body)
    }

    fn send(&mut self, bytes: Vec<u8>) -> Result<()> {
        let t =
            self.engine
                .consensus()
                .propose(self.unit, bytes, sprig_engine::Durability::Local)?;
        self.tickets.push(t);
        if self.tickets.len() >= 8 {
            for t in self.tickets.drain(..) {
                t.wait_applied()?;
            }
        }
        Ok(())
    }

    fn parse(&mut self) -> Result<()> {
        let mut at = 0usize;
        if !self.started {
            if self.pending.len() < 8 {
                return Ok(());
            }
            if &self.pending[..8] != MAGIC {
                return Err(err("not a unit snapshot stream"));
            }
            at = 8;
            self.started = true;
        }
        while !self.ended {
            let rest = &self.pending[at..];
            if rest.len() < 4 {
                break;
            }
            let kl = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
            if kl == END {
                self.ended = true;
                break;
            }
            let kl = kl as usize;
            if rest.len() < 8 + kl {
                break;
            }
            let vl =
                u32::from_be_bytes(rest[4 + kl..8 + kl].try_into().unwrap_or_default()) as usize;
            if rest.len() < 8 + kl + vl {
                break;
            }
            let (k, v) = (&rest[4..4 + kl], &rest[8 + kl..8 + kl + vl]);
            // Bookkeeping stays behind, but a split that cut over carries
            // its state: the sharded table's map comes from it (SE1685).
            if (!k.starts_with(&self.meta)
                || sprig_engine::shards::restore_carries(self.unit, k, v))
                && let Some(sk) = self.stamp.key(k, v)
            {
                self.payload.put(Cf::Data, &sk, v);
                self.puts += 1;
            }
            at += 8 + kl + vl;
            if self.payload.len() >= ENTRY_BYTES {
                self.pending.drain(..at);
                at = 0;
                self.propose()?;
            }
        }
        if self.ended {
            self.pending.clear();
        } else {
            self.pending.drain(..at);
        }
        Ok(())
    }
}

impl std::io::Write for LogWriter<'_> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if self.ended {
            return Ok(b.len());
        }
        self.pending.extend_from_slice(b);
        if self.pending.len() >= 1 << 20
            && let Err(e) = self.parse()
        {
            let m = e.to_string();
            self.error = Some(e);
            return Err(std::io::Error::other(m));
        }
        Ok(b.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The replacing form: unit `unit`'s rebuilt keys through its own log, at
/// `at` ([`Restamp`]). Returns how many keys it put.
fn replace_through_log(engine: &Engine, built: &Rebuilt, unit: UnitId, at: Ts) -> Result<u64> {
    let mut w = LogWriter {
        engine,
        unit,
        meta: keys::unit_meta_key(unit.0, b""),
        pending: Vec::new(),
        started: false,
        ended: false,
        payload: Payload::new(),
        first: true,
        tickets: Vec::new(),
        error: None,
        stamp: Restamp::new(at),
        puts: 0,
    };
    let r = built.engine.export_unit_to(unit, &mut w);
    if let Some(e) = w.error.take() {
        return Err(e);
    }
    r?;
    w.parse()?;
    w.propose()?;
    for t in w.tickets.drain(..) {
        t.wait_applied()?;
    }
    Ok(w.puts)
}

/// Empties a half-restored target: raw for a target that held nothing
/// before (`ingest`), through its log for one that did (`log`).
fn empty_target(engine: &Engine, unit: UnitId, mode: &str) -> Result<()> {
    if mode == "log" {
        let r = sprig_engine::shards::unit_data_range(unit);
        let mut p = Payload::new();
        p.delete_range(Cf::Data, &r.start, r.end.as_deref().unwrap_or_default());
        engine
            .consensus()
            .propose(unit, p.into_bytes(), sprig_engine::Durability::Local)?
            .wait_applied()
    } else {
        clear_unit(engine, unit)
    }
}

fn write_synced(path: &Path, text: &str) -> Result<()> {
    let mut f =
        std::fs::File::create(path).map_err(|e| err(format!("create {}: {e}", path.display())))?;
    f.write_all(text.as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|e| err(format!("write {}: {e}", path.display())))?;
    if let Some(d) = path.parent()
        && let Ok(d) = std::fs::File::open(d)
    {
        let _ = d.sync_all();
    }
    Ok(())
}

/// Removes every key of `unit` (data and bookkeeping), synced.
fn clear_unit(engine: &Engine, unit: UnitId) -> Result<()> {
    let data = sprig_engine::shards::unit_data_range(unit);
    let meta = keys::KeyRange::prefix(&keys::unit_meta_key(unit.0, b""));
    let mut b = StoreBatch::new();
    for r in [data, meta] {
        b.delete_range(Cf::Data, r.start.clone(), r.end.clone().unwrap_or_default());
    }
    engine.store().write(&b, WalMode::Sync)
}

/// After a restart: a restore the process didn't finish left its marker.
/// The tenant it was restoring into is emptied (it holds all of the
/// restore or none, but its parts may be missing) and the marker and
/// leftover scratch directories are removed. Returns the tenants emptied.
///
/// # Errors
/// The work directory can't be read, or the store failed.
pub fn recover(engine: &Engine, work: &Path) -> Result<Vec<u64>> {
    let mut out = Vec::new();
    let rd = match std::fs::read_dir(work) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(err(format!("read {}: {e}", work.display()))),
    };
    for ent in rd.flatten() {
        let n = ent.file_name().to_string_lossy().into_owned();
        if let Some(t) = n
            .strip_prefix("restoring-t")
            .and_then(|s| s.strip_suffix(".json"))
            && let Ok(into) = t.parse::<u64>()
        {
            // A marker the kill cut short reads from the target's mark,
            // written before it (SE1960): its form and units.
            let v = std::fs::read(ent.path())
                .ok()
                .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
                .or_else(|| crate::unfinished::as_marker(engine, into));
            let mode = v
                .as_ref()
                .and_then(|v| v.get("mode").and_then(|m| m.as_str()).map(str::to_owned))
                .unwrap_or_else(|| "ingest".to_owned());
            // Every unit it was restoring (older markers name none: the
            // tenant's own).
            let mut units: Vec<UnitId> = v
                .as_ref()
                .and_then(|v| v.get("units").and_then(|u| u.as_array()).cloned())
                .unwrap_or_default()
                .iter()
                .filter_map(|u| u.as_u64().map(UnitId))
                .collect();
            if units.is_empty() {
                units.push(Engine::unit_of_tenant(into));
            }
            if mode == "log" {
                // Through the units' logs, so on their leader: just after a
                // restart that may be elsewhere or not elected yet. Asked
                // here for a while; failing that, the marker stays for the
                // next start (a restore retried into the tenant replaces
                // it), and the backup service still opens (SE1684).
                let emptied =
                    lead_here_within(engine, &units, Duration::from_secs(10)).and_then(|()| {
                        units
                            .iter()
                            .try_for_each(|u| empty_target(engine, *u, &mode))
                    });
                let emptied = emptied
                    .and_then(|()| crate::unfinished::after_recovery(engine, into, v.as_ref()));
                if let Err(e) = emptied {
                    tracing::warn!(
                        tenant = into,
                        error = %e,
                        "a restore stopped half-way and its tenant can't be emptied here now; \
                         kept for the next start (a restore retried into the tenant replaces it)"
                    );
                    continue;
                }
            } else {
                for u in &units {
                    empty_target(engine, *u, &mode)?;
                }
                crate::unfinished::after_recovery(engine, into, v.as_ref())?;
            }
            let _ = std::fs::remove_file(ent.path());
            tracing::warn!(
                tenant = into,
                "a restore stopped half-way; its tenant was emptied and refuses clients until a \
                 restore into it finishes or an operator cancels it (SE1960)"
            );
            out.push(into);
        } else if ["scratch-", "export-", "verify-", "stage-"]
            .iter()
            .any(|p| n.starts_with(p))
        {
            let _ = std::fs::remove_dir_all(ent.path());
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_timestamp_reads_as_its_utc_time() {
        // 2026-12-11 07:45:12.345 UTC.
        let ts = Ts::from_parts(1_796_975_112_345, 7).0;
        assert_eq!(
            when(ts),
            "2026-12-11 07:45:12.345 UTC (commit timestamp 1796975112345.7)"
        );
        assert!(when(0).starts_with("1970-01-01 00:00:00.000 UTC"));
    }
}
