//! The continuous archive: every tenant unit's commit-log entries, in
//! closed segments uploaded as they close.
//!
//! The archive keeps the commit log's entries themselves, not the change
//! log's records: the change log keeps only primary records and metadata,
//! while a restore must rebuild everything the store holds (secondary
//! indexes, counters, queue messages). Change records can still be derived
//! from archived entries, so the archive also serves old feed history.
//!
//! The archiver holds a log floor named [`FLOOR`] on each unit: the engine
//! keeps every entry above it. A pass reads a unit's applied entries above
//! its floor, writes them as one segment
//! `t<tenant>/log/u<unit>/<first>-<last>.seg` (sealed), and only then
//! raises the floor to the segment's last index. A crash between the
//! upload and the floor leaves a segment the next pass writes again with
//! the same first index and possibly a later last one; a restore reads
//! overlapping segments by index, so duplicates are harmless.
//!
//! A segment closes when its oldest entry is older than `close_after`
//! (how much a lost node can lose at most, once backups leave it), or
//! when it reaches `segment_bytes` or `segment_entries`.
//!
//! **Keeping up (SE1875).** A led unit's segment is also due once the log
//! above its floor holds `due_bytes` (32 MiB), the pass after one that
//! uploaded comes after `busy_tick` (1 s), and a unit whose floor holds
//! `paced_under_bytes` (64 MiB, raft-engine's purge threshold) or more
//! uploads unpaced: entries only the archive floor holds are rewritten by
//! every raft-engine purge until the floor passes them, which costs more
//! than the upload. Under that the upload stays paced on the log's sync
//! delay (SE1530).
//!
//! **Replicated units (SE762).** Only the replica leading a unit archives
//! it. A segment's name gives the log range it covers; on a replicated
//! unit the entries inside may skip indexes (a new leader's empty entry,
//! membership changes carry nothing to restore). After each segment the
//! leader writes the unit's head object (`.../head`, the last index
//! archived), then raises its floor. Every other replica holds its own
//! floor from the oldest entry it has, and raises it to the head (read at
//! most every `follow_every`, and only while its log grows), so a new
//! leader still holds every entry after the head. When a replica takes the
//! lead it reads the head first and continues after it: no gap, and no
//! range archived twice. A new leader whose log starts after the head (it
//! was given a snapshot) logs the gap, and the service takes a new backup
//! at once so later moments can be restored again. A replica that can't
//! read the head (the tenant archives to the leader's own directory,
//! SE1536) holds no floor: its log isn't kept for an archive it could
//! never continue.
//!
//! **Bounds.** A follower's floor holds at most `follower_hold_bytes` of
//! its log or `follower_hold_age` without moving (SE1150); the leader's
//! floor the same with `leader_hold_bytes` / `leader_hold_age`, for an
//! archive that stalled (its location unreachable, failing or too slow):
//! past the bound the floor moves to the applied index, the archive has a
//! gap, and the service takes a new backup as soon as the location answers
//! (SE1161). [`Archiver::stalls`] says which led units' archives are
//! failing and since when.
//!
//! **Complete through (SE2080).** Each head also says the commit timestamp
//! the unit's archive is complete through: every commit of the unit at or
//! below it is at or before the head's index. For a replicated unit it is
//! the highest closed timestamp (SE2006) among the entries archived: a
//! closed-timestamp entry has every commit of its unit at or below its
//! timestamp before it, whoever leads the unit later. For a unit no other
//! node can lead, the node's visible timestamp taken before the pass counts
//! once the archive reaches the index proposed after it (SE1948). A shard
//! unit whose whole span retired is complete through every timestamp once
//! its archive reaches its cutover. Closed timestamps are written only on
//! demand: the backup service asks for them before the passes that need
//! them ([`crate::service::BackupService::archive_pass`]). A restore cuts
//! every unit at the lowest of them ([`crate::restore`]).
//!
//! Head body: `last index u64 | complete u64`; `complete` carries
//! [`COMPLETE_FLAG`] when it is this rule's (all ones: every timestamp);
//! without it, it is SE1940's visible timestamp, which promised nothing
//! for a replicated unit and reads as unknown. A v1 head is the index alone.
//!
//! Segment body: `magic "SPRBKL1\0" | unit u64 | (index u64 | ts u64 |
//! len u32 | payload)*`; `ts` is the entry's commit timestamp
//! ([`crate::payload::entry_ts`]).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sprig_common::{Result, SprigError};
use sprig_engine::log::LogEntry;
use sprig_engine::{Engine, NODE_UNIT, UnitId, keys};

use crate::crypt::KeyProvider;
use crate::payload::entry_ts;
use crate::segment_name;
use crate::target::BackupTarget;

/// The engine log floor the archiver holds.
pub const FLOOR: &str = "backup";
/// The flag on a head's complete-through word that makes it this build's
/// (SE2080): no hybrid-logical-clock timestamp before the year 6400 has
/// its top bit set.
pub const COMPLETE_FLAG: u64 = 1 << 63;
const MAGIC: &[u8; 8] = b"SPRBKL1\0";
/// Indexes an archive pass reads first; later reads are sized from what
/// the earlier ones brought ([`MAX_READ`] at most).
const FIRST_READ: u64 = 16;
/// The most indexes one read of the log asks for.
const MAX_READ: u64 = 1024;
/// How long a forced pass waits for a unit nobody else leads to apply
/// the proposals in flight when it took its visible timestamp (SE2080).
const SETTLE: Duration = Duration::from_millis(500);

/// When segments close.
#[derive(Debug, Clone)]
pub struct ArchiveConfig {
    /// A segment closes once its oldest entry waited this long.
    pub close_after: Duration,
    /// ... or once it holds this many bytes of payloads.
    pub segment_bytes: usize,
    /// ... or this many entries.
    pub segment_entries: usize,
    /// How often a replica that doesn't lead a unit reads the unit's head
    /// to raise its own floor (only while its log grows).
    pub follow_every: Duration,
    /// The most log bytes a replica that doesn't lead a unit keeps above
    /// its floor for a leader it might become. Past it the floor moves to
    /// what the replica applied, and if it leads later its archive has a
    /// gap: a new backup is taken at once (SE1150).
    pub follower_hold_bytes: u64,
    /// The longest a follower's floor stays put while its log grows and
    /// no head read moves it (the head isn't where this node reads it, or
    /// the leader's archive stalled); then it moves as past
    /// `follower_hold_bytes` (SE1150).
    pub follower_hold_age: Duration,
    /// The most log bytes the leader's floor keeps above it while its
    /// archive can't upload them (the location is unreachable, failing or
    /// slower than the writes). Past it the floor moves to the applied
    /// index: the archive has a gap, and a new backup is taken as soon as
    /// the location answers again (SE1161).
    pub leader_hold_bytes: u64,
    /// The longest the leader's floor stays put while its archive fails
    /// and the log grows; then it moves as past `leader_hold_bytes`
    /// (SE1161).
    pub leader_hold_age: Duration,
    /// The first wait before a failed backup after an archive gap is tried
    /// again (it doubles each time, up to ten times this): the location may
    /// still be unreachable (SE1161).
    pub rebase_retry: Duration,
    /// A led unit's segment is due once the log above its floor holds this
    /// many bytes (at most a quarter of `leader_hold_bytes`): under
    /// raft-engine's purge threshold, so a purge rarely finds entries only
    /// the archive holds (SE1875).
    pub due_bytes: u64,
    /// How soon the next pass comes after one that uploaded a segment (the
    /// log grows); otherwise the service's tick (SE1875).
    pub busy_tick: Duration,
    /// A led unit's upload is paced on the log's sync delay (SE1530) only
    /// while its floor holds less than this; from it on, the archive is
    /// behind and uploads at full speed until it catches up (SE1875).
    pub paced_under_bytes: u64,
    /// How often the node leading a tenant's own unit reads the archives of
    /// the tenant's units led elsewhere for a hole after its newest backup
    /// (SE2426 (b)): a gap noted where such a unit is led gets no backup
    /// there, so the tenant's leader takes it.
    pub gap_check_every: Duration,
    /// The most units whose archive one gap check reads per tick of the
    /// service's daily thread; the others wait for the next tick, the
    /// longest unchecked first, so a node holding many units of the
    /// tenants it leads spreads the reads over the ticks (SE2550).
    pub gap_units_per_tick: usize,
}

impl Default for ArchiveConfig {
    fn default() -> Self {
        Self {
            close_after: Duration::from_secs(30),
            segment_bytes: 16 << 20,
            segment_entries: 50_000,
            follow_every: Duration::from_secs(60),
            follower_hold_bytes: 1 << 30,
            follower_hold_age: Duration::from_secs(3600),
            leader_hold_bytes: 1 << 30,
            leader_hold_age: Duration::from_secs(3600),
            rebase_retry: Duration::from_secs(30),
            due_bytes: 32 << 20,
            busy_tick: Duration::from_secs(1),
            paced_under_bytes: 64 << 20,
            gap_check_every: Duration::from_secs(60),
            gap_units_per_tick: 16,
        }
    }
}

/// Whether a led unit's segment is due by its size: the log above its
/// floor holds `due_bytes` (`held`, when the log can tell), and never more
/// than a quarter of `leader_hold_bytes` (SE1161, SE1875).
#[must_use]
pub fn due_by_bytes(cfg: &ArchiveConfig, held: Option<u64>) -> bool {
    held.is_some_and(|b| b >= cfg.due_bytes.min(cfg.leader_hold_bytes / 4))
}

/// Whether a led unit's archive is behind: its floor holds
/// `paced_under_bytes` or more, so it uploads unpaced (SE1875).
#[must_use]
pub fn archive_behind(cfg: &ArchiveConfig, held: Option<u64>) -> bool {
    held.is_some_and(|b| b >= cfg.paced_under_bytes)
}

/// Whether a follower's archive floor has held its log long enough: more
/// than `follower_hold_bytes` above it (`bytes`, when the log can tell),
/// or longer than `follower_hold_age` since it last moved (SE1150).
#[must_use]
pub fn follower_floor_expired(cfg: &ArchiveConfig, bytes: Option<u64>, held: Duration) -> bool {
    bytes.is_some_and(|b| b > cfg.follower_hold_bytes) || held > cfg.follower_hold_age
}

/// Whether a stalled leader's archive floor has held its log long enough:
/// more than `leader_hold_bytes` above it (`bytes`, when the log can tell:
/// a replicated unit's), or longer than `leader_hold_age` since it last
/// moved or the archive began failing (SE1161).
#[must_use]
pub fn leader_floor_expired(cfg: &ArchiveConfig, bytes: Option<u64>, held: Duration) -> bool {
    bytes.is_some_and(|b| b > cfg.leader_hold_bytes) || held > cfg.leader_hold_age
}

/// One archived entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Archived {
    /// Its index in the unit's log.
    pub index: u64,
    /// Its commit timestamp (0: no versioned writes).
    pub ts: u64,
    /// Its payload.
    pub data: Vec<u8>,
}

/// Encodes a segment body.
#[must_use]
pub fn encode_segment(unit: u64, entries: &[LogEntry]) -> Vec<u8> {
    let mut out = Vec::with_capacity(segment_len(entries));
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&unit.to_be_bytes());
    for e in entries {
        put_entry(&mut out, e);
    }
    out
}

/// The length of the segment body [`encode_segment`] writes for `entries`.
#[must_use]
pub fn segment_len(entries: &[LogEntry]) -> usize {
    16 + entries.iter().map(|e| e.data.len() + 20).sum::<usize>()
}

/// [`encode_segment`] appended to `out`, each entry dropped once copied:
/// a large entry is held twice for a moment at most, not three times
/// (the entries, a body, the sealed copy: SE1751).
pub fn encode_segment_into(out: &mut Vec<u8>, unit: u64, entries: Vec<LogEntry>) {
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&unit.to_be_bytes());
    for e in entries {
        put_entry(out, &e);
    }
}

fn put_entry(out: &mut Vec<u8>, e: &LogEntry) {
    out.extend_from_slice(&e.index.to_be_bytes());
    out.extend_from_slice(&entry_ts(&e.data).to_be_bytes());
    out.extend_from_slice(
        &u32::try_from(e.data.len())
            .unwrap_or(u32::MAX)
            .to_be_bytes(),
    );
    out.extend_from_slice(&e.data);
}

/// Decodes a segment body written for `unit`.
///
/// # Errors
/// It's malformed or for another unit.
pub fn decode_segment(unit: u64, b: &[u8]) -> Result<Vec<Archived>> {
    let bad = || SprigError::internal(format!("archive: a segment of unit {unit} is malformed"));
    if b.len() < 16 || &b[..8] != MAGIC {
        return Err(bad());
    }
    if u64::from_be_bytes(b[8..16].try_into().map_err(|_| bad())?) != unit {
        return Err(SprigError::internal(format!(
            "archive: a segment under unit {unit} belongs to another unit"
        )));
    }
    let mut out = Vec::new();
    let mut at = 16usize;
    while at < b.len() {
        let h = b.get(at..at + 20).ok_or_else(bad)?;
        let index = u64::from_be_bytes(h[..8].try_into().map_err(|_| bad())?);
        let ts = u64::from_be_bytes(h[8..16].try_into().map_err(|_| bad())?);
        let len = u32::from_be_bytes(h[16..20].try_into().map_err(|_| bad())?) as usize;
        at += 20;
        let data = b.get(at..at + len).ok_or_else(bad)?.to_vec();
        at += len;
        out.push(Archived { index, ts, data });
    }
    Ok(out)
}

/// What one archiver pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PassReport {
    /// Segments uploaded.
    pub segments: u64,
    /// Entries in them.
    pub entries: u64,
    /// Payload bytes in them.
    pub bytes: u64,
    /// Units whose upload failed (they're retried next pass).
    pub failed: Vec<(u64, String)>,
    /// Units this node archives (it leads them, or the engine is one node).
    pub led: u64,
    /// Units this node holds as another replica's follower.
    pub followed: u64,
    /// Units whose archive got a gap in this pass (the log no longer held
    /// entries after the archive's head).
    pub gaps: Vec<u64>,
    /// Followed units whose floor this pass moved to the applied index:
    /// it had held more than `follower_hold_bytes` of log, or for longer
    /// than `follower_hold_age` (SE1150).
    pub floors_let_go: u64,
    /// Led units whose floor this pass moved to the applied index: their
    /// archive had failed while the floor held more than
    /// `leader_hold_bytes` of log, or for longer than `leader_hold_age`
    /// (SE1161).
    pub leader_floors_let_go: u64,
}

/// A led unit whose archive is failing (SE1161), from [`Archiver::stalls`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Stall {
    /// The unit.
    pub unit: u64,
    /// Seconds since its archive last succeeded (or since this node first
    /// failed it).
    pub secs: u64,
    /// The last failure.
    pub error: String,
    /// Failed passes in a row.
    pub passes: u64,
    /// The archive's gap this node made by letting the floor go
    /// (`first..=last`), until a new backup covers it.
    pub gap: Option<(u64, u64)>,
}

/// Where a led unit's failing archive stands.
#[derive(Debug, Clone)]
struct Stalled {
    since: Instant,
    error: String,
    passes: u64,
    gap: Option<(u64, u64)>,
}

/// Archives tenant units' log entries.
pub struct Archiver {
    cfg: ArchiveConfig,
    /// When each unit's oldest unarchived entry was first seen.
    waiting: Mutex<HashMap<UnitId, Instant>>,
    /// Held by a pass.
    running: Mutex<()>,
    /// The units this node archived at its last pass: a unit led now and
    /// not then is taken over (its head read first).
    led: Mutex<std::collections::HashSet<UnitId>>,
    /// Units followed here: when their head was last read, and the applied
    /// index then.
    checked: Mutex<HashMap<UnitId, (Instant, u64)>>,
    /// Followed units whose archive head this node can't read (SE1536):
    /// they hold no floor, as a tenant with backups off.
    no_head: Mutex<std::collections::HashSet<UnitId>>,
    /// Units followed here: when this node's floor on each last moved (or
    /// was first seen), for `follower_hold_age` (SE1150).
    floor_moved: Mutex<HashMap<UnitId, (Instant, u64)>>,
    /// Tenants whose archive has a gap from this node: a new backup is due.
    rebase: Mutex<std::collections::HashSet<u64>>,
    /// Led units whose archive is failing (SE1161).
    stalled: Mutex<HashMap<UnitId, Stalled>>,
    /// Floors let go so far: (led units, followed units).
    let_go: Mutex<(u64, u64)>,
    /// Led units' heads as this node knows them: the last index archived
    /// and the commit timestamp the archive is complete through (`None`:
    /// not known), read when it took the unit over and kept as it writes
    /// them (SE2080).
    heads: Mutex<HashMap<UnitId, (u64, Option<u64>)>>,
    /// Led units whose archive has a head or a segment: it was archived
    /// before (by this node or another leader).
    archived: Mutex<std::collections::HashSet<UnitId>>,
}

impl std::fmt::Debug for Archiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Archiver")
            .field("cfg", &self.cfg)
            .finish_non_exhaustive()
    }
}

/// Whether a unit is archived: a tenant's own unit, its shard units and
/// its stream partition groups (SE1677). The node unit and the reserved
/// tenant's are not.
#[must_use]
pub fn is_tenant_unit(u: UnitId) -> bool {
    u != NODE_UNIT && u.0 != keys::META_TENANT
}

/// The tenant a unit is archived under: a shard unit's or partition
/// group's tenant, else the unit itself (a tenant's own unit). Each unit's
/// segments and head live under its tenant's location and key
/// (`t<tenant>/log/u<unit>/`), so a tenant's archive holds all of them.
#[must_use]
pub fn tenant_of(u: UnitId) -> u64 {
    crate::units::owner(u).map_or(u.0, |(t, _)| t)
}

impl Archiver {
    /// An archiver.
    #[must_use]
    pub fn new(cfg: ArchiveConfig) -> Archiver {
        Archiver {
            cfg,
            waiting: Mutex::new(HashMap::new()),
            running: Mutex::new(()),
            led: Mutex::new(std::collections::HashSet::new()),
            checked: Mutex::new(HashMap::new()),
            no_head: Mutex::new(std::collections::HashSet::new()),
            floor_moved: Mutex::new(HashMap::new()),
            rebase: Mutex::new(std::collections::HashSet::new()),
            stalled: Mutex::new(HashMap::new()),
            let_go: Mutex::new((0, 0)),
            heads: Mutex::new(HashMap::new()),
            archived: Mutex::new(std::collections::HashSet::new()),
        }
    }

    /// Whether a unit led here has an archive already (a head or a
    /// segment), as this node's last pass saw it: closing it before a cut
    /// makes its archive complete through more (SE2080).
    #[must_use]
    pub fn has_archive(&self, u: UnitId) -> bool {
        lock(&self.archived).contains(&u)
    }

    /// The commit timestamp a led unit's archive is complete through, as
    /// this node wrote or read its head (SE2080); `None`: not led here, or
    /// not known.
    #[must_use]
    pub fn complete_of(&self, u: UnitId) -> Option<u64> {
        lock(&self.heads).get(&u).and_then(|(_, c)| *c)
    }

    /// The last index a led unit's archive holds, as this node wrote or read
    /// its head; `None`: not led here (at its last pass), or not known.
    #[must_use]
    pub fn head_of(&self, u: UnitId) -> Option<u64> {
        lock(&self.heads).get(&u).map(|(h, _)| *h)
    }

    /// The led units whose archive is failing now, by unit (SE1161).
    #[must_use]
    pub fn stalls(&self) -> Vec<Stall> {
        let mut v: Vec<Stall> = lock(&self.stalled)
            .iter()
            .map(|(u, s)| Stall {
                unit: u.0,
                secs: s.since.elapsed().as_secs(),
                error: s.error.clone(),
                passes: s.passes,
                gap: s.gap,
            })
            .collect();
        v.sort_by_key(|s| s.unit);
        v
    }

    /// Floors let go since this archiver started: (led units' (SE1161),
    /// followed units' (SE1150)).
    #[must_use]
    pub fn floors_let_go(&self) -> (u64, u64) {
        *lock(&self.let_go)
    }

    /// A tenant whose backup after a gap failed: it is due again (the
    /// service retries it when the location answers).
    pub fn rebase_again(&self, tenant: u64) {
        lock(&self.rebase).insert(tenant);
    }

    /// A led unit's archive failed this pass with `error`.
    fn note_stall(&self, u: UnitId, error: &str) {
        let mut m = lock(&self.stalled);
        let e = m.entry(u).or_insert_with(|| Stalled {
            since: Instant::now(),
            error: String::new(),
            passes: 0,
            gap: None,
        });
        error.clone_into(&mut e.error);
        e.passes += 1;
        if e.passes == 1 || e.passes.is_power_of_two() {
            tracing::warn!(
                unit = u.0,
                passes = e.passes,
                stalled_s = e.since.elapsed().as_secs(),
                error,
                "archive stalled: the unit's archive can't upload; its log is held until it can, up to a bound"
            );
        }
    }

    /// A led unit's archive succeeded: it isn't stalled (a gap it made
    /// stays recorded until the backup after it).
    fn clear_stall(&self, u: UnitId) {
        let mut m = lock(&self.stalled);
        if let Some(s) = m.get(&u) {
            if s.gap.is_none() {
                m.remove(&u);
            } else if s.passes > 0 {
                tracing::info!(
                    unit = u.0,
                    stalled_s = s.since.elapsed().as_secs(),
                    "archive: the unit's archive uploads again (after a gap; a new backup is due)"
                );
                let gap = s.gap;
                m.insert(
                    u,
                    Stalled {
                        since: Instant::now(),
                        error: String::new(),
                        passes: 0,
                        gap,
                    },
                );
            }
        }
    }

    /// The backup after `tenant`'s archive gap was taken: the gap is
    /// covered.
    pub fn rebased(&self, tenant: u64) {
        let u = Engine::unit_of_tenant(tenant);
        let mut m = lock(&self.stalled);
        if m.get(&u).is_some_and(|s| s.passes == 0) {
            m.remove(&u);
        } else if let Some(s) = m.get_mut(&u) {
            s.gap = None;
        }
    }

    /// Tenants whose archive got a gap here since the last call (each needs
    /// a new backup to restore moments after it).
    pub fn take_rebase(&self) -> Vec<u64> {
        lock(&self.rebase).drain().collect()
    }

    /// Holds the log for each tenant unit `wanted` accepts that isn't held
    /// yet, from the oldest entry the log still has: the archive of a unit
    /// starts there. A unit `released` names (backups off) has its floor
    /// moved to its applied index, so the log isn't kept for it.
    ///
    /// # Errors
    /// The engine failed to store the floors.
    pub fn hold(
        &self,
        engine: &Engine,
        wanted: &dyn Fn(UnitId) -> bool,
        released: &dyn Fn(UnitId) -> bool,
    ) -> Result<()> {
        let mut set = Vec::new();
        // Units whose birth the engine holds (SE2225) and this pass took
        // over: the archive holds them, or their tenant's backups are off.
        let mut taken = Vec::new();
        let born: std::collections::HashSet<UnitId> =
            engine.born_holds().into_iter().map(|(u, _)| u).collect();
        for (u, applied) in engine.units() {
            if !is_tenant_unit(u) {
                continue;
            }
            let floor = engine.log_floor_of(u, FLOOR);
            if wanted(u) {
                if floor.is_none() {
                    let first = engine.log_first_index_of(u).unwrap_or(applied + 1);
                    // Held from its birth: the archive starts there.
                    let first = engine
                        .log_floor_of(u, Engine::BORN_FLOOR)
                        .map_or(first, |b| first.min(b + 1));
                    set.push((u, first.saturating_sub(1)));
                }
                if born.contains(&u) {
                    taken.push(u);
                }
            } else if released(u) {
                if floor.is_some_and(|f| f < applied) {
                    // Only a tenant whose backups are off; a tenant whose
                    // storage failed to open keeps its floor.
                    set.push((u, applied));
                }
                if born.contains(&u) {
                    taken.push(u);
                }
            }
        }
        engine.set_log_floors(FLOOR, &set)?;
        for u in taken {
            engine.release_born_hold(u)?;
        }
        Ok(())
    }

    /// Holds a unit a split gave birth to from its first entry (SE2042),
    /// unless something holds it already: called as the cutover that
    /// completes it is applied, before its log has any entry. Its log
    /// starts after the unit's applied index then (the split's
    /// `init_index`). A tenant whose backups are off has the floor moved
    /// to its applied index at the next pass, as any of its units.
    ///
    /// # Errors
    /// The engine failed to read the unit's applied index or to store the
    /// floor.
    pub fn hold_born(engine: &Engine, u: UnitId) -> Result<()> {
        if engine.log_floor_of(u, FLOOR).is_none() {
            let applied = engine.state_machine().applied_index(u)?;
            let first = engine.log_first_index_of(u).unwrap_or(applied + 1);
            let mut at = first.saturating_sub(1).min(applied);
            // The engine held it from its birth (SE2225).
            if let Some(b) = engine.log_floor_of(u, Engine::BORN_FLOOR) {
                at = at.min(b);
            }
            engine.set_log_floors(FLOOR, &[(u, at)])?;
        }
        // The archive's floor holds it now: the engine's own goes.
        engine.release_born_hold(u)
    }

    /// One pass: closes and uploads the segments that are due. With
    /// `force`, everything applied is uploaded now. `target_for` gives a
    /// tenant's storage, or `None` when its backups are off. `leads` says
    /// whether this node archives a unit: it leads it (a one-node engine
    /// leads every unit). A unit this node only follows has its floor kept
    /// at the archive's head (SE762), unless `heads_here` says a follower
    /// here can't read the tenant's head (its location is the leader's own
    /// directory): then it holds no floor (SE1536).
    ///
    /// # Errors
    /// Holding the log failed. A unit's upload failure is reported, not
    /// returned.
    pub fn pass(
        &self,
        engine: &Engine,
        target_for: &dyn Fn(u64) -> Result<Option<Arc<dyn BackupTarget>>>,
        keys: &dyn KeyProvider,
        leads: &dyn Fn(UnitId) -> bool,
        heads_here: &dyn Fn(u64) -> bool,
        force: bool,
    ) -> Result<PassReport> {
        self.pass_forcing(engine, target_for, keys, leads, heads_here, &|_| force)
    }

    /// [`Archiver::pass`], uploading everything applied now only for the
    /// units `forced` names (a restore's tenant, SE2080); the others as due.
    ///
    /// # Errors
    /// As [`Archiver::pass`].
    #[allow(clippy::too_many_lines)] // the roles, then each unit's step
    pub fn pass_forcing(
        &self,
        engine: &Engine,
        target_for: &dyn Fn(u64) -> Result<Option<Arc<dyn BackupTarget>>>,
        keys: &dyn KeyProvider,
        leads: &dyn Fn(UnitId) -> bool,
        heads_here: &dyn Fn(u64) -> bool,
        forced: &dyn Fn(UnitId) -> bool,
    ) -> Result<PassReport> {
        // One pass at a time: two could move a floor back.
        let _one = lock(&self.running);
        let mut report = PassReport::default();
        let mut targets: HashMap<UnitId, Arc<dyn BackupTarget>> = HashMap::new();
        let mut off: std::collections::HashSet<UnitId> = std::collections::HashSet::new();
        let mut follow: std::collections::HashSet<UnitId> = std::collections::HashSet::new();
        // Every commit at or below this is in the overlay here before the
        // proposed indexes below are read: on a unit no other node can
        // lead, an archive that reaches that index is complete through it
        // (SE1940, SE2080). The clock's now is observed first, as a read at
        // now would: an idle node's visible timestamp is otherwise its last
        // commit's, and a moment since then would never be complete.
        let visible = {
            let shared = engine.txn_shared();
            shared.observe(shared.now());
            shared.visible_ts().0
        };
        // Shard units whose whole span retired, read before the applied
        // indexes: an archive that reaches them holds the unit's every
        // commit (SE2080).
        let retired: std::collections::HashSet<UnitId> = engine
            .units()
            .into_iter()
            .map(|(u, _)| u)
            .filter(|u| wholly_retired(engine, *u))
            .collect();
        // Each unit's proposed index right after `visible`: every commit at
        // or below it has an index at or below this. A unit nobody else
        // leads, forced here, gets a moment to apply what was in flight
        // then, so its archive can reach that index (SE2080).
        let proposed: HashMap<UnitId, u64> = engine
            .units()
            .into_iter()
            .map(|(u, _)| (u, engine.consensus().proposed_index(u)))
            .collect();
        let settle_by = Instant::now() + SETTLE;
        for (u, p) in &proposed {
            if is_tenant_unit(*u) && forced(*u) && !engine.is_replicated_unit(*u) {
                while engine.consensus().applied_index(*u) < *p && Instant::now() < settle_by {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        let units = engine.units();
        for &(u, applied) in &units {
            if !is_tenant_unit(u) {
                continue;
            }
            let led = leads(u);
            if led {
                lock(&self.no_head).remove(&u);
            } else {
                // A follower reads the tenant's settings only when its
                // head check is due: most of what a node holds it doesn't
                // lead, and its catalog may not be cached here.
                follow.insert(u);
                if !self.follow_due(u, applied) {
                    if lock(&self.no_head).contains(&u) {
                        off.insert(u);
                    }
                    continue;
                }
            }
            match target_for(tenant_of(u)) {
                Ok(Some(_)) if !led && !heads_here(tenant_of(u)) => {
                    // Its head is where only the leader reads it: no
                    // floor, checked again as a head read would be.
                    lock(&self.checked).insert(u, (Instant::now(), applied));
                    lock(&self.no_head).insert(u);
                    off.insert(u);
                }
                Ok(Some(t)) => {
                    lock(&self.no_head).remove(&u);
                    targets.insert(u, t);
                }
                Ok(None) => {
                    lock(&self.no_head).remove(&u);
                    off.insert(u);
                }
                Err(e) => report.failed.push((u.0, e.to_string())),
            }
        }
        // Every replica holds its log from the oldest entry it has, from
        // the first time it sees the unit, until the archive's head says
        // what it may drop.
        let unheld = |u: UnitId| !off.contains(&u) && engine.log_floor_of(u, FLOOR).is_none();
        self.hold(
            engine,
            &|u| targets.contains_key(&u) || (follow.contains(&u) && unheld(u)),
            &|u| off.contains(&u),
        )?;
        let prev_led = lock(&self.led).clone();
        let mut now_led = std::collections::HashSet::new();
        for (u, applied) in units {
            // Only what the log has synced: an entry applied but not yet
            // durable could vanish in a power loss after it was archived.
            let synced = applied.min(engine.consensus().durable_index(u));
            let rule = Completes {
                replicated: engine.is_replicated_unit(u),
                visible: (synced == applied).then_some(visible),
                proposed: proposed
                    .get(&u)
                    .copied()
                    .unwrap_or_else(|| engine.consensus().proposed_index(u)),
                retired_at: (synced == applied && retired.contains(&u)).then_some(applied),
            };
            let applied = synced;
            if follow.contains(&u) {
                report.followed += 1;
                lock(&self.waiting).remove(&u);
                if let Some(target) = targets.get(&u)
                    && let Err(e) = self.follow_head(engine, target.as_ref(), keys, u, applied)
                {
                    tracing::debug!(unit = u.0, error = %e, "reading the archive's head failed; the log stays held");
                }
                // Not led here (any more): not this node's stall.
                lock(&self.stalled).remove(&u);
                match self.bound_follower(engine, u, applied) {
                    Ok(true) => {
                        report.floors_let_go += 1;
                        lock(&self.let_go).1 += 1;
                    }
                    Ok(false) => {}
                    Err(e) => report.failed.push((u.0, e.to_string())),
                }
                continue;
            }
            let Some(target) = targets.get(&u) else {
                if off.contains(&u) {
                    // Backups off for its tenant: not a stall, whatever an
                    // earlier pass noted (one that couldn't read the
                    // settings yet, SE2490).
                    lock(&self.stalled).remove(&u);
                    continue;
                }
                // Led, its archive on, and its location failed to open or
                // its settings to read: stalled (SE1161).
                if !off.contains(&u)
                    && let Some((_, e)) = report.failed.iter().find(|(t, _)| *t == u.0)
                {
                    let e = e.clone();
                    self.leader_stalled(engine, u, applied, &e, &mut report);
                }
                continue;
            };
            if self.led_step(
                engine,
                target.as_ref(),
                keys,
                u,
                applied,
                &rule,
                forced(u),
                !prev_led.contains(&u),
                &mut report,
            ) {
                now_led.insert(u);
            }
        }
        lock(&self.heads).retain(|u, _| now_led.contains(u));
        lock(&self.archived).retain(|u| now_led.contains(u));
        *lock(&self.led) = now_led;
        Ok(report)
    }

    /// One unit's pass (SE2426 (c), review20 L1): what [`Archiver::pass_forcing`]
    /// does for `u` alone, everything applied uploaded, touching no other
    /// unit's floor, head or led state. Waits for a pass in progress only
    /// until `deadline` (`Ok(false)`: it didn't run); `Ok(true)` when it ran
    /// (or `u` isn't led here, or its tenant's backups are off: nothing to
    /// do).
    ///
    /// # Errors
    /// The location or the engine failed for `u`.
    #[allow(clippy::too_many_arguments)] // the pass's inputs for one unit
    pub fn pass_unit(
        &self,
        engine: &Engine,
        target_for: &dyn Fn(u64) -> Result<Option<Arc<dyn BackupTarget>>>,
        keys: &dyn KeyProvider,
        leads: &dyn Fn(UnitId) -> bool,
        u: UnitId,
        deadline: Instant,
    ) -> Result<bool> {
        // One pass at a time (two could move a floor back), but never
        // waited for past the caller's bound.
        let _one = loop {
            match self.running.try_lock() {
                Ok(g) => break g,
                Err(std::sync::TryLockError::Poisoned(p)) => break p.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => {
                    if Instant::now() >= deadline {
                        return Ok(false);
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        };
        if !is_tenant_unit(u) || !leads(u) {
            return Ok(true);
        }
        let Some(target) = target_for(tenant_of(u))? else {
            return Ok(true);
        };
        let visible = {
            let shared = engine.txn_shared();
            shared.observe(shared.now());
            shared.visible_ts().0
        };
        let retired = wholly_retired(engine, u);
        let proposed = engine.consensus().proposed_index(u);
        if !engine.is_replicated_unit(u) {
            let settle_by = (Instant::now() + SETTLE).min(deadline);
            while engine.consensus().applied_index(u) < proposed && Instant::now() < settle_by {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        self.hold(engine, &|x| x == u, &|_| false)?;
        let Some(applied) = engine
            .units()
            .into_iter()
            .find_map(|(x, a)| (x == u).then_some(a))
        else {
            return Ok(true);
        };
        let synced = applied.min(engine.consensus().durable_index(u));
        let rule = Completes {
            replicated: engine.is_replicated_unit(u),
            visible: (synced == applied).then_some(visible),
            proposed,
            retired_at: (synced == applied && retired).then_some(applied),
        };
        let taken_over = !lock(&self.led).contains(&u);
        let mut report = PassReport::default();
        if self.led_step(
            engine,
            target.as_ref(),
            keys,
            u,
            synced,
            &rule,
            true,
            taken_over,
            &mut report,
        ) {
            lock(&self.led).insert(u);
        }
        match report.failed.into_iter().next() {
            Some((_, e)) => Err(SprigError::internal(e)),
            None => Ok(true),
        }
    }

    /// One led unit's step of a pass (or of [`Archiver::pass_unit`]): its
    /// take-over when it wasn't led here on the last pass, then the upload
    /// of what is due (everything applied, when `forced`). Whether the unit
    /// counts as led here after it.
    #[allow(clippy::too_many_arguments)] // the pass's state for one unit
    fn led_step(
        &self,
        engine: &Engine,
        target: &dyn BackupTarget,
        keys: &dyn KeyProvider,
        u: UnitId,
        applied: u64,
        rule: &Completes,
        forced: bool,
        taken_over: bool,
        report: &mut PassReport,
    ) -> bool {
        let Some(mut floor) = engine.log_floor_of(u, FLOOR) else {
            return false;
        };
        report.led += 1;
        if taken_over {
            // Taken over (or the first pass): continue after the head.
            match self.take_over(engine, target, keys, u, floor, applied) {
                Ok(Some((f, gap))) => {
                    floor = f;
                    if gap {
                        report.gaps.push(u.0);
                        lock(&self.rebase).insert(tenant_of(u));
                    }
                }
                Ok(None) => return false,
                Err(e) => {
                    report.failed.push((u.0, e.to_string()));
                    self.leader_stalled(engine, u, applied, &e.to_string(), report);
                    return false;
                }
            }
        }
        if floor >= applied {
            lock(&self.waiting).remove(&u);
            // Nothing to upload, but the archive may be complete
            // through more than its head says (an idle unit here, a
            // retired shard unit): rewritten on a pass that uploads
            // everything, and once for a retired unit (SE2080).
            if forced || rule.retired_at.is_some() {
                self.refresh_head(target, keys, u, floor, rule);
            }
            // Nothing to upload: a stalled archive (its floor let go,
            // or the log idle) asks its location whether it answers.
            if lock(&self.stalled).get(&u).is_some_and(|s| s.passes > 0) {
                match read_head(target, keys, u) {
                    Ok(_) => self.clear_stall(u),
                    Err(e) => self.note_stall(u, &e.to_string()),
                }
            }
            return true;
        }
        let due = forced || {
            let mut w = lock(&self.waiting);
            let since = *w.entry(u).or_insert_with(Instant::now);
            since.elapsed() >= self.cfg.close_after
                || applied - floor >= self.cfg.segment_entries as u64
                // A bulk load's large entries: upload before the floor
                // holds what raft-engine would rewrite (SE1875), and
                // never more than a part of the leader's bound (SE1161).
                || due_by_bytes(&self.cfg, engine.log_bytes_above(u, floor))
        };
        if !due {
            return true;
        }
        // Behind (a bulk load outran the paced upload): at full speed
        // until the floor holds little again (SE1875).
        let behind = archive_behind(&self.cfg, engine.log_bytes_above(u, floor));
        match crate::target::unpaced_if(behind, || {
            self.archive_unit(engine, target, keys, u, floor, applied, rule)
        }) {
            Ok((segs, n, bytes, gap)) => {
                report.segments += segs;
                report.entries += n;
                report.bytes += bytes;
                if gap {
                    report.gaps.push(u.0);
                    lock(&self.rebase).insert(tenant_of(u));
                }
                lock(&self.waiting).remove(&u);
                self.clear_stall(u);
            }
            Err(e) => {
                tracing::warn!(unit = u.0, error = %e, "archiving a unit's log failed; retrying next pass");
                report.failed.push((u.0, e.to_string()));
                self.leader_stalled(engine, u, applied, &e.to_string(), report);
            }
        }
        true
    }

    /// Rewrites a led unit's head when the archive, ending at `last` with
    /// nothing left to upload, is complete through more than the head says
    /// (SE2080). Only a head this node read or wrote: the archive's last
    /// index is then known. A failure is logged; the next pass tries again.
    fn refresh_head(
        &self,
        target: &dyn BackupTarget,
        keys: &dyn KeyProvider,
        u: UnitId,
        last: u64,
        rule: &Completes,
    ) {
        let Some((head, known)) = lock(&self.heads).get(&u).copied() else {
            return;
        };
        if head != last {
            return;
        }
        let now = rule.of(known, None, last);
        if now <= known {
            return;
        }
        let r = keys
            .key_in(target, tenant_of(u))
            .and_then(|key| write_head(target, &key, u, last, now));
        match r {
            Ok(()) => {
                lock(&self.heads).insert(u, (last, now));
                lock(&self.archived).insert(u);
            }
            Err(e) => {
                tracing::debug!(unit = u.0, error = %e, "rewriting the archive's head failed; tried again next pass");
            }
        }
    }

    /// Whether a followed unit's head is due a read: never read, or
    /// `follow_every` since the last read and the log grew since.
    fn follow_due(&self, u: UnitId, applied: u64) -> bool {
        lock(&self.checked)
            .get(&u)
            .is_none_or(|(at, seen)| at.elapsed() >= self.cfg.follow_every && *seen < applied)
    }

    /// A follower's step: reads the unit's head and raises this node's
    /// floor to it (never above what is applied here).
    fn follow_head(
        &self,
        engine: &Engine,
        target: &dyn BackupTarget,
        keys: &dyn KeyProvider,
        u: UnitId,
        applied: u64,
    ) -> Result<()> {
        lock(&self.checked).insert(u, (Instant::now(), applied));
        let Some(head) = read_head(target, keys, u)? else {
            return Ok(());
        };
        let to = head.min(applied);
        if engine.log_floor_of(u, FLOOR).is_some_and(|f| f < to) {
            engine.set_log_floors(FLOOR, &[(u, to)])?;
            lock(&self.floor_moved).insert(u, (Instant::now(), to));
        }
        Ok(())
    }

    /// A follower's bound (SE1150): a floor that holds more than
    /// `follower_hold_bytes` of this replica's log, or stayed put longer
    /// than `follower_hold_age` while the log grew, moves to `applied`. The
    /// head it waits for may never come where this node reads it (each
    /// node archiving to a directory of its own: SE1118's 7.8 GB log on
    /// every follower), and a floor that never moves keeps the whole log
    /// on disk and makes every start read it. If this replica leads later,
    /// its archive continues after a gap and a new backup is taken at once
    /// (as after a snapshot, SE762). Returns whether it moved the floor.
    fn bound_follower(&self, engine: &Engine, u: UnitId, applied: u64) -> Result<bool> {
        let Some(floor) = engine.log_floor_of(u, FLOOR) else {
            return Ok(false);
        };
        let now = Instant::now();
        let since = {
            let mut m = lock(&self.floor_moved);
            let e = m.entry(u).or_insert((now, floor));
            if e.1 != floor {
                // Moved by another step (a head read, a lead).
                *e = (now, floor);
            }
            e.0
        };
        if floor >= applied {
            lock(&self.floor_moved).insert(u, (now, floor));
            return Ok(false);
        }
        let bytes = engine.log_bytes_above(u, floor);
        if !follower_floor_expired(&self.cfg, bytes, now.saturating_duration_since(since)) {
            return Ok(false);
        }
        engine.set_log_floors(FLOOR, &[(u, applied)])?;
        lock(&self.floor_moved).insert(u, (now, applied));
        tracing::warn!(
            unit = u.0,
            floor,
            to = applied,
            log_bytes = bytes,
            held_s = now.saturating_duration_since(since).as_secs(),
            "archive: a follower's floor held its log too long (no archive head moved it); it moves to the applied index. \
             If this node leads the unit later, its archive has a gap and a new backup is taken"
        );
        Ok(true)
    }

    /// A led unit's archive failed this pass (`error`): noted as stalled,
    /// and the leader's bound (SE1161) applied: a floor that holds more
    /// than `leader_hold_bytes` of the log, or stayed put longer than
    /// `leader_hold_age` while the log grew, moves to `applied`. The
    /// archive then has a gap after the floor it had; the tenant gets a new
    /// backup as soon as the location answers (the service retries it).
    fn leader_stalled(
        &self,
        engine: &Engine,
        u: UnitId,
        applied: u64,
        error: &str,
        report: &mut PassReport,
    ) {
        self.note_stall(u, error);
        let Some(floor) = engine.log_floor_of(u, FLOOR) else {
            return;
        };
        let now = Instant::now();
        let since = {
            let mut m = lock(&self.floor_moved);
            let e = m.entry(u).or_insert((now, floor));
            if e.1 != floor {
                *e = (now, floor);
            }
            e.0
        };
        if floor >= applied {
            return;
        }
        // Held since the floor last moved or the archive began failing,
        // whichever is later: an idle unit's floor may not have moved for
        // hours before its first failed pass.
        let stalled_since = lock(&self.stalled).get(&u).map_or(now, |s| s.since);
        let held = now.saturating_duration_since(since.max(stalled_since));
        let bytes = engine.log_bytes_above(u, floor);
        if !leader_floor_expired(&self.cfg, bytes, held) {
            return;
        }
        if let Err(e) = engine.set_log_floors(FLOOR, &[(u, applied)]) {
            report.failed.push((u.0, e.to_string()));
            return;
        }
        lock(&self.floor_moved).insert(u, (now, applied));
        lock(&self.waiting).remove(&u);
        {
            let mut m = lock(&self.stalled);
            if let Some(s) = m.get_mut(&u) {
                let first = s.gap.map_or(floor + 1, |(f, _)| f.min(floor + 1));
                s.gap = Some((first, applied));
            }
        }
        lock(&self.rebase).insert(tenant_of(u));
        lock(&self.let_go).0 += 1;
        report.leader_floors_let_go += 1;
        report.gaps.push(u.0);
        tracing::warn!(
            unit = u.0,
            floor,
            to = applied,
            log_bytes = bytes,
            held_s = held.as_secs(),
            error,
            "archive stalled past its bound: the leader's floor moves to the applied index and the archive has a gap; \
             a new backup is taken as soon as the backup location answers"
        );
    }

    /// A unit this node starts archiving: the floor moves up to the
    /// archive's head (the head object, else the newest segment), so the
    /// archive continues right after it. `None`: this replica hasn't
    /// applied the head yet; it tries again next pass. With the floor
    /// returned, whether the archive has a gap after the head: this
    /// replica's floor had moved past it (SE1150, or backups turned off
    /// and on), so it continues after its floor and a new backup is due.
    /// With it, the head as read (its index and complete-through) is kept
    /// for the passes that follow (SE2080).
    fn take_over(
        &self,
        engine: &Engine,
        target: &dyn BackupTarget,
        keys: &dyn KeyProvider,
        u: UnitId,
        floor: u64,
        applied: u64,
    ) -> Result<Option<(u64, bool)>> {
        let full = read_head_full(target, keys, u)?;
        let head = match full {
            Some((h, _)) => Some(h),
            None => segments(target, tenant_of(u), u.0)?
                .last()
                .map(|(_, last, _)| *last),
        };
        let r = match head {
            Some(h) if h > floor && h > applied => return Ok(None),
            Some(h) if h > floor => {
                engine.set_log_floors(FLOOR, &[(u, h)])?;
                tracing::info!(
                    unit = u.0,
                    from = h + 1,
                    "archive: this node continues the unit's archive"
                );
                (h, false)
            }
            Some(h) if h < floor => {
                tracing::warn!(
                    unit = u.0,
                    from = h + 1,
                    to = floor,
                    "archive gap: this node's floor had moved past the archive's head; it continues after its floor"
                );
                (floor, true)
            }
            // No head and no segment: nothing of this unit was archived.
            // A backup holding the unit at an index below this node's
            // floor leaves the entries between them in no archive (this
            // node joined by a snapshot, its voters all replaced before a
            // pass ran): a gap, so a new backup is asked for (SE2426). A
            // log from its first entry (floor 0) can leave no gap: the
            // manifests aren't listed then.
            None if floor > 0 => match backed_up_at(target, keys, u)? {
                Some(b) if b < floor => {
                    tracing::warn!(
                        unit = u.0,
                        from = b + 1,
                        to = floor,
                        "archive gap: nothing archived since the backup, and this node's log starts past it"
                    );
                    (floor, true)
                }
                _ => (floor, false),
            },
            _ => (floor, false),
        };
        // A head this node can continue from: its index is the floor (a
        // gap's floor is past it, and its complete-through still holds: it
        // speaks of the unit's log, whose earlier part a backup covers).
        match full {
            Some((h, c)) if h == r.0 => lock(&self.heads).insert(u, (h, c)),
            _ => lock(&self.heads).insert(u, (r.0, None)),
        };
        if head.is_some() {
            lock(&self.archived).insert(u);
        }
        Ok(Some(r))
    }

    /// Uploads `floor+1 ..= applied` of `u` in segments, writing the head
    /// and raising the floor after each. Each head says what the archive
    /// is complete through by `rule` (SE2080). Returns (segments, entries,
    /// bytes, whether the log had a gap after the floor).
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)] // the reads, the cut, the upload
    fn archive_unit(
        &self,
        engine: &Engine,
        target: &dyn BackupTarget,
        keys: &dyn KeyProvider,
        u: UnitId,
        mut floor: u64,
        applied: u64,
        rule: &Completes,
    ) -> Result<(u64, u64, u64, bool)> {
        let key = keys.key_in(target, tenant_of(u))?;
        let replicated = engine.is_replicated_unit(u);
        let (mut segs, mut n, mut bytes, mut gap) = (0u64, 0u64, 0u64, false);
        // Indexes per read, sized from the entries read so far so that one
        // read brings about what the segment has room for (SE903): a bulk
        // load's entries are up to 1 MiB each, and 1024 of them in one read
        // held a gigabyte at once.
        let mut step: u64 = FIRST_READ;
        let mut per_index_est: u64 = 0;
        'segments: while floor < applied {
            // Read in steps, cutting the segment at its size limits.
            let mut seg: Vec<LogEntry> = Vec::new();
            let mut seg_bytes = 0usize;
            let mut next = floor + 1;
            'fill: while next <= applied {
                let to = (next + step).min(applied + 1);
                let first_held = engine.log_first_index_of(u);
                if seg.is_empty() && first_held.is_some_and(|f| f > next) {
                    // The log was trimmed past the floor (it was set too
                    // late, by an older binary, or this replica was given
                    // a snapshot): the archive has a gap here, which
                    // restores refuse to cross. Go on from the oldest
                    // entry held.
                    let f = first_held.unwrap_or(next);
                    tracing::warn!(
                        unit = u.0,
                        from = next,
                        to = f - 1,
                        "archive gap: the log no longer holds these entries"
                    );
                    engine.set_log_floors(FLOOR, &[(u, f - 1)])?;
                    floor = f - 1;
                    next = f;
                    gap = true;
                    continue;
                }
                // At most what the segment still has room for (at least
                // one entry): a guess from small entries read before (DDL
                // ahead of a bulk load) once made one read bring hundreds
                // of bulk entries, a few hundred MB at once.
                let room_now = self.cfg.segment_bytes.saturating_sub(seg_bytes).max(1) as u64;
                let (got, upto) = unit_entries(engine, u, next, to, room_now)?;
                let to = if replicated {
                    upto.clamp(next + 1, to)
                } else {
                    to
                };
                if !replicated && got.is_empty() {
                    break;
                }
                let read: usize = got.iter().map(|e| e.data.len()).sum();
                // Never below half the last estimate: a read of indexes
                // without payloads (a replicated log's) made the next step
                // 472 bulk entries, 266 MB in one read (SE1115).
                let per_index = (read as u64 / (to - next).max(1))
                    .max(per_index_est / 2)
                    .max(1);
                per_index_est = per_index;
                let room = self
                    .cfg
                    .segment_bytes
                    .saturating_sub(seg_bytes + read)
                    .max(1) as u64;
                step = (room / per_index).clamp(1, MAX_READ);
                for e in got {
                    if e.index < next || (!replicated && e.index != next) {
                        return Err(SprigError::internal(format!(
                            "archive: unit {} log skips from {next} to {}",
                            u.0, e.index
                        )));
                    }
                    // A replicated log has indexes without a payload: the
                    // segment's range covers them.
                    seg_bytes += e.data.len();
                    next = e.index + 1;
                    seg.push(e);
                    if seg_bytes >= self.cfg.segment_bytes || seg.len() >= self.cfg.segment_entries
                    {
                        break 'fill;
                    }
                }
                if replicated {
                    next = next.max(to);
                }
            }
            let last = next - 1;
            if last <= floor {
                if seg.is_empty() && floor >= applied {
                    break 'segments;
                }
                return Err(SprigError::internal(format!(
                    "archive: unit {} log no longer holds entry {} (the archive has a gap)",
                    u.0,
                    floor + 1
                )));
            }
            if seg.is_empty() {
                // Only entries without a payload so far: nothing to
                // restore; they go with the next segment's range.
                break 'segments;
            }
            let first = floor + 1;
            let name = segment_name(tenant_of(u), u.0, first, last);
            let entries = seg.len() as u64;
            let len = segment_len(&seg);
            // The highest closed timestamp in the segment (SE2006).
            let closed = seg
                .iter()
                .filter_map(|e| sprig_engine::closed::closed_of(u, &e.data))
                .max();
            let sealed = key.seal_built(&name, len, |out| encode_segment_into(out, u.0, seg))?;
            target.put(&name, &sealed)?;
            drop(sealed);
            let known = lock(&self.heads).get(&u).and_then(|(_, c)| *c);
            let complete = rule.of(known, closed, last);
            write_head(target, &key, u, last, complete)?;
            lock(&self.heads).insert(u, (last, complete));
            lock(&self.archived).insert(u);
            engine.set_log_floors(FLOOR, &[(u, last)])?;
            segs += 1;
            n += entries;
            bytes += seg_bytes as u64;
            floor = last;
        }
        Ok((segs, n, bytes, gap))
    }
}

/// How a led unit's archive is complete through a timestamp, for one pass
/// (SE2080).
#[derive(Debug, Clone, Copy)]
struct Completes {
    /// Whether another node can lead the unit: then only closed
    /// timestamps count.
    replicated: bool,
    /// The node's visible timestamp taken before the pass, when the unit's
    /// applied entries are synced (an archive stopping before them isn't
    /// complete through it).
    visible: Option<u64>,
    /// The unit's proposed index, read after `visible`: every commit at or
    /// below it has an index at or below this (SE1948).
    proposed: u64,
    /// For a shard unit whose whole span retired: the applied index read
    /// after that (an archive reaching it holds every commit of the unit).
    retired_at: Option<u64>,
}

impl Completes {
    /// What the archive is complete through once it holds every entry up
    /// to `last`, given what it was complete through before (`known`) and
    /// the highest closed timestamp among the entries just added.
    fn of(&self, known: Option<u64>, closed: Option<u64>, last: u64) -> Option<u64> {
        if self.retired_at.is_some_and(|a| last >= a) {
            return Some(u64::MAX);
        }
        let mut c = known.max(closed);
        if !self.replicated
            && let Some(v) = self.visible
            && last >= self.proposed
        {
            c = c.max(Some(v));
        }
        c
    }
}

/// Whether `u` is a shard unit whose whole span retired here (it split
/// again or merged away, so it takes no commit after its cutover, SE1947)
/// and that holds no prepare record (a part of a commit across units still
/// to land).
fn wholly_retired(engine: &Engine, u: UnitId) -> bool {
    matches!(
        crate::units::owner(u),
        Some((_, crate::units::Extra::Shard(_)))
    ) && engine
        .split_states(u)
        .iter()
        .any(|s| s.phase == sprig_engine::shards::Phase::Retired)
        && matches!(
            sprig_engine::txn::has_prepare_records(engine.store().as_ref(), u.0),
            Ok(false)
        )
}

/// The committed entries `from..to` of `u`, from whichever log holds it,
/// and the index the read stopped at: a replicated log stops once the
/// entries read hold more than `max_bytes` (at least one); the local log
/// reads the whole range.
fn unit_entries(
    engine: &Engine,
    u: UnitId,
    from: u64,
    to: u64,
    max_bytes: u64,
) -> Result<(Vec<LogEntry>, u64)> {
    if engine.is_replicated_unit(u) {
        return match engine.replicated_log() {
            Some(r) => r.entries_capped(u, from, to, max_bytes),
            None => Ok((Vec::new(), to)),
        };
    }
    Ok((engine.log().entries(u, from, to)?, to))
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The unit's head: the last log index archived, sealed.
///
/// # Errors
/// The storage failed, or the object doesn't open with this node's key.
pub fn read_head(
    target: &dyn BackupTarget,
    keys: &dyn KeyProvider,
    u: UnitId,
) -> Result<Option<u64>> {
    Ok(read_head_full(target, keys, u)?.map(|(last, _)| last))
}

/// `u`'s head: the last index archived, and the commit timestamp the
/// archive is complete through (SE2080; `u64::MAX`: every one), `None` when
/// not known (a head written before SE2080, or a unit no closed timestamp
/// was archived for yet).
///
/// # Errors
/// The storage failed, or the head is malformed.
pub fn read_head_full(
    target: &dyn BackupTarget,
    keys: &dyn KeyProvider,
    u: UnitId,
) -> Result<Option<(u64, Option<u64>)>> {
    head_with(target, &keys.key_in(target, tenant_of(u))?, u)
}

/// [`read_head_full`] with the tenant's key at hand.
///
/// # Errors
/// As [`read_head_full`].
pub fn head_with(
    target: &dyn BackupTarget,
    key: &crate::crypt::DataKey,
    u: UnitId,
) -> Result<Option<(u64, Option<u64>)>> {
    let name = crate::head_name(tenant_of(u), u.0);
    let Some(sealed) = target.get(&name)? else {
        return Ok(None);
    };
    let b = key.open(&name, &sealed)?;
    decode_head(&b)
        .map(Some)
        .ok_or_else(|| SprigError::internal(format!("archive: head {name} is malformed")))
}

/// A head body: `(last index, complete-through)`; see the module docs.
fn decode_head(b: &[u8]) -> Option<(u64, Option<u64>)> {
    let be = |s: &[u8]| -> Option<u64> { Some(u64::from_be_bytes(s.try_into().ok()?)) };
    match b.len() {
        8 => be(b).map(|l| (l, None)),
        16 => {
            let (last, c) = (be(&b[..8])?, be(&b[8..])?);
            let complete = match c {
                u64::MAX => Some(u64::MAX),
                c if c & COMPLETE_FLAG != 0 => Some(c & !COMPLETE_FLAG),
                // SE1940's visible timestamp: no promise.
                _ => None,
            };
            Some((last, complete))
        }
        _ => None,
    }
}

/// A head body for [`decode_head`].
fn encode_head(last: u64, complete: Option<u64>) -> Vec<u8> {
    let c = match complete {
        None => 0,
        Some(c) if c >= COMPLETE_FLAG => u64::MAX,
        Some(c) => c | COMPLETE_FLAG,
    };
    let mut b = last.to_be_bytes().to_vec();
    b.extend_from_slice(&c.to_be_bytes());
    b
}

/// Writes `u`'s head: the last index archived, and the commit timestamp
/// the archive is complete through (`None`: not known; SE2080).
fn write_head(
    target: &dyn BackupTarget,
    key: &crate::crypt::DataKey,
    u: UnitId,
    last: u64,
    complete: Option<u64>,
) -> Result<()> {
    let name = crate::head_name(tenant_of(u), u.0);
    target.put(&name, &key.seal(&name, &encode_head(last, complete))?)
}

/// Every unit with archived segments under `tenant`'s location
/// (`t<tenant>/log/u<unit>/`), in id order: its own unit, and its shard
/// units and partition groups (SE1677).
///
/// # Errors
/// The storage failed.
pub fn archived_units(target: &dyn BackupTarget, tenant: u64) -> Result<Vec<u64>> {
    let prefix = format!("t{tenant}/log/u");
    let mut out: Vec<u64> = target
        .list(&prefix)?
        .into_iter()
        .filter_map(|n| {
            let rest = n.strip_prefix(&prefix)?;
            let (unit, file) = rest.split_once('/')?;
            std::path::Path::new(file)
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("seg"))
                .then(|| unit.parse().ok())?
        })
        .collect();
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

/// The archived segments of `unit` of `tenant`: (first, last, name), by
/// first index.
///
/// # Errors
/// The storage failed.
pub fn segments(
    target: &dyn BackupTarget,
    tenant: u64,
    unit: u64,
) -> Result<Vec<(u64, u64, String)>> {
    segments_after(target, tenant, unit, None)
}

/// [`segments`] whose names sort after `after` (all of them when `None`),
/// listed with [`BackupTarget::list_after`]: only those are read from the
/// storage where it can start a listing past a name (SE2550).
///
/// # Errors
/// The storage failed.
pub fn segments_after(
    target: &dyn BackupTarget,
    tenant: u64,
    unit: u64,
    after: Option<&str>,
) -> Result<Vec<(u64, u64, String)>> {
    let prefix = format!("t{tenant}/log/u{unit:020}/");
    let names = match after {
        Some(a) => target.list_after(&prefix, a)?,
        None => target.list(&prefix)?,
    };
    let mut out: Vec<(u64, u64, String)> = names
        .into_iter()
        .filter_map(|n| {
            let base = n.strip_prefix(&prefix)?.strip_suffix(".seg")?;
            let (a, b) = base.split_once('-')?;
            Some((a.parse().ok()?, b.parse().ok()?, n.clone()))
        })
        .collect();
    out.sort();
    Ok(out)
}

/// Where a walk of a unit's archived segments stands (the gap check,
/// SE2550): the next index the segments must hold, and the name of the
/// last segment read, so the next walk lists only the names after it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GapWalk {
    /// The next index the archive must hold; `None`: a walk from the
    /// unit's first segment (a unit born after the backup, which restore
    /// reads from there) that has read none yet.
    pub need: Option<u64>,
    /// The name of the last segment read; `None`: none yet (the walk lists
    /// every segment).
    pub after: Option<String>,
}

impl GapWalk {
    /// A walk from a backup holding the unit at `index`: restore replays
    /// from `index + 1`.
    #[must_use]
    pub fn from_index(index: u64) -> GapWalk {
        GapWalk {
            need: Some(index + 1),
            after: None,
        }
    }

    /// A walk from the unit's first archived segment: restore's start for
    /// a unit the backup doesn't hold when its birth isn't replayed.
    #[must_use]
    pub fn from_first() -> GapWalk {
        GapWalk::default()
    }
}

/// A hole in a unit's archive: `at` is the first index missing, `next` the
/// first index of the segment after it (so `at..next` is missing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hole {
    /// The first index missing.
    pub at: u64,
    /// The first index archived after the hole.
    pub next: u64,
}

/// Walks `unit`'s segments from where `walk` stands, as restore's own gap
/// check does, reading only the names after `walk.after`; moves `walk` up
/// to the last segment that follows on. `Some`: a later segment starts past
/// the next index needed, a hole restore can't cross (the walk stops before
/// it, so the next call finds it again). `None`: the segments follow on, or
/// there are none past `walk`.
///
/// # Errors
/// The storage failed.
pub fn gap_walk(
    target: &dyn BackupTarget,
    tenant: u64,
    unit: u64,
    walk: &mut GapWalk,
) -> Result<Option<Hole>> {
    for (first, last, name) in segments_after(target, tenant, unit, walk.after.as_deref())? {
        let need = *walk.need.get_or_insert(first);
        if first > need {
            return Ok(Some(Hole {
                at: need,
                next: first,
            }));
        }
        walk.need = Some(need.max(last + 1));
        walk.after = Some(name);
    }
    Ok(None)
}

/// The first index after `index` that `unit`'s archived segments lack
/// while a later segment exists: a restore from a backup holding the unit
/// at `index` can't cross it (restore's own check). `None`: the segments
/// after `index` follow on from it, or there are none yet (SE2426 (b)).
///
/// # Errors
/// The storage failed.
pub fn gap_after(
    target: &dyn BackupTarget,
    tenant: u64,
    unit: u64,
    index: u64,
) -> Result<Option<u64>> {
    Ok(gap_walk(target, tenant, unit, &mut GapWalk::from_index(index))?.map(|h| h.at))
}

/// The applied index unit `u` had in its tenant's newest backup holding
/// it, if one does (SE2426).
fn backed_up_at(
    target: &dyn BackupTarget,
    keys: &dyn KeyProvider,
    u: UnitId,
) -> Result<Option<u64>> {
    let key = keys.key_in(target, tenant_of(u))?;
    Ok(crate::backup::list(target, &key, tenant_of(u))?
        .iter()
        .rev()
        .find_map(|m| m.units.iter().find(|x| x.unit == u.0).map(|x| x.index)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_heads_complete_through_reads_back_only_when_this_rule_wrote_it() {
        assert_eq!(decode_head(&encode_head(9, Some(77))), Some((9, Some(77))));
        assert_eq!(decode_head(&encode_head(9, None)), Some((9, None)));
        assert_eq!(
            decode_head(&encode_head(9, Some(u64::MAX))),
            Some((9, Some(u64::MAX)))
        );
        // SE1940's head: a visible timestamp, no promise.
        let mut v2 = 9u64.to_be_bytes().to_vec();
        v2.extend_from_slice(&77u64.to_be_bytes());
        assert_eq!(decode_head(&v2), Some((9, None)));
        // A v1 head: the index alone.
        assert_eq!(decode_head(&9u64.to_be_bytes()), Some((9, None)));
        assert_eq!(decode_head(&[1, 2, 3]), None);
    }

    #[test]
    fn closed_timestamps_make_a_replicated_units_archive_complete() {
        let replicated = Completes {
            replicated: true,
            visible: Some(500),
            proposed: 10,
            retired_at: None,
        };
        // The visible timestamp promises nothing for a unit another node
        // can lead; a closed timestamp does, and is never lowered.
        assert_eq!(replicated.of(None, None, 20), None);
        assert_eq!(replicated.of(None, Some(300), 20), Some(300));
        assert_eq!(replicated.of(Some(400), Some(300), 20), Some(400));
        let local = Completes {
            replicated: false,
            ..replicated
        };
        // A unit nobody else leads: the visible timestamp counts once the
        // archive reaches the index proposed after it.
        assert_eq!(local.of(None, None, 9), None);
        assert_eq!(local.of(None, None, 10), Some(500));
        assert_eq!(
            Completes {
                visible: None,
                ..local
            }
            .of(Some(7), None, 10),
            Some(7)
        );
        // A retired shard unit: every timestamp once its cutover is in.
        let retired = Completes {
            retired_at: Some(15),
            ..replicated
        };
        assert_eq!(retired.of(Some(5), None, 14), Some(5));
        assert_eq!(retired.of(Some(5), None, 15), Some(u64::MAX));
    }

    #[test]
    fn a_closed_timestamp_entry_is_found_in_a_segment() {
        let u = UnitId(42);
        let mut p = sprig_engine::log::Payload::new();
        p.put(
            sprig_engine::store::Cf::Data,
            &keys::unit_meta_key(u.0, b"closed_ts"),
            &77u64.to_be_bytes(),
        );
        let e = LogEntry::new(1, 5, p.into_bytes());
        assert_eq!(sprig_engine::closed::closed_of(u, &e.data), Some(77));
        let seg = decode_segment(u.0, &encode_segment(u.0, &[e])).unwrap();
        assert_eq!(
            seg[0].ts, 0,
            "a closed timestamp entry has no commit timestamp"
        );
    }
}
