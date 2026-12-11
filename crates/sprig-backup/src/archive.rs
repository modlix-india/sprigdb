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
const MAGIC: &[u8; 8] = b"SPRBKL1\0";
/// Indexes an archive pass reads first; later reads are sized from what
/// the earlier ones brought ([`MAX_READ`] at most).
const FIRST_READ: u64 = 16;
/// The most indexes one read of the log asks for.
const MAX_READ: u64 = 1024;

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
        }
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
        for (u, applied) in engine.units() {
            if !is_tenant_unit(u) {
                continue;
            }
            let floor = engine.log_floor_of(u, FLOOR);
            if wanted(u) {
                if floor.is_none() {
                    let first = engine.log_first_index_of(u).unwrap_or(applied + 1);
                    set.push((u, first.saturating_sub(1)));
                }
            } else if released(u) && floor.is_some_and(|f| f < applied) {
                // Only a tenant whose backups are off; a tenant whose
                // storage failed to open keeps its floor.
                set.push((u, applied));
            }
        }
        engine.set_log_floors(FLOOR, &set)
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
        if engine.log_floor_of(u, FLOOR).is_some() {
            return Ok(());
        }
        let applied = engine.state_machine().applied_index(u)?;
        let first = engine.log_first_index_of(u).unwrap_or(applied + 1);
        engine.set_log_floors(FLOOR, &[(u, first.saturating_sub(1).min(applied))])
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
    #[allow(clippy::too_many_lines)] // the roles, then each unit's step
    pub fn pass(
        &self,
        engine: &Engine,
        target_for: &dyn Fn(u64) -> Result<Option<Arc<dyn BackupTarget>>>,
        keys: &dyn KeyProvider,
        leads: &dyn Fn(UnitId) -> bool,
        heads_here: &dyn Fn(u64) -> bool,
        force: bool,
    ) -> Result<PassReport> {
        // One pass at a time: two could move a floor back.
        let _one = lock(&self.running);
        let mut report = PassReport::default();
        let mut targets: HashMap<UnitId, Arc<dyn BackupTarget>> = HashMap::new();
        let mut off: std::collections::HashSet<UnitId> = std::collections::HashSet::new();
        let mut follow: std::collections::HashSet<UnitId> = std::collections::HashSet::new();
        // Every commit at or below this is applied here before the applied
        // indexes below are read: a head written at an index at or past
        // them is complete through it (SE1940).
        let complete = engine.txn_shared().visible_ts().0;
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
            let complete = if synced == applied { complete } else { 0 };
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
            let Some(mut floor) = engine.log_floor_of(u, FLOOR) else {
                continue;
            };
            report.led += 1;
            if !prev_led.contains(&u) {
                // Taken over (or the first pass): continue after the head.
                match Self::take_over(engine, target.as_ref(), keys, u, floor, applied) {
                    Ok(Some((f, gap))) => {
                        floor = f;
                        if gap {
                            report.gaps.push(u.0);
                            lock(&self.rebase).insert(tenant_of(u));
                        }
                    }
                    Ok(None) => continue,
                    Err(e) => {
                        report.failed.push((u.0, e.to_string()));
                        self.leader_stalled(engine, u, applied, &e.to_string(), &mut report);
                        continue;
                    }
                }
            }
            now_led.insert(u);
            if floor >= applied {
                lock(&self.waiting).remove(&u);
                // Nothing to upload: a stalled archive (its floor let go,
                // or the log idle) asks its location whether it answers.
                if lock(&self.stalled).get(&u).is_some_and(|s| s.passes > 0) {
                    match read_head(target.as_ref(), keys, u) {
                        Ok(_) => self.clear_stall(u),
                        Err(e) => self.note_stall(u, &e.to_string()),
                    }
                }
                continue;
            }
            let due = force || {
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
                continue;
            }
            // Behind (a bulk load outran the paced upload): at full speed
            // until the floor holds little again (SE1875).
            let behind = archive_behind(&self.cfg, engine.log_bytes_above(u, floor));
            match crate::target::unpaced_if(behind, || {
                self.archive_unit(engine, target.as_ref(), keys, u, floor, applied, complete)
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
                    self.leader_stalled(engine, u, applied, &e.to_string(), &mut report);
                }
            }
        }
        *lock(&self.led) = now_led;
        Ok(report)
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
    fn take_over(
        engine: &Engine,
        target: &dyn BackupTarget,
        keys: &dyn KeyProvider,
        u: UnitId,
        floor: u64,
        applied: u64,
    ) -> Result<Option<(u64, bool)>> {
        let head = match read_head(target, keys, u)? {
            Some(h) => Some(h),
            None => segments(target, tenant_of(u), u.0)?
                .last()
                .map(|(_, last, _)| *last),
        };
        match head {
            Some(h) if h > floor && h > applied => Ok(None),
            Some(h) if h > floor => {
                engine.set_log_floors(FLOOR, &[(u, h)])?;
                tracing::info!(
                    unit = u.0,
                    from = h + 1,
                    "archive: this node continues the unit's archive"
                );
                Ok(Some((h, false)))
            }
            Some(h) if h < floor => {
                tracing::warn!(
                    unit = u.0,
                    from = h + 1,
                    to = floor,
                    "archive gap: this node's floor had moved past the archive's head; it continues after its floor"
                );
                Ok(Some((floor, true)))
            }
            _ => Ok(Some((floor, false))),
        }
    }

    /// Uploads `floor+1 ..= applied` of `u` in segments, writing the head
    /// and raising the floor after each. Returns (segments, entries, bytes,
    /// whether the log had a gap after the floor).
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)] // the reads, the cut, the upload
    fn archive_unit(
        &self,
        engine: &Engine,
        target: &dyn BackupTarget,
        keys: &dyn KeyProvider,
        u: UnitId,
        mut floor: u64,
        applied: u64,
        complete: u64,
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
            let sealed = key.seal_built(&name, len, |out| encode_segment_into(out, u.0, seg))?;
            target.put(&name, &sealed)?;
            drop(sealed);
            write_head(
                target,
                &key,
                u,
                last,
                if last >= applied { complete } else { 0 },
            )?;
            engine.set_log_floors(FLOOR, &[(u, last)])?;
            segs += 1;
            n += entries;
            bytes += seg_bytes as u64;
            floor = last;
        }
        Ok((segs, n, bytes, gap))
    }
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

/// `u`'s head: the last index archived, and the commit timestamp it is
/// complete through (0 for a head written before SE1940, or not known).
///
/// # Errors
/// The storage failed, or the head is malformed.
pub fn read_head_full(
    target: &dyn BackupTarget,
    keys: &dyn KeyProvider,
    u: UnitId,
) -> Result<Option<(u64, u64)>> {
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
) -> Result<Option<(u64, u64)>> {
    let name = crate::head_name(tenant_of(u), u.0);
    let Some(sealed) = target.get(&name)? else {
        return Ok(None);
    };
    let b = key.open(&name, &sealed)?;
    let be = |s: &[u8]| -> Option<u64> { Some(u64::from_be_bytes(s.try_into().ok()?)) };
    let parsed = match b.len() {
        8 => be(&b).map(|l| (l, 0)),
        16 => be(&b[..8]).zip(be(&b[8..])),
        _ => None,
    };
    parsed
        .map(Some)
        .ok_or_else(|| SprigError::internal(format!("archive: head {name} is malformed")))
}

/// Writes `u`'s head: the last index archived, and the commit timestamp
/// every commit at or below which is archived (0: not known; SE1940).
fn write_head(
    target: &dyn BackupTarget,
    key: &crate::crypt::DataKey,
    u: UnitId,
    last: u64,
    complete: u64,
) -> Result<()> {
    let name = crate::head_name(tenant_of(u), u.0);
    let mut b = last.to_be_bytes().to_vec();
    b.extend_from_slice(&complete.to_be_bytes());
    target.put(&name, &key.seal(&name, &b)?)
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
    let prefix = format!("t{tenant}/log/u{unit:020}/");
    let mut out: Vec<(u64, u64, String)> = target
        .list(&prefix)?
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
