//! The node's backup service: archive passes every few seconds, each
//! tenant's daily backup after `backup.daily_hour` (UTC) followed by its
//! retention, and the operations `sprigctl` asks for (backup now, list,
//! restore, verify).
//!
//! Operations that read or change a tenant's backups run one at a time
//! (retention must not remove the chunks of a backup still being written);
//! the archive runs beside them.
//!
//! On a replicated engine (SE762) only the replica leading a tenant's unit
//! archives it and takes its daily backup; the others keep their logs from
//! the archive's head on. The location must then be one every node reaches
//! (object storage, or a directory they share) and every node must have the
//! same key file: a leader change hands the archive and the daily backup to
//! another node, which continues where the last leader stopped.
//!
//! **Closed timestamps before a cut (SE2080).** A restore cuts every unit of
//! a tenant at the lowest timestamp its archive is complete through, which
//! comes from closed timestamps archived with the unit's log; those are
//! written only on demand (SE2006). So a pass that uploads everything
//! (`force`) first asks every tenant unit this node leads to close at the
//! node's clock; a restore and a restore check first ask every unit of
//! the tenant this node holds (a unit led elsewhere: its leader, which
//! archives the entry at its next due segment) and wait for the ones led
//! here before their pass; `backup_now` asks the same after its export.
//!
//! **Gaps away from the tenant's leader (SE2426).** A gap in a unit's
//! archive is noted on the node leading that unit, and a new backup is taken
//! there when it leads the tenant's own unit too. A unit led elsewhere (a
//! spread shard leader, own placement) can't take it: the tenant's leader
//! reads the archives of the tenant's units it holds and doesn't lead, at
//! most every `gap_check_every` (the newest backup's index for each unit,
//! then its head and, when that moved, its segments), and takes the backup
//! itself when the segments after the backup's index have a hole. Not for a
//! tenant archiving to this node's own directory (SE1536): the other
//! leaders' archives aren't readable here. A unit this node doesn't hold
//! can't be covered by a backup taken here and isn't read. Before a move
//! hands a unit's leadership over, its leader uploads its archive up to
//! what it applied ([`BackupService::archive_before_leaving`]): the target
//! may have joined by a snapshot, and once the last voter holding the
//! entries after the archive's head leaves, nobody holds them.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sprig_common::{Result, SprigError};
use sprig_engine::{Engine, UnitId};

use crate::archive::{ArchiveConfig, Archiver, PassReport, is_tenant_unit, tenant_of};
use crate::backup::{self, BackupManifest, BackupReport};
use crate::crypt::KeyProvider;
use crate::now_ms;
use crate::restore::{self, RestoreReport};
use crate::retention::{self, RetentionReport};
use crate::target::{BackupTarget, open_location};

const DAY_MS: u64 = 86_400_000;
/// How long a pass that needs closed timestamps waits for the units led
/// here to apply them (a unit holding a prepare record writes none until
/// it is resolved: SE2006); past it, the pass goes on with what it has.
const CLOSE_WAIT: Duration = Duration::from_secs(5);

/// A tenant's backup settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    /// `backup.enabled`.
    pub enabled: bool,
    /// `backup.pitr_days`.
    pub pitr_days: u64,
    /// `backup.daily_keep_days`.
    pub daily_keep_days: u64,
    /// `backup.location` (empty: the service's default).
    pub location: String,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            enabled: true,
            pitr_days: 7,
            daily_keep_days: 30,
            location: String::new(),
        }
    }
}

/// Reads a tenant's policy (the settings chain, in the gateway). An error:
/// the tenant's settings can't be read now (SE760); the tenant's archive
/// and backups wait, its log held, rather than run under other settings.
pub type PolicyFn = Arc<dyn Fn(u64) -> Result<Policy> + Send + Sync>;

/// Whether this node archives and backs up a unit (it leads it).
pub type LeadsFn = Arc<dyn Fn(UnitId) -> bool + Send + Sync>;

/// How the service runs.
#[derive(Clone)]
pub struct ServiceConfig {
    /// Scratch engines, staged chunks and restore markers.
    pub work_dir: PathBuf,
    /// The location used when a tenant's `backup.location` is empty.
    pub default_location: String,
    /// How often the background loop runs.
    pub tick: Duration,
    /// When archive segments close.
    pub archive: ArchiveConfig,
    /// Each tenant's settings.
    pub policy: PolicyFn,
    /// `backup.daily_hour` (UTC).
    pub daily_hour: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// `backup.rate_mb_per_sec`: how fast a backup may read the store
    /// (0: no limit).
    pub rate_mb_per_sec: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// Whether this node leads a unit; `None`: the engine's own view (a
    /// unit it doesn't replicate, or one it leads).
    pub leads: Option<LeadsFn>,
    /// Whether `default_location` is this node's own directory (no shared
    /// location configured): a replica here that doesn't lead a tenant's
    /// unit then keeps no archive floor for a tenant archiving there, as
    /// it can never read that archive's head (SE1536).
    pub default_is_local: bool,
}

impl std::fmt::Debug for ServiceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceConfig")
            .field("work_dir", &self.work_dir)
            .field("default_location", &self.default_location)
            .field("tick", &self.tick)
            .field("archive", &self.archive)
            .field("default_is_local", &self.default_is_local)
            .finish_non_exhaustive()
    }
}

struct Inner {
    engine: Engine,
    cfg: ServiceConfig,
    keys: Arc<dyn KeyProvider>,
    archiver: Archiver,
    targets: Mutex<HashMap<String, Arc<dyn BackupTarget>>>,
    ops: Mutex<()>,
    /// The UTC day each tenant's daily backup was last seen taken.
    daily: Mutex<HashMap<u64, u64>>,
    /// Per tenant this node leads: its newest backup's time (ms) as known
    /// here, else when this node started leading it (for the
    /// `BackupMissed` alert's gauge, [`BackupService::oldest_backup_ms`]).
    newest: Mutex<HashMap<u64, Newest>>,
    /// Tenants whose backup after an archive gap failed: when to try again
    /// and the wait after that (SE1161).
    rebase_retry: Mutex<HashMap<u64, (std::time::Instant, Duration)>>,
    /// Tenants whose last backup here was refused with 39560: the
    /// `BackupUnitsNotCovered` alert's gauge. A backup covers every unit
    /// (SE1676), so this stays empty; kept as a guard.
    refused: Mutex<std::collections::HashSet<u64>>,
    /// Partition groups whose marker is written ([`crate::units`]).
    marked: Mutex<std::collections::HashSet<u64>>,
    /// When each tenant led here last had its units' archives read for a
    /// gap away from here (SE2426 (b)).
    gap_checked: Mutex<HashMap<u64, std::time::Instant>>,
    /// Each tenant's newest backup as the gap check read it: its manifest's
    /// name, its time, and each unit's index in it.
    gap_newest: Mutex<HashMap<u64, NewestBackup>>,
    /// Units led elsewhere whose archive the gap check found whole: the
    /// backup (time) and head it was read at, so an unmoved head isn't
    /// listed again.
    gap_clean: Mutex<HashMap<UnitId, (u64, Option<u64>)>>,
    stop: AtomicBool,
}

/// A tenant's newest backup as the gap check read it (SE2426 (b)): its
/// manifest's object name, its time, and each unit's index in it.
type NewestBackup = (String, u64, Vec<(u64, u64)>);

/// What this node knows of a tenant's newest backup.
#[derive(Debug, Clone, Copy)]
struct Newest {
    /// The newest backup's time, or when this node started leading the
    /// tenant when it has none.
    ms: u64,
    /// Whether `ms` was read from the storage (else it's a first sight).
    listed: bool,
}

/// The backup service of one node's engine. Cheap to clone.
#[derive(Clone)]
pub struct BackupService {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for BackupService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupService")
            .field("cfg", &self.inner.cfg)
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl BackupService {
    /// Opens the service: finishes what a crash interrupted (a restore
    /// half-way is undone; scratch directories go).
    ///
    /// # Errors
    /// The work directory can't be created or read, or the store failed.
    pub fn open(
        engine: Engine,
        cfg: ServiceConfig,
        keys: Arc<dyn KeyProvider>,
    ) -> Result<BackupService> {
        std::fs::create_dir_all(&cfg.work_dir).map_err(|e| {
            SprigError::internal(format!("backup: create {}: {e}", cfg.work_dir.display()))
        })?;
        let undone = restore::recover(&engine, &cfg.work_dir)?;
        if !undone.is_empty() {
            tracing::warn!(?undone, "restores that stopped half-way were undone");
        }
        // A split's target is held from its birth (SE2042): until the
        // archive's next pass held it, a checkpoint could trim entries a
        // restore needs (after a backup that holds the unit, or because the
        // unit was born after it).
        let weak = engine.downgrade();
        let born: sprig_engine::shards::BornListener = Arc::new(move |b| {
            if let Some(e) = weak.upgrade()
                && is_tenant_unit(b.unit)
                && let Err(err) = Archiver::hold_born(&e, b.unit)
            {
                tracing::warn!(unit = b.unit.0, error = %err,
                    "archive: holding a new unit's log from its birth failed; the archive's next pass holds it");
            }
        });
        engine.on_unit_born(&born);
        // Units an earlier run gave birth to that the engine still holds
        // (SE2225: the birth was in the store before a crash, so no replay
        // tells it again): the archive takes them over now.
        for (u, _) in engine.born_holds() {
            let took = if is_tenant_unit(u) {
                Archiver::hold_born(&engine, u)
            } else {
                engine.release_born_hold(u)
            };
            if let Err(err) = took {
                tracing::warn!(unit = u.0, error = %err,
                    "archive: taking over a born unit's log hold failed; the archive's next pass takes it");
            }
        }
        Ok(BackupService {
            inner: Arc::new(Inner {
                archiver: Archiver::new(cfg.archive.clone()),
                engine,
                cfg,
                keys,
                targets: Mutex::new(HashMap::new()),
                ops: Mutex::new(()),
                daily: Mutex::new(HashMap::new()),
                newest: Mutex::new(HashMap::new()),
                rebase_retry: Mutex::new(HashMap::new()),
                refused: Mutex::new(std::collections::HashSet::new()),
                marked: Mutex::new(std::collections::HashSet::new()),
                gap_checked: Mutex::new(HashMap::new()),
                gap_newest: Mutex::new(HashMap::new()),
                gap_clean: Mutex::new(HashMap::new()),
                stop: AtomicBool::new(false),
            }),
        })
    }

    /// The engine it backs up.
    #[must_use]
    pub fn engine(&self) -> &Engine {
        &self.inner.engine
    }

    /// A tenant's policy.
    ///
    /// # Errors
    /// The tenant's settings can't be read now.
    pub fn policy(&self, tenant: u64) -> Result<Policy> {
        (self.inner.cfg.policy)(tenant)
    }

    /// Whether this node archives and backs up `unit`: it leads it, or the
    /// engine doesn't replicate it.
    #[must_use]
    pub fn leads(&self, unit: UnitId) -> bool {
        let i = &self.inner;
        match &i.cfg.leads {
            Some(f) => f(unit),
            None => !i.engine.is_replicated_unit(unit) || i.engine.leader_epoch(unit) != 0,
        }
    }

    /// The storage `tenant`'s backups go to (whether or not they're on).
    ///
    /// # Errors
    /// Its location can't be opened.
    pub fn target(&self, tenant: u64) -> Result<Arc<dyn BackupTarget>> {
        let p = self.policy(tenant)?;
        let loc = if p.location.trim().is_empty() {
            self.inner.cfg.default_location.clone()
        } else {
            p.location
        };
        let mut t = lock(&self.inner.targets);
        if let Some(x) = t.get(&loc) {
            return Ok(Arc::clone(x));
        }
        let x = open_location(&loc)?;
        t.insert(loc, Arc::clone(&x));
        Ok(x)
    }

    /// Whether a replica here that doesn't lead `tenant`'s units can read
    /// its archive's head: not when the tenant archives to the default
    /// location and that is this node's own directory (SE1536).
    fn heads_here(&self, tenant: u64) -> bool {
        !self.inner.cfg.default_is_local
            || self
                .policy(tenant)
                .is_ok_and(|p| !p.location.trim().is_empty())
    }

    fn enabled_target(&self, tenant: u64) -> Result<Option<Arc<dyn BackupTarget>>> {
        if self.policy(tenant)?.enabled {
            self.target(tenant).map(Some)
        } else {
            Ok(None)
        }
    }

    /// One archive pass (`force`: upload everything applied now, after
    /// closing at the node's clock every tenant unit led here that has an
    /// archive, entries this pass uploads, or a tenant with a backup, so
    /// each archive is complete through about now: SE2080). An idle unit
    /// of a tenant never backed up isn't closed here: that would start the
    /// archive of every idle tenant (and make its backup key) on every
    /// forced pass.
    ///
    /// # Errors
    /// See [`Archiver::pass`].
    pub fn archive_pass(&self, force: bool) -> Result<PassReport> {
        if force {
            let e = &self.inner.engine;
            let mut backed_up: HashMap<u64, bool> = HashMap::new();
            let led: Vec<UnitId> = e
                .units()
                .into_iter()
                .filter(|&(u, applied)| {
                    is_tenant_unit(u)
                        && self.leads(u)
                        && (self.inner.archiver.has_archive(u)
                            || e.log_floor_of(u, crate::archive::FLOOR)
                                .is_none_or(|f| f < applied)
                            || *backed_up
                                .entry(tenant_of(u))
                                .or_insert_with(|| self.has_backup(tenant_of(u))))
                })
                .map(|(u, _)| u)
                .collect();
            self.close_units(&led);
        }
        self.pass(&|_| force)
    }

    /// Whether `tenant`'s backup location holds a backup of it (its
    /// manifests listed, none opened: no key is read or made).
    fn has_backup(&self, tenant: u64) -> bool {
        self.enabled_target(tenant).ok().flatten().is_some_and(|t| {
            t.list(&format!("t{tenant}/backups/"))
                .is_ok_and(|l| !l.is_empty())
        })
    }

    /// [`BackupService::archive_pass`] without the closes, uploading
    /// everything applied now for the units `forced` names.
    fn pass(&self, forced: &dyn Fn(UnitId) -> bool) -> Result<PassReport> {
        let i = &self.inner;
        let r = i.archiver.pass_forcing(
            &i.engine,
            &|t| self.enabled_target(t),
            i.keys.as_ref(),
            &|u| self.leads(u),
            &|t| self.heads_here(t),
            forced,
        );
        self.mark_groups();
        r
    }

    /// Writes a marker for each partition group led here whose tenant's
    /// backups are on, once (SE1690): a restore of the tenant to a later
    /// moment from a backup that lacks the group (one made before SE1676)
    /// is refused, as the group's records aren't in it.
    fn mark_groups(&self) {
        let i = &self.inner;
        for (u, _) in i.engine.units() {
            let Some((t, crate::units::Extra::Group(_))) = crate::units::owner(u) else {
                continue;
            };
            if lock(&i.marked).contains(&u.0) || !self.leads(u) {
                continue;
            }
            let r = self.enabled_target(t).and_then(|target| match target {
                Some(target) => crate::units::mark(
                    target.as_ref(),
                    &i.keys.key_in(target.as_ref(), t)?,
                    t,
                    u.0,
                    now_ms(),
                )
                .map(|()| true),
                None => Ok(false),
            });
            match r {
                Ok(true) => {
                    lock(&i.marked).insert(u.0);
                }
                Ok(false) => {}
                Err(e) => {
                    tracing::debug!(tenant = t, unit = u.0, error = %e, "the partition group's backup marker wasn't written; tried again next pass");
                }
            }
        }
    }

    /// How many tenants this node leads had their last backup here refused
    /// with 39560 (a guard: a backup covers every unit since SE1676).
    #[must_use]
    pub fn units_not_covered(&self) -> usize {
        let mut r = lock(&self.inner.refused);
        r.retain(|t| self.leads(Engine::unit_of_tenant(*t)));
        r.len()
    }

    /// Notes a backup's outcome for [`BackupService::units_not_covered`].
    fn note_refusal(&self, tenant: u64, r: &Result<BackupReport>) {
        let refused =
            matches!(r, Err(e) if e.code() == Some(sprig_common::SprigCode::BackupUnitsNotCovered));
        let mut set = lock(&self.inner.refused);
        if refused {
            if set.insert(tenant)
                && let Err(e) = r
            {
                tracing::warn!(tenant, error = %e, "backup refused with 39560, but a backup covers every unit of a tenant: please report this");
            }
        } else if r.is_ok() {
            set.remove(&tenant);
        }
    }

    /// The led units whose archive is failing now (SE1161).
    #[must_use]
    pub fn archive_stalls(&self) -> Vec<crate::archive::Stall> {
        self.inner.archiver.stalls()
    }

    /// Archive floors let go since the service started: (led units'
    /// (SE1161), followed units' (SE1150)).
    #[must_use]
    pub fn archive_floors_let_go(&self) -> (u64, u64) {
        self.inner.archiver.floors_let_go()
    }

    /// Takes a backup of `tenant` now. Then every unit of the tenant is
    /// asked to close at the node's clock, so each unit's archive is soon
    /// complete through the backup's moment (at its leader's next segment,
    /// or the pass before a restore: SE2080).
    ///
    /// # Errors
    /// The engine or the storage failed.
    pub fn backup_now(&self, tenant: u64) -> Result<BackupReport> {
        let r = {
            let _g = lock(&self.inner.ops);
            self.backup_locked(tenant)
        }?;
        self.archive_tenant_now(tenant, false);
        Ok(r)
    }

    /// Asks each of `units` to close at the node's clock now (SE2006): a
    /// unit led elsewhere is asked of its leader; for the replicated units
    /// led here, waits until each applied a closed timestamp at or above
    /// it, asking again every 10 ms, for [`CLOSE_WAIT`] at most. Returns
    /// the timestamp asked for.
    pub fn close_units(&self, units: &[UnitId]) -> u64 {
        let e = &self.inner.engine;
        let want = e.txn_shared().now().0;
        let deadline = std::time::Instant::now() + CLOSE_WAIT;
        let mut left: Vec<UnitId> = units.to_vec();
        loop {
            left.retain(|u| {
                e.want_closed(*u, want);
                e.is_replicated_unit(*u) && e.leader_epoch(*u) != 0 && e.unit_readable_ts(*u) < want
            });
            if left.is_empty() {
                return want;
            }
            if std::time::Instant::now() >= deadline {
                tracing::info!(units = ?left.iter().map(|u| u.0).collect::<Vec<_>>(), want,
                    "backup: units led here didn't close in time (a prepare record open); the archive goes on without");
                return want;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Before a cut of `tenant` (a restore, its check, a backup's moment):
    /// asks every unit of it this node holds to close now, and with
    /// `upload` uploads the archive of the ones led here (SE2080). Nothing
    /// for a tenant this node doesn't hold (its archive is what it is).
    fn archive_tenant_now(&self, tenant: u64, upload: bool) -> bool {
        let e = &self.inner.engine;
        let held: std::collections::HashSet<UnitId> =
            e.units().into_iter().map(|(u, _)| u).collect();
        let units: Vec<UnitId> = crate::units::units_of(e, tenant)
            .into_iter()
            .filter(|u| held.contains(u))
            .collect();
        if units.is_empty() {
            return false;
        }
        self.close_units(&units);
        if upload && let Err(e) = self.pass(&|u| tenant_of(u) == tenant) {
            tracing::warn!(tenant, error = %e, "archive pass before a cut failed");
        }
        true
    }

    fn backup_locked(&self, tenant: u64) -> Result<BackupReport> {
        let i = &self.inner;
        let target = self.target(tenant)?;
        // Hold the log from here on before the export, so the archive
        // continues from the backup's index without a gap (any replica
        // holds its log until the archive's head passes it): every unit
        // of the tenant's, its shard units and partition groups too. Only
        // its own unit was held: a shard unit born just before the backup,
        // not held by an archive pass yet, could have its log trimmed by a
        // checkpoint before the next pass, past the backup's index
        // (SE2042: 39999 "a gap at log entry 6").
        if self.policy(tenant)?.enabled {
            i.archiver.hold(
                &i.engine,
                &|u| is_tenant_unit(u) && tenant_of(u) == tenant,
                &|_| false,
            )?;
        }
        let key = i.keys.key_in(target.as_ref(), tenant)?;
        let rate = (i.cfg.rate_mb_per_sec)().saturating_mul(1 << 20);
        let r = backup::take(
            &i.engine,
            target.as_ref(),
            &key,
            tenant,
            &i.cfg.work_dir,
            rate,
        );
        self.note_refusal(tenant, &r);
        let r = r?;
        self.saw_backup(tenant, r.manifest.taken_ms);
        // Moments from here on restore from this backup: an archive gap
        // before it no longer matters (SE1161).
        self.inner.archiver.rebased(tenant);
        Ok(r)
    }

    fn saw_backup(&self, tenant: u64, ms: u64) {
        let mut n = lock(&self.inner.newest);
        let e = n.entry(tenant).or_insert(Newest { ms, listed: true });
        if !e.listed || e.ms < ms {
            *e = Newest { ms, listed: true };
        }
    }

    /// The tenants whose own unit this node leads. A shard unit or
    /// partition group led here is no tenant (SE2441: its id was asked for
    /// as one, every pass, and failed 39072): the archive pass archives it
    /// under its tenant, and its tenant's backup, taken where the tenant's
    /// own unit is led, holds it (SE1676).
    fn led_tenants(&self) -> Vec<u64> {
        self.inner
            .engine
            .units()
            .into_iter()
            .map(|(u, _)| u)
            .filter(|&u| is_tenant_unit(u) && crate::units::owner(u).is_none() && self.leads(u))
            .map(|UnitId(t)| t)
            .collect()
    }

    /// For the `BackupMissed` alert: the oldest "newest backup" (ms) among
    /// the enabled tenants this node leads, a tenant without one counting
    /// from when this node started leading it; `None` when it leads none.
    /// Tenants it no longer leads drop out.
    #[must_use]
    pub fn oldest_backup_ms(&self) -> Option<u64> {
        let led: std::collections::HashSet<u64> = self.led_tenants().into_iter().collect();
        let mut n = lock(&self.inner.newest);
        n.retain(|t, _| led.contains(t));
        n.values().map(|x| x.ms).min()
    }

    /// Notes when this node starts leading each enabled tenant, and reads
    /// the newest backup of up to `budget` tenants not listed yet (spread
    /// over passes, so a node with many tenants lists a few at a time).
    fn track(&self, now: u64, budget: usize) {
        let led = self.led_tenants();
        let mut listed = 0usize;
        for t in led {
            if self.inner.stop.load(Ordering::Relaxed) {
                break;
            }
            let known = lock(&self.inner.newest).get(&t).copied();
            if known.is_some_and(|k| k.listed) {
                continue;
            }
            if !matches!(self.policy(t), Ok(p) if p.enabled) || !has_keys(&self.inner.engine, t) {
                lock(&self.inner.newest).remove(&t);
                continue;
            }
            if known.is_none() {
                lock(&self.inner.newest).insert(
                    t,
                    Newest {
                        ms: now,
                        listed: false,
                    },
                );
            }
            if listed >= budget {
                continue;
            }
            listed += 1;
            if let Ok(Some(m)) = self.list(t).map(|l| l.last().cloned()) {
                self.saw_backup(t, m.taken_ms);
            } else if let Some(k) = lock(&self.inner.newest).get_mut(&t) {
                // None stored yet: counted from the first sight.
                k.listed = true;
            }
        }
    }

    /// The backups of `tenant`, oldest first.
    ///
    /// # Errors
    /// The storage failed.
    pub fn list(&self, tenant: u64) -> Result<Vec<BackupManifest>> {
        let target = self.target(tenant)?;
        backup::list(
            target.as_ref(),
            &self.inner.keys.key_in(target.as_ref(), tenant)?,
            tenant,
        )
    }

    /// Restores `tenant` as of `to_ms` (newest archived state when `None`)
    /// into tenant `into`, which must hold nothing on the engine unless
    /// `replace` is set (see [`restore::restore_into`]); then takes `into`'s first backup, so its own archive has a base.
    ///
    /// # Errors
    /// See [`restore::restore_into`].
    pub fn restore(
        &self,
        tenant: u64,
        to_ms: Option<u64>,
        into: u64,
        replace: bool,
    ) -> Result<RestoreReport> {
        // Every unit closed and archived up to now where this node can
        // (SE2080); a tenant held elsewhere: recent moments still need what
        // this node's archive hasn't uploaded yet.
        if !self.archive_tenant_now(tenant, true)
            && self.recent(to_ms)
            && let Err(e) = self.pass(&|_| true)
        {
            tracing::warn!(error = %e, "archive pass before a restore failed");
        }
        let _g = lock(&self.inner.ops);
        let _running = crate::unfinished::start_running(&self.inner.engine, into)?;
        let i = &self.inner;
        let target = self.target(tenant)?;
        let key = i.keys.key_in(target.as_ref(), tenant)?;
        let r = restore::restore_into(
            &i.engine,
            target.as_ref(),
            &key,
            tenant,
            into,
            to_ms,
            replace,
            &i.cfg.work_dir,
        )?;
        if self.policy(into).is_ok_and(|p| p.enabled)
            && let Err(e) = self.backup_locked(into)
        {
            tracing::warn!(tenant = into, error = %e, "the restored tenant's first backup failed; the daily run retries");
        }
        Ok(r)
    }

    /// Tenant `into`'s unfinished restore, if it has one (SE1960).
    ///
    /// # Errors
    /// The store failed.
    pub fn unfinished(&self, into: u64) -> Result<Option<crate::unfinished::Mark>> {
        crate::unfinished::get(&self.inner.engine, into)
    }

    /// Every unfinished restore this node's replicas hold.
    ///
    /// # Errors
    /// The store failed.
    pub fn unfinished_all(&self) -> Result<Vec<crate::unfinished::Mark>> {
        crate::unfinished::list(&self.inner.engine)
    }

    /// Cancels tenant `into`'s unfinished restore: it is left empty, with
    /// its own catalog records from before the restore, and usable
    /// ([`crate::unfinished::cancel`]). The caller has the operator's
    /// explicit acknowledgement.
    ///
    /// # Errors
    /// See [`crate::unfinished::cancel`].
    pub fn cancel_restore(&self, into: u64) -> Result<crate::unfinished::Cancelled> {
        let _g = lock(&self.inner.ops);
        crate::unfinished::cancel(&self.inner.engine, into)
    }

    /// Whether a moment is recent enough that the archive may not hold it
    /// yet.
    fn recent(&self, to_ms: Option<u64>) -> bool {
        let lag = u64::try_from(self.inner.cfg.archive.close_after.as_millis()).unwrap_or(u64::MAX);
        to_ms.is_none_or(|t| t.saturating_add(lag.saturating_mul(2)) >= now_ms())
    }

    /// A restore check into a scratch engine: the checksum `tenant` had
    /// as of `to_ms`.
    ///
    /// # Errors
    /// See [`restore::verify`].
    pub fn verify(&self, tenant: u64, to_ms: Option<u64>) -> Result<RestoreReport> {
        if !self.archive_tenant_now(tenant, true)
            && self.recent(to_ms)
            && let Err(e) = self.pass(&|_| true)
        {
            tracing::warn!(error = %e, "archive pass before a restore check failed");
        }
        let _g = lock(&self.inner.ops);
        let i = &self.inner;
        let target = self.target(tenant)?;
        let key = i.keys.key_in(target.as_ref(), tenant)?;
        restore::verify_in(
            Some(&i.engine),
            target.as_ref(),
            &key,
            tenant,
            to_ms,
            &i.cfg.work_dir,
        )
    }

    /// Destroys `tenant`'s backup keys in its backup location, so none of
    /// its backups there can be read again (crypto-shredding, SE2026);
    /// returns how many keys went.
    ///
    /// # Errors
    /// The key provider derives keys (they can't be destroyed), or the
    /// storage failed.
    pub fn shred_keys(&self, tenant: u64) -> Result<usize> {
        let _g = lock(&self.inner.ops);
        let target = self.target(tenant)?;
        self.inner.keys.destroy(target.as_ref(), tenant)
    }

    /// Applies retention to `tenant` now.
    ///
    /// # Errors
    /// The storage failed.
    pub fn retention_now(&self, tenant: u64, now: u64) -> Result<RetentionReport> {
        let _g = lock(&self.inner.ops);
        self.retention_locked(tenant, now)
    }

    fn retention_locked(&self, tenant: u64, now: u64) -> Result<RetentionReport> {
        let p = self.policy(tenant)?;
        let target = self.target(tenant)?;
        let key = self.inner.keys.key_in(target.as_ref(), tenant)?;
        retention::apply(
            target.as_ref(),
            &key,
            tenant,
            now,
            p.pitr_days,
            p.daily_keep_days,
        )
    }

    /// The daily run at `now`: after the daily hour, each enabled tenant
    /// this node leads without a backup taken today gets one, then its
    /// retention; at any hour, a tenant whose archive got a gap here gets a
    /// new backup at once. Returns the tenants backed up.
    pub fn daily(&self, now: u64) -> Vec<u64> {
        let day = now / DAY_MS;
        let hour = (now % DAY_MS) / 3_600_000;
        let mut done = Vec::new();
        // A gap in the archive of a unit led elsewhere: its leader can't
        // take the backup (SE2426 (b)).
        self.check_gaps();
        // A gap in the archive: later moments need a new base. A failed one
        // is tried again (paced) until it is taken: the gap's moments, and
        // every later one, can't be restored before (SE1161).
        for t in self.inner.archiver.take_rebase() {
            if !self.leads(Engine::unit_of_tenant(t))
                || !matches!(self.policy(t), Ok(p) if p.enabled)
            {
                lock(&self.inner.rebase_retry).remove(&t);
                continue;
            }
            let wait = lock(&self.inner.rebase_retry).get(&t).copied();
            if wait.is_some_and(|(at, _)| std::time::Instant::now() < at) {
                self.inner.archiver.rebase_again(t);
                continue;
            }
            let _g = lock(&self.inner.ops);
            match self.backup_locked(t) {
                Ok(_) => {
                    tracing::info!(tenant = t, "backup taken after a gap in the archive");
                    lock(&self.inner.rebase_retry).remove(&t);
                    done.push(t);
                }
                Err(e) => {
                    let first = self.inner.cfg.archive.rebase_retry;
                    let gap = wait.map_or(first, |(_, g)| (g * 2).min(first * 10));
                    lock(&self.inner.rebase_retry)
                        .insert(t, (std::time::Instant::now() + gap, gap));
                    self.inner.archiver.rebase_again(t);
                    tracing::warn!(tenant = t, error = %e, retry_s = gap.as_secs(), "the backup after an archive gap failed; it is tried again");
                }
            }
        }
        self.track(now, 16);
        if hour < (self.inner.cfg.daily_hour)() {
            return done;
        }
        // Only the unit's leader: a leader change hands it over, and the
        // new leader sees the day's backup in the shared location.
        let tenants = self.led_tenants();
        for t in tenants {
            if self.inner.stop.load(Ordering::Relaxed) {
                break;
            }
            if lock(&self.inner.daily).get(&t) == Some(&day) {
                continue;
            }
            match self.policy(t) {
                Ok(p) if p.enabled => {}
                Ok(_) => continue,
                Err(e) => {
                    tracing::debug!(tenant = t, error = %e, "daily backup: the tenant's settings aren't readable now; retrying next pass");
                    continue;
                }
            }
            // A tenant whose keys are all gone (deleted) needs no more
            // backups; the ones it has stay until removed.
            if !has_keys(&self.inner.engine, t) {
                lock(&self.inner.daily).insert(t, day);
                continue;
            }
            let _g = lock(&self.inner.ops);
            let newest = self.list(t).map(|l| l.last().map(|m| m.taken_ms));
            if let Ok(Some(ms)) = newest {
                self.saw_backup(t, ms);
            }
            let taken_today = newest.map(|n| n.is_some_and(|ms| ms / DAY_MS == day));
            match taken_today {
                Ok(true) => {}
                Ok(false) => match self.backup_locked(t) {
                    Ok(_) => done.push(t),
                    // Refused with 39560 (a guard since SE1676): not again
                    // today (the gauge and its alert carry it), and its
                    // older backups are kept, retention skipped.
                    Err(e) if e.code() == Some(sprig_common::SprigCode::BackupUnitsNotCovered) => {
                        lock(&self.inner.daily).insert(t, day);
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(tenant = t, error = %e, "daily backup failed; retrying next pass");
                        continue;
                    }
                },
                Err(e) => {
                    tracing::warn!(tenant = t, error = %e, "listing backups failed; retrying next pass");
                    continue;
                }
            }
            if let Err(e) = self.retention_locked(t, now) {
                tracing::warn!(tenant = t, error = %e, "backup retention failed");
            }
            lock(&self.inner.daily).insert(t, day);
        }
        done
    }

    /// SE2426 (b): for each tenant whose own unit this node leads, at most
    /// every `gap_check_every`, reads the archives of the tenant's units it
    /// holds and doesn't lead; a hole after the tenant's newest backup asks
    /// for the tenant's rebase here (taken by [`BackupService::daily`]'s
    /// rebase loop, as a gap noted here). A tenant with no such unit costs
    /// no read.
    fn check_gaps(&self) {
        let i = &self.inner;
        let led: std::collections::HashSet<u64> = self.led_tenants().into_iter().collect();
        let mut away: HashMap<u64, Vec<UnitId>> = HashMap::new();
        for (u, _) in i.engine.units() {
            if let Some((t, _)) = crate::units::owner(u)
                && led.contains(&t)
                && !self.leads(u)
            {
                away.entry(t).or_default().push(u);
            }
        }
        let held: std::collections::HashSet<UnitId> = away.values().flatten().copied().collect();
        lock(&i.gap_checked).retain(|t, _| away.contains_key(t));
        lock(&i.gap_newest).retain(|t, _| away.contains_key(t));
        lock(&i.gap_clean).retain(|u, _| held.contains(u));
        let now = std::time::Instant::now();
        for (t, units) in away {
            if i.stop.load(Ordering::Relaxed) {
                break;
            }
            {
                let mut c = lock(&i.gap_checked);
                if c.get(&t).is_some_and(|at| {
                    now.saturating_duration_since(*at) < i.cfg.archive.gap_check_every
                }) {
                    continue;
                }
                c.insert(t, now);
            }
            if let Some((u, at)) = self.gap_in(t, &units) {
                tracing::warn!(
                    tenant = t,
                    unit = u.0,
                    entry = at,
                    "archive gap: a unit of this tenant led on another node lacks an entry after the tenant's newest backup;                      this node leads the tenant's own unit and takes a new backup"
                );
                i.archiver.rebase_again(t);
            }
        }
    }

    /// The first of `units` (of `tenant`, held here and led elsewhere)
    /// whose archive has a hole after the tenant's newest backup, with the
    /// entry; `None` when none has, or it can't be read now (the next check
    /// reads again).
    fn gap_in(&self, tenant: u64, units: &[UnitId]) -> Option<(UnitId, u64)> {
        let i = &self.inner;
        if !matches!(self.policy(tenant), Ok(p) if p.enabled) || !self.heads_here(tenant) {
            return None;
        }
        let target = self.target(tenant).ok()?;
        let newest = target
            .list(&format!("t{tenant}/backups/"))
            .map_err(|e| tracing::debug!(tenant, error = %e, "gap check: listing backups failed"))
            .ok()?
            .into_iter()
            .filter(|n| {
                std::path::Path::new(n)
                    .extension()
                    .is_some_and(|e| e.eq_ignore_ascii_case("json"))
            })
            .max()?;
        let key = i
            .keys
            .key_in(target.as_ref(), tenant)
            .map_err(|e| tracing::debug!(tenant, error = %e, "gap check: the tenant's key"))
            .ok()?;
        let cached = lock(&i.gap_newest)
            .get(&tenant)
            .filter(|(n, _, _)| *n == newest)
            .map(|(_, ms, u)| (*ms, u.clone()));
        let (taken, indexes) = if let Some(c) = cached {
            c
        } else {
            let m: BackupManifest = target
                .get(&newest)
                .ok()
                .flatten()
                .and_then(|b| key.open(&newest, &b).ok())
                .and_then(|b| serde_json::from_slice(&b).ok())?;
            let u: Vec<(u64, u64)> = m.units.iter().map(|x| (x.unit, x.index)).collect();
            lock(&i.gap_newest).insert(tenant, (newest, m.taken_ms, u.clone()));
            (m.taken_ms, u)
        };
        for &u in units {
            // A unit at index 0 (or not in the backup) was born after it:
            // its archive starts at its birth, which a restore reads from
            // its source's cutover.
            let Some(&(_, index)) = indexes
                .iter()
                .find(|(x, _)| *x == u.0)
                .filter(|(_, x)| *x > 0)
            else {
                continue;
            };
            let Ok(head) =
                crate::archive::head_with(target.as_ref(), &key, u).map(|h| h.map(|(h, _)| h))
            else {
                continue;
            };
            if lock(&i.gap_clean).get(&u) == Some(&(taken, head)) {
                continue;
            }
            match crate::archive::gap_after(target.as_ref(), tenant, u.0, index) {
                Ok(None) => {
                    lock(&i.gap_clean).insert(u, (taken, head));
                }
                Ok(Some(at)) => return Some((u, at)),
                Err(e) => {
                    tracing::debug!(tenant, unit = u.0, error = %e, "gap check: listing the unit's archive failed");
                }
            }
        }
        None
    }

    /// Before this node hands `unit`'s leadership to another voter (a move's
    /// leaving leader, SE2426 (c)): closes the unit at the node's clock and
    /// uploads its archive up to the index it applied before the call, the
    /// passes tried again for at most `max` (the close waits at most its own
    /// 5 s). The voter taking over may have joined by a snapshot: entries this
    /// node hadn't archived would be in no archive once the last voter
    /// holding them leaves. Returns whether the archive reached that index;
    /// `true` too when there's nothing to do (not led here, backups off, or
    /// an archive the next leader can't continue: SE1536). On `false` the
    /// caller goes on: the next leader's take-over notes the gap and a new
    /// backup is taken.
    #[must_use]
    pub fn archive_before_leaving(&self, unit: UnitId, max: Duration) -> bool {
        let i = &self.inner;
        if !is_tenant_unit(unit) || !self.leads(unit) {
            return true;
        }
        let t = tenant_of(unit);
        if matches!(self.policy(t), Ok(p) if !p.enabled) || !self.heads_here(t) {
            return true;
        }
        let deadline = std::time::Instant::now() + max;
        let want = i.engine.last_applied_of(unit);
        // A closed timestamp after it: an entry with a payload, so the
        // archive's head can pass entries without one (a membership change)
        // at the log's end, and the archive is complete through now.
        self.close_units(&[unit]);
        loop {
            if let Err(e) = self.pass(&|u| u == unit) {
                tracing::debug!(unit = unit.0, error = %e, "archive pass before a hand-off failed");
            }
            if i.archiver.head_of(unit).is_some_and(|h| h >= want) {
                return true;
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Starts the background loop on its own thread.
    #[must_use]
    pub fn spawn(&self) -> std::thread::JoinHandle<()> {
        // The archive on a thread of its own: a long (paced) daily backup
        // must not keep a new tenant's log unheld.
        let me = self.clone();
        let archive = std::thread::Builder::new()
            .name("sprig-backup-archive".into())
            .spawn(move || {
                while !me.inner.stop.load(Ordering::Relaxed) {
                    // Sooner after a pass that uploaded: the log grows, and
                    // an archive that waits lets the floor hold more than
                    // raft-engine rewrites cheaply (SE1875).
                    let next = match me.archive_pass(false) {
                        Ok(r) if r.segments > 0 => {
                            me.inner.cfg.archive.busy_tick.min(me.inner.cfg.tick)
                        }
                        Ok(_) => me.inner.cfg.tick,
                        Err(e) => {
                            tracing::debug!(error = %e, "archive pass skipped");
                            me.inner.cfg.tick
                        }
                    };
                    std::thread::park_timeout(next);
                }
            });
        if let Err(e) = archive {
            tracing::error!(error = %e, "the archive thread didn't start");
        }
        let me = self.clone();
        std::thread::Builder::new()
            .name("sprig-backup".into())
            .spawn(move || {
                while !me.inner.stop.load(Ordering::Relaxed) {
                    me.daily(now_ms());
                    std::thread::park_timeout(me.inner.cfg.tick);
                }
            })
            .unwrap_or_else(|_| std::thread::spawn(|| {}))
    }

    /// Stops the background loop (it ends after its current step).
    pub fn stop(&self) {
        self.inner.stop.store(true, Ordering::Relaxed);
    }
}

/// Whether `tenant`'s range holds any key on `engine`.
fn has_keys(engine: &Engine, tenant: u64) -> bool {
    use sprig_engine::store::{Cf, IterOpts};
    let r = sprig_engine::keys::tenant_range(tenant);
    let mut it = engine.store().iter(Cf::Data, IterOpts::range(&r));
    it.seek(&r.start);
    it.valid()
}
