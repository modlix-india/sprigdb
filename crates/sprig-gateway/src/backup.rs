//! Backups of the node's engine tenants ([`sprig_backup`]): opened with
//! the engine, they archive every tenant unit's commit log continuously
//! and take each tenant's daily backup (the `backup.*` settings), and the
//! node-local Admin API routes under [`ROUTE`] serve `sprigctl tenant
//! backup|backups|restore|backup-check`.
//!
//! - A tenant's `backup.*` keys come from its catalog (cached, else loaded;
//!   SE760): a tenant whose catalog can't be read now is skipped this pass,
//!   its log held, never backed up under the gateway's own values.
//! - On a replicated engine (SE762) only the node leading a tenant's unit
//!   archives it and takes its daily backup; set `SPRIGDB_BACKUP_LOCATION`
//!   (or `backup.location`) to storage every node reaches and give every
//!   node the same key file. A restore runs on the node leading the target
//!   tenant (the route forwards it there).
//! - `sprig_backup_last_success_timestamp_seconds{cluster="engine-<node>",
//!   kind="full"}`: the oldest newest-backup among the tenants this node
//!   leads, for the `BackupMissed` alert.
//! - `sprig_backup_units_not_covered`: tenants this node leads whose last
//!   backup was refused with 39560, for the `BackupUnitsNotCovered` alert.
//!   A backup covers every unit of a tenant (SE1676), so it stays 0; kept
//!   as a guard.
//!
//! - `SPRIGDB_BACKUP=off` leaves the service closed.
//! - `SPRIGDB_BACKUP_KEY_FILE`: the per-installation key (default
//!   `<engine dir>/backup.key`, created on first use). Keep a copy off the
//!   node: backups can't be read without it.
//! - `SPRIGDB_BACKUP_LOCATION`: where backups go when a tenant's
//!   `backup.location` is empty (default `<engine dir>/backups`).
//!
//! Routes (POST, JSON bodies, the Admin API's authorization):
//! `:take {tenant}`, `:list {tenant}`, `:restore {tenant, into, to_ms?,
//! replace?}`, `:verify {tenant, to_ms?}`, `:archive {}`,
//! `:retention {tenant}`, `:shred {tenant, acknowledge_unreadable: true}`
//! (destroys the tenant's backup keys: crypto-shredding, SE2026), and for
//! unfinished restores (SE1960):
//! `:status {tenant}` (the tenant's mark, and whether a restore into it
//! runs here), `:unfinished {}` (every mark this node's replicas hold) and
//! `:cancel {tenant, reason, acknowledge_empty: true}` (an operator's
//! cancel, audited: the tenant is left empty of data with its own catalog
//! records from before the restore, and usable; on the node leading it).
//!
//! A deleted tenant's backups stay until their retention ends (SE2228):
//! `:list`, `:restore`, `:verify` and `:shred` take its id after the
//! delete too (SE2337). Its catalog is gone, so its policy is the node's
//! own scopes' (the DC's and global `backup.location`, else the default
//! location), with backups off.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sprig_backup::service::{Policy, ServiceConfig};
use sprig_backup::settings::{
    DAILY_HOUR, DAILY_KEEP_DAYS, ENABLED, LOCATION, PITR_DAYS, RATE_MB_PER_SEC,
};
use sprig_backup::{BackupService, KeyFile};
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::Engine;
use sprig_settings::{LiveSettings, SettingCtx};

/// The variable that turns backups off.
pub const OFF_VAR: &str = "SPRIGDB_BACKUP";
/// The variable naming the key file.
pub const KEY_VAR: &str = "SPRIGDB_BACKUP_KEY_FILE";
/// The variable naming the default location.
pub const LOCATION_VAR: &str = "SPRIGDB_BACKUP_LOCATION";
/// The node-local Admin API routes' prefix.
pub const ROUTE: &str = "/admin/v1/engine/backups";

static SERVICE: OnceLock<Option<BackupService>> = OnceLock::new();
static LIVE: OnceLock<LiveSettings> = OnceLock::new();
static TENANTS: OnceLock<Tenants> = OnceLock::new();
/// Set by [`open_on`]: this process is a gateway, so a tenant's policy
/// comes from its catalog, never the defaults meant for tools and tests,
/// even before the tenant registry gives the settings (SE2490).
static GATEWAY: AtomicBool = AtomicBool::new(false);
/// How long a move's leaving leader waits at most for the unit's archive to
/// reach what it applied before it hands the leadership over (SE2426 (c)).
const ARCHIVE_BEFORE_HAND_OFF: Duration = Duration::from_secs(10);

/// The tenant catalogs the policies come from, and the runtime their loads
/// run on (the service's threads aren't the runtime's).
struct Tenants {
    svc: std::sync::Weak<crate::tenant::TenantServices>,
    rt: tokio::runtime::Handle,
}

/// Gives the service the settings it reads tenants' `backup.*` keys from
/// (the tenant registry's start calls it).
pub(crate) fn set_settings(live: &LiveSettings) {
    let _ = LIVE.set(live.clone());
}

/// Gives the service the tenant catalogs (the gateway's start calls it,
/// inside the runtime).
pub(crate) fn set_tenants(svc: &Arc<crate::tenant::TenantServices>) {
    if let Ok(rt) = tokio::runtime::Handle::try_current() {
        let _ = TENANTS.set(Tenants {
            svc: Arc::downgrade(svc),
            rt,
        });
    }
}

/// How long a load of a tenant's catalog may hold a backup thread.
const LOAD_WAIT: Duration = Duration::from_secs(10);
/// How long a policy read from a tenant's catalog is reused.
const POLICY_TTL: Duration = Duration::from_secs(30);
/// How long the last policy read stands in while the catalog can't be read
/// (it is the tenant's own; after this the tenant waits, its log held).
const POLICY_STALE_MAX: Duration = Duration::from_secs(600);
/// How long a tenant found deleted (its directory entry gone) keeps the
/// node's own policy before it is checked again.
const DELETED_TTL: Duration = Duration::from_secs(60);

/// Tenants an Admin route found deleted, and when (SE2337).
fn deleted_tenants() -> &'static std::sync::Mutex<std::collections::HashMap<u64, Instant>> {
    static DELETED: OnceLock<std::sync::Mutex<std::collections::HashMap<u64, Instant>>> =
        OnceLock::new();
    DELETED.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// The policy of data no live tenant owns: the node's own scopes only
/// (the DC's and global values), backups off.
fn node_policy(live: &LiveSettings) -> Policy {
    let dc = live.stores().dc_id().clone();
    let ctx = SettingCtx::process(&dc);
    Policy {
        enabled: false,
        pitr_days: live.get(&PITR_DAYS, &ctx),
        daily_keep_days: live.get(&DAILY_KEEP_DAYS, &ctx),
        location: live.get(&LOCATION, &ctx).into_owned(),
    }
}

/// Whether `tenant` was deleted: its directory entry (`tenants/<id>`) is
/// gone, read linearizably. `false` when it can't be read now.
fn directory_entry_gone(tenant: u64) -> bool {
    let Some(t) = TENANTS.get() else {
        return false;
    };
    let Some(svc) = t.svc.upgrade() else {
        return false;
    };
    let (tx, rx) = std::sync::mpsc::channel();
    t.rt.spawn(async move {
        let gone = match svc.global.tier().key(&format!("tenants/{tenant}")) {
            Ok(key) => matches!(
                svc.global
                    .get(&key, sprig_meta::Consistency::Linearizable)
                    .await,
                Ok(None)
            ),
            Err(_) => false,
        };
        let _ = tx.send(gone);
    });
    rx.recv_timeout(LOAD_WAIT).unwrap_or(false)
}

/// Before an Admin route reads `tenant`'s backups: a tenant whose policy
/// can't be read because it was deleted gets the node's own policy for a
/// while, so its backups can still be listed, restored and shredded
/// (SE2337).
fn note_if_deleted(tenant: u64) {
    if tenant == 0 || policy(tenant).is_ok() {
        return;
    }
    if directory_entry_gone(tenant) {
        tracing::info!(
            tenant,
            "backups: the tenant was deleted; its backups are read with the node's own policy"
        );
        deleted_tenants()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(tenant, Instant::now());
    }
}

/// `tenant`'s policy from its catalog: its `backup.*` values, its
/// ancestors', then the DC's and global ones (SE760). A tenant whose
/// catalog isn't cached is loaded; one that can't be read gets its policy
/// last read (up to [`POLICY_STALE_MAX`]), else an error, so its archive
/// and backups wait with its log held. On a node holding no copy of the
/// tenant's unit the catalog is read on the unit's leader, and the policy
/// is used only while it is proven current ([`remote_read`], SE2393).
fn policy(tenant: u64) -> Result<Policy> {
    static MEMO: OnceLock<std::sync::Mutex<std::collections::HashMap<u64, Memo>>> = OnceLock::new();
    let Some(live) = LIVE.get() else {
        if GATEWAY.load(Ordering::Relaxed) {
            // The engine opened before the tenant registry started: the
            // archive waits a pass rather than run every tenant under the
            // defaults (SE2490).
            return Err(crate::tenant::settings_unavailable(
                &"the gateway is starting",
            ));
        }
        // No tenant catalogs in this process (tools, tests).
        return Ok(Policy::default());
    };
    if tenant == 0 {
        // Data no tenant owns (unit 0 on a replicated engine): only the
        // node's own scopes apply.
        let dc = live.stores().dc_id().clone();
        let ctx = SettingCtx::process(&dc);
        return Ok(Policy {
            enabled: live.get(&ENABLED, &ctx),
            ..node_policy(live)
        });
    }
    {
        // A deleted tenant an Admin route asked about (SE2337).
        let mut gone = deleted_tenants()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match gone.get(&tenant) {
            Some(at) if at.elapsed() < DELETED_TTL => return Ok(node_policy(live)),
            Some(_) => {
                gone.remove(&tenant);
            }
            None => {}
        }
    }
    let Some(t) = TENANTS.get() else {
        // The tenant catalogs aren't wired yet (the gateway is starting).
        return Err(crate::tenant::settings_unavailable(
            &"the gateway is starting",
        ));
    };
    let Some(svc) = t.svc.upgrade() else {
        return Err(crate::tenant::settings_unavailable(
            &"the tenant services stopped",
        ));
    };
    let memo = MEMO.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let last = memo
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&tenant)
        .cloned();
    let dir = Directory::of(svc.feed.as_ref(), TenantId(tenant));
    if let Some(m) = &last
        && m.reusable(dir)
    {
        return Ok(m.policy.clone());
    }
    let read = local_or_remote(
        || catalog_blocking(&svc.cache, &t.rt, TenantId(tenant)).map(|c| (c, None)),
        || remote_catalog_blocking(&svc, &t.rt, TenantId(tenant)).map(|(c, p)| (c, Some(p))),
        || crate::tenant::holds_tenant_unit(tenant),
    )
    .map(|(cat, proven)| (policy_in(&svc, &cat), proven));
    match read {
        Ok((p, proven)) => {
            let mut m = memo
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if m.len() > 100_000 {
                m.clear();
            }
            m.insert(
                tenant,
                Memo {
                    at: Instant::now(),
                    policy: p.clone(),
                    proven,
                },
            );
            Ok(p)
        }
        Err(e) => or_last(
            Err(e),
            last.filter(|m| m.still_current(dir))
                .map(|m| (m.at, m.policy)),
        ),
    }
}

/// A policy read, as [`policy`] keeps it for reuse.
#[derive(Debug, Clone)]
struct Memo {
    /// When it was read.
    at: Instant,
    /// The policy.
    policy: Policy,
    /// Read on the tenant unit's leader (SE2393): the directory's catalog
    /// version its snapshot was proven to cover ([`remote_read`]). `None`:
    /// read from this node's own copy of the tenant's unit.
    proven: Option<u64>,
}

/// What this node's directory watch knows of a tenant's entry now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Directory {
    /// The watch runs (it delivers every change of the entry).
    live: bool,
    /// The entry's catalog version as the watch last delivered it; `None`
    /// when the tenant isn't followed.
    catalog: Option<u64>,
}

impl Directory {
    fn of(feed: &dyn sprig_catalog::DirectoryFeed, tenant: TenantId) -> Self {
        Self {
            live: feed.staleness().is_zero(),
            catalog: feed.cached(tenant).map(|d| d.catalog_version),
        }
    }
}

impl Memo {
    /// Whether the policy is current by what this node knows: one read from
    /// its own copy always is (that copy is kept current by replication);
    /// one read on the tenant unit's leader only while the directory's
    /// catalog version hasn't moved past the version it was proven at,
    /// with the watch running. Every catalog change, settings included
    /// (an ancestor's reach a tenant as a change of its own copy, SE2427),
    /// moves that version before it commits.
    fn still_current(&self, dir: Directory) -> bool {
        self.proven
            .is_none_or(|p| dir.live && dir.catalog.is_some_and(|d| d <= p))
    }

    /// Whether [`policy`] serves it again without reading: read within
    /// [`POLICY_TTL`] and [`still_current`](Self::still_current). A change
    /// reaches a policy read on the tenant's leader within the watch's
    /// delay plus one read, not a whole reuse window.
    fn reusable(&self, dir: Directory) -> bool {
        self.at.elapsed() < POLICY_TTL && self.still_current(dir)
    }
}

/// `read`, or when it failed the tenant's own policy read last, up to
/// [`POLICY_STALE_MAX`] old; else the failure: never a default policy (a
/// tenant whose settings can't be read waits, its log held, and its
/// archive shows as stalled, SE760, SE1161). [`policy`] passes a policy
/// read on the tenant's leader only while it is still current
/// ([`Memo::still_current`]).
fn or_last(read: Result<Policy>, last: Option<(Instant, Policy)>) -> Result<Policy> {
    match (read, last) {
        (Ok(p), _) => Ok(p),
        (Err(_), Some((at, p))) if at.elapsed() < POLICY_STALE_MAX => Ok(p),
        (Err(e), _) => Err(e),
    }
}

/// A tenant's catalog for its policy: this node's own (`local`), or, on a
/// node holding no copy of the tenant's unit (`holds` false: a shard of
/// the tenant led here), the one read on the unit's leader (`remote`,
/// SE2393; before, such a shard's archive stalled here, 39301). Both
/// failing: `local`'s error.
fn local_or_remote<T>(
    local: impl FnOnce() -> Result<T>,
    remote: impl FnOnce() -> Result<T>,
    holds: impl FnOnce() -> bool,
) -> Result<T> {
    match local() {
        Ok(c) => Ok(c),
        Err(e) if !holds() => remote().map_err(|r| {
            tracing::debug!(error = %r, "backups: the tenant's catalog couldn't be read on its unit's leader either");
            e
        }),
        Err(e) => Err(e),
    }
}

/// `cat`'s tenant's `backup.*` policy.
fn policy_in(svc: &crate::tenant::TenantServices, cat: &sprig_catalog::TenantCatalog) -> Policy {
    let ctx = cat.setting_ctx(&svc.dc);
    let get_u =
        |k: &'static sprig_settings::Setting<u64>| svc.settings.get(k, &ctx, Some(&cat.settings));
    Policy {
        enabled: svc.settings.get(&ENABLED, &ctx, Some(&cat.settings)),
        pitr_days: get_u(&PITR_DAYS),
        daily_keep_days: get_u(&DAILY_KEEP_DAYS),
        location: svc
            .settings
            .get(&LOCATION, &ctx, Some(&cat.settings))
            .into_owned(),
    }
}

/// `tenant`'s catalog, cached or loaded on `rt`, waited for here (a
/// backup thread or a blocking task, never a runtime worker).
fn catalog_blocking(
    cache: &sprig_catalog::TenantCache,
    rt: &tokio::runtime::Handle,
    tenant: TenantId,
) -> Result<Arc<sprig_catalog::TenantCatalog>> {
    if let Some(cat) = cache.cached(tenant) {
        return Ok(cat);
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let c = cache.clone();
    rt.spawn(async move {
        let _ = tx.send(crate::tenant::settings_catalog_in(&c, tenant).await);
    });
    rx.recv_timeout(LOAD_WAIT).map_err(|_| {
        crate::tenant::settings_unavailable(&"the tenant's catalog didn't load in time")
    })?
}

/// How long a catalog version the directory allocated may stay
/// uncommitted on the tenant unit's leader before [`remote_read`] takes it
/// as never committed (a change that was dropped: a gap). Until then a
/// policy read on the leader can't be proven current, and the archive
/// waits.
const GAP_TRUST: Duration = Duration::from_secs(30);

/// Directory versions [`remote_read`] found not yet committed on the
/// tenant's leader, and since when.
type Uncommitted = std::sync::Mutex<std::collections::HashMap<TenantId, (u64, Instant)>>;

/// `tenant`'s catalog read through `cache` (over the records of the
/// tenant unit's leader), with the directory's catalog version it is
/// proven to cover (SE2393):
///
/// - the directory entry is read first, linearizably ([`refresh`]): every
///   change allocated before it has a version at or below what it reads;
/// - the snapshot must be at that version or above. A cached one below it
///   (its load failed, or an earlier load took the version as a gap while
///   the change was still committing) is loaded again from the leader;
/// - a version still not committed there [`GAP_TRUST`] after this node
///   first saw it is taken as a gap, as the cache takes one.
///
/// Anything else is refused (39301): the archive waits rather than run
/// by settings that may be old (a moved location, a shorter window).
/// Before, the read took whatever snapshot `get(Latest)` returned, which
/// is the cached one when a load fails.
///
/// [`refresh`]: sprig_catalog::DirectoryFeed::refresh
async fn remote_read(
    cache: &sprig_catalog::TenantCache,
    feed: &dyn sprig_catalog::DirectoryFeed,
    tenant: TenantId,
    uncommitted: &Uncommitted,
    trust: Duration,
) -> Result<(Arc<sprig_catalog::TenantCatalog>, u64)> {
    let unavailable = |e: &dyn std::fmt::Display| crate::tenant::settings_unavailable(e);
    let want = feed
        .refresh(tenant)
        .await
        .map_err(|e| unavailable(&e))?
        .catalog_version;
    let mut cat = cache
        .get(
            tenant,
            sprig_catalog::Freshness::Cached { min_version: want },
        )
        .await
        .map_err(|e| unavailable(&e))?;
    if cat.version < want
        && let Ok(Some(c)) = cache.reload_after_miss(tenant).await
        && c.version > cat.version
    {
        cat = c;
    }
    let mut u = uncommitted
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if cat.version >= want {
        u.remove(&tenant);
        let v = cat.version;
        return Ok((cat, v));
    }
    let since = match u.get(&tenant) {
        Some((v, at)) if *v == want => *at,
        _ => {
            u.insert(tenant, (want, Instant::now()));
            Instant::now()
        }
    };
    if since.elapsed() >= trust {
        return Ok((cat, want));
    }
    Err(unavailable(&format_args!(
        "catalog version {want} isn't committed on the tenant's leader yet (read {}); \
         its backup settings can't be proven current here",
        cat.version
    )))
}

/// [`remote_read`] over `svc`'s remote cache, waited for here (a backup
/// thread). Refusals are logged at most once per tenant per
/// [`POLICY_STALE_MAX`].
fn remote_catalog_blocking(
    svc: &Arc<crate::tenant::TenantServices>,
    rt: &tokio::runtime::Handle,
    tenant: TenantId,
) -> Result<(Arc<sprig_catalog::TenantCatalog>, u64)> {
    static UNCOMMITTED: OnceLock<Uncommitted> = OnceLock::new();
    static WARNED: OnceLock<std::sync::Mutex<std::collections::HashMap<TenantId, Instant>>> =
        OnceLock::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let s = Arc::clone(svc);
    rt.spawn(async move {
        let u = UNCOMMITTED.get_or_init(Default::default);
        let _ = tx.send(remote_read(&s.remote_cache, s.feed.as_ref(), tenant, u, GAP_TRUST).await);
    });
    let r = rx.recv_timeout(LOAD_WAIT).unwrap_or_else(|_| {
        Err(crate::tenant::settings_unavailable(
            &"the tenant's catalog didn't load in time from its unit's leader",
        ))
    });
    if let Err(e) = &r {
        let mut w = WARNED
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if w.get(&tenant)
            .is_none_or(|at| at.elapsed() > POLICY_STALE_MAX)
        {
            w.insert(tenant, Instant::now());
            tracing::warn!(%tenant, error = %e, "backups: this node holds no copy of the tenant's unit, and its backup settings couldn't be read current on the unit's leader; the archive of the tenant's units led here waits");
        }
    }
    r
}

fn rate_mb_per_sec() -> u64 {
    LIVE.get().map_or(RATE_MB_PER_SEC.default, |live| {
        let dc = live.stores().dc_id().clone();
        live.get(&RATE_MB_PER_SEC, &SettingCtx::process(&dc))
    })
}

fn daily_hour() -> u64 {
    LIVE.get().map_or(DAILY_HOUR.default, |live| {
        let dc = live.stores().dc_id().clone();
        live.get(&DAILY_HOUR, &SettingCtx::process(&dc))
    })
}

/// Opens the backup service on the node's engine, once (the engine's
/// initialisation calls it).
pub(crate) fn open_on(e: &Engine) {
    // Before the archive thread's first pass (SE2490).
    GATEWAY.store(true, Ordering::Relaxed);
    // Marks of unfinished restores are enforced with backups off too.
    crate::restore_guard::set_engine(e);
    let opened = SERVICE.get_or_init(|| {
        if std::env::var(OFF_VAR).is_ok_and(|v| v.eq_ignore_ascii_case("off")) {
            // An archive an earlier run kept must not hold the log now.
            if let Err(err) = e.clear_log_floor(sprig_backup::archive::FLOOR) {
                tracing::warn!(error = %err, "backups off: clearing the archive's log floor failed");
            }
            tracing::info!("backups off ({OFF_VAR}=off)");
            return None;
        }
        let key_path = std::env::var(KEY_VAR)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map_or_else(|| e.data_dir().join("backup.key"), PathBuf::from);
        let keys = match KeyFile::open_or_create(&key_path) {
            Ok(k) => k,
            Err(err) => {
                tracing::error!(error = %err, "backups not started");
                return None;
            }
        };
        let default_location = std::env::var(LOCATION_VAR)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| e.data_dir().join("backups").display().to_string());
        // A restore's scratch engine runs a stream log of its own, so
        // archived stream appends replay as the live engine applied them
        // (SE1679).
        sprig_backup::restore::set_scratch_setup(Arc::new(|scratch, dir| {
            let cfg = sprig_streams::seg::SegConfig {
                groups: crate::node_engine::stream_groups(),
                ..sprig_streams::seg::SegConfig::default()
            };
            let log = sprig_streams::seg::SegLog::open(scratch, dir.join("streams"), cfg)?;
            Ok(Box::new(log) as Box<dyn std::any::Any + Send>)
        }));
        let shared_location = std::env::var(LOCATION_VAR).is_ok_and(|v| !v.trim().is_empty());
        let cfg = ServiceConfig {
            work_dir: e.data_dir().join("backup-work"),
            default_location,
            tick: Duration::from_secs(5),
            archive: sprig_backup::archive::ArchiveConfig::default(),
            policy: Arc::new(policy),
            daily_hour: Arc::new(daily_hour),
            rate_mb_per_sec: Arc::new(rate_mb_per_sec),
            leads: None,
            // Followers keep no archive floor for tenants archiving to this
            // node's own directory (SE1536).
            default_is_local: !shared_location,
        };
        // Random keys per tenant, kept in the backup location wrapped by
        // the key file's key (SE2026, SE2027).
        let keys = match sprig_backup::crypt::TenantKeys::new(keys) {
            Ok(k) => k,
            Err(err) => {
                tracing::error!(error = %err, "backups not started");
                return None;
            }
        };
        match BackupService::open(e.clone(), cfg, Arc::new(keys)) {
            Ok(s) => {
                // One voter leads every unit: only a cluster of several
                // nodes hands units from one to another.
                let peers = std::env::var(crate::node_engine::RAFT_PEERS_VAR)
                    .map_or(0, |p| p.split(',').filter(|x| !x.trim().is_empty()).count());
                if e.is_replicated() && peers > 1 && !shared_location {
                    tracing::warn!(
                        "backups: this engine replicates, and {LOCATION_VAR} isn't set: a tenant \
                         without backup.location archives to this node's own directory, which \
                         another leader can't continue. Set {LOCATION_VAR} to storage every node \
                         reaches and give every node the same {KEY_VAR}"
                    );
                }
                drop(s.spawn());
                spawn_gauge(&s, e);
                tracing::info!(key = %key_path.display(), replicated = e.is_replicated(), "backups open");
                Some(s)
            }
            Err(err) => {
                tracing::error!(error = %err, "backups not started");
                None
            }
        }
    });
    if opened.is_none() {
        no_archiver(e);
    }
}

/// Whether the node's engine holds a born unit's log from its birth
/// (SE2225, `EngineConfig::hold_born_logs`): when backups are on, so the
/// archive takes each hold over at the service's open.
pub(crate) fn holds_born_logs() -> bool {
    !std::env::var(OFF_VAR).is_ok_and(|v| v.eq_ignore_ascii_case("off"))
}

/// No archive runs here (backups off, or the service failed to open): the
/// engine's holds on born units' logs (SE2225) are released, now and at
/// every later birth, so nothing keeps those logs.
fn no_archiver(e: &Engine) {
    for (u, _) in e.born_holds() {
        if let Err(err) = e.release_born_hold(u) {
            tracing::warn!(unit = u.0, error = %err, "releasing a born unit's log hold failed");
        }
    }
    let weak = e.downgrade();
    let release: sprig_engine::shards::BornListener = Arc::new(move |b| {
        if let Some(e) = weak.upgrade()
            && let Err(err) = e.release_born_hold(b.unit)
        {
            tracing::warn!(unit = b.unit.0, error = %err, "releasing a born unit's log hold failed");
        }
    });
    e.on_unit_born(&release);
}

/// Exports `sprig_backup_last_success_timestamp_seconds{cluster, kind="full"}`
/// every 30 s: the oldest newest-backup among the tenants this node leads
/// (now when it leads none), under `cluster="engine-<node>"`; and
/// `sprig_backup_units_not_covered`.
fn spawn_gauge(s: &BackupService, e: &Engine) {
    let label = crate::node_engine::raft_node().map_or_else(
        || format!("engine-{}", e.data_dir().display()),
        |n| format!("engine-n{}", n.id()),
    );
    let svc = s.clone();
    let r = std::thread::Builder::new()
        .name("sprig-backup-gauge".into())
        .spawn(move || {
            loop {
                let ms = svc.oldest_backup_ms().unwrap_or_else(sprig_backup::now_ms);
                #[allow(clippy::cast_precision_loss)]
                metrics::gauge!("sprig_backup_last_success_timestamp_seconds", "cluster" => label.clone(), "kind" => "full")
                    .set(ms as f64 / 1000.0);
                #[allow(clippy::cast_precision_loss)]
                metrics::gauge!("sprig_backup_units_not_covered")
                    .set(svc.units_not_covered() as f64);
                std::thread::sleep(Duration::from_secs(30));
            }
        });
    if let Err(err) = r {
        tracing::warn!(error = %err, "backups: the BackupMissed gauge isn't exported");
    }
}

/// On a replicated engine, the gateway of the node leading `tenant`'s
/// unit when another node leads it: a restore into it runs there (its
/// writes go through the unit's log, which only the leader proposes to).
#[must_use]
pub fn leader_elsewhere(tenant: u64) -> Option<u64> {
    let e = crate::node_engine::engine().ok()?;
    let unit = Engine::unit_of_tenant(tenant);
    if !e.is_replicated_unit(unit) || e.leader_epoch(unit) != 0 {
        return None;
    }
    match crate::node_engine::tenant_leader(tenant) {
        crate::node_engine::UnitLeader::Node(n) => Some(n),
        _ => None,
    }
}

/// After a restore into `tenant`: its catalog and auth versions move on,
/// so every gateway reloads the tenant's catalog and sees the restored
/// databases, tables and users (the restore wrote them under the unit's
/// own log, which no version change announces). A failure is logged: the
/// next change of the tenant reloads it anyway.
fn announce_restore(tenant: u64) {
    let Some(t) = TENANTS.get() else {
        return;
    };
    let Some(svc) = t.svc.upgrade() else {
        return;
    };
    let (tx, rx) = std::sync::mpsc::channel();
    t.rt.spawn(async move {
        let id = TenantId(tenant);
        let r: Result<()> = async {
            // The restored records carry the source's versions and change
            // index: caches reload in full rather than apply rows changed
            // after their own (older) version, which would miss rows the
            // source wrote at lower versions (SE1942). The restored
            // tenant-scope rows are the source's, its copied ancestry and
            // ancestors' rows too: the change moves `settings_version`, as
            // a settings write does, so the tree loop copies this tenant's
            // own ancestry from the directory at once rather than at its
            // next resync (a top-level copy of a child kept needing the
            // source's parent's catalog until then: SE2425).
            let mut c = svc
                .catalog
                .change_with(
                    id,
                    sprig_catalog::VersionKind::Catalog,
                    sprig_catalog::ChangeOpts {
                        tenant_settings: true,
                    },
                )
                .await?;
            let v = c.version();
            c.tx().reload_caches_in_full(v).await?;
            c.commit().await?;
            svc.auth
                .change(id, sprig_catalog::VersionKind::Auth)
                .await?
                .commit()
                .await?;
            Ok(())
        }
        .await;
        let _ = tx.send(r);
    });
    match rx.recv_timeout(Duration::from_secs(30)) {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::warn!(tenant, error = %e, "restore: the tenant's versions didn't move; gateways see the restore at its next change");
        }
        Err(_) => {
            tracing::warn!(
                tenant,
                "restore: moving the tenant's versions didn't finish in time"
            );
        }
    }
}

/// The node's backup service, once the engine and the service are open.
///
/// # Errors
/// The engine isn't open here, or backups are off.
pub fn service() -> Result<BackupService> {
    crate::node_engine::engine()?;
    SERVICE.get().cloned().flatten().ok_or_else(|| {
        SprigError::new(
            SprigCode::AdminRequestInvalid,
            format!(
                "backups are off on this node ({OFF_VAR}=off, or the key file failed; see the log)"
            ),
        )
    })
}

/// The led units whose archive is failing on this node (SE1161); empty
/// when backups are off here.
#[must_use]
pub fn archive_stalls() -> Vec<sprig_backup::archive::Stall> {
    SERVICE
        .get()
        .cloned()
        .flatten()
        .map(|s| s.archive_stalls())
        .unwrap_or_default()
}

/// Before a move takes a voter out of `unit`'s group, adds one that joined
/// by a snapshot, or hands the leadership from this node to another voter
/// (SE2426 (c)): the unit's archive is uploaded up to what this node
/// applied, the caller answered within [`ARCHIVE_BEFORE_HAND_OFF`] whatever
/// the location does (review20 L1). `NothingToDo` when backups are off here.
pub(crate) fn archive_before_hand_off(unit: u64) -> sprig_backup::LeaveArchive {
    SERVICE
        .get()
        .cloned()
        .flatten()
        .map_or(sprig_backup::LeaveArchive::NothingToDo, |s| {
            s.archive_before_leaving(sprig_engine::UnitId(unit), ARCHIVE_BEFORE_HAND_OFF)
        })
}

/// Archive floors let go on this node since it started: (led units'
/// (SE1161), followed units' (SE1150)).
#[must_use]
pub fn archive_floors_let_go() -> (u64, u64) {
    SERVICE
        .get()
        .cloned()
        .flatten()
        .map_or((0, 0), |s| s.archive_floors_let_go())
}

fn bad(m: String) -> SprigError {
    SprigError::new(SprigCode::AdminRequestInvalid, m)
}

fn to_json<T: serde::Serialize>(v: &T) -> Value {
    serde_json::to_value(v).unwrap_or_default()
}

/// Serves one route under [`ROUTE`] (blocking: run it off the async
/// runtime).
///
/// # Errors
/// An unknown route, a malformed body, or the operation's own error.
pub fn handle(path: &str, body: &[u8], caller: &str) -> Result<Value> {
    let action = path
        .strip_prefix(ROUTE)
        .ok_or_else(|| bad(format!("no route {path}")))?;
    let body: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|e| bad(format!("the body isn't JSON: {e}")))?
    };
    let num = |k: &str| body.get(k).and_then(Value::as_u64);
    let tenant = || num("tenant").ok_or_else(|| bad("'tenant' (a tenant id) is required".into()));
    let svc = service()?;
    // A deleted tenant's backups are read by its id (SE2337).
    if matches!(action, ":list" | ":restore" | ":verify" | ":shred")
        && let Some(t) = num("tenant")
    {
        note_if_deleted(t);
    }
    Ok(match action {
        ":take" => to_json(&svc.backup_now(tenant()?)?),
        ":list" => json!({ "backups": to_json(&svc.list(tenant()?)?) }),
        ":restore" => {
            let into = num("into")
                .ok_or_else(|| bad("'into' (the target tenant id) is required".into()))?;
            let replace = body
                .get("replace")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let r = svc.restore(tenant()?, num("to_ms"), into, replace)?;
            // Topic records read here before the restore are stale now.
            if let Some(s) = crate::kafka::engine::streams() {
                s.forget_tenant(into);
            }
            announce_restore(into);
            to_json(&r)
        }
        ":verify" => to_json(&svc.verify(tenant()?, num("to_ms"))?),
        ":archive" => {
            let p = svc.archive_pass(true)?;
            json!({"segments": p.segments, "entries": p.entries, "bytes": p.bytes, "failed": p.failed})
        }
        ":retention" => to_json(&svc.retention_now(tenant()?, sprig_backup::now_ms())?),
        ":shred" => {
            // Crypto-shredding (SE2026): every backup of the tenant becomes
            // unreadable, so the caller says it knows.
            if body.get("acknowledge_unreadable").and_then(Value::as_bool) != Some(true) {
                return Err(bad(
                    "':shred' makes every backup of the tenant unreadable; send \
                     \"acknowledge_unreadable\": true"
                        .into(),
                ));
            }
            json!({ "keys_destroyed": svc.shred_keys(tenant()?)? })
        }
        ":status" => {
            let t = tenant()?;
            json!({
                "tenant": t,
                "unfinished": to_json(&svc.unfinished(t)?),
                "running": sprig_backup::unfinished::running(svc.engine(), t),
            })
        }
        ":unfinished" => {
            let all: Vec<Value> = svc
                .unfinished_all()?
                .iter()
                .map(|m| {
                    let mut v = to_json(m);
                    v["running"] = json!(sprig_backup::unfinished::running(svc.engine(), m.into));
                    v
                })
                .collect();
            json!({ "unfinished": all })
        }
        ":cancel" => cancel(&svc, tenant()?, &body, caller)?,
        _ => return Err(bad(format!("no route {path}"))),
    })
}

/// `:cancel`: an operator's cancel of tenant `t`'s unfinished restore
/// (SE1960). Needs a reason and the explicit acknowledgement that the
/// tenant is left empty of data; audited before and after.
fn cancel(svc: &BackupService, t: u64, body: &Value, caller: &str) -> Result<Value> {
    let reason = body
        .get("reason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|r| !r.is_empty())
        .ok_or_else(|| {
            bad(
                "'reason' (why the restore is cancelled; it goes to the audit log) is required"
                    .into(),
            )
        })?;
    if body.get("acknowledge_empty").and_then(Value::as_bool) != Some(true) {
        return Err(bad(format!(
            "cancelling tenant {t}'s unfinished restore leaves it empty of data (its own catalog \
             records from before the restore come back); repeat with \"acknowledge_empty\": true \
             (sprigctl tenant restore-cancel --empty)"
        )));
    }
    let Some(m) = svc.unfinished(t)? else {
        return Err(bad(format!(
            "tenant {t} has no unfinished restore on this node"
        )));
    };
    // Fails closed while the audit pipeline can't take the event.
    sprig_common::audit::check_available()?;
    let c = svc.cancel_restore(t)?;
    if let Some(s) = crate::kafka::engine::streams() {
        s.forget_tenant(t);
    }
    // Every gateway reloads the tenant's catalog (its own records again).
    announce_restore(t);
    let event = json!({
        "tenant": t,
        "source_tenant": m.tenant,
        "restore_started_ms": m.started_ms,
        "units": c.units,
        "prior_records": c.prior_records,
        "reason": reason,
        "caller": caller,
    });
    sprig_common::audit::record(
        sprig_common::audit::AuditStream::Tenant(TenantId(t)),
        "admin.restore_cancelled",
        event.clone(),
    );
    sprig_common::audit::record(
        sprig_common::audit::AuditStream::Platform,
        "admin.restore_cancelled",
        event,
    );
    tracing::warn!(target: "sprig_audit", event = "admin.restore_cancelled", tenant = t,
        source_tenant = m.tenant, reason, caller,
        "an unfinished restore was cancelled: the tenant is empty of data and takes clients again");
    Ok(to_json(&c))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SE2490_CHILD: &str = "SPRIG_TEST_SE2490_CHILD";

    /// SE2490: in a gateway, the archive's first pass (at the engine's open,
    /// before the tenant registry gives the settings) uploads nothing under
    /// the default policy: `policy()` answers 39301 "the gateway is
    /// starting" until then, and the pass waits, as for any tenant whose
    /// settings can't be read. A process that never opened the node's engine
    /// (tools, tests) still reads the defaults. Run as a child process: the
    /// settings and the engine are process-wide.
    #[test]
    fn the_first_archive_pass_waits_for_the_tenants_settings() {
        if std::env::var(SE2490_CHILD).is_ok() {
            first_pass_child();
            return;
        }
        let dir = std::env::temp_dir().join(format!("sprig-se2490-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "backup::tests::the_first_archive_pass_waits_for_the_tenants_settings",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(SE2490_CHILD, "1")
            .env(crate::node_engine::DIR_VAR, dir.join("engine"))
            .env(LOCATION_VAR, dir.join("backups"))
            .env_remove(OFF_VAR)
            .env_remove(crate::node_engine::RAFT_PEERS_VAR)
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let _ = std::fs::remove_dir_all(&dir);
        assert!(out.status.success(), "{text}");
        assert!(text.contains("se2490 child: done"), "{text}");
    }

    fn first_pass_child() {
        use sprig_backup::target::BackupTarget;
        let t = 7u64;
        assert_eq!(policy(t).unwrap(), Policy::default(), "not a gateway yet");
        // The tenant's row is in the engine before the node's open, so the
        // archive thread's own first pass (at the open) has a unit to
        // archive: with `GATEWAY` set after that thread starts, its pass
        // reads the defaults and notes no stall (review20 L7).
        {
            let pre = Engine::open(crate::node_engine::config_from_env().unwrap()).unwrap();
            let row = sprig_engine::keys::KeyPrefix {
                tenant: t,
                shard: 0,
                object: 3,
                kind: sprig_engine::keys::kind::PRIMARY,
                index: 0,
            }
            .to_vec();
            let mut tx = pre.begin(sprig_engine::txn::TxnOptions::default()).unwrap();
            tx.put(row, bytes::Bytes::from_static(b"r")).unwrap();
            tx.commit().unwrap().wait().unwrap();
        }
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let _in = rt.enter();
        let _e = crate::node_engine::engine().unwrap();
        let svc = service().unwrap();
        let waited = std::time::Instant::now();
        while !svc.archive_stalls().iter().any(|s| s.unit == t) {
            assert!(
                waited.elapsed() < Duration::from_secs(5),
                "the archive thread's first pass noted no stall for tenant {t}: it didn't wait for the settings"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        let err = policy(t).unwrap_err();
        assert_eq!(err.code(), Some(SprigCode::AuthUnavailable), "{err}");
        assert!(err.to_string().contains("the gateway is starting"), "{err}");
        let p = svc.archive_pass(true).unwrap();
        assert!(
            p.failed
                .iter()
                .any(|(u, m)| *u == t && m.contains("the gateway is starting")),
            "{p:?}"
        );
        assert_eq!(p.segments, 0, "{p:?}");
        let loc = std::env::var(LOCATION_VAR).unwrap();
        let target = sprig_backup::LocalDir::new(PathBuf::from(loc));
        assert!(target.list(&format!("t{t}/")).unwrap().is_empty());
        println!("se2490 child: done");
    }

    /// SE1690: sprig-backup reads partition groups' units as the stream
    /// log numbers them.
    #[test]
    fn backups_know_partition_groups_and_shard_units() {
        use sprig_backup::units::{Extra, owner};
        let t = 45_000_000_007;
        for g in [0, 1, 2, 255] {
            let u = sprig_engine::UnitId(sprig_streams::seg::group_unit(t, g));
            assert_eq!(owner(u), Some((t, Extra::Group(g))));
        }
        let s = sprig_engine::shards::shard_unit(t, 4).unwrap();
        assert_eq!(owner(s), Some((t, Extra::Shard(4))));
        assert_eq!(owner(sprig_engine::UnitId(t)), None);
    }

    /// SE2393: a node holding no copy of the tenant's unit reads the
    /// tenant's catalog on the unit's leader when its own load fails; a
    /// node holding one doesn't (its own failure stands); both failing is
    /// the local failure (39301), never a default.
    #[test]
    fn a_policy_is_read_on_the_tenants_leader_where_no_copy_is() {
        let unavailable =
            || -> Result<u32> { Err(crate::tenant::settings_unavailable(&"39110: no copy here")) };
        assert_eq!(local_or_remote(|| Ok(1), || Ok(2), || false).unwrap(), 1);
        assert_eq!(local_or_remote(unavailable, || Ok(2), || false).unwrap(), 2);
        let asked = std::cell::Cell::new(false);
        let e = local_or_remote(
            unavailable,
            || {
                asked.set(true);
                Ok(2)
            },
            || true,
        )
        .unwrap_err();
        assert!(!asked.get(), "a node holding a copy doesn't read remotely");
        assert_eq!(e.code(), Some(SprigCode::AuthUnavailable));
        let e = local_or_remote(
            unavailable,
            || -> Result<u32> { Err(SprigError::new(SprigCode::MetaUnavailable, "no leader")) },
            || false,
        )
        .unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
    }

    /// SE2393: a policy read on the tenant unit's leader is served again
    /// only while the directory's catalog version hasn't moved past the
    /// version it was proven at, with the watch running, and within
    /// [`POLICY_TTL`]; a failed read falls back to it only while it is
    /// still current. One read from this node's own copy keeps the reuse
    /// window and the fallback as before.
    #[test]
    fn a_remote_policy_is_reused_only_while_the_directory_stands_still() {
        let p = Policy {
            enabled: true,
            pitr_days: 2,
            daily_keep_days: 9,
            location: "/a".into(),
        };
        let remote = Memo {
            at: Instant::now(),
            policy: p.clone(),
            proven: Some(5),
        };
        let dir = |live, catalog| Directory { live, catalog };
        assert!(remote.reusable(dir(true, Some(5))));
        assert!(remote.reusable(dir(true, Some(4))));
        assert!(
            !remote.reusable(dir(true, Some(6))),
            "a change after the read"
        );
        assert!(
            !remote.reusable(dir(false, Some(5))),
            "the watch isn't running"
        );
        assert!(
            !remote.reusable(dir(true, None)),
            "the tenant isn't followed"
        );
        let old = Memo {
            at: Instant::now()
                .checked_sub(POLICY_TTL + Duration::from_secs(1))
                .unwrap(),
            ..remote.clone()
        };
        assert!(!old.reusable(dir(true, Some(5))));
        assert!(old.still_current(dir(true, Some(5))));
        let local = Memo {
            proven: None,
            ..remote.clone()
        };
        assert!(local.reusable(dir(false, None)));
        assert!(local.still_current(dir(true, Some(9))));
        // The fallback after a failed read, as `policy` passes it.
        let down = || -> Result<Policy> { Err(crate::tenant::settings_unavailable(&"no leader")) };
        let last = |m: &Memo, d| {
            Some(m.clone())
                .filter(|m| m.still_current(d))
                .map(|m| (m.at, m.policy))
        };
        assert_eq!(or_last(down(), last(&old, dir(true, Some(5)))).unwrap(), p);
        let e = or_last(down(), last(&old, dir(true, Some(6)))).unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::AuthUnavailable));
        assert!(or_last(down(), last(&local, dir(true, Some(6)))).is_ok());
    }

    /// SE2393 (fail-first): a catalog read on the tenant unit's leader is
    /// taken only when it covers the directory's catalog version. On
    /// 16-17 Dec the far node kept an old `backup.location` (and an old
    /// window) after a change: `get(Latest)` returns the cached snapshot
    /// when a load fails. Here a change the leader can't serve yet (the
    /// loads fail) is refused, never answered from the old snapshot; a
    /// version still not committed after the trust window is a gap, taken;
    /// the next committed change is read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_remote_read_never_serves_a_catalog_older_than_the_directory() {
        let t = TenantId(44);
        let c = crate::tenant::testcache::TestCache::start(t).await;
        let u = Uncommitted::default();
        let trust = Duration::from_millis(300);
        let read = || remote_read(&c.cache, c.feed.as_ref(), t, &u, trust);
        let (cat, proven) = read().await.unwrap();
        assert_eq!((cat.version, proven), (0, 0));
        // A committed change is read.
        c.commit_setting(t, "backup.location", json!("/b")).await;
        let (cat, proven) = read().await.unwrap();
        assert_eq!((cat.version, proven), (1, 1));
        // The directory moves on; the leader can't be read.
        c.set_directory(t, 2).await;
        c.mem.set_failing(true);
        let e = read().await.unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
        // The leader answers, without version 2 (dropped, or committing).
        c.mem.set_failing(false);
        let e = read().await.unwrap_err();
        assert!(e.to_string().contains("isn't committed"), "{e}");
        tokio::time::sleep(trust).await;
        let (cat, proven) = read().await.unwrap();
        assert_eq!((cat.version, proven), (1, 2), "an old gap is taken");
        // The next change commits above the gap and is read.
        c.commit_setting(t, "backup.location", json!("/c")).await;
        let (cat, proven) = read().await.unwrap();
        assert_eq!((cat.version, proven), (3, 3));
        assert!(u.lock().unwrap().is_empty());
    }

    /// SE2393 (lead): the tenant's leader unreachable, a policy never read
    /// here is refused (the archive stalls, as the gauge and alert show);
    /// one read within [`POLICY_STALE_MAX`] stands in (the tenant's own
    /// settings); an older one doesn't. Never a default policy.
    #[test]
    fn an_unreadable_policy_is_the_last_one_read_or_refused() {
        let down = || -> Result<Policy> { Err(crate::tenant::settings_unavailable(&"no leader")) };
        let own = Policy {
            enabled: true,
            pitr_days: 2,
            daily_keep_days: 9,
            location: "/elsewhere".into(),
        };
        let e = or_last(down(), None).unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::AuthUnavailable));
        let p = or_last(down(), Some((Instant::now(), own.clone()))).unwrap();
        assert_eq!((p.pitr_days, p.location.as_str()), (2, "/elsewhere"));
        let old = Instant::now()
            .checked_sub(POLICY_STALE_MAX + Duration::from_secs(1))
            .unwrap();
        assert!(or_last(down(), Some((old, own.clone()))).is_err());
        let fresh = Policy {
            pitr_days: 3,
            ..own.clone()
        };
        assert_eq!(
            or_last(Ok(fresh), Some((Instant::now(), own)))
                .unwrap()
                .pitr_days,
            3
        );
    }

    /// SE760 (M2): a backup thread asking for a tenant whose cache slot is
    /// empty loads the catalog, and is refused with 39301 when it can't be
    /// loaded; the backup then waits (its log held), never runs under the
    /// gateway's own `backup.*` values.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_backup_thread_loads_or_refuses_an_emptied_slot() {
        let t = TenantId(43);
        let c = crate::tenant::testcache::TestCache::start(t).await;
        let rt = tokio::runtime::Handle::current();
        let cache = c.cache.clone();
        let mem = Arc::clone(&c.mem);
        tokio::task::spawn_blocking(move || {
            assert!(cache.cached(t).is_none());
            assert_eq!(catalog_blocking(&cache, &rt, t).unwrap().tenant, t);
            let _ = cache.evict(t);
            mem.set_failing(true);
            let e = catalog_blocking(&cache, &rt, t).unwrap_err();
            assert_eq!(e.code(), Some(SprigCode::AuthUnavailable), "{e}");
        })
        .await
        .unwrap();
    }

    /// SE2351: a moment restore of a tenant with partition groups on (the
    /// default on a replicated node) brings each stream back at the moment.
    /// A partition group's log holds only stream appends, entries without a
    /// versioned write: the old replay held each for a later versioned
    /// entry that never came, and dropped it, so every moment restore gave
    /// the streams as of the backup. Each append is placed at when it was
    /// proposed now.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::too_many_lines)] // the engine, the stream log, the service, three phases
    async fn a_moment_restore_brings_partition_groups_back_at_the_moment() {
        use sprig_backup::crypt::{DataKey, KeyProvider, derive};
        use sprig_engine::{EngineConfig, StoreKind, UnitId};
        use sprig_streams::seg::{Key as PartKey, SegConfig, SegLog, testing};
        struct Keys;
        impl KeyProvider for Keys {
            fn key_for(&self, tenant: u64) -> Result<DataKey> {
                derive(&[3u8; 32], tenant)
            }
        }
        let dir = testing::TempDir::new("gw-groups-moment");
        let mut c = EngineConfig::new(dir.path().join("engine"));
        c.store = StoreKind::Rocks;
        c.checkpoint_interval = Duration::ZERO;
        c.log.sync = sprig_engine::log::SyncMode::Off;
        c.budget.engine_mb = 64;
        c.hold_born_logs = true;
        let e = Engine::open(c).unwrap();
        let groups = || SegConfig {
            groups: 2,
            ..SegConfig::default()
        };
        let log = SegLog::open(&e, dir.path().join("streams"), groups()).unwrap();
        sprig_backup::restore::set_scratch_setup(Arc::new(move |scratch, d| {
            let log = SegLog::open(scratch, d.join("streams"), groups())?;
            Ok(Box::new(log) as Box<dyn std::any::Any + Send>)
        }));
        let t = 7u64;
        let key = |tenant: u64, partition: u32| PartKey {
            tenant,
            stream: 5,
            partition,
        };
        let row = sprig_engine::keys::KeyPrefix {
            tenant: t,
            shard: 0,
            object: 3,
            kind: sprig_engine::keys::kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        let mut tx = e.begin(sprig_engine::txn::TxnOptions::default()).unwrap();
        tx.put(row.clone(), bytes::Bytes::from_static(b"r"))
            .unwrap();
        tx.commit().unwrap().wait().unwrap();
        let wait = Duration::from_secs(10);
        let append = |n: usize| {
            let log = &log;
            async move {
                for _ in 0..n {
                    for p in 0..2 {
                        let b = testing::batch_bytes(
                            2,
                            i64::try_from(sprig_backup::now_ms()).unwrap(),
                            8,
                        );
                        log.append(key(t, p), &b, wait).await.unwrap();
                    }
                }
            }
        };
        append(3).await;
        for p in 0..2 {
            let u = log.unit_of_part(key(t, p));
            assert_ne!(u, t, "partition {p} isn't in a partition group");
            assert!(e.units().iter().any(|(x, _)| *x == UnitId(u)));
        }
        let svc = BackupService::open(
            e.clone(),
            ServiceConfig {
                work_dir: dir.path().join("work"),
                default_location: dir.path().join("backups").display().to_string(),
                tick: Duration::from_millis(50),
                archive: sprig_backup::archive::ArchiveConfig::default(),
                policy: Arc::new(|_| Ok(Policy::default())),
                daily_hour: Arc::new(|| 0),
                rate_mb_per_sec: Arc::new(|| 0),
                leads: None,
                default_is_local: false,
            },
            Arc::new(Keys),
        )
        .unwrap();
        let svc = Arc::new(svc);
        let s = svc.clone();
        tokio::task::spawn_blocking(move || s.backup_now(t).unwrap())
            .await
            .unwrap();
        // 4 more batches of 2 records in each partition before the moment,
        // 3 after it.
        append(4).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let moment = sprig_backup::now_ms();
        tokio::time::sleep(Duration::from_millis(5)).await;
        append(3).await;
        log.flush().unwrap();
        let s = svc.clone();
        let rep = tokio::task::spawn_blocking(move || {
            s.archive_pass(true).unwrap();
            s.restore(t, Some(moment), 9, false).unwrap()
        })
        .await
        .unwrap();
        for p in 0..2 {
            assert_eq!(
                log.bounds(key(t, p)).high_watermark,
                20,
                "the source's partition {p}"
            );
            assert_eq!(
                log.bounds(key(9, p)).high_watermark,
                14,
                "the restored partition {p} at the moment: {rep:?}"
            );
        }
    }
}
