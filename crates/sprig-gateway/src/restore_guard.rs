//! Tenants an unfinished restore holds (SE1960–SE1969): until a restore
//! into the tenant finishes or an operator cancels it
//! ([`sprig_backup::unfinished`]), clients get 39561
//! (`ER_SPRIG_RESTORE_UNFINISHED`) on every protocol.
//!
//! - **Logins** read the tenant's mark from this node's replica of its unit
//!   ([`GuardedTenants`], around the directory every login reads): MySQL,
//!   MariaDB, MongoDB, Redis, Bolt, Kafka, AMQP and the native port through
//!   the login service (passwords and tokens alike), HTTP and gRPC through
//!   basic credentials, API keys and every use of a session's access token
//!   (Studio's included), external tokens and second factors. A login is
//!   refused before its credentials are checked: the stopped restore
//!   removed or replaced the tenant's accounts. The node a login reaches is
//!   the one serving the tenant (a leader or a replica, `crate::forward`),
//!   so it holds the mark.
//! - **Sessions without a fresh login**: a Redis session following its
//!   tenant's leader (SE1872), a leader's shadow sessions on a replica and
//!   connections handed over with their principal check [`check`] when
//!   they are rebuilt.
//! - **Sessions already open**: every [`WATCH_EVERY`] this node looks at
//!   the tenants with sessions here. A marked tenant's table sessions
//!   (MySQL, MariaDB, Bolt, native) close at their next command, inside a
//!   transaction too, with 39561; its other connections (Redis, MongoDB)
//!   close. A restore marks its target before its first write and leads
//!   every target unit here (SE1683), where the tenant's sessions run.
//! - **Before a restore's first write** (SE2713): the restore, on the node
//!   that leads every target unit, calls [`quiesce`] once its mark is in:
//!   the tenant's sessions on this node are marked at once (not at the next
//!   look, up to [`WATCH_EVERY`] later), and the restore waits until none
//!   of them runs a command, up to [`DRAIN_WAIT`]. A statement that was
//!   running at the mark ends (and commits) before the restore writes, so
//!   the replace removes its write rather than mixing it in; every later
//!   statement of those sessions is refused. Sessions on other nodes
//!   (sessions anywhere, SE1628) and protocols without a per-statement
//!   check (Redis, Kafka, AMQP) aren't drained (SE2714).
//! - Internal work (backups, archive passes, the controller's catalog
//!   repair over the catalog peer service, triggers' and feeds' own reads,
//!   and the other sessionless writers SE2714 lists) is not refused.
//! - `sprig_backup_restores_unfinished`: marked tenants whose unit this
//!   node leads (every marked tenant on an engine that doesn't replicate).

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use sprig_auth::account::{TenantDirectory, TenantInfo, TenantResidency};
use sprig_common::ids::TenantId;
use sprig_common::{CancellationToken, Result};
use sprig_engine::Engine;

use crate::session::SessionTable;

/// How often open sessions are checked.
pub const WATCH_EVERY: Duration = Duration::from_millis(250);

/// How long a restore waits for its target tenant's running statements on
/// this node before it gives up (retryable, nothing written; SE2713).
pub const DRAIN_WAIT: Duration = Duration::from_secs(30);

/// How often a restore's drain looks again.
const DRAIN_EVERY: Duration = Duration::from_millis(2);

/// How often the gauge is recomputed.
const GAUGE_EVERY: Duration = Duration::from_secs(15);

static ENGINE: OnceLock<Engine> = OnceLock::new();

/// Gives the guard the node's engine (called when it opens).
pub(crate) fn set_engine(e: &Engine) {
    let _ = ENGINE.set(e.clone());
}

/// Tenant `tenant`'s unfinished restore as this node's replica holds it;
/// `None` when it has none, or the engine isn't open here.
#[must_use]
pub fn unfinished(tenant: u64) -> Option<sprig_backup::unfinished::Mark> {
    let e = ENGINE.get()?;
    match sprig_backup::unfinished::get(e, tenant) {
        Ok(m) => m,
        Err(err) => {
            tracing::warn!(tenant, error = %err, "restore guard: the tenant's mark can't be read");
            None
        }
    }
}

/// `Err(39561)` while an unfinished restore holds `tenant`.
///
/// # Errors
/// 39561.
pub fn check(tenant: TenantId) -> Result<()> {
    match unfinished(tenant.0) {
        Some(m) => Err(sprig_backup::unfinished::refusal(&m)),
        None => Ok(()),
    }
}

/// The directory logins read, with each tenant's unfinished restore from
/// this node's replica ([`TenantInfo::restore_unfinished`]).
pub(crate) struct GuardedTenants(pub(crate) Arc<dyn TenantDirectory>);

#[async_trait::async_trait]
impl TenantDirectory for GuardedTenants {
    async fn lookup(&self, name: &str) -> Result<Option<TenantInfo>> {
        let mut t = self.0.lookup(name).await?;
        if t.as_ref().is_some_and(|t| t.can_log_in) && ENGINE.get().is_none() {
            // The first login after a start opens the engine (its catalog
            // load would, a moment later): its mark counts from the first.
            let _ = tokio::task::spawn_blocking(crate::node_engine::engine).await;
        }
        if let Some(t) = t.as_mut()
            && t.can_log_in
            && let Some(m) = unfinished(t.id.0)
        {
            t.restore_unfinished = Some(sprig_backup::unfinished::message(&m));
        }
        Ok(t)
    }

    async fn residency(&self, name: &str) -> Result<Option<TenantResidency>> {
        self.0.residency(name).await
    }
}

/// The session tables of this process's gateways (a test process runs
/// several), for [`quiesce`].
static TABLES: Mutex<Vec<Weak<SessionTable>>> = Mutex::new(Vec::new());

fn tables() -> Vec<Arc<SessionTable>> {
    let mut t = TABLES.lock().unwrap_or_else(PoisonError::into_inner);
    t.retain(|w| w.strong_count() > 0);
    t.iter().filter_map(Weak::upgrade).collect()
}

/// Marks `tenant`'s sessions on this node to close (39561), now; returns
/// how many it marked.
fn close_now(tables: &[Arc<SessionTable>], tenant: u64) -> usize {
    let n = tables
        .iter()
        .map(|s| s.close_restore_unfinished(TenantId(tenant)))
        .sum::<usize>()
        + crate::forward::watch::close_watched(tenant);
    if n > 0 {
        metrics::counter!("sprig_backup_restore_sessions_closed_total").increment(n as u64);
        tracing::warn!(
            tenant,
            sessions = n,
            "an unfinished restore holds the tenant: its sessions here close (39561)"
        );
    }
    n
}

/// A restore into `tenant` marked it and is about to write (SE2713):
/// marks the tenant's sessions here now and waits until none of them runs
/// a command. A session marks its command as running before its statement
/// checks its mark (`limits::restore_gate`), and the activity it is marked
/// in is read under the session's lock after the mark is set, so a
/// statement this misses sees the mark and is refused.
///
/// # Errors
/// Retryable (39110) when statements still run after [`DRAIN_WAIT`]:
/// the restore writes nothing.
pub fn quiesce(tenant: u64) -> Result<()> {
    quiesce_within(tenant, DRAIN_WAIT)
}

fn quiesce_within(tenant: u64, wait: Duration) -> Result<()> {
    let started = Instant::now();
    loop {
        let tables = tables();
        close_now(&tables, tenant);
        let running: u64 = tables
            .iter()
            .map(|s| s.tenant_threads(TenantId(tenant)).running)
            .sum();
        if running == 0 {
            return Ok(());
        }
        if started.elapsed() >= wait {
            return Err(sprig_common::SprigError::new(
                sprig_common::SprigCode::ShardMoved,
                format!(
                    "{running} statement(s) of tenant {tenant} still run on this node after \
                     {wait:?}; nothing was restored; retry the restore"
                ),
            ));
        }
        std::thread::sleep(DRAIN_EVERY);
    }
}

/// Closes the open sessions of marked tenants on this node and keeps the
/// gauge, until `stop`. Also registers `sessions` for restores' drains
/// ([`quiesce`]).
pub(crate) fn watch(sessions: Arc<SessionTable>, stop: CancellationToken) {
    TABLES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(Arc::downgrade(&sessions));
    sprig_backup::restore::set_quiesce(Arc::new(quiesce));
    tokio::spawn(async move {
        let mut gauge_at: Option<Instant> = None;
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(WATCH_EVERY) => {}
            }
            let Some(e) = ENGINE.get().cloned() else {
                continue;
            };
            let mut tenants: BTreeSet<u64> = sessions.tenants().into_iter().map(|t| t.0).collect();
            tenants.extend(crate::forward::watch::watched_tenants());
            for t in tenants {
                if t == 0 || unfinished(t).is_none() {
                    continue;
                }
                close_now(std::slice::from_ref(&sessions), t);
            }
            if gauge_at.is_none_or(|at| at.elapsed() >= GAUGE_EVERY) {
                gauge_at = Some(Instant::now());
                let led = tokio::task::spawn_blocking(move || led_marks(&e))
                    .await
                    .unwrap_or(0);
                #[allow(clippy::cast_precision_loss)]
                metrics::gauge!("sprig_backup_restores_unfinished").set(led as f64);
            }
        }
    });
}

/// Marked tenants whose unit this node leads (all of them on an engine
/// that doesn't replicate).
fn led_marks(e: &Engine) -> usize {
    match sprig_backup::unfinished::list(e) {
        Ok(marks) => marks
            .iter()
            .filter(|m| {
                let u = Engine::unit_of_tenant(m.into);
                !e.is_replicated_unit(u) || e.leader_epoch(u) != 0
            })
            .count(),
        Err(err) => {
            tracing::warn!(error = %err, "restore guard: unfinished restores can't be listed");
            0
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use sprig_backup::crypt::{DataKey, KeyProvider, derive};
    use sprig_backup::service::{BackupService, Policy, ServiceConfig};
    use sprig_engine::keys::{KeyPrefix, kind};
    use sprig_engine::txn::{ReadMode, TxnOptions};
    use sprig_engine::{Engine, EngineConfig, StoreKind, UnitId};

    use super::*;
    use crate::frontend::Protocol;
    use crate::session::{CloseReason, Principal};

    const CHILD: &str = "SPRIG_TEST_SE2713_CHILD";
    const SRC: u64 = 7;
    const INTO: u64 = 11;

    struct Keys;

    impl KeyProvider for Keys {
        fn key_for(&self, tenant: u64) -> Result<DataKey> {
            derive(&[1u8; 32], tenant)
        }
    }

    fn key(tenant: u64, id: u32) -> Vec<u8> {
        let mut k = KeyPrefix {
            tenant,
            shard: 0,
            object: 3,
            kind: kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        k.extend_from_slice(&id.to_be_bytes());
        k
    }

    fn put(e: &Engine, tenant: u64, id: u32, v: &str) {
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.put(key(tenant, id), Bytes::copy_from_slice(v.as_bytes()))
            .unwrap();
        t.commit().unwrap().wait().unwrap();
    }

    fn get(e: &Engine, tenant: u64, id: u32) -> Option<Bytes> {
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.get(&key(tenant, id), ReadMode::Snapshot)
            .unwrap()
            .expect_ready()
            .unwrap()
    }

    fn settle(e: &Engine, tenant: u64) {
        let (u, c) = (UnitId(tenant), e.consensus());
        while c.applied_index(u) < c.proposed_index(u) {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn principal(tenant: u64) -> Principal {
        Principal {
            tenant: Some(TenantId(tenant)),
            tenant_name: None,
            user_id: None,
            user: "app".into(),
            host: "%".into(),
            client_ip: "10.0.0.7".parse().unwrap(),
            must_change_password: false,
            limits: sprig_auth::store::AccountLimits::default(),
            auth_version: 0,
        }
    }

    /// SE2713: a statement of the target tenant running when a restore
    /// marks it (its transaction locked and wrote a row before the restore
    /// started) commits after the mark; another session of the tenant is
    /// idle. The restore must write only once the statement ended, so its
    /// replace removes the statement's write instead of leaving it above
    /// the restored rows, and the idle session must be refused before the
    /// first write. Before, the restore wrote right after its mark and the
    /// statement's row stayed in the restored tenant (its commit is above
    /// the restore's timestamp), and the guard marked the idle session only
    /// at its next look. Run as a child process: the guard's engine, its
    /// session tables and the restore's hook are process-wide.
    #[test]
    fn a_restore_writes_after_the_targets_running_statements_and_refuses_the_rest() {
        if std::env::var(CHILD).is_ok() {
            drain_child();
            return;
        }
        for round in 0..3 {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "restore_guard::tests::a_restore_writes_after_the_targets_running_statements_and_refuses_the_rest",
                    "--nocapture",
                    "--test-threads",
                    "1",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            assert!(
                out.status.success() && text.contains("SE2713 CHILD OK"),
                "round {round}: {text}"
            );
        }
    }

    #[allow(clippy::too_many_lines)]
    fn drain_child() {
        let dir = std::env::temp_dir().join(format!("sprig-se2713-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = EngineConfig::new(dir.join("engine"));
        cfg.store = StoreKind::Rocks;
        cfg.checkpoint_interval = Duration::ZERO;
        cfg.log.sync = sprig_engine::log::SyncMode::Off;
        cfg.budget.engine_mb = 64;
        cfg.hold_born_logs = true;
        let e = Engine::open(cfg).unwrap();
        set_engine(&e);
        for i in 0..200u32 {
            put(&e, SRC, i, &format!("v{i}"));
        }
        // The target exists (its own rows, as a catalog bootstrap's).
        for i in 0..10u32 {
            put(&e, INTO, i, "old");
        }
        settle(&e, SRC);
        settle(&e, INTO);
        let svc = BackupService::open(
            e.clone(),
            ServiceConfig {
                work_dir: dir.join("work"),
                default_location: dir.join("backups").display().to_string(),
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
        svc.backup_now(SRC).unwrap();

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let sessions = Arc::new(SessionTable::new(Arc::new(sprig_common::time::SystemClock)));
        let stop = CancellationToken::new();
        {
            let _g = rt.enter();
            watch(Arc::clone(&sessions), stop.clone());
        }
        let peer = "10.0.0.7:50000".parse().unwrap();
        let mut running = sessions
            .open_parts(Protocol::MySql84, "mysql", 0, peer, None)
            .unwrap();
        running.set_principal(principal(INTO));
        let mut idle = sessions
            .open_parts(Protocol::MySql84, "mysql", 0, peer, None)
            .unwrap();
        idle.set_principal(principal(INTO));
        // A's statement: its row written (and locked) before the restore.
        running.begin_command(
            "Query",
            Some("UPDATE t SET v = 'mixed' WHERE id = 5".into()),
        );
        let mut txn = e.begin(TxnOptions::default()).unwrap();
        txn.put(key(INTO, 5), Bytes::from_static(b"mixed")).unwrap();

        let before = e.unit_checksum(UnitId(INTO)).unwrap();
        let done = Arc::new(AtomicBool::new(false));
        // The restore's first write, as the store shows it, and whether the
        // idle session was refused by then.
        let watcher = {
            let (e, done) = (e.clone(), Arc::clone(&done));
            let handle = Arc::clone(idle.handle());
            std::thread::spawn(move || {
                loop {
                    let now = e.unit_checksum(UnitId(INTO)).unwrap();
                    if (now.entries, now.bytes, now.crc)
                        != (before.entries, before.bytes, before.crc)
                    {
                        return Some((Instant::now(), handle.flags().close_reason()));
                    }
                    if done.load(Ordering::SeqCst) {
                        return None;
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
            })
        };
        let job = {
            let svc = svc.clone();
            std::thread::spawn(move || svc.restore(SRC, None, INTO, true))
        };
        // The statement commits once the target is marked: at once if the
        // restore writes, else 500 ms later.
        let marked = Instant::now() + Duration::from_secs(30);
        while sprig_backup::unfinished::get(&e, INTO).unwrap().is_none() {
            assert!(
                Instant::now() < marked,
                "the restore never marked its target"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let mark_at = Instant::now();
        while mark_at.elapsed() < Duration::from_millis(500) && !watcher.is_finished() {
            std::thread::sleep(Duration::from_millis(1));
        }
        txn.commit().unwrap().wait().unwrap();
        let ended = Instant::now();
        running.end_command();
        let outcome = job.join().unwrap();
        done.store(true, Ordering::SeqCst);
        let first = watcher.join().unwrap();
        assert!(
            outcome.is_ok(),
            "the restore failed: a statement running at the mark wrote into the target while the \
             restore wrote it: {outcome:?}"
        );
        settle(&e, INTO);
        let value = get(&e, INTO, 5);
        let (first_at, b_reason) = first.expect("the restore wrote nothing");
        assert_eq!(
            value,
            get(&e, SRC, 5),
            "a statement running at the mark committed into the restored tenant (mixed in)"
        );
        assert!(
            first_at >= ended,
            "the restore wrote {:?} before the running statement ended",
            ended - first_at
        );
        assert_eq!(
            b_reason,
            Some(CloseReason::RestoreUnfinished),
            "an idle session of the target was not refused before the restore's first write"
        );
        assert_eq!(
            running.flags().close_reason(),
            Some(CloseReason::RestoreUnfinished)
        );
        stop.cancel();
        svc.stop();
        drop(rt);
        let _ = std::fs::remove_dir_all(&dir);
        println!("SE2713 CHILD OK");
    }
}
