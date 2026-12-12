//! Version allocation and `change()`, the protocol that commits a
//! versioned change.
//!
//! ```text
//! change(tenant, kind):                     // kind = Catalog or Auth
//!   tx = catalog_writer(tenant).begin()
//!   tx: lock the sprig.<kind>_version row FOR UPDATE
//!   loop:                                   // allocate in the global tier
//!     rec = global.get("tenants/" + tenant)
//!     v = rec.<kind>_version + 1
//!     new = rec with <kind>_version = v, and settings_version = v when the change
//!           touches tenant-scope settings rows
//!     if global.cas(rec.revision, new): break
//!     if the global tier is unreachable: tx.rollback(); fail 39070
//!   caller writes its rows with changed_version (or version) = v
//!   tx: set the version row to v; tx.commit()    // a failed commit leaves a harmless gap
//! ```
//!
//! The pieces:
//! - [`VersionAllocator`] allocates in the global tier. [`DirectoryAllocator`]
//!   does it with a compare-and-swap on `/sprig/g/tenants/<id>` through any
//!   [`MetaStore`], optionally guarded by a [`Leadership`]
//!   (`Leadership::commit_if`), since the global leader is the directory's
//!   only writer. Gateways hold no global credentials and
//!   allocate through the leader's `Global` service instead: another
//!   implementation of the same trait.
//! - [`VersionBackend`] is the catalog side: begin a transaction holding the
//!   version row, then set the row and commit. [`MariaBackend`] is the engine's
//!   catalog records;
//!   [`mem::MemBackend`] is an in-memory model for unit and property tests.
//! - [`Versioner::change`] runs the protocol and hands back a [`Change`]:
//!   the open transaction and its version `v`. The caller writes its rows
//!   with `v` and calls [`Change::commit`].
//!
//! Invariants, and why they hold:
//! - **Monotonic, never reused.** The row lock serializes changes per
//!   tenant and kind; a version is allocated while holding it, and the
//!   compare-and-swap makes every allocation unique. Allocation starts above
//!   both the directory's and the catalog's version (the *floor*), so a
//!   directory restored from an old backup can't hand out a version the
//!   catalog already used.
//! - **Readers never see a half-applied change.** A change's rows and its
//!   version commit in one engine transaction; loaders read in one
//!   consistent snapshot (`CoreRecords::snapshot`). Commits happen in version
//!   order because the next allocation waits for the lock.
//! - **No lost invalidation.** The directory moves before the catalog
//!   commits, so a gateway watching it reloads after every commit.
//! - **Gaps are explained.** A version allocated but not committed (crash,
//!   lost leadership, failed commit) is a gap: the directory is ahead of the
//!   catalog. It is the only cause. The next change commits above it, and
//!   [`Versioner::settle`] closes it at once by committing the catalog's
//!   version row up to the directory's value (an empty change).
//!   [`Change::rollback`] settles right after rolling back, so a caller
//!   that allocates and then finds nothing to write leaves no gap.
//!
//! Failure cases:
//!
//! | Where | Effect |
//! |---|---|
//! | Before allocation (crash, lock timeout) | Nothing: the transaction rolls back |
//! | Global tier unreachable | Retried until the deadline, then 39070; rolled back, no gap |
//! | Leadership lost before the CAS | 39504, rolled back, no gap |
//! | Crash or error after allocation | Rolled back; gap (an explicit rollback settles it) |
//! | Leadership lost after allocation | Checked before `COMMIT`: 39504, rolled back; gap |
//! | Commit reply lost | Committed or not; either way consistent (a gap at worst) |

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sprig_common::ids::{ObjectId, TenantId};
use sprig_common::time::{Clock, SystemClock};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_meta::{Cmp, Consistency, Key, Leadership, MetaStore, Op, Record, Txn, Versioned};

use crate::records::{RecBackend, RecTx, RecordStore, RecordTx};
use crate::sql::timed;
use crate::store::rec::CoreRecords;
use crate::store::{Counter, ObjectRow, ObjectState, PurgeReport, Snapshot};

pub mod mem;
#[cfg(test)]
mod tests;

/// Which per-tenant version a change bumps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum VersionKind {
    /// Objects, databases, settings and versioned extension modules.
    Catalog,
    /// Users, verifiers and privileges.
    Auth,
}

impl VersionKind {
    /// Both kinds.
    pub const ALL: [VersionKind; 2] = [VersionKind::Catalog, VersionKind::Auth];

    /// The internal key of the catalog's version row.
    #[must_use]
    pub const fn key(self) -> &'static str {
        match self {
            VersionKind::Catalog => "sprig.catalog_version",
            VersionKind::Auth => "sprig.auth_version",
        }
    }

    /// The metric label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            VersionKind::Catalog => "catalog",
            VersionKind::Auth => "auth",
        }
    }
}

/// The version fields of a tenant directory entry,
/// `/sprig/g/tenants/<tenant_id>`. The entry's other fields
/// (name, state, home DC, tree fields, ...) are kept as they are.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryVersions {
    /// The last allocated catalog version.
    #[serde(default)]
    pub catalog_version: u64,
    /// The last allocated auth version.
    #[serde(default)]
    pub auth_version: u64,
    /// The catalog version of the last tenant-scope settings change, which
    /// descendants copy.
    #[serde(default)]
    pub settings_version: u64,
}

impl Versioned for DirectoryVersions {
    const V: u32 = 1;
}

impl DirectoryVersions {
    /// The version of `kind`.
    #[must_use]
    pub const fn get(&self, kind: VersionKind) -> u64 {
        match kind {
            VersionKind::Catalog => self.catalog_version,
            VersionKind::Auth => self.auth_version,
        }
    }

    fn set(&mut self, kind: VersionKind, v: u64) {
        match kind {
            VersionKind::Catalog => self.catalog_version = v,
            VersionKind::Auth => self.auth_version = v,
        }
    }
}

/// Allocates per-tenant versions in the global tier.
#[async_trait::async_trait]
pub trait VersionAllocator: Send + Sync + 'static {
    /// Allocates the next version of `kind`: one above both the
    /// directory's value and `floor` (the catalog's committed version).
    /// With `tenant_settings`, a catalog allocation also moves
    /// `settings_version`.
    ///
    /// # Errors
    /// 39070 if the global tier stays unreachable; 39072 if the tenant has
    /// no directory entry; 39504 if a required leadership is lost.
    async fn allocate(
        &self,
        tenant: TenantId,
        kind: VersionKind,
        floor: u64,
        tenant_settings: bool,
    ) -> Result<u64>;

    /// The directory's current version of `kind`.
    ///
    /// # Errors
    /// As [`allocate`](Self::allocate).
    async fn current(&self, tenant: TenantId, kind: VersionKind) -> Result<u64>;

    /// Whether a change may still commit: `Ok` unless the allocator acts
    /// for a leadership that has ended (side effects outside
    /// etcd check the session first).
    ///
    /// # Errors
    /// 39504 `ER_SPRIG_NOT_LEADER`.
    fn check_fence(&self) -> Result<()> {
        Ok(())
    }
}

/// Allocates with a compare-and-swap on the tenant's directory entry.
#[derive(Clone)]
pub struct DirectoryAllocator {
    store: Arc<dyn MetaStore>,
    leader: Option<Leadership>,
    timeout: Duration,
    retry: Duration,
}

impl std::fmt::Debug for DirectoryAllocator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DirectoryAllocator")
            .field("tier", self.store.tier())
            .field("leader", &self.leader.as_ref().map(|l| l.token))
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl DirectoryAllocator {
    /// Default deadline of one allocation (`meta.request_timeout_ms`).
    pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(2);

    /// Writes directly through `store`, which must be the global tier's
    /// (single-etcd mode; tests may pass a private tier standing in for
    /// it). Keys are `tenants/<id>` under the store's tier.
    #[must_use]
    pub fn new(store: Arc<dyn MetaStore>) -> Self {
        Self {
            store,
            leader: None,
            timeout: Self::DEFAULT_TIMEOUT,
            retry: Duration::from_millis(50),
        }
    }

    /// Writes only while `leadership` holds, through its session's store:
    /// the global leader allocating for others.
    #[must_use]
    pub fn leader(leadership: Leadership) -> Self {
        Self {
            store: Arc::clone(leadership.session.store()),
            leader: Some(leadership),
            timeout: Self::DEFAULT_TIMEOUT,
            retry: Duration::from_millis(50),
        }
    }

    /// The same allocator with another deadline per allocation.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The directory key of `tenant`.
    ///
    /// # Errors
    /// `Internal` never in practice (the path is always valid).
    pub fn key(&self, tenant: TenantId) -> Result<Key> {
        self.store.tier().key(&format!("tenants/{tenant}"))
    }

    async fn read(&self, key: &Key) -> Result<(Record<DirectoryVersions>, u64)> {
        let kv = self
            .store
            .get(key, Consistency::Linearizable)
            .await?
            .ok_or_else(|| {
                SprigError::new(
                    SprigCode::TenantNotReady,
                    "the tenant has no directory entry",
                )
            })?;
        Ok((Record::decode(&kv.value)?, kv.mod_revision))
    }

    /// One attempt: `Some(v)` if the swap committed, `None` if the entry
    /// changed underneath.
    async fn attempt(
        &self,
        key: &Key,
        kind: VersionKind,
        floor: u64,
        tenant_settings: bool,
    ) -> Result<Option<u64>> {
        let (mut rec, rev) = self.read(key).await?;
        let v = rec
            .body
            .get(kind)
            .max(floor)
            .checked_add(1)
            .ok_or_else(|| SprigError::internal("tenant version exhausted"))?;
        rec.body.set(kind, v);
        if tenant_settings && kind == VersionKind::Catalog {
            rec.body.settings_version = v;
        }
        let when = vec![Cmp::ModRev(key.clone(), rev)];
        let then = vec![Op::Put {
            key: key.clone(),
            value: rec.encode()?,
            lease: None,
        }];
        let r = match &self.leader {
            Some(l) => l.commit_if(when, then).await?,
            None => {
                self.store
                    .txn(Txn {
                        when,
                        then,
                        otherwise: Vec::new(),
                    })
                    .await?
            }
        };
        Ok(r.succeeded.then_some(v))
    }
}

/// Whether an allocation error is the caller's to see as is: lost
/// leadership, a missing tenant or a bug. Anything else from the store is
/// the global tier being unreachable.
fn passes_through(e: &SprigError) -> bool {
    matches!(
        e.code(),
        Some(SprigCode::NotLeader | SprigCode::TenantNotReady | SprigCode::Internal)
    )
}

fn unavailable(e: SprigError) -> SprigError {
    SprigError::new(
        SprigCode::CatalogUnavailable,
        "the global tier is unreachable; catalog changes are refused",
    )
    .with_source(e)
}

#[async_trait::async_trait]
impl VersionAllocator for DirectoryAllocator {
    async fn allocate(
        &self,
        tenant: TenantId,
        kind: VersionKind,
        floor: u64,
        tenant_settings: bool,
    ) -> Result<u64> {
        let key = self.key(tenant)?;
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut last: Option<SprigError> = None;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                return Err(unavailable(last.unwrap_or_else(|| {
                    SprigError::new(SprigCode::MetaUnavailable, "allocation timed out")
                })));
            }
            match tokio::time::timeout(left, self.attempt(&key, kind, floor, tenant_settings)).await
            {
                Ok(Ok(Some(v))) => return Ok(v),
                // Someone else changed the entry: re-read at once.
                Ok(Ok(None)) => continue,
                Ok(Err(e)) if passes_through(&e) => return Err(e),
                Ok(Err(e)) if !e.retryable && e.code() != Some(SprigCode::MetaUnavailable) => {
                    return Err(unavailable(e));
                }
                Ok(Err(e)) => {
                    tracing::debug!(%tenant, error = %e, "version allocation failed; retrying");
                    last = Some(e);
                }
                Err(_) => {
                    last = Some(SprigError::new(
                        SprigCode::MetaUnavailable,
                        "allocation timed out",
                    ));
                }
            }
            tokio::time::sleep(self.retry.min(left)).await;
        }
    }

    async fn current(&self, tenant: TenantId, kind: VersionKind) -> Result<u64> {
        let key = self.key(tenant)?;
        match tokio::time::timeout(self.timeout, self.read(&key)).await {
            Ok(Ok((rec, _))) => Ok(rec.body.get(kind)),
            Ok(Err(e)) if passes_through(&e) => Err(e),
            Ok(Err(e)) => Err(unavailable(e)),
            Err(_) => Err(unavailable(SprigError::new(
                SprigCode::MetaUnavailable,
                "directory read timed out",
            ))),
        }
    }

    fn check_fence(&self) -> Result<()> {
        match &self.leader {
            Some(l) if !l.is_leading() => Err(SprigError::new(
                SprigCode::NotLeader,
                "leadership lost before the catalog commit",
            )),
            _ => Ok(()),
        }
    }
}

/// The catalog side of [`Versioner::change`].
#[async_trait::async_trait]
pub trait VersionBackend: Send + Sync + 'static {
    /// An open transaction holding a version row.
    type Tx: Send;

    /// Begins a transaction and locks `kind`'s version row; returns the
    /// committed version.
    ///
    /// # Errors
    /// 39070 if the catalog writer is unreachable; 39071 if the lock wait
    /// times out; 39072 if the catalog isn't bootstrapped.
    async fn begin_locked(&self, tenant: TenantId, kind: VersionKind) -> Result<(Self::Tx, u64)>;

    /// The committed version of `kind`, read without locking its row, or
    /// `None` when the backend can't tell that way. A catalog change
    /// waits for the DDL barrier at this version before it locks the row
    /// (SE2172).
    ///
    /// # Errors
    /// The backend's.
    async fn committed(&self, _tenant: TenantId, _kind: VersionKind) -> Result<Option<u64>> {
        Ok(None)
    }

    /// Sets the version row to `version` and commits.
    ///
    /// # Errors
    /// 39070 if the commit fails or its outcome is unknown.
    async fn commit(&self, tx: Self::Tx, kind: VersionKind, version: u64) -> Result<()>;

    /// Rolls back. Dropping the transaction must have the same effect
    /// (a crashed process's transaction rolls back).
    ///
    /// # Errors
    /// The backend's error; the rollback happens anyway when the
    /// connection ends.
    async fn rollback(&self, tx: Self::Tx) -> Result<()>;
}

/// A point in [`Versioner::change`] where a test can inject a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Step {
    /// The version row is locked; nothing allocated.
    Locked,
    /// The version is allocated in the global tier; rows not yet written.
    Allocated,
    /// The caller's rows are written; about to commit.
    BeforeCommit,
    /// Committed; about to return (a lost commit reply).
    Committed,
}

/// A test hook called at every [`Step`]. An `Err` aborts the change there
/// the way a crash would: the transaction is dropped, not rolled back.
pub type Failpoint = Arc<dyn Fn(TenantId, VersionKind, Step) -> Result<()> + Send + Sync>;

/// The DDL barrier across nodes (the two-version rule): before a catalog
/// change allocates version `v + 1`, every node serving the tenant must
/// hold its catalog at `v` (the committed version) or newer, so at most two
/// adjacent versions are ever in use. A node that can't confirm in time is
/// fenced by the implementation (it reloads before its next statement).
#[async_trait::async_trait]
pub trait VersionBarrier: Send + Sync + 'static {
    /// Waits until every node serving `tenant` holds its catalog at
    /// `version` or newer.
    ///
    /// # Errors
    /// The implementation's; the change is then refused (nothing is
    /// allocated) and may be retried.
    async fn hold(&self, tenant: TenantId, version: u64) -> Result<()>;

    /// Whether every node serving `tenant` holds `version` or newer right
    /// now, without waiting (SE2172): a change that finds the row it
    /// locked moved past the version it waited for lets the row go and
    /// waits again, instead of waiting with the row locked. By default
    /// `true` (the change then waits with [`VersionBarrier::hold`]).
    ///
    /// # Errors
    /// The implementation's.
    async fn ready(&self, _tenant: TenantId, _version: u64) -> Result<bool> {
        Ok(true)
    }
}

/// How many times [`Versioner::lock`] lets the version row go to wait for
/// the barrier at a version committed meanwhile (SE2172).
const LOCK_TRIES: u32 = 32;

/// Options of one change.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChangeOpts {
    /// The change writes tenant-scope settings rows, so the directory's
    /// `settings_version` moves too (descendants copy them).
    pub tenant_settings: bool,
}

/// Commits versioned changes to tenant catalogs.
pub struct Versioner<B: VersionBackend> {
    backend: Arc<B>,
    allocator: Arc<dyn VersionAllocator>,
    failpoint: Option<Failpoint>,
    barrier: Option<Arc<dyn VersionBarrier>>,
}

impl<B: VersionBackend> Clone for Versioner<B> {
    fn clone(&self) -> Self {
        Self {
            backend: Arc::clone(&self.backend),
            allocator: Arc::clone(&self.allocator),
            failpoint: self.failpoint.clone(),
            barrier: self.barrier.clone(),
        }
    }
}

impl<B: VersionBackend> std::fmt::Debug for Versioner<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Versioner")
            .field("failpoint", &self.failpoint.is_some())
            .finish_non_exhaustive()
    }
}

impl<B: VersionBackend> Versioner<B> {
    /// Changes through `backend`, allocating with `allocator`.
    pub fn new(backend: B, allocator: Arc<dyn VersionAllocator>) -> Self {
        Self {
            backend: Arc::new(backend),
            allocator,
            failpoint: None,
            barrier: None,
        }
    }

    /// The same versioner holding every catalog change behind `barrier`
    /// (the two-version rule across nodes; [`VersionBarrier`]).
    #[must_use]
    pub fn with_barrier(mut self, barrier: Arc<dyn VersionBarrier>) -> Self {
        self.barrier = Some(barrier);
        self
    }

    /// Waits until every node serving `tenant` holds its catalog at
    /// `version` or newer, through the barrier (at once without one). An
    /// online schema change waits here before it relies on a state it
    /// published (N2 M16, SE1661): the state is then the oldest in use.
    ///
    /// # Errors
    /// The barrier's.
    pub async fn hold(&self, tenant: TenantId, version: u64) -> Result<()> {
        match &self.barrier {
            Some(b) => b.hold(tenant, version).await,
            None => Ok(()),
        }
    }

    /// The same versioner with a failpoint, for crash tests.
    #[must_use]
    #[doc(hidden)]
    pub fn with_failpoint(mut self, f: Failpoint) -> Self {
        self.failpoint = Some(f);
        self
    }

    /// The backend.
    #[must_use]
    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// The allocator.
    #[must_use]
    pub fn allocator(&self) -> &Arc<dyn VersionAllocator> {
        &self.allocator
    }

    fn fail(&self, tenant: TenantId, kind: VersionKind, step: Step) -> Result<()> {
        self.failpoint
            .as_ref()
            .map_or(Ok(()), |f| f(tenant, kind, step))
    }

    /// Opens a change of `kind`: locks the version row and allocates the
    /// next version. Write rows with [`Change::version`], then
    /// [`Change::commit`].
    ///
    /// # Errors
    /// As [`VersionBackend::begin_locked`] and [`VersionAllocator::allocate`];
    /// the transaction is rolled back on any error.
    pub async fn change(&self, tenant: TenantId, kind: VersionKind) -> Result<Change<B>> {
        self.change_with(tenant, kind, ChangeOpts::default()).await
    }

    /// [`change`](Self::change) with options.
    ///
    /// # Errors
    /// As [`change`](Self::change).
    pub async fn change_with(
        &self,
        tenant: TenantId,
        kind: VersionKind,
        opts: ChangeOpts,
    ) -> Result<Change<B>> {
        self.lock(tenant, kind).await?.allocate(opts).await
    }

    /// The first half of [`change`](Self::change): locks the version row
    /// and allocates nothing yet. A caller that must check rows before
    /// committing to a change (a setting write checking bounds) reads them
    /// through [`Locked::tx`], then either [`Locked::allocate`]s or
    /// [`Locked::release`]s, so a refused change leaves no gap.
    ///
    /// # Errors
    /// As [`VersionBackend::begin_locked`].
    pub async fn lock(&self, tenant: TenantId, kind: VersionKind) -> Result<Locked<B>> {
        // The barrier is waited for once before the version row is locked:
        // a gateway slow to confirm (fenced only after the barrier's
        // timeout, 15 s with its lease) then holds no other change of the
        // tenant on the row meanwhile, whose lock wait (10 s) ran out and
        // failed them 39071 (OCI 11 Dec: concurrent CREATE INDEXes of a
        // sysbench prepare, SE2172). Under the lock the barrier is asked
        // again, and holds at once unless a change committed meanwhile.
        let (tx, previous) = match (kind, &self.barrier) {
            (VersionKind::Catalog, Some(b)) => {
                let mut tries = 0;
                let mut wait_for = self.backend.committed(tenant, kind).await?;
                loop {
                    tries += 1;
                    if let Some(v) = wait_for {
                        b.hold(tenant, v).await?;
                    }
                    let (tx, previous) = self.backend.begin_locked(tenant, kind).await?;
                    // Another change committed meanwhile (or the backend
                    // can't read the version unlocked) and some node
                    // doesn't hold it yet: the row goes, and the wait is
                    // for the version found (up to LOCK_TRIES times; then
                    // the wait is made with the row locked, as before).
                    if tries >= LOCK_TRIES || b.ready(tenant, previous).await.unwrap_or(true) {
                        break (tx, previous);
                    }
                    let _ = self.backend.rollback(tx).await;
                    wait_for = Some(previous);
                }
            }
            _ => self.backend.begin_locked(tenant, kind).await?,
        };
        if let Err(e) = self.fail(tenant, kind, Step::Locked) {
            drop(tx);
            return Err(e);
        }
        Ok(Locked {
            tx,
            backend: Arc::clone(&self.backend),
            allocator: Arc::clone(&self.allocator),
            failpoint: self.failpoint.clone(),
            barrier: self.barrier.clone(),
            tenant,
            kind,
            previous,
        })
    }

    /// Closes a gap: if the directory is ahead of the catalog (a version
    /// was allocated and never committed), commits the catalog's version
    /// row up to the directory's value, so loaders waiting for it stop
    /// waiting. Returns the catalog's version afterwards.
    ///
    /// # Errors
    /// As [`change`](Self::change); `Internal` if the catalog is ahead of
    /// the directory (the next change repairs that by allocating above
    /// both).
    pub async fn settle(&self, tenant: TenantId, kind: VersionKind) -> Result<u64> {
        settle_in(&*self.backend, &*self.allocator, tenant, kind).await
    }
}

/// [`Versioner::settle`] on its parts, for [`Change::rollback`] too.
async fn settle_in<B: VersionBackend>(
    backend: &B,
    allocator: &dyn VersionAllocator,
    tenant: TenantId,
    kind: VersionKind,
) -> Result<u64> {
    let (tx, committed) = backend.begin_locked(tenant, kind).await?;
    let dir = match allocator.current(tenant, kind).await {
        Ok(d) => d,
        Err(e) => {
            let _ = backend.rollback(tx).await;
            return Err(e);
        }
    };
    if dir == committed {
        backend.rollback(tx).await?;
        return Ok(committed);
    }
    if dir < committed {
        let _ = backend.rollback(tx).await;
        return Err(SprigError::internal(format!(
            "tenant {tenant}: catalog {} version {committed} is ahead of the directory's {dir}",
            kind.label()
        )));
    }
    if let Err(e) = allocator.check_fence() {
        let _ = backend.rollback(tx).await;
        return Err(e);
    }
    tracing::debug!(%tenant, kind = kind.label(), from = committed, to = dir, "closing a version gap");
    backend.commit(tx, kind, dir).await?;
    Ok(dir)
}

/// A transaction holding a version row, with no version allocated yet
/// ([`Versioner::lock`]).
#[must_use = "a locked version row must be allocated or released"]
pub struct Locked<B: VersionBackend> {
    tx: B::Tx,
    backend: Arc<B>,
    allocator: Arc<dyn VersionAllocator>,
    failpoint: Option<Failpoint>,
    barrier: Option<Arc<dyn VersionBarrier>>,
    tenant: TenantId,
    kind: VersionKind,
    previous: u64,
}

impl<B: VersionBackend> std::fmt::Debug for Locked<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Locked")
            .field("tenant", &self.tenant)
            .field("kind", &self.kind)
            .field("previous", &self.previous)
            .finish_non_exhaustive()
    }
}

impl<B: VersionBackend> Locked<B> {
    /// The committed version.
    #[must_use]
    pub fn previous(&self) -> u64 {
        self.previous
    }

    /// The tenant.
    #[must_use]
    pub fn tenant(&self) -> TenantId {
        self.tenant
    }

    /// The open transaction, to read rows in (they can't change while the
    /// row is locked by this transaction, as every versioned change takes
    /// the same lock).
    pub fn tx(&mut self) -> &mut B::Tx {
        &mut self.tx
    }

    /// Allocates the next version in the global tier: the change proper.
    ///
    /// # Errors
    /// As [`VersionAllocator::allocate`]; the transaction is rolled back
    /// on any error.
    pub async fn allocate(self, opts: ChangeOpts) -> Result<Change<B>> {
        let Locked {
            tx,
            backend,
            allocator,
            failpoint,
            barrier,
            tenant,
            kind,
            previous,
        } = self;
        // The two-version rule: nothing allocates the next catalog version
        // until every node holds the committed one. Waited for under the
        // version row's lock, so no other change can move past it.
        if kind == VersionKind::Catalog
            && let Some(b) = &barrier
            && let Err(e) = b.hold(tenant, previous).await
        {
            let _ = backend.rollback(tx).await;
            return Err(e);
        }
        let version = match allocator
            .allocate(tenant, kind, previous, opts.tenant_settings)
            .await
        {
            Ok(v) if v > previous => v,
            Ok(v) => {
                let _ = backend.rollback(tx).await;
                return Err(SprigError::internal(format!(
                    "allocated {} version {v} not above the committed {previous}",
                    kind.label()
                )));
            }
            Err(e) => {
                let _ = backend.rollback(tx).await;
                return Err(e);
            }
        };
        if let Err(e) = failpoint
            .as_ref()
            .map_or(Ok(()), |f| f(tenant, kind, Step::Allocated))
        {
            drop(tx);
            return Err(e);
        }
        Ok(Change {
            tx,
            backend,
            allocator,
            failpoint,
            tenant,
            kind,
            version,
            previous,
        })
    }

    /// Commits the rows written in [`tx`](Self::tx) without allocating a
    /// version: intermediate states commit unversioned. The rows must carry the committed version
    /// ([`previous`](Self::previous)), so incremental loads skip them
    /// until a versioned change touches them. The version row keeps its
    /// value. Checked against the allocator's fence first.
    ///
    /// # Errors
    /// 39504 if the allocator's leadership ended (rolled back); 39070 if
    /// the commit fails.
    pub async fn commit_unversioned(self) -> Result<()> {
        if let Err(e) = self.allocator.check_fence() {
            let _ = self.backend.rollback(self.tx).await;
            return Err(e);
        }
        self.backend.commit(self.tx, self.kind, self.previous).await
    }

    /// Rolls back without allocating: no version, no gap.
    ///
    /// # Errors
    /// The backend's error.
    pub async fn release(self) -> Result<()> {
        self.backend.rollback(self.tx).await
    }
}

/// An open change: a transaction holding the version row, and the version
/// its rows must carry.
#[must_use = "a change must be committed or rolled back"]
pub struct Change<B: VersionBackend> {
    tx: B::Tx,
    backend: Arc<B>,
    allocator: Arc<dyn VersionAllocator>,
    failpoint: Option<Failpoint>,
    tenant: TenantId,
    kind: VersionKind,
    version: u64,
    previous: u64,
}

impl<B: VersionBackend> std::fmt::Debug for Change<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Change")
            .field("tenant", &self.tenant)
            .field("kind", &self.kind)
            .field("version", &self.version)
            .field("previous", &self.previous)
            .finish_non_exhaustive()
    }
}

impl<B: VersionBackend> Change<B> {
    /// The version to write as `changed_version` (or `version`).
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }

    /// The version committed before this change; `version > previous + 1`
    /// means a gap was skipped.
    #[must_use]
    pub fn previous(&self) -> u64 {
        self.previous
    }

    /// The tenant.
    #[must_use]
    pub fn tenant(&self) -> TenantId {
        self.tenant
    }

    /// The kind.
    #[must_use]
    pub fn kind(&self) -> VersionKind {
        self.kind
    }

    /// The open transaction, to write rows in.
    pub fn tx(&mut self) -> &mut B::Tx {
        &mut self.tx
    }

    /// Sets the version row and commits. Returns the version.
    ///
    /// # Errors
    /// 39504 if the allocator's leadership ended (rolled back: a gap);
    /// 39070 if the commit fails (a gap, or committed if only the reply
    /// was lost).
    pub async fn commit(self) -> Result<u64> {
        let Change {
            tx,
            backend,
            allocator,
            failpoint,
            tenant,
            kind,
            version,
            ..
        } = self;
        let fail = |step| failpoint.as_ref().map_or(Ok(()), |f| f(tenant, kind, step));
        if let Err(e) = fail(Step::BeforeCommit) {
            drop(tx);
            return Err(e);
        }
        if let Err(e) = allocator.check_fence() {
            let _ = backend.rollback(tx).await;
            return Err(e);
        }
        backend.commit(tx, kind, version).await?;
        metrics::counter!("sprig_catalog_changes_total", "kind" => kind.label()).increment(1);
        fail(Step::Committed)?;
        Ok(version)
    }

    /// Rolls back, then closes the gap the allocated version would leave:
    /// the version row is settled up to the directory's value in a short
    /// empty change ([`Versioner::settle`]), unless a later change already
    /// committed above it. Without that, every loader asking for the
    /// directory's version (`Freshness::Latest`) waited
    /// `catalog.version_wait_ms` for a version that never commits: callers
    /// that allocate, find nothing to write and roll back (the document
    /// catalog after each `dropDatabase`, for one) cost every later session
    /// up to 2 s. A failed settle leaves the gap, as before.
    ///
    /// # Errors
    /// The backend's error from the rollback.
    pub async fn rollback(self) -> Result<()> {
        let Change {
            tx,
            backend,
            allocator,
            tenant,
            kind,
            ..
        } = self;
        backend.rollback(tx).await?;
        if let Err(e) = settle_in(&*backend, &*allocator, tenant, kind).await {
            tracing::debug!(%tenant, kind = kind.label(), error = %e,
                "a rolled-back change's version stays a gap");
        }
        Ok(())
    }

    /// Rolls back and leaves the allocated version as a gap (what a crash
    /// leaves); for tests of gap handling.
    ///
    /// # Errors
    /// The backend's error.
    #[doc(hidden)]
    pub async fn abandon(self) -> Result<()> {
        self.backend.rollback(self.tx).await
    }
}

// ---- the catalog writer ----

/// How long one catalog round trip may take before it fails.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);

/// The catalog writer: the catalog (the core rows, the version and every
/// module's rows) is the engine's catalog records, and a change is one
/// engine transaction ([`RecBackend`]). There is no other catalog (SE445,
/// SE1720).
#[derive(Clone)]
pub struct MariaBackend {
    clock: Arc<dyn Clock>,
    records: Arc<dyn RecordStore>,
}

impl std::fmt::Debug for MariaBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MariaBackend").finish_non_exhaustive()
    }
}

impl MariaBackend {
    /// The catalog on the engine's catalog records (`records`): every
    /// change is one engine transaction.
    #[must_use]
    pub fn records_only(records: Arc<dyn RecordStore>) -> Self {
        Self {
            clock: Arc::new(SystemClock),
            records,
        }
    }

    /// The same backend with catalog timestamps from `clock`.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// The catalog's record store.
    #[must_use]
    pub fn records(&self) -> &Arc<dyn RecordStore> {
        &self.records
    }

    fn rec(&self) -> RecBackend {
        RecBackend::new(Arc::clone(&self.records)).with_clock(Arc::clone(&self.clock))
    }

    /// Reserves `n` ids from `counter` outside any change (ids are never
    /// handed out twice and never reused); the first of them.
    ///
    /// # Errors
    /// The records' errors (39070 when they can't be reached).
    pub async fn next_ids(&self, tenant: TenantId, counter: Counter, n: u64) -> Result<u64> {
        let mut tx = self.records.begin(tenant).await?;
        match CoreRecords::next_ids(&mut *tx, counter, n).await {
            Ok(first) => {
                tx.commit().await?;
                Ok(first)
            }
            Err(e) => {
                let _ = tx.rollback().await;
                Err(e)
            }
        }
    }

    /// The next object id, outside any change.
    ///
    /// # Errors
    /// As [`next_ids`](Self::next_ids).
    pub async fn next_object_id(&self, tenant: TenantId) -> Result<ObjectId> {
        Ok(ObjectId(self.next_ids(tenant, Counter::Object, 1).await?))
    }
}

/// An open transaction on a tenant's catalog records, holding its version.
pub struct MariaTx {
    tenant: TenantId,
    rec: RecTx,
}

impl std::fmt::Debug for MariaTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MariaTx")
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

impl MariaTx {
    /// The catalog's records, in this change: the core rows and every
    /// module's rows on the catalog version.
    ///
    /// # Errors
    /// None today; callers keep the `Result` of the MariaDB era's check.
    #[allow(clippy::unused_async)] // callers await it, as when it caught up a log
    pub async fn records(&mut self) -> Result<&mut dyn RecordTx> {
        Ok(self.rec.records())
    }

    /// The tenant.
    #[must_use]
    pub fn tenant(&self) -> TenantId {
        self.tenant
    }

    /// The objects among `ids`, tombstones included, by id.
    ///
    /// # Errors
    /// The catalog's.
    pub async fn objects_by_ids(&mut self, ids: &[ObjectId]) -> Result<Vec<ObjectRow>> {
        CoreRecords::objects_by_ids(self.rec.records(), ids).await
    }

    /// Moves an object to `state` with `version` (a drop: `Dropped`, which
    /// frees its name). Returns whether the object exists.
    ///
    /// # Errors
    /// The catalog's.
    pub async fn set_object_state(
        &mut self,
        object: ObjectId,
        state: ObjectState,
        version: u64,
    ) -> Result<bool> {
        CoreRecords::set_object_state(self.rec.records(), object, state, version).await
    }

    /// Makes every cache of the tenant reload its catalog in full from
    /// `version` on ([`CoreRecords::raise_purged`]): for a change that
    /// follows a restore, whose records came from another tenant with their
    /// own versions, so an incremental load would miss rows (SE1942).
    ///
    /// # Errors
    /// The records failed.
    pub async fn reload_caches_in_full(&mut self, version: u64) -> Result<()> {
        CoreRecords::raise_purged(self.rec.records(), version).await
    }

    /// This change's core rows, for the core calls.
    pub(crate) fn core(&mut self) -> &mut dyn RecordTx {
        self.rec.records()
    }
}

#[async_trait::async_trait]
impl VersionBackend for MariaBackend {
    type Tx = MariaTx;

    async fn begin_locked(&self, tenant: TenantId, kind: VersionKind) -> Result<(MariaTx, u64)> {
        let (rec, v) = self.rec().begin_locked(tenant, kind).await?;
        Ok((MariaTx { tenant, rec }, v))
    }

    async fn commit(&self, tx: MariaTx, kind: VersionKind, version: u64) -> Result<()> {
        self.rec().commit(tx.rec, kind, version).await
    }

    async fn rollback(&self, tx: MariaTx) -> Result<()> {
        tx.rec.into_records().rollback().await
    }

    async fn committed(&self, tenant: TenantId, kind: VersionKind) -> Result<Option<u64>> {
        self.rec().committed(tenant, kind).await
    }
}

/// The catalog.
pub type MariaCatalog = Versioner<MariaBackend>;

/// An open versioned change on the catalog.
pub type CatalogTx = Change<MariaBackend>;

/// The catalog store interface: versioned changes and
/// snapshots.
#[async_trait::async_trait]
pub trait CatalogStore: Send + Sync {
    /// Locks the version row and allocates the next version globally.
    async fn change(&self, t: TenantId, kind: VersionKind) -> Result<CatalogTx>;
    /// Rows changed after `since` (every row for `None`) in one consistent
    /// snapshot.
    async fn snapshot(&self, t: TenantId, since: Option<u64>) -> Result<Snapshot>;
}

#[async_trait::async_trait]
impl CatalogStore for MariaCatalog {
    async fn change(&self, t: TenantId, kind: VersionKind) -> Result<CatalogTx> {
        Versioner::change(self, t, kind).await
    }

    async fn snapshot(&self, t: TenantId, since: Option<u64>) -> Result<Snapshot> {
        let mut tx = self.backend().records().begin(t).await?;
        let snap = CoreRecords::snapshot(&mut *tx, since).await;
        let _ = tx.rollback().await;
        snap
    }
}

impl MariaCatalog {
    /// Purges tombstones changed at or before `up_to` (clamped to the
    /// committed catalog version), holding the catalog version so no
    /// change commits meanwhile. Allocates no version: caches at or above
    /// the new purged version have already applied every purged
    /// tombstone. The reconciler picks `up_to` as the newest version
    /// committed more than `catalog.tombstone_retention_hours` ago.
    ///
    /// # Errors
    /// As [`change`](Versioner::change).
    pub async fn purge(&self, tenant: TenantId, up_to: u64) -> Result<PurgeReport> {
        let (mut tx, committed) = self
            .backend
            .begin_locked(tenant, VersionKind::Catalog)
            .await?;
        let up_to = up_to.min(committed);
        let r = timed(
            STATEMENT_TIMEOUT * 4,
            "purge",
            CoreRecords::purge(tx.core(), up_to),
        )
        .await;
        match r {
            Ok(report) => {
                // Committing at the same version allocates nothing.
                self.backend
                    .commit(tx, VersionKind::Catalog, committed)
                    .await?;
                Ok(report)
            }
            Err(e) => {
                let _ = self.backend.rollback(tx).await;
                Err(e)
            }
        }
    }
}
