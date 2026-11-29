//! Docs search: the release's documentation, which the controller loads
//! into `__sprig_docs` on every cluster, searched by any signed-in user.
//!
//! - [`search`]: `POST /v1/docs:search`'s hybrid search: the top 40 by
//!   full-text and the top 40 by cosine distance to the query's
//!   embedding, fused by reciprocal rank with at most two hits per page.
//! - [`sql`]: the read-only virtual database `sprig_docs` in SQL sessions:
//!   `SELECT ... FROM sprig_docs.chunks ...` runs on the docs-reader
//!   account; anything else that names `sprig_docs` is refused.
//! - [`page`]: `GET /v1/docs/pages/{page}`: one page's chunks in page
//!   order and its Markdown rebuilt from them, for Studio's Docs panel.
//! - [`memsql`]: `sprig_docs.chunks` over the local pack, as an in-memory
//!   table the engine's planner runs.
//! - [`embed`]: the query embedding model, loaded on first use.
//! - [`http`]: the REST handlers.
//!
//! **The local pack.** Every gateway reads its own release's docs pack
//! (`docs.pack_path`, else `sprig-docs-<version>.pack` next to the binary)
//! into memory when it starts ([`sprig_docs::index::DocsIndex`]: the
//! pack's checksum verified, BM25 and the vectors in memory), and looks
//! at the file again every minute, so a new pack is read without a
//! restart. Searches, pages and the `sprig_docs` database are answered
//! from it; nothing is written, so it is read-only by construction. This
//! is how docs work on engine nodes, which have no MariaDB cluster.
//!
//! **The pack this binary was built for.** The build compiles in the
//! SHA-256 of the pack its source tree builds (`docs/pack.sha256`,
//! [`sprig_docs::pack::pinned`]). A pack with another SHA-256 is refused
//! or served flagged, as `docs.pack_mismatch` says ([`admit`]): by
//! default a release build refuses it (`docs.pack.refused`; a copy read
//! before keeps serving, else searches answer from a cluster or 39989)
//! and a debug build serves it with `docs.pack.unverified`. The gauge
//! `sprig_docs_pack_verified` is 1 only while the pack served is the one
//! compiled in. A pack with the pinned contents and model but other bytes
//! (built on another machine) counts as that pack. A change of
//! `docs.pack_mismatch` applies within a minute. A binary built without
//! the file serves any pack whose own checksum holds.
//!
//! **Clusters (MariaDB deployments only).** Without a local pack, or for
//! another release than the local one, reads go to the clusters the
//! controller loaded. Every read goes through `sprig_docs_r`, the docs-reader
//! account (`sprig_provision::docs_account`), which can `SELECT` from
//! `__sprig_docs` and nothing else; never through a tenant's account,
//! which has no grant there. The cluster is the caller's tenant's
//! catalog cluster when its pack is ready, else another cluster's copy.
//!
//! **Versions.** A search reads one release: the one asked for, else
//! this gateway's own when it is loaded, else the newest loaded.

pub mod embed;
pub mod http;
pub mod memsql;
pub mod page;
pub mod search;
pub mod sql;

use sprig_catalog::pool_wait::Bounded as _;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Pool, PoolConstraints, PoolOpts};
use sprig_cluster::record::AdminState;
use sprig_cluster::registry::ClusterRegistry;
use sprig_common::ids::{ClusterId, DcId, TenantId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_docs::index::DocsIndex;
use sprig_docs::settings as keys;
use sprig_docs::table;
use sprig_settings::{LiveSettings, SettingCtx};

use crate::tenant::TenantServices;

/// Reader connections kept per cluster.
const POOL_MAX: usize = 4;
/// How long the list of a cluster's ready versions is reused.
const READY_TTL: Duration = Duration::from_secs(30);
/// The longest wait for a reader connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How often the local pack's file is looked at again.
pub const LOCAL_RECHECK: Duration = Duration::from_secs(60);

/// A file's length and change time, when it can be read.
fn file_stamp(path: &std::path::Path) -> Option<(u64, SystemTime)> {
    let m = std::fs::metadata(path).ok()?;
    Some((m.len(), m.modified().ok()?))
}

/// The stamp to keep after reading a pack whose file had stamp `before`
/// and has `after` once the read is done: `before` when the read produced
/// a pack (served or refused) and the file kept that stamp throughout;
/// else none, so the next recheck reads the file again (a read that caught
/// a rewrite halfway fails its checksum, and an in-place rewrite of the
/// same length may leave the stamp as it was before the rewrite began).
fn kept_stamp(
    before: Option<(u64, SystemTime)>,
    read: bool,
    after: Option<(u64, SystemTime)>,
) -> Option<(u64, SystemTime)> {
    before.filter(|_| read && after == before)
}

/// How a pack that may be served compares with the one this binary was
/// built for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admitted {
    /// It is that pack (its bytes, or its contents and model).
    Verified,
    /// The binary has no pack compiled in.
    Unpinned,
    /// Another pack, served because `docs.pack_mismatch` allows it.
    Mismatched,
}

/// Whether a pack read from `path` may be served, given the pack this
/// binary was built for (`pin`) and whether a mismatch is refused
/// (`refuse`): [`sprig_docs::pack::admit`], which the controller's docs
/// readers use too. A mismatched pack that is served is logged as
/// `docs.pack.unverified`.
///
/// # Errors
/// The refusal's message (another pack and `refuse` on), for the log and
/// for 39989.
pub fn admit(
    path: &std::path::Path,
    ix: &DocsIndex,
    pin: Option<&sprig_docs::pack::Pinned>,
    refuse: bool,
) -> std::result::Result<Admitted, String> {
    use sprig_docs::pack::{self as dp, PackFacts, hex};
    let facts = PackFacts {
        version: ix.version(),
        sha256: ix.sha256(),
        model_sha256: ix.model_sha256(),
    };
    match dp::admit(path, facts, || ix.content_sha256(), pin, refuse)? {
        dp::Admitted::Verified { same_bytes: true } => Ok(Admitted::Verified),
        dp::Admitted::Verified { same_bytes: false } => {
            tracing::info!(pack = %path.display(), sha256 = %hex(ix.sha256()),
                "the docs pack has this build's pages and model; its bytes differ \
                 (built on another machine)");
            Ok(Admitted::Verified)
        }
        dp::Admitted::Unpinned => {
            if ix.version() != env!("CARGO_PKG_VERSION") {
                tracing::warn!(pack = %path.display(), version = ix.version(),
                    "the docs pack describes another release than this binary's");
            }
            Ok(Admitted::Unpinned)
        }
        dp::Admitted::Mismatched(m) => {
            tracing::warn!(event = "docs.pack.unverified", pack = %path.display(),
                version = %m.version, sha256 = %m.sha256, contents = %m.contents,
                expected_contents = %m.expected_contents, expected_version = %m.expected_version,
                "serving a docs pack that isn't the one this build was made for");
            Ok(Admitted::Mismatched)
        }
    }
}

static SERVICE: OnceLock<Arc<DocsService>> = OnceLock::new();

/// Makes `svc` the process's docs service (once; later calls are ignored).
pub fn install(svc: Arc<DocsService>) {
    svc.preload();
    let _ = SERVICE.set(svc);
}

/// The process's docs service, when the gateway has tenant logins.
#[must_use]
pub fn service() -> Option<Arc<DocsService>> {
    SERVICE.get().cloned()
}

/// "Docs search is unavailable": no cluster has the docs loaded, or
/// they're turned off.
#[must_use]
pub fn unavailable(why: impl Into<String>) -> SprigError {
    SprigError::new(
        SprigCode::DocsUnavailable,
        format!("docs search is unavailable: {}", why.into()),
    )
}

/// The docs: where they are and how to read them.
pub struct DocsService {
    tenants: Arc<TenantServices>,
    registry: ClusterRegistry,
    live: Option<(LiveSettings, DcId)>,
    /// Reader pools by cluster: the writer and credential they were made
    /// for, and when that was last checked.
    pools: Mutex<HashMap<ClusterId, (String, Pool, Instant)>>,
    ready: Mutex<HashMap<ClusterId, (Instant, Vec<String>)>>,
    /// The DC's clusters, by number, and when they were listed.
    clusters: Mutex<Option<(Instant, Vec<ClusterId>)>>,
    /// The query embedding model.
    pub model: embed::Model,
    /// Searches are keyword-only for want of the model (for the event on
    /// each change).
    degraded: AtomicBool,
    /// The local pack, once read.
    local: RwLock<Option<Arc<DocsIndex>>>,
    /// The file last read (or tried): its path, length and change time,
    /// and when it was looked at.
    local_file: Mutex<Option<LocalFile>>,
    /// Why the last pack read was refused (not the pack this binary was
    /// built for); `None` once a pack is served.
    refused: Mutex<Option<String>>,
    /// The pack served isn't the one this binary was built for
    /// (`docs.pack_mismatch` let it in).
    mismatched: AtomicBool,
}

/// The local pack's path, its length and change time, and when it was
/// looked at.
type LocalFile = (PathBuf, Option<(u64, SystemTime)>, Instant);

impl std::fmt::Debug for DocsService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DocsService").finish_non_exhaustive()
    }
}

/// Where a read goes: a reader connection on a cluster with the version.
pub struct Target {
    /// The cluster.
    pub cluster: ClusterId,
    /// The release read.
    pub version: String,
    /// A `sprig_docs_r` connection.
    pub conn: Conn,
}

impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Target")
            .field("cluster", &self.cluster)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

impl DocsService {
    /// Over the tenant services' locator and stores, reading the `docs.*`
    /// settings from `live` (defaults without).
    ///
    /// # Errors
    /// The cluster registry's (a store that isn't a DC tier).
    pub fn new(tenants: Arc<TenantServices>, live: Option<(LiveSettings, DcId)>) -> Result<Self> {
        let registry =
            ClusterRegistry::new(Arc::clone(&tenants.global), tenants.locator.dc_store())?;
        Ok(Self {
            tenants,
            registry,
            live,
            pools: Mutex::new(HashMap::new()),
            ready: Mutex::new(HashMap::new()),
            clusters: Mutex::new(None),
            model: embed::Model::default(),
            degraded: AtomicBool::new(false),
            local: RwLock::new(None),
            local_file: Mutex::new(None),
            refused: Mutex::new(None),
            mismatched: AtomicBool::new(false),
        })
    }

    /// Reads the local pack in the background now (call once the service
    /// is shared), so the first search doesn't wait for it.
    pub fn preload(self: &Arc<Self>) {
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let me = Arc::clone(self);
            rt.spawn_blocking(move || {
                let _ = me.local();
            });
        }
    }

    /// `docs.pack_path`, else this release's pack next to the binary.
    #[must_use]
    pub fn pack_path(&self) -> PathBuf {
        let set = self.get(&keys::PACK_PATH);
        if set.trim().is_empty() {
            let name = keys::pack_file_name(env!("CARGO_PKG_VERSION"));
            keys::next_to_binary(&name).unwrap_or_else(|| PathBuf::from(name))
        } else {
            PathBuf::from(set.trim())
        }
    }

    /// The local pack, read (or read again when its file changed) at most
    /// every [`LOCAL_RECHECK`]; `None` when docs are off or there is no
    /// good pack. Reading takes a fraction of a second: the first call
    /// blocks (see [`DocsService::preload`]).
    #[must_use]
    pub fn local(&self) -> Option<Arc<DocsIndex>> {
        if !self.enabled() {
            return None;
        }
        let path = self.pack_path();
        let current = self
            .local
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        {
            let mut f = self
                .local_file
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *f {
                Some((p, _, at)) if *p == path && at.elapsed() < LOCAL_RECHECK => {
                    return current;
                }
                Some((p, stamp, at)) if *p == path => {
                    *at = Instant::now();
                    let now = file_stamp(&path);
                    if now == *stamp {
                        if self.refused() {
                            // A refused pack whose file didn't change is
                            // read again only once docs.pack_mismatch no
                            // longer refuses it (within a minute of the
                            // change), not every minute.
                            if self.refuses_mismatch() {
                                return current;
                            }
                        } else if current.is_some() || now.is_none() {
                            // A mismatched pack served before stops once
                            // the setting refuses it.
                            if current.is_some()
                                && self.mismatched.load(Ordering::Relaxed)
                                && self.refuses_mismatch()
                            {
                                return self.stop_serving(&path);
                            }
                            return current;
                        }
                    }
                    // The stamp is kept only after a good read
                    // (`read_pack`).
                    *stamp = None;
                }
                // Nothing read yet: the stamp comes with the first read.
                _ => *f = Some((path.clone(), None, Instant::now())),
            }
        }
        // A pack already served: the new one is read in the background, and
        // the old one answers meanwhile.
        if current.is_some()
            && let Ok(rt) = tokio::runtime::Handle::try_current()
            && let Some(svc) = service()
        {
            rt.spawn_blocking(move || {
                let _ = svc.read_pack(&path, None);
            });
            return current;
        }
        self.read_pack(&path, current)
    }

    /// Reads the pack at `path` into memory and serves it; on failure the
    /// one served now (`current`) stays. The file's stamp is kept for the
    /// rechecks only after the read ([`kept_stamp`]).
    fn read_pack(
        &self,
        path: &std::path::Path,
        current: Option<Arc<DocsIndex>>,
    ) -> Option<Arc<DocsIndex>> {
        let before = file_stamp(path);
        let (served, read) = self.read_pack_once(path, current);
        let after = file_stamp(path);
        if let Some((p, stamp, _)) = &mut *self
            .local_file
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            && p.as_path() == path
        {
            *stamp = kept_stamp(before, read, after);
        }
        served
    }

    /// [`Self::read_pack`]'s read: the pack served after it, and whether
    /// the file read as a whole pack (served or refused).
    fn read_pack_once(
        &self,
        path: &std::path::Path,
        current: Option<Arc<DocsIndex>>,
    ) -> (Option<Arc<DocsIndex>>, bool) {
        let current = current.or_else(|| {
            self.local
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        });
        let started = Instant::now();
        match DocsIndex::load(path) {
            Ok(ix) => {
                let sha = sprig_docs::pack::hex(ix.sha256());
                let admitted = match admit(
                    path,
                    &ix,
                    sprig_docs::pack::pinned().as_ref(),
                    self.refuses_mismatch(),
                ) {
                    Ok(v) => v,
                    Err(why) => {
                        metrics::counter!("sprig_docs_pack_refused_total").increment(1);
                        // A copy served before is kept only when it is this
                        // build's pack: a mismatched one let in earlier is
                        // refused now too.
                        let current = if self.mismatched.swap(false, Ordering::Relaxed) {
                            *self.local.write().unwrap_or_else(PoisonError::into_inner) = None;
                            None
                        } else {
                            current
                        };
                        let mut last = self.refused.lock().unwrap_or_else(PoisonError::into_inner);
                        if last.as_deref() == Some(why.as_str()) {
                            tracing::debug!(event = "docs.pack.refused", pack = %path.display(),
                                sha256 = %sha, "{why}");
                        } else {
                            tracing::error!(event = "docs.pack.refused", pack = %path.display(),
                                sha256 = %sha, version = ix.version(), kept = current.is_some(),
                                "{why}");
                        }
                        *last = Some(why);
                        return (current, true);
                    }
                };
                *self.refused.lock().unwrap_or_else(PoisonError::into_inner) = None;
                self.mismatched
                    .store(admitted == Admitted::Mismatched, Ordering::Relaxed);
                let ix = Arc::new(ix);
                metrics::gauge!("sprig_docs_pack_verified").set(
                    if admitted == Admitted::Verified {
                        1.0
                    } else {
                        0.0
                    },
                );
                tracing::info!(event = "docs.pack.loaded", pack = %path.display(),
                    version = ix.version(), sha256 = %sha, chunks = ix.chunks().len(),
                    seconds = started.elapsed().as_secs_f64(), "docs pack read into memory");
                metrics::gauge!("sprig_docs_pack_info", "version" => ix.version().to_owned(), "sha" => sha)
                    .set(1.0);
                metrics::histogram!("sprig_docs_load_seconds")
                    .record(started.elapsed().as_secs_f64());
                *self.local.write().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&ix));
                (Some(ix), true)
            }
            Err(why) => {
                if current.is_none() {
                    tracing::warn!(event = "docs.pack.unavailable", error = %why,
                        "no docs pack to serve from memory");
                } else {
                    tracing::warn!(event = "docs.pack.unavailable", error = %why,
                        "the docs pack changed and doesn't read; the one read before is kept");
                }
                (current, false)
            }
        }
    }

    /// `docs.pack_mismatch`, `auto` deciding by this build.
    fn refuses_mismatch(&self) -> bool {
        keys::refuses_mismatch(&self.get(&keys::PACK_MISMATCH), keys::release_profile())
    }

    /// Stops serving the local pack, a mismatched one that
    /// `docs.pack_mismatch` now refuses.
    fn stop_serving(&self, path: &std::path::Path) -> Option<Arc<DocsIndex>> {
        let why = format!(
            "the docs pack {} isn't the one this build was made for, and docs.pack_mismatch \
             now refuses it; install the pack built with this release, or set \
             docs.pack_mismatch = serve",
            path.display()
        );
        metrics::counter!("sprig_docs_pack_refused_total").increment(1);
        tracing::error!(event = "docs.pack.refused", pack = %path.display(), kept = false, "{why}");
        *self.refused.lock().unwrap_or_else(PoisonError::into_inner) = Some(why);
        self.mismatched.store(false, Ordering::Relaxed);
        *self.local.write().unwrap_or_else(PoisonError::into_inner) = None;
        None
    }

    /// Whether the last pack read was refused.
    fn refused(&self) -> bool {
        self.refused
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// Why the local pack was refused, if it was.
    #[must_use]
    pub fn refusal(&self) -> Option<String> {
        self.refused
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The local pack when it is the release asked for (any, for `None`).
    #[must_use]
    pub fn local_for(&self, version: Option<&str>) -> Option<Arc<DocsIndex>> {
        self.local()
            .filter(|ix| version.is_none_or(|v| v == ix.version()))
    }

    fn get<T: sprig_settings::SettingValue>(&self, s: &sprig_settings::Setting<T>) -> T {
        match &self.live {
            Some((l, dc)) => l.get(s, &SettingCtx::process(dc)),
            None => s.default.clone(),
        }
    }

    /// `docs.enabled`.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.get(&keys::ENABLED)
    }

    /// `docs.search_limit`.
    #[must_use]
    pub fn default_limit(&self) -> usize {
        usize::try_from(self.get(&keys::SEARCH_LIMIT)).unwrap_or(8)
    }

    /// `docs.embed_queries`.
    #[must_use]
    pub fn embed_queries(&self) -> bool {
        self.get(&keys::EMBED_QUERIES)
    }

    /// `docs.embed_threads`.
    #[must_use]
    pub fn embed_threads(&self) -> usize {
        usize::try_from(self.get(&keys::EMBED_THREADS)).unwrap_or(2)
    }

    /// `docs.model_dir`, else the default next to the binary.
    #[must_use]
    pub fn model_dir(&self) -> PathBuf {
        let set = self.get(&keys::MODEL_DIR);
        if set.trim().is_empty() {
            keys::next_to_binary(keys::DEFAULT_MODEL_DIR)
                .unwrap_or_else(|| PathBuf::from(keys::DEFAULT_MODEL_DIR))
        } else {
            PathBuf::from(set.trim())
        }
    }

    /// The query's embedding, or why there is none (embedding off, or the
    /// model unavailable: then `docs.search.degraded` is raised once per
    /// change and searches are keyword-only).
    pub async fn embed_query(&self, query: &str) -> Option<Vec<f32>> {
        if !self.embed_queries() {
            return None;
        }
        match self
            .model
            .embed(&self.model_dir(), self.embed_threads(), query)
            .await
        {
            Ok(v) => {
                if self.degraded.swap(false, Ordering::Relaxed) {
                    tracing::info!(
                        event = "docs.search.degraded",
                        degraded = false,
                        "docs search embeds queries again"
                    );
                }
                Some(v)
            }
            Err(why) => {
                metrics::counter!("sprig_docs_search_degraded_total").increment(1);
                if !self.degraded.swap(true, Ordering::Relaxed) {
                    tracing::warn!(event = "docs.search.degraded", degraded = true, error = %why,
                        "the docs embedding model is unavailable: docs search is keyword-only");
                }
                None
            }
        }
    }

    /// The `sprig_docs_r` pool of `cluster`'s writer; the writer and the
    /// credential are looked up again at most every [`READY_TTL`].
    async fn pool(&self, cluster: &ClusterId) -> Result<Pool> {
        if let Some((_, p, at)) = self
            .pools
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(cluster)
            && at.elapsed() < READY_TTL
        {
            return Ok(p.clone());
        }
        let stored = self.registry.get(cluster).await?.ok_or_else(|| {
            SprigError::new(SprigCode::ClusterNotFound, format!("no cluster {cluster}"))
        })?;
        let ctl_ref = stored.body().secrets.ctl.clone();
        let opts = self.tenants.locator.ctl_opts(cluster).await?;
        let fingerprint = format!("{}|{}|{ctl_ref}", opts.ip_or_hostname(), opts.tcp_port());
        if let Some((f, p, at)) = self
            .pools
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(cluster)
            && *f == fingerprint
        {
            *at = Instant::now();
            return Ok(p.clone());
        }
        let cred = sprig_provision::docs_account::docs_credential(&ctl_ref)?;
        let constraints = PoolConstraints::new(0, POOL_MAX).unwrap_or_default();
        let pool = Pool::new(
            OptsBuilder::from_opts(opts)
                .user(Some(cred.user.clone()))
                .pass(Some(cred.password().to_owned()))
                .db_name(None::<String>)
                .pool_opts(
                    PoolOpts::new()
                        .with_constraints(constraints)
                        .with_inactive_connection_ttl(Duration::from_secs(60)),
                ),
        );
        let old = self
            .pools
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(cluster.clone(), (fingerprint, pool.clone(), Instant::now()));
        if let Some((_, old, _)) = old {
            tokio::spawn(async move {
                let _ = old.disconnect().await;
            });
        }
        Ok(pool)
    }

    async fn ready_versions(&self, cluster: &ClusterId, conn: &mut Conn) -> Result<Vec<String>> {
        if let Some((at, v)) = self
            .ready
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(cluster)
            && at.elapsed() < READY_TTL
        {
            return Ok(v.clone());
        }
        let v: Vec<String> = conn
            .query(format!(
                "SELECT version FROM {} WHERE state = 'ready' ORDER BY loaded_at DESC, version DESC",
                table::qualified(table::PACKS)
            ))
            .await
            .map_err(|e| {
                SprigError::new(SprigCode::BackendUnavailable, "docs: reading packs").with_source(e)
            })?;
        self.ready
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(cluster.clone(), (Instant::now(), v.clone()));
        Ok(v)
    }

    /// The clusters to try for `tenant`: its catalog cluster, then the
    /// DC's other clusters.
    async fn candidates(&self, tenant: Option<TenantId>) -> Vec<ClusterId> {
        let mut out = Vec::new();
        if let Some(t) = tenant {
            let home = match self.tenants.locator.cached_cluster(t) {
                Some(c) => Some(c),
                None => self.tenants.locator.cluster(t).await.ok(),
            };
            out.extend(home);
        }
        for c in self.clusters().await {
            if !out.contains(&c) {
                out.push(c);
            }
        }
        out
    }

    /// The DC's clusters that may hold data, by number (listed again at
    /// most every [`READY_TTL`]).
    async fn clusters(&self) -> Vec<ClusterId> {
        if let Some((at, v)) = &*self.clusters.lock().unwrap_or_else(PoisonError::into_inner)
            && at.elapsed() < READY_TTL
        {
            return v.clone();
        }
        let Ok(list) = self.registry.list().await else {
            return Vec::new();
        };
        let mut all: Vec<(u32, ClusterId)> = list
            .into_iter()
            .filter(|c| {
                !matches!(
                    c.body().admin_state,
                    AdminState::Rejected | AdminState::Retired
                )
            })
            .map(|c| (c.body().cluster_number, c.body().cluster_id.clone()))
            .collect();
        all.sort();
        let v: Vec<ClusterId> = all.into_iter().map(|(_, c)| c).collect();
        *self.clusters.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((Instant::now(), v.clone()));
        v
    }

    /// A reader connection and the version to read for `tenant`: the
    /// first candidate cluster with the version loaded.
    ///
    /// # Errors
    /// 39989 when docs are off or no cluster has the version.
    pub async fn target(&self, tenant: Option<TenantId>, version: Option<&str>) -> Result<Target> {
        if !self.enabled() {
            return Err(unavailable("it is turned off (docs.enabled)"));
        }
        let mut last: Option<SprigError> = None;
        for cluster in self.candidates(tenant).await {
            let r = async {
                let pool = self.pool(&cluster).await?;
                let mut conn = tokio::time::timeout(CONNECT_TIMEOUT, pool.get_conn_bounded())
                    .await
                    .map_err(|_| {
                        SprigError::new(
                            SprigCode::BackendUnavailable,
                            format!("docs: cluster {cluster} didn't answer"),
                        )
                    })?
                    .map_err(|e| {
                        SprigError::new(
                            SprigCode::BackendUnavailable,
                            format!("docs: cluster {cluster}"),
                        )
                        .with_source(e)
                    })?;
                let ready = self.ready_versions(&cluster, &mut conn).await?;
                Ok::<_, SprigError>((conn, ready))
            }
            .await;
            let (conn, ready) = match r {
                Ok(x) => x,
                Err(e) => {
                    tracing::debug!(%cluster, error = %e, "docs: cluster skipped");
                    last = Some(e);
                    continue;
                }
            };
            let pick = match version {
                Some(v) => ready.iter().find(|r| r.as_str() == v).cloned(),
                None => ready
                    .iter()
                    .find(|r| r.as_str() == env!("CARGO_PKG_VERSION"))
                    .or_else(|| ready.first())
                    .cloned(),
            };
            if let Some(version) = pick {
                return Ok(Target {
                    cluster,
                    version,
                    conn,
                });
            }
        }
        // A refused local pack is the reason that matters on a node with no
        // cluster copy.
        Err(match (version, last, self.refusal()) {
            (Some(v), _, _) => unavailable(format!("release {v} isn't loaded on any cluster")),
            (None, _, Some(why)) => unavailable(why),
            (None, Some(e), None) => {
                unavailable(format!("no cluster has them loaded (last error: {e})"))
            }
            (None, None, None) => unavailable("no cluster has them loaded yet"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_docs::pack::{DIM, Pack, Pinned, chunk_pages};

    fn index(version: &str) -> DocsIndex {
        let page = sprig_docs::page::parse_page(
            "guides/a.md",
            "---\ntitle: A\naudience: [user]\n---\n\n# A\n\nError 39420 means the plan scatters.\n",
        )
        .unwrap();
        let mut chunks = chunk_pages(version, &[page]);
        for c in &mut chunks {
            c.set_embedding(&vec![0.05; DIM]);
        }
        let bytes = Pack {
            version: version.into(),
            model_id: "test".into(),
            model_sha256: [0; 32],
            chunks,
        }
        .to_bytes()
        .unwrap();
        DocsIndex::from_bytes(&bytes).unwrap()
    }

    #[test]
    fn a_pack_is_served_only_when_it_is_the_one_compiled_in() {
        let path = std::path::Path::new("/x/sprig-docs-0.0.1.pack");
        let ix = index("0.0.1");
        let this = Pinned {
            version: "0.0.1",
            sha256: Some(*ix.sha256()),
            content: None,
        };
        let other = Pinned {
            version: "0.0.1",
            sha256: Some([9; 32]),
            content: Some(([8; 32], *ix.model_sha256())),
        };
        // The same pages and model built elsewhere (other bytes): served,
        // verified.
        let elsewhere = Pinned {
            content: Some((ix.content_sha256(), *ix.model_sha256())),
            ..other
        };
        assert_eq!(
            admit(path, &ix, Some(&elsewhere), true),
            Ok(Admitted::Verified)
        );
        // The pack the binary was built for: served and verified, whatever
        // docs.pack_mismatch says.
        assert_eq!(admit(path, &ix, Some(&this), true), Ok(Admitted::Verified));
        assert_eq!(admit(path, &ix, Some(&this), false), Ok(Admitted::Verified));
        // Another pack: refused (release builds by default), or served
        // flagged.
        let why = admit(path, &ix, Some(&other), true).unwrap_err();
        assert!(why.contains(&sprig_docs::pack::hex(ix.sha256())), "{why}");
        assert!(why.contains(&"08".repeat(32)), "{why}");
        assert!(why.contains("docs.pack_mismatch = serve"), "{why}");
        assert_eq!(
            admit(path, &ix, Some(&other), false),
            Ok(Admitted::Mismatched)
        );
        // No pack compiled in: any good pack is served, unverified, even
        // one of another release.
        assert_eq!(admit(path, &ix, None, true), Ok(Admitted::Unpinned));
        assert_eq!(
            admit(path, &index("9.9.9"), None, true),
            Ok(Admitted::Unpinned)
        );
    }

    #[test]
    fn the_build_decides_what_auto_does() {
        // auto: a debug build serves a mismatched pack, a release build
        // refuses it.
        let release = keys::release_profile();
        assert_eq!(
            keys::refuses_mismatch(&keys::PACK_MISMATCH.default, release),
            release
        );
    }

    /// ai-review13 L2: the stamp is kept only after a whole read with the
    /// file unchanged throughout. A read that caught an in-place rewrite of
    /// the same length (its checksum failed) keeps none, so the next
    /// recheck reads the new pack instead of seeing an unchanged stamp
    /// forever; so does a good read during which the file changed.
    #[test]
    fn the_pack_stamp_is_kept_only_after_a_good_read() {
        let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let t1 = t0 + Duration::from_secs(1);
        let a = Some((4096, t0));
        assert_eq!(kept_stamp(a, true, a), a);
        // Torn read (same length, same mtime): read again next time.
        assert_eq!(kept_stamp(a, false, a), None);
        // Changed during a good read.
        assert_eq!(kept_stamp(a, true, Some((4096, t1))), None);
        // No file: nothing to keep, and nothing to read again either (the
        // recheck compares its missing stamp with this none).
        assert_eq!(kept_stamp(None, false, None), None);
    }
}
