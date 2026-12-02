//! Change streams.
//!
//! An `aggregate` whose first stage is `$changeStream` (what drivers'
//! `watch()` sends) opens a tailable `awaitData` cursor over the tenant's
//! change log ([`super::engine_changes`]): a reader task keeps the
//! stream's events and progress tokens in a bounded queue. `getMore` waits
//! up to its `maxTimeMS` (default 1 s) for events and answers with the
//! batch and `postBatchResumeToken`. This module holds the stream's
//! options, its cursor side and the stages allowed after `$changeStream`.
//!
//! - **Pipeline.** Stages after `$changeStream` that work on one event at
//!   a time (`$match`, `$project`, `$addFields`, `$set`, `$unset`,
//!   `$replaceRoot`, `$replaceWith`) run on each batch.
//!
//! [`feed_parts`] is the gateway's shared binlog reader, kept for the
//! search service's copies until the engine's full-text replaces them.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bson::{Bson, DateTime, Document, Timestamp, doc};
use mysql_async::prelude::Queryable;
use mysql_async::{Pool, PoolConstraints, PoolOpts};
use sprig_binlog::GtidPos;
use sprig_catalog::CatalogLocator;
use sprig_cluster::driver::NodeConnector;
use sprig_cluster::registry::ClusterRegistry;
use sprig_common::ids::{ClusterId, TenantId};
use sprig_common::{CancellationToken, Result, SprigCode, SprigError};
use sprig_doc::agg::{self, AggLimits};
use sprig_feed::binlog::{BinlogTxns, SERVER_ID_BASE};
use sprig_feed::names::{CatalogPools, CatalogResolver, Resolver};
use sprig_feed::shared::{Kept, SharedFeed, SharedOpts};
use sprig_feed::source::DumpScope;
use sprig_feed::{Clusters, MetaPlacement, PlacementView, TxnSource};
use sprig_meta::MetaStore;
use sprig_proto_mongo::errors::{MongoError, code};
use sprig_provision::credentials::CredentialConnector;
use tokio::sync::mpsc;

/// The feed's binlog sources for gateways: each cluster's writer, found
/// through the cluster registry, read as `sprig_repl`.
pub struct GatewayClusters {
    registry: ClusterRegistry,
    access: Mutex<HashMap<ClusterId, (sprig_binlog::BinlogSource, Pool)>>,
    next_server_id: AtomicU32,
}

impl std::fmt::Debug for GatewayClusters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayClusters").finish_non_exhaustive()
    }
}

fn unavailable(cluster: &ClusterId, e: impl std::fmt::Display) -> SprigError {
    let mut x = SprigError::new(SprigCode::BackendUnavailable, format!("{cluster}: {e}"));
    x.retryable = true;
    x
}

impl GatewayClusters {
    /// Over the registry.
    #[must_use]
    pub fn new(registry: ClusterRegistry) -> Self {
        // Server ids above the feed's base and the workers' (which add up
        // to 10,000,499 per process), per process.
        let offset = 20_000_000 + std::process::id() % 10_000 * 1_000;
        Self {
            registry,
            access: Mutex::new(HashMap::new()),
            next_server_id: AtomicU32::new(SERVER_ID_BASE + offset),
        }
    }

    async fn access(&self, cluster: &ClusterId) -> Result<(sprig_binlog::BinlogSource, Pool)> {
        if let Some(a) = self
            .access
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(cluster)
            .cloned()
        {
            return Ok(a);
        }
        let rec = self.registry.get(cluster).await?.ok_or_else(|| {
            SprigError::new(SprigCode::ClusterNotFound, format!("no cluster {cluster}"))
        })?;
        let rec = rec.body();
        let ctl = CredentialConnector::ctl(&rec.secrets);
        let repl = CredentialConnector::repl(&rec.secrets);
        let mut writer = None;
        for spec in &rec.nodes {
            let ep = ctl.endpoint(spec)?;
            let Ok(Ok(mut c)) = tokio::time::timeout(
                Duration::from_secs(5),
                mysql_async::Conn::new(ep.opts.clone()),
            )
            .await
            else {
                continue;
            };
            let probe: Option<(String, i64)> = c
                .query_first("SELECT @@wsrep_on, @@read_only")
                .await
                .ok()
                .flatten();
            let replicas: Vec<mysql_async::Row> =
                c.query("SHOW ALL SLAVES STATUS").await.unwrap_or_default();
            let _ = c.disconnect().await;
            let Some((wsrep, read_only)) = probe else {
                continue;
            };
            let galera = wsrep == "1" || wsrep.eq_ignore_ascii_case("ON");
            if galera || (replicas.is_empty() && read_only == 0) {
                writer = Some((spec.clone(), ep));
                break;
            }
        }
        let (spec, ep) = writer.ok_or_else(|| unavailable(cluster, "no reachable writer"))?;
        let src = repl.endpoint(&spec)?.binlog_source().await;
        let pool = Pool::new(
            mysql_async::OptsBuilder::from_opts(ep.opts.clone()).pool_opts(
                PoolOpts::new()
                    .with_constraints(PoolConstraints::new(0, 2).unwrap_or_default())
                    .with_inactive_connection_ttl(Duration::from_secs(60)),
            ),
        );
        self.access
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(cluster.clone(), (src.clone(), pool.clone()));
        Ok((src, pool))
    }

    fn forget(&self, cluster: &ClusterId) {
        self.access
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(cluster);
    }
}

#[async_trait]
impl Clusters for GatewayClusters {
    async fn open(
        &self,
        cluster: &ClusterId,
        tenant: TenantId,
        from: &GtidPos,
    ) -> Result<Box<dyn TxnSource>> {
        let (src, _) = self.access(cluster).await?;
        let id = self.next_server_id.fetch_add(1, Ordering::Relaxed);
        match BinlogTxns::connect(&src, tenant, from, id).await {
            Ok(t) => Ok(Box::new(t)),
            Err(e) => {
                // The writer may have moved: look it up again next time.
                self.forget(cluster);
                Err(e)
            }
        }
    }

    async fn open_scope(
        &self,
        cluster: &ClusterId,
        scope: Arc<DumpScope>,
        from: &GtidPos,
    ) -> Result<Box<dyn TxnSource>> {
        let (src, _) = self.access(cluster).await?;
        let id = self.next_server_id.fetch_add(1, Ordering::Relaxed);
        match BinlogTxns::connect_scope(&src, scope, from, id).await {
            Ok(t) => Ok(Box::new(t)),
            Err(e) => {
                self.forget(cluster);
                Err(e)
            }
        }
    }

    async fn position(&self, cluster: &ClusterId) -> Result<GtidPos> {
        let (_, pool) = self.access(cluster).await?;
        let mut c = pool.get_conn().await.map_err(|e| {
            self.forget(cluster);
            unavailable(cluster, e)
        })?;
        let p: Option<String> = c
            .query_first("SELECT @@gtid_binlog_pos")
            .await
            .map_err(|e| unavailable(cluster, e))?;
        p.unwrap_or_default().parse()
    }
}

/// The tenant catalog's pool, for the feed's name resolver.
struct Catalogs(Arc<dyn CatalogLocator>);

#[async_trait]
impl CatalogPools for Catalogs {
    async fn pool(&self, tenant: TenantId) -> Result<Pool> {
        Ok(self.0.writer(tenant).await?.pool)
    }
}

/// The feed's parts: binlog sources, placement and names.
pub(crate) type FeedParts = (Arc<dyn Clusters>, Arc<dyn PlacementView>, Arc<dyn Resolver>);

/// The gateway's feed parts, one set per process, for the search
/// runtime's copies (the last binlog consumer, until the engine's
/// full-text replaces it). Its tails read through one shared reader
/// (`sprig_feed::shared`, a view keeping each tenant whole), so the
/// gateway keeps one binlog dump per cluster. The first call's stores are
/// the process's.
///
/// # Errors
/// The registry's.
pub(crate) fn feed_parts(
    global: Arc<dyn MetaStore>,
    dc: Arc<dyn MetaStore>,
    catalogs: Arc<dyn CatalogLocator>,
) -> Result<FeedParts> {
    static PARTS: OnceLock<FeedParts> = OnceLock::new();
    if let Some(p) = PARTS.get() {
        return Ok(p.clone());
    }
    let inner: Arc<dyn Clusters> = Arc::new(GatewayClusters::new(ClusterRegistry::new(
        global,
        Arc::clone(&dc),
    )?));
    let shared = SharedFeed::new(inner, SharedOpts::default());
    let parts: FeedParts = (
        shared.view(Kept::All).named("gateway"),
        Arc::new(MetaPlacement::new(dc)),
        Arc::new(CatalogResolver::new(Arc::new(Catalogs(catalogs)))),
    );
    Ok(PARTS.get_or_init(|| parts).clone())
}

/// `fullDocument` and `fullDocumentBeforeChange`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Images {
    /// `default` / `off`.
    Off,
    /// `updateLookup`: the document as the update left it (the row image;
    /// MongoDB reads the current one).
    On,
    /// `whenAvailable`: the image when the collection keeps them
    /// (`changeStreamPreAndPostImages`), else `null`.
    WhenAvailable,
    /// `required`: the image, or the stream fails when the collection
    /// doesn't keep them.
    Required,
}

impl Images {
    /// Whether this mode needs the collection's
    /// `changeStreamPreAndPostImages`.
    pub(crate) fn needs_option(self) -> bool {
        matches!(self, Self::WhenAvailable | Self::Required)
    }
}

/// What a stream watches and how it renders.
#[derive(Debug, Clone)]
pub struct StreamSpec {
    /// The tenant.
    pub tenant: TenantId,
    /// The database; `None` for the whole deployment (`admin`,
    /// `allChangesForCluster`).
    pub db: Option<String>,
    /// The collection, by name and table; `None` for a whole database.
    pub coll: Option<(String, String)>,
    /// `fullDocument`.
    pub full: Images,
    /// `fullDocumentBeforeChange`.
    pub before: Images,
    /// Stages after `$changeStream`.
    pub pipeline: Vec<Document>,
    /// `showExpandedEvents`: DDL events (`create`, `createIndexes`,
    /// `dropIndexes`, `modify`) and the fields MongoDB 6.0 added
    /// (`collectionUUID`, `operationDescription`).
    pub expanded: bool,
    /// The documents the stream's session may see, by its row-level
    /// security policies when the stream opened. `None`: no row event
    /// shows.
    pub visibility: Option<Arc<crate::tenant::rls::DocViews>>,
}

/// Whether a `$changeStream` stage asks for `showExpandedEvents`.
#[must_use]
pub fn expanded_of(stage: &Document) -> bool {
    stage.get_bool("showExpandedEvents").unwrap_or(false)
}

/// The table comment `collMod` sets, so the change feed carries a
/// `modify` event (MongoDB's `collMod` has one).
pub const COLLMOD_MARK: &str = "sprig:collMod";

/// One item of a stream's queue.
#[derive(Debug)]
pub(crate) enum Item {
    Progress(String),
    Invalidate(Box<Document>, String),
    Failed(MongoError),
    /// An event read from the change log, with the bytes it holds of the
    /// stream's buffer (given back when the client takes it).
    Sized(Box<Document>, String, usize),
}

/// An open change stream.
#[derive(Debug)]
pub struct ChangeStream {
    rx: mpsc::Receiver<Item>,
    stop: CancellationToken,
    /// The `_data` of `postBatchResumeToken`.
    pub token: String,
    pipeline: Vec<Document>,
    done: bool,
    /// The digest of the row-level security views the stream opened with
    /// ([`crate::tenant::rls::DocViews::fingerprint`]).
    pub policies: u64,
    /// The tenant (its `serverStatus` counters).
    tenant: u64,
    /// Gives back a taken event's buffer bytes (change-log streams).
    release: Option<Release>,
}

/// Gives back buffer bytes; called again with `None` when the stream
/// closes.
#[derive(Clone)]
pub(crate) struct Release(pub(crate) Arc<dyn Fn(Option<usize>) + Send + Sync>);

impl std::fmt::Debug for Release {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Release")
    }
}

impl Drop for ChangeStream {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(r) = &self.release {
            (r.0)(None);
        }
    }
}

/// `{_data: hex}`.
#[must_use]
pub fn token_doc(hex: &str) -> Document {
    doc! {"_data": hex}
}

impl ChangeStream {
    /// A stream over items another reader sends (the change log's, for
    /// engine collections).
    pub(crate) fn from_parts(
        rx: mpsc::Receiver<Item>,
        stop: CancellationToken,
        token: String,
        pipeline: Vec<Document>,
        policies: u64,
        tenant: u64,
        release: Option<Release>,
    ) -> Self {
        Self {
            rx,
            stop,
            token,
            pipeline,
            done: false,
            policies,
            tenant,
            release,
        }
    }

    /// Whether the stream ended (invalidated or failed).
    #[must_use]
    pub fn done(&self) -> bool {
        self.done
    }

    /// Up to `n` events, waiting up to `wait` for the first one.
    ///
    /// # Errors
    /// The feed's failure, once.
    pub async fn next_batch(
        &mut self,
        n: usize,
        wait: Duration,
    ) -> std::result::Result<Vec<Document>, MongoError> {
        let mut out = Vec::new();
        if self.done {
            return Ok(out);
        }
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let item = if out.is_empty() {
                match tokio::time::timeout_at(deadline, self.rx.recv()).await {
                    Ok(Some(i)) => i,
                    Ok(None) => {
                        self.done = true;
                        break;
                    }
                    Err(_) => break,
                }
            } else {
                match self.rx.try_recv() {
                    Ok(i) => i,
                    Err(_) => break,
                }
            };
            match item {
                Item::Sized(d, t, n) => {
                    if let Some(r) = &self.release {
                        (r.0)(Some(n));
                    }
                    self.token = t;
                    out.push(*d);
                }
                Item::Progress(t) => {
                    self.token = t;
                }
                Item::Invalidate(d, t) => {
                    self.token.clone_from(&t);
                    // The invalidate carries its cause's times; an empty
                    // cause (a stream resumed after it) adds nothing.
                    let mut inv = doc! {
                        "_id": token_doc(&t),
                        "operationType": "invalidate",
                        "clusterTime": d.get("clusterTime").cloned().unwrap_or(Bson::Timestamp(Timestamp { time: 0, increment: 0 })),
                    };
                    if let Some(w) = d.get("wallTime") {
                        inv.insert("wallTime", w.clone());
                    }
                    if !d.is_empty() {
                        out.push(*d);
                    }
                    out.push(inv);
                    self.done = true;
                    break;
                }
                Item::Failed(e) => {
                    self.done = true;
                    return Err(e);
                }
            }
            if out.len() >= n {
                break;
            }
        }
        super::status::stream_examined(self.tenant, &out);
        if !(self.pipeline.is_empty() || out.is_empty()) {
            let lim = AggLimits {
                stage_bytes: 104_857_600,
                now: DateTime::now(),
            };
            let ids: Vec<Bson> = out.iter().filter_map(|d| d.get("_id").cloned()).collect();
            for s in &self.pipeline {
                out = agg::run_stage(out, s, &lim)?;
            }
            // The token is the event's `_id`: a pipeline that changes or
            // removes it ends the stream, as on MongoDB.
            if out
                .iter()
                .any(|d| d.get("_id").is_none_or(|i| !ids.contains(i)))
            {
                self.done = true;
                return Err(MongoError::new(
                    280,
                    "Encountered an event whose _id field, which contains the resume token, was modified by the pipeline. Modifying the _id field of an event makes it impossible to resume the stream from that point. Only transformations that retain the unmodified _id field are allowed.",
                )
                .label("NonResumableChangeStreamError"));
            }
        }
        // An event past the BSON limit ends the stream, as on MongoDB
        // (`$changeStreamSplitLargeEvent` isn't offered).
        if let Some(e) = out
            .iter()
            .find_map(|d| super::status::too_large(self.tenant, d))
        {
            self.done = true;
            return Err(e);
        }
        Ok(out)
    }
}

/// The options of a `$changeStream` stage.
///
/// # Errors
/// 9 for unknown options or values; 40674 for `startAtOperationTime`
/// with `resumeAfter` or `startAfter`. `startAtOperationTime` comes back
/// as the resume value, a `Timestamp` (a token is a document).
pub fn parse_stage(
    st: &Document,
) -> std::result::Result<(Images, Images, Option<Bson>, bool), MongoError> {
    let mut full = Images::Off;
    let mut before = Images::Off;
    let mut resume = None;
    let mut all = false;
    let mut kinds = 0;
    for (k, v) in st {
        match k.as_str() {
            "fullDocument" => {
                full = match v.as_str() {
                    Some("default") => Images::Off,
                    Some("updateLookup") => Images::On,
                    Some("whenAvailable") => Images::WhenAvailable,
                    Some("required") => Images::Required,
                    _ => {
                        return Err(MongoError::new(
                            code::BAD_VALUE,
                            format!("unknown full document option: {v}"),
                        ));
                    }
                };
            }
            "fullDocumentBeforeChange" => {
                before = match v.as_str() {
                    Some("off") => Images::Off,
                    Some("whenAvailable") => Images::WhenAvailable,
                    Some("required") => Images::Required,
                    _ => {
                        return Err(MongoError::new(
                            code::BAD_VALUE,
                            format!("unknown full document before change option: {v}"),
                        ));
                    }
                };
            }
            "resumeAfter" | "startAfter" => {
                kinds += 1;
                resume = Some(v.clone());
            }
            "allChangesForCluster" => all = v.as_bool().unwrap_or(false),
            "showExpandedEvents" | "allowToRunOnConfigDB" | "allowToRunOnSystemNS" => {}
            "startAtOperationTime" => {
                let Bson::Timestamp(t) = v else {
                    return Err(MongoError::new(
                        code::TYPE_MISMATCH,
                        "startAtOperationTime must be a timestamp",
                    ));
                };
                kinds += 1;
                resume = Some(Bson::Timestamp(*t));
            }
            other => {
                return Err(MongoError::new(
                    code::FAILED_TO_PARSE,
                    format!("unrecognized option to $changeStream: {other}"),
                ));
            }
        }
    }
    if kinds > 1 {
        return Err(MongoError::new(
            40674,
            "Only one type of resume option is allowed, but multiple were found.",
        ));
    }
    Ok((full, before, resume, all))
}

/// Stages allowed after `$changeStream`.
///
/// # Errors
/// 9 for any other stage.
pub fn check_pipeline(stages: &[Document]) -> std::result::Result<(), MongoError> {
    for s in stages {
        let name = s.keys().next().map_or("", String::as_str);
        if !matches!(
            name,
            "$match"
                | "$project"
                | "$addFields"
                | "$set"
                | "$unset"
                | "$replaceRoot"
                | "$replaceWith"
        ) {
            const KNOWN: [&str; 24] = [
                "$group",
                "$sort",
                "$limit",
                "$skip",
                "$lookup",
                "$unwind",
                "$facet",
                "$bucket",
                "$bucketAuto",
                "$count",
                "$out",
                "$merge",
                "$geoNear",
                "$graphLookup",
                "$sample",
                "$sortByCount",
                "$unionWith",
                "$densify",
                "$fill",
                "$setWindowFields",
                "$redact",
                "$changeStream",
                "$documents",
                "$collStats",
            ];
            if !KNOWN.contains(&name) {
                return Err(MongoError::new(
                    40324,
                    format!("Unrecognized pipeline stage name: '{name}'"),
                ));
            }
            return Err(MongoError::new(
                code::FAILED_TO_PARSE,
                format!("{name} is not permitted in a $changeStream pipeline"),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stage_options() {
        let (f, b, r, all) =
            parse_stage(&doc! {"fullDocument": "updateLookup", "resumeAfter": {"_data": "00"}})
                .unwrap();
        assert_eq!((f, b, all), (Images::On, Images::Off, false));
        assert!(r.is_some());
        let (_, _, r, _) =
            parse_stage(&doc! {"startAtOperationTime": Timestamp { time: 7, increment: 2 }})
                .unwrap();
        assert_eq!(
            r,
            Some(Bson::Timestamp(Timestamp {
                time: 7,
                increment: 2
            }))
        );
        assert_eq!(
            parse_stage(&doc! {"startAtOperationTime": 1})
                .unwrap_err()
                .code,
            code::TYPE_MISMATCH
        );
        assert_eq!(
            parse_stage(
                &doc! {"startAtOperationTime": Timestamp { time: 1, increment: 0 },
                "resumeAfter": {"_data": "00"}}
            )
            .unwrap_err()
            .code,
            40674
        );
        assert!(check_pipeline(&[doc! {"$match": {"operationType": "insert"}}]).is_ok());
        assert!(check_pipeline(&[doc! {"$group": {"_id": 1}}]).is_err());
    }
}
