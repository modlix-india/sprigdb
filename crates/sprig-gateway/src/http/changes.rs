//! Change streams over the API: `Changes.Watch` over gRPC streaming, and
//! `GET /v1/databases/{db}/changes` as Server-Sent Events (`Accept:
//! text/event-stream`), WebSocket (`Upgrade: websocket`, HTTP/1.1) or
//! NDJSON (anything else).
//!
//! ```text
//! watch(caller, database, objects, start_after | Last-Event-ID | start_at_hlc | now):
//!   every requested table: SELECT, then WATCH (the image check below, no
//!     image), else 1142 naming the missing one
//!   tail the tenant's feed (TenantTail) from the token, now, or for
//!     start_at_hlc the feed time index's last position 30 s or more before
//!     it (__sprig_sys.__sprig_feed_time on the tenant's cluster, a row per
//!     10 s), leaving out the tenant's events stamped before start_at_hlc
//!   per batch of feed events (up to 256, or what arrived within 20 ms):
//!     events of the database (of `objects` when given; internal tables never)
//!     the images checked in one session of the caller (exec::rls_images):
//!       SELECT and WATCH on the table, and its row-level security with the caller's
//!       session values; checked at every batch, so a grant, role or policy
//!       change applies from the next one
//!     insert: after visible        delete: before visible
//!     update: both → update; before only → delete; after only → insert
//!     ddl, truncate: SELECT on the table
//!   no event for api.stream.heartbeat_seconds (15 s by default): a heartbeat with the last token
//!   framing: gRPC one ChangeEvent; SSE "id: <token>\nevent: <op>\ndata: <JSON>\n\n";
//!   WebSocket one text frame of JSON; NDJSON one JSON line
//! ```
//!
//! The resume token of an event the caller may not see still moves the
//! stream on (heartbeats carry it), so a resumed stream never sees it
//! either.
//!
//! Limits, read at the tenant's scope: at most `api.stream.max_per_tenant`
//! open streams per tenant on a gateway (39780 past it); a client more than
//! `api.stream.max_buffered_events` behind gets 39790 and the stream ends
//! (it resumes from its last token); heartbeats every
//! `api.stream.heartbeat_seconds`. `start_at_hlc` older than the time
//! index (or than the tenant's move to its cluster) is 39800; a cluster
//! without an index yet, 39802 (MariaDB keeps no index of binlog positions
//! by time, so the controller writes one). On a Galera cluster the index
//! keeps the cluster's shared GTID domain (`wsrep_gtid_mode`), and the
//! node the feed reads adds its own local domains; a Galera cluster
//! without `wsrep_gtid_mode` has no index (39802).
//!
//! A `Sprig-Space` header (gRPC `sprig-space`) makes the subscriber's
//! sessions act in that space, as `USE SPACE` does.
//!
//! A stream of a tenant homed in another data centre is opened on a
//! gateway there and relayed ([`relay`]): the home DC's gateway decides
//! the credentials, applies the limits and reads the feed.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_feed::{
    Clusters, FeedItem, Op, PlacementView, ResumeToken, StartAt, TailOptions, TenantTail,
};
use sprig_inherit::handover::{Handover, Verdict};
use tokio::sync::mpsc;

use super::Core;
use super::sql::{Caller, SqlCall, collect};
use crate::exec::rls_images::{ImagesRequest, TableImages, answer, statement};

mod engine;
mod inherit;
mod relay;

pub use relay::serve as serve_relayed;

/// Events read from the feed per batch at most.
const DEPTH: usize = 256;

/// Open streams per tenant on this gateway (`api.stream.max_per_tenant`).
fn open_streams() -> &'static std::sync::Mutex<HashMap<TenantId, usize>> {
    static OPEN: OnceLock<std::sync::Mutex<HashMap<TenantId, usize>>> = OnceLock::new();
    OPEN.get_or_init(Default::default)
}

/// One open stream of a tenant, counted while it lives.
struct Slot(TenantId);

impl Slot {
    /// A slot, unless the tenant has `max` open here (39780).
    fn take(tenant: TenantId, max: usize) -> Result<Self> {
        let mut m = open_streams()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let n = m.entry(tenant).or_insert(0);
        if *n >= max {
            return Err(SprigError::new(
                SprigCode::RateLimited,
                format!(
                    "ER_SPRIG_RATE_LIMITED: the tenant has {max} change streams open on this \
                     gateway (api.stream.max_per_tenant)"
                ),
            ));
        }
        *n += 1;
        Ok(Self(tenant))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut m = open_streams()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(n) = m.get_mut(&self.0) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                m.remove(&self.0);
            }
        }
    }
}

/// Sends `ev` unless the client is `api.stream.max_buffered_events` behind:
/// then 39790 goes out in the last slot. `false`: the stream ends.
fn deliver(tx: &mpsc::Sender<Result<WatchEvent>>, ev: WatchEvent) -> bool {
    if tx.capacity() <= 1 {
        metrics::counter!("sprig_api_change_stream_slow_total").increment(1);
        let _ = tx.try_send(Err(SprigError::new(
            SprigCode::StreamSlowConsumer,
            "ER_SPRIG_STREAM_SLOW_CONSUMER: the client fell more than \
             api.stream.max_buffered_events behind; resume from the last token",
        )));
        return false;
    }
    tx.try_send(Ok(ev)).is_ok()
}

/// What to watch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WatchSpec {
    /// The logical database.
    pub database: String,
    /// Tables; empty for all the caller may read.
    pub objects: Vec<String>,
    /// A resume token, or empty for now.
    pub start_after: String,
    /// Events stamped at or after it (0: unused); read from the feed's
    /// time index.
    pub start_at_hlc: u64,
    /// Whole rows after updates.
    pub full_document: bool,
    /// The space the subscriber reads in (the `Sprig-Space` header,
    /// gRPC metadata `sprig-space`), as after `USE SPACE`.
    pub space: Option<String>,
}

/// One event (or heartbeat) as the API's `ChangeEvent`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WatchEvent {
    /// Resume after it.
    pub resume_token: String,
    /// The commit clamp.
    pub commit_hlc: u64,
    /// The table.
    pub object: String,
    /// `insert`, `update`, `delete`, `ddl`, `truncate`, `heartbeat`.
    pub op: String,
    /// JSON.
    pub key: String,
    /// JSON.
    pub after: String,
    /// JSON.
    pub update: String,
    /// The DDL statement.
    pub ddl: String,
}

impl WatchEvent {
    /// As the proto message.
    #[must_use]
    pub fn proto(&self) -> sprig_api::proto::v1::ChangeEvent {
        sprig_api::proto::v1::ChangeEvent {
            resume_token: self.resume_token.clone(),
            commit_hlc: self.commit_hlc,
            object: self.object.clone(),
            model: if self.object.is_empty() {
                String::new()
            } else {
                "table".to_owned()
            },
            op: self.op.clone(),
            key: self.key.clone(),
            after: self.after.clone(),
            update: self.update.clone(),
            ddl: self.ddl.clone(),
        }
    }

    /// As proto3 JSON (empty fields left out).
    #[must_use]
    pub fn json(&self) -> Value {
        let mut m = serde_json::Map::new();
        let mut put = |k: &str, v: &str| {
            if !v.is_empty() {
                m.insert(k.to_owned(), Value::String(v.to_owned()));
            }
        };
        put("resume_token", &self.resume_token);
        put("object", &self.object);
        if !self.object.is_empty() {
            put("model", "table");
        }
        put("op", &self.op);
        put("key", &self.key);
        put("after", &self.after);
        put("update", &self.update);
        put("ddl", &self.ddl);
        if self.commit_hlc != 0 {
            m.insert(
                "commit_hlc".into(),
                Value::String(self.commit_hlc.to_string()),
            );
        }
        Value::Object(m)
    }
}

type FeedParts = (
    Arc<dyn Clusters>,
    Arc<dyn PlacementView>,
    Arc<dyn sprig_feed::names::Resolver>,
);

/// The feed's parts, one set per process (also the Redis keyspace
/// notifications').
pub(crate) fn feed(svc: &crate::tenant::TenantServices) -> Result<FeedParts> {
    static F: OnceLock<FeedParts> = OnceLock::new();
    if let Some(f) = F.get() {
        return Ok(f.clone());
    }
    let locator: Arc<dyn sprig_catalog::CatalogLocator> = svc.locator.clone();
    let parts = crate::mongo::changes::feed_parts(
        Arc::clone(&svc.global),
        svc.locator.dc_store(),
        locator,
    )?;
    Ok(F.get_or_init(|| parts).clone())
}

/// How long [`check`] goes on asking while a table's definition change is
/// still reaching the subscriber's catalog (1412).
const CHECK_DEFINITION_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// Checks `req` in a fresh session of `caller` (`exec::rls_images`). Right
/// after a definition change the session's catalog may still have the old
/// definition, which the engine refuses (1412): asked again, briefly,
/// instead of ending the stream.
async fn check(core: &Core, caller: &Caller, req: &ImagesRequest) -> Result<Vec<Vec<bool>>> {
    let until = tokio::time::Instant::now() + CHECK_DEFINITION_WAIT;
    loop {
        match check_once(core, caller, req).await {
            Err(e) if e.protocol().mysql_errno == 1412 && tokio::time::Instant::now() < until => {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            r => return r,
        }
    }
}

async fn check_once(core: &Core, caller: &Caller, req: &ImagesRequest) -> Result<Vec<Vec<bool>>> {
    let (tx, rx) = mpsc::channel(4);
    let engine = Arc::clone(&core.engine);
    let call = SqlCall {
        database: "-".to_owned(),
        sql: statement(req),
        multi: false,
    };
    let c = caller.clone();
    let space = super::sql::call_space();
    let task = tokio::spawn(super::sql::SPACE.scope(space, async move {
        engine.run(&c, call, None, tx).await;
    }));
    let resp = collect(rx, 64 << 20, None).await;
    let _ = task.await;
    let resp = resp?;
    let rows: Vec<Vec<Option<String>>> = resp
        .results
        .first()
        .map(|r| {
            r.rows
                .iter()
                .map(|row| {
                    row.values
                        .iter()
                        .map(|v| {
                            sprig_api::results::cell_bytes(v, false)
                                .map(|b| String::from_utf8_lossy(&b).into_owned())
                        })
                        .collect()
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(answer(req, &rows))
}

fn denied(caller: &Caller, db: &str, table: &str) -> SprigError {
    SprigError::standard(
        1142,
        *b"42000",
        format!(
            "SELECT command denied to user '{}'@'{}' for table `{db}`.`{table}`",
            caller.principal.user, caller.principal.host
        ),
    )
}

/// 1142 for a table the caller may read but not `WATCH`.
fn denied_watch(caller: &Caller, db: &str, table: &str) -> SprigError {
    SprigError::standard(
        1142,
        *b"42000",
        format!(
            "WATCH command denied to user '{}'@'{}' for table `{db}`.`{table}`",
            caller.principal.user, caller.principal.host
        ),
    )
}

/// Opens a watch: its events, then (on failure) one error, then the end.
///
/// # Errors
/// 1142 for a requested table the caller can't read; 39801 for a bad or
/// foreign token; 39802 for `start_at_hlc`; 39780 past
/// `api.stream.max_per_tenant`; the feed's.
pub async fn open(
    core: &Arc<Core>,
    caller: Caller,
    spec: WatchSpec,
) -> Result<mpsc::Receiver<Result<WatchEvent>>> {
    // A tenant homed in another DC: its home DC's gateway serves the
    // stream, this one relays it.
    if let (Some(svc), Some(tenant)) = (core.engine.tenants.as_ref(), caller.principal.tenant)
        && let Some(home) = relay::remote_home(svc, tenant).await?
    {
        return relay::forward(core, &caller, &spec, &home).await;
    }
    open_here(core, caller, spec).await
}

/// [`open`] on this gateway, whatever the tenant's home (a stream relayed
/// from another DC is never relayed again).
///
/// # Errors
/// As [`open`].
#[allow(clippy::too_many_lines)] // the steps of the module docs, in order
async fn open_here(
    core: &Arc<Core>,
    caller: Caller,
    spec: WatchSpec,
) -> Result<mpsc::Receiver<Result<WatchEvent>>> {
    let svc = core
        .engine
        .tenants
        .clone()
        .ok_or_else(|| SprigError::internal("this gateway serves no tenant catalogs"))?;
    let tenant = caller.principal.tenant.ok_or_else(|| {
        SprigError::new(
            SprigCode::FeedSourceUnsupported,
            "change streams are for tenant users",
        )
    })?;
    if spec.start_at_hlc != 0 && !spec.start_after.is_empty() {
        return Err(SprigError::new(
            SprigCode::FeedBadResumeToken,
            "ER_SPRIG_FEED_BAD_RESUME_TOKEN: give start_after or start_at_hlc, not both",
        ));
    }
    let cat = svc
        .cache
        .get(tenant, sprig_catalog::Freshness::Latest)
        .await?;
    // The stream limits, at the tenant's scope when set there.
    let limits = {
        let ctx = cat.setting_ctx(&svc.dc);
        let get = |k: &'static sprig_settings::Setting<u64>| {
            svc.settings.get(k, &ctx, Some(&cat.settings))
        };
        let us = |v: u64| usize::try_from(v).unwrap_or(usize::MAX);
        Limits {
            streams: us(get(&super::settings::STREAM_MAX_PER_TENANT)),
            heartbeat: Duration::from_secs(get(&super::settings::STREAM_HEARTBEAT_SECONDS)),
            buffer: us(get(&super::settings::STREAM_MAX_BUFFERED_EVENTS)),
        }
    };
    if spec.database.is_empty() {
        return Err(SprigError::standard(
            1046,
            *b"3D000",
            "No database selected".to_owned(),
        ));
    }
    // 1. SELECT, then WATCH, on every requested table.
    if !spec.objects.is_empty() {
        let mut req = ImagesRequest {
            tables: spec
                .objects
                .iter()
                .map(|o| TableImages {
                    db: spec.database.clone(),
                    table: o.clone(),
                    images: vec![None],
                })
                .collect(),
            plain_binary: false,
            watch: false,
        };
        let ok = super::sql::SPACE
            .scope(spec.space.clone(), check(core, &caller, &req))
            .await?;
        if let Some(i) = ok.iter().position(|v| !v.first().copied().unwrap_or(false)) {
            return Err(denied(&caller, &spec.database, &spec.objects[i]));
        }
        req.watch = true;
        let ok = super::sql::SPACE
            .scope(spec.space.clone(), check(core, &caller, &req))
            .await?;
        if let Some(i) = ok.iter().position(|v| !v.first().copied().unwrap_or(false)) {
            return Err(denied_watch(&caller, &spec.database, &spec.objects[i]));
        }
    }
    let slot = Slot::take(tenant, limits.streams)?;
    // Engine databases: the node's change log.
    if engine::serves(&svc, &cat, tenant, &spec.database).await {
        return engine::open(core, caller, spec, limits, slot, tenant).await;
    }
    let (clusters, placement, names) = feed(&svc)?;
    let start = if spec.start_at_hlc != 0 {
        start_at(&svc, &clusters, &placement, tenant, spec.start_at_hlc).await?
    } else if spec.start_after.is_empty() {
        StartAt::Now
    } else {
        let t = ResumeToken::from_hex(&spec.start_after)?;
        if t.tenant != tenant {
            return Err(SprigError::new(
                SprigCode::FeedBadResumeToken,
                "ER_SPRIG_FEED_BAD_RESUME_TOKEN: the resume token is another tenant's",
            ));
        }
        StartAt::After(t)
    };
    let tail = TenantTail::start(
        tenant,
        start,
        Arc::clone(&clusters),
        Arc::clone(&placement),
        Arc::clone(&names),
        TailOptions {
            progress_every: Duration::from_millis(500),
            // Materialized copies of inherited tables (`__sprig_ih_<id>`):
            // what a child reads through them changes there.
            keep_internal: vec!["__sprig_ih_".to_owned()],
            ..TailOptions::default()
        },
    )
    .await?;
    // Data inheritance: the parent tenants' changes reach this
    // tenant's view through read-through edges, without an event in its
    // own feed; their feeds are tailed from now.
    let above = inherit::ancestor_tails(&svc, tenant, &clusters, &placement, &names).await;
    let first = if spec.start_after.is_empty() {
        // From now, or from the time index's position before
        // `start_at_hlc`.
        let segment = placement
            .history(tenant)
            .await?
            .last()
            .map_or(0, |h| h.map_version);
        ResumeToken {
            tenant,
            clamp: 0,
            cluster: tail.cluster().clone(),
            segment,
            pos: tail.position().clone(),
            until: None,
            progress: true,
        }
        .to_hex()
    } else {
        spec.start_after.clone()
    };
    // One slot more than the buffer: the slow-consumer error's.
    let (tx, rx) = mpsc::channel(limits.buffer.max(16) + 1);
    let core = Arc::clone(core);
    let space = spec.space.clone();
    tokio::spawn(super::sql::SPACE.scope(space, async move {
        let _slot = slot;
        metrics::gauge!("sprig_api_change_streams").increment(1.0);
        let r = run(
            &core,
            &caller,
            &spec,
            (tail, above),
            first,
            limits.heartbeat,
            &tx,
        )
        .await;
        if let Err(e) = r {
            let _ = tx.try_send(Err(e));
        }
        metrics::gauge!("sprig_api_change_streams").decrement(1.0);
    }));
    Ok(rx)
}

/// A stream's limits, read at the tenant's scope
/// (`api.stream.max_per_tenant`, `heartbeat_seconds`,
/// `max_buffered_events`).
struct Limits {
    streams: usize,
    heartbeat: Duration,
    buffer: usize,
}

/// Seconds before `start_at_hlc` the time index's position must lie:
/// transactions before it committed by then, so none of them carries a
/// commit stamp at or after the start (statement stamps come from the
/// gateways' clocks, a little apart from the database's).
const START_MARGIN_SECONDS: u64 = 30;

/// Where a stream starting at `hlc` reads from: the tenant's cluster at
/// the feed time index's last position at least
/// [`START_MARGIN_SECONDS`] before it (`__sprig_sys.__sprig_feed_time`,
/// written by the controller every 10 s); the stream then leaves out the
/// tenant's events stamped before `hlc`. A Galera cluster's rows hold its
/// shared GTID domain alone; the node the feed reads adds its own local
/// domains as they are now (they never hold a tenant's writes).
///
/// # Errors
/// 39800 when `hlc` is older than the index (or than the tenant's last
/// move to its cluster); 39802 when the cluster has no index yet; the
/// cluster's.
pub(crate) async fn start_at(
    svc: &crate::tenant::TenantServices,
    clusters: &Arc<dyn Clusters>,
    placement: &Arc<dyn PlacementView>,
    tenant: TenantId,
    hlc: u64,
) -> Result<StartAt> {
    use mysql_async::prelude::Queryable;
    use sprig_catalog::pool_wait::Bounded as _;
    let secs = sprig_feed::hlc::Hlc(hlc).secs();
    let (cluster, _) = placement.current(tenant).await?;
    // A start before the tenant's last move would need the old cluster's
    // binlogs.
    if let Some(h) = placement
        .history(tenant)
        .await?
        .iter()
        .rev()
        .find(|h| h.to_cluster == cluster)
        && h.hlc_floor > hlc
    {
        return Err(SprigError::new(
            SprigCode::FeedHistoryLost,
            "ER_SPRIG_FEED_HISTORY_LOST: start_at_hlc is before the tenant moved to its cluster; \
             start later",
        ));
    }
    let pool = svc.locator.ctl_pool(&cluster).await?;
    let mut c = pool.get_conn_bounded().await.map_err(|e| {
        SprigError::new(
            SprigCode::BackendUnavailable,
            format!("sprig_ctl on {cluster}: {e}"),
        )
    })?;
    let t = sprig_cluster::sys::feed_time_table();
    let rows: std::result::Result<Vec<(u64, String)>, _> = c
        .exec(
            format!(
                "(SELECT bucket, pos FROM {t} WHERE bucket <= ? ORDER BY bucket DESC LIMIT 1) \
                 UNION ALL (SELECT bucket, '' FROM {t} ORDER BY bucket LIMIT 1)"
            ),
            (secs.saturating_sub(START_MARGIN_SECONDS),),
        )
        .await;
    drop(c);
    let rows = match rows {
        Ok(r) => r,
        Err(mysql_async::Error::Server(e)) if e.code == 1146 => Vec::new(),
        Err(e) => {
            return Err(SprigError::new(
                SprigCode::BackendUnavailable,
                format!("the feed time index on {cluster}: {e}"),
            ));
        }
    };
    let found = rows.iter().find(|(_, p)| !p.is_empty());
    match (found, rows.last()) {
        (Some((_, pos)), _) => {
            let mut pos: sprig_binlog::GtidPos = pos.parse()?;
            if svc.locator.is_galera(&cluster).await? {
                let now = clusters.position(&cluster).await?;
                for g in now.iter() {
                    if pos.get(g.domain).is_none() {
                        pos.update(*g);
                    }
                }
            }
            Ok(StartAt::At { cluster, pos })
        }
        (None, Some((oldest, _))) => Err(SprigError::new(
            SprigCode::FeedHistoryLost,
            format!(
                "ER_SPRIG_FEED_HISTORY_LOST: start_at_hlc is older than the feed's time index \
                 (its oldest position is at unix second {oldest}, and a start needs one \
                 {START_MARGIN_SECONDS} s before it)"
            ),
        )),
        (None, None) => Err(SprigError::new(
            SprigCode::FeedSourceUnsupported,
            format!(
                "ER_SPRIG_FEED_SOURCE_UNSUPPORTED: cluster {cluster} has no feed time index yet; \
                 use start_after"
            ),
        )),
    }
}

fn op_name(op: Op) -> &'static str {
    match op {
        Op::Insert => "insert",
        Op::Update => "update",
        Op::Delete => "delete",
        Op::Ddl(_) => "ddl",
        Op::Truncate => "truncate",
    }
}

fn image(img: Option<&sprig_feed::Image>) -> Option<serde_json::Map<String, Value>> {
    match img.map(sprig_streams::envelope::image_json) {
        Some(Value::Object(m)) => Some(m),
        _ => None,
    }
}

/// Where an event's images are in the check.
struct Pending {
    event: Box<sprig_feed::ChangeEvent>,
    table: usize,
    before: Option<usize>,
    after: Option<usize>,
    /// DDL and truncate, and an inheritable object's events: the
    /// privilege alone.
    probe: Option<usize>,
    /// An inheritable object's event, mapped to the subscriber's space.
    mapped: Option<inherit::Mapped>,
    /// Sent by its copy's handover, whatever the view reads now.
    counted: bool,
}

/// Changes held while a copy's first seed runs, at most; past it the
/// oldest are decided by what the view reads now.
const HOLD_MAX: usize = 10_000;

/// Puts event `e` (classified as `inherited`) into the batch's image
/// check and pending list.
fn add_pending(
    req: &mut ImagesRequest,
    tables: &mut HashMap<String, usize>,
    pending: &mut Vec<Pending>,
    e: Box<sprig_feed::ChangeEvent>,
    inherited: Option<inherit::Mapped>,
) {
    let k = e.table.to_lowercase();
    let t = *tables.entry(k).or_insert_with(|| {
        req.tables.push(TableImages {
            db: e.db_name.clone(),
            table: e.table.clone(),
            images: Vec::new(),
        });
        req.tables.len() - 1
    });
    let mut push = |img: Option<serde_json::Map<String, Value>>| {
        let imgs = &mut req.tables[t].images;
        imgs.push(img);
        imgs.len() - 1
    };
    let (mut before, mut after, mut probe) = (None, None, None);
    // An inheritable object's layer images aren't its records: they aren't
    // checked.
    match e.op {
        _ if inherited.is_some() => {}
        Op::Insert => after = image(e.after.as_ref()).map(|m| push(Some(m))),
        Op::Delete => before = image(e.before.as_ref()).map(|m| push(Some(m))),
        Op::Update => {
            before = image(e.before.as_ref()).map(|m| push(Some(m)));
            after = image(e.after.as_ref()).map(|m| push(Some(m)));
        }
        Op::Ddl(_) | Op::Truncate => probe = Some(push(None)),
    }
    if inherited.is_some() {
        probe = Some(push(None));
    }
    pending.push(Pending {
        event: e,
        table: t,
        before,
        after,
        probe,
        mapped: inherited,
        counted: false,
    });
}

/// The event `p` becomes as the caller may see it (`None`: hidden).
fn shown(p: &Pending, seen: &[Vec<bool>], full: bool) -> Option<WatchEvent> {
    let v = |i: Option<usize>| i.is_some_and(|i| seen[p.table].get(i).copied().unwrap_or(false));
    let e = &p.event;
    let key = sprig_streams::envelope::image_json(&e.key).to_string();
    let mut out = WatchEvent {
        resume_token: e.token.to_hex(),
        commit_hlc: e.hlc,
        object: e.table.clone(),
        key,
        ..WatchEvent::default()
    };
    let after = || {
        e.after
            .as_ref()
            .map(|a| sprig_streams::envelope::image_json(a).to_string())
            .unwrap_or_default()
    };
    match &e.op {
        Op::Insert => {
            if !v(p.after) {
                return None;
            }
            out.op = "insert".into();
            out.after = after();
        }
        Op::Delete => {
            if !v(p.before) {
                return None;
            }
            out.op = "delete".into();
        }
        Op::Update => match (v(p.before), v(p.after)) {
            (true, true) => {
                out.op = "update".into();
                let a = image(e.after.as_ref()).unwrap_or_default();
                let changed: serde_json::Map<String, Value> = match &e.delta {
                    Some(cols) => a
                        .iter()
                        .filter(|(k, _)| cols.contains(k))
                        .map(|(k, x)| (k.clone(), x.clone()))
                        .collect(),
                    None => a.clone(),
                };
                out.update = Value::Object(changed).to_string();
                if full {
                    out.after = after();
                }
            }
            (true, false) => out.op = "delete".into(),
            (false, true) => {
                out.op = "insert".into();
                out.after = after();
            }
            (false, false) => return None,
        },
        op @ (Op::Ddl(_) | Op::Truncate) => {
            if !v(p.probe) {
                return None;
            }
            out.op = op_name(*op).into();
            out.ddl = e.ddl.clone().unwrap_or_default();
        }
    }
    Some(out)
}

/// An inheritable object's event `p` as the subscriber sees it
/// ([`inherit::decide`]); `was_visible`: its record just before the change
/// (`None`: unknown).
fn mapped_event(
    p: &Pending,
    m: &inherit::Mapped,
    mapper: &inherit::Mapper,
    records: &HashMap<String, inherit::Record>,
    full: bool,
    was_visible: Option<bool>,
) -> Option<WatchEvent> {
    let e = &p.event;
    let mut out = WatchEvent {
        resume_token: e.token.to_hex(),
        commit_hlc: e.hlc,
        object: e.table.clone(),
        ..WatchEvent::default()
    };
    let rec = records.get(&inherit::key_id(&e.table, &m.key));
    inherit::decide(mapper, e, m, rec, was_visible, full, &mut out).then_some(out)
}

/// Whether the event is one the stream watches.
fn wanted(spec: &WatchSpec, e: &sprig_feed::ChangeEvent) -> bool {
    e.db_name.eq_ignore_ascii_case(&spec.database)
        && !e.table.starts_with("__sprig")
        && !e.table.starts_with("_sprig")
        && (spec.objects.is_empty()
            || spec
                .objects
                .iter()
                .any(|o| o.eq_ignore_ascii_case(&e.table)))
}

/// The stream's own feed as the loop reads it: in a task of its own.
/// `TenantTail::next` isn't cancel-safe, and the batch window, the
/// heartbeat and the parent tenants' feeds race it below.
pub(super) type OwnFeed = sprig_feed::pump::Pump<FeedItem>;

fn own_feed(tail: TenantTail) -> OwnFeed {
    sprig_feed::pump::Pump::start(tail, OwnFeed::AHEAD, "change stream")
}

/// What the stream's loop does next.
#[derive(Debug)]
enum Batch {
    /// The client is gone.
    Closed,
    /// Nothing until the heartbeat.
    Heartbeat,
    /// Items, `(own feed, item)`: a parent tenant's item doesn't move the
    /// token.
    Items(Vec<(bool, FeedItem)>),
}

/// A batch: the first item (or a heartbeat at `until`), then what follows
/// within 20 ms, up to 256 items. The timers cancel only channel reads.
async fn gather(
    tail: &mut OwnFeed,
    above: &mut Option<mpsc::Receiver<Result<FeedItem>>>,
    until: tokio::time::Instant,
    tx: &mpsc::Sender<Result<WatchEvent>>,
) -> Result<Batch> {
    let mut items: Vec<(bool, FeedItem)> = Vec::new();
    tokio::select! {
        () = tx.closed() => return Ok(Batch::Closed),
        r = tokio::time::timeout_at(until, inherit::next(tail, above)) => match r {
            Ok((own, i)) => items.push((own, i?)),
            Err(_) => return Ok(Batch::Heartbeat),
        },
    }
    let more_until = tokio::time::Instant::now() + Duration::from_millis(20);
    while items.len() < DEPTH {
        match tokio::time::timeout_at(more_until, inherit::next(tail, above)).await {
            Ok((own, i)) => items.push((own, i?)),
            Err(_) => break,
        }
    }
    Ok(Batch::Items(items))
}

#[allow(clippy::too_many_lines)] // the loop of the module docs
async fn run(
    core: &Core,
    caller: &Caller,
    spec: &WatchSpec,
    tails: (TenantTail, Option<mpsc::Receiver<Result<FeedItem>>>),
    first: String,
    heartbeat: Duration,
    tx: &mpsc::Sender<Result<WatchEvent>>,
) -> Result<()> {
    let (tail, mut above) = tails;
    let mut tail = own_feed(tail);
    let mut last = first;
    let mut quiet = tokio::time::Instant::now();
    // What the stream last knew of inherited records' visibility.
    let mut known = inherit::Seen::default();
    // Changes waiting for a copy's first seed to end.
    let mut held: Vec<(Box<sprig_feed::ChangeEvent>, inherit::Mapped)> = Vec::new();
    loop {
        let mut until = quiet + heartbeat;
        if !held.is_empty() {
            until = until.min(tokio::time::Instant::now() + Duration::from_millis(250));
        }
        let items = match gather(&mut tail, &mut above, until, tx).await? {
            Batch::Closed => return Ok(()),
            Batch::Heartbeat
                if !held.is_empty() && tokio::time::Instant::now() < quiet + heartbeat =>
            {
                Vec::new()
            }
            Batch::Heartbeat => {
                let hb = WatchEvent {
                    resume_token: last.clone(),
                    op: "heartbeat".into(),
                    ..WatchEvent::default()
                };
                if !deliver(tx, hb) {
                    return Ok(());
                }
                quiet = tokio::time::Instant::now();
                continue;
            }
            Batch::Items(items) => items,
        };
        // Every event needs WATCH on its table too.
        let mut req = ImagesRequest {
            watch: true,
            ..ImagesRequest::default()
        };
        let mut tables: HashMap<String, usize> = HashMap::new();
        let mut pending: Vec<Pending> = Vec::new();
        // Inheritable objects' events become the subscriber's space's.
        let mapper =
            if !held.is_empty() || items.iter().any(|(_, i)| matches!(i, FeedItem::Event(_))) {
                inherit::Mapper::load(core, caller).await
            } else {
                None
            };
        // What was held first: it came before this batch.
        let overflow = held.len().saturating_sub(HOLD_MAX);
        if overflow > 0 {
            tracing::warn!(
                held = held.len(),
                "a change stream held too many changes for a copy's first seed; the oldest are \
                 decided by what the view reads now"
            );
        }
        for (i, (e, mut m)) in std::mem::take(&mut held).into_iter().enumerate() {
            if i < overflow {
                m.origin = inherit::Origin::Unknown;
            }
            add_pending(&mut req, &mut tables, &mut pending, e, Some(m));
        }
        for (own, it) in items {
            match it {
                FeedItem::Event(mut e) => {
                    if own {
                        last = e.token.to_hex();
                        // A stream that starts at a time reads from a
                        // little before it.
                        if e.hlc < spec.start_at_hlc {
                            continue;
                        }
                    } else {
                        // A parent tenant's change: resumable as this
                        // tenant's position.
                        if let Ok(t) = ResumeToken::from_hex(&last) {
                            e.token = t;
                        }
                    }
                    let mut inherited = None;
                    if !own && mapper.is_none() {
                        continue;
                    }
                    if let Some(m) = &mapper {
                        match m.classify(&mut e, own) {
                            inherit::Class::Plain => {}
                            inherit::Class::Drop => continue,
                            inherit::Class::Inherit(x) => inherited = Some(x),
                        }
                    }
                    if !wanted(spec, &e) {
                        continue;
                    }
                    add_pending(&mut req, &mut tables, &mut pending, e, inherited);
                }
                FeedItem::TxnEnd { token } | FeedItem::Progress { token } => {
                    if own {
                        last = token.to_hex();
                    }
                }
            }
        }
        // Changes of a tenant edge's source or copy: the copies' handovers
        // decide which side sends each, read now that the batch is here.
        if let (Some(m), Some(svc)) = (&mapper, core.engine.tenants.as_ref()) {
            let mut edges: HashMap<String, Vec<Option<Handover>>> = HashMap::new();
            let mut keep = Vec::with_capacity(pending.len());
            for mut p in std::mem::take(&mut pending) {
                let Some(mp) = &p.mapped else {
                    keep.push(p);
                    continue;
                };
                if mp.origin == inherit::Origin::Inside {
                    keep.push(p);
                    continue;
                }
                let t = p.event.table.to_lowercase();
                if !edges.contains_key(&t) {
                    let h = m.handovers(svc, &spec.database, &p.event.table).await;
                    edges.insert(t.clone(), h);
                }
                match m.verdict(mp, &edges[&t]) {
                    Some(Verdict::Drop) => {}
                    Some(Verdict::Hold) => {
                        if let Some(mp) = p.mapped.take() {
                            held.push((p.event, mp));
                        }
                    }
                    Some(Verdict::Count) => {
                        p.counted = true;
                        keep.push(p);
                    }
                    Some(Verdict::Unknown) | None => keep.push(p),
                }
            }
            pending = keep;
        }
        if pending.is_empty() {
            continue;
        }
        let seen = check(core, caller, &req).await?;
        // The merged records, read now in the subscriber's space.
        let keys: Vec<(String, serde_json::Map<String, Value>)> = pending
            .iter()
            .filter(|p| {
                p.mapped.is_some()
                    && p.probe
                        .is_some_and(|i| seen[p.table].get(i).copied().unwrap_or(false))
            })
            .filter_map(|p| Some((p.event.table.clone(), p.mapped.as_ref()?.key.clone())))
            .collect();
        let records = if keys.is_empty() {
            HashMap::new()
        } else {
            inherit::read(core, caller, &spec.database, &keys).await?
        };
        // Records gone from the subscriber's view whose key the stream
        // doesn't know: were they visible before the change? Every other
        // event: does the subscriber's view read the changed row now? A
        // probe per event (by its index in `pending`, and whether it asks
        // only that).
        let readable = |p: &Pending| {
            p.probe
                .is_some_and(|i| seen[p.table].get(i).copied().unwrap_or(false))
        };
        if let Some(m) = &mapper {
            known.at(m.version());
        }
        let mut probes = crate::exec::inherit_probe::ProbeRequest {
            db: spec.database.clone(),
            probes: Vec::new(),
        };
        let mut probe_of: HashMap<usize, (usize, bool)> = HashMap::new();
        // A key's later changes in this batch go by what its earlier one
        // left in `known`: each probe puts back only its own change's row,
        // so a second probe of the key would see the first change undone.
        let mut batch_keys: std::collections::HashSet<String> = std::collections::HashSet::new();
        for (j, p) in pending.iter().enumerate() {
            let Some(m) = &p.mapped else { continue };
            if !readable(p) {
                continue;
            }
            let id = inherit::key_id(&p.event.table, &m.key);
            let again = !batch_keys.insert(id.clone());
            let mut item = inherit::probe_item(&p.event, m);
            item.reads_only = again || records.contains_key(&id) || known.get(&id).is_some();
            item.counted = p.counted;
            probe_of.insert(j, (probes.probes.len(), item.reads_only));
            probes.probes.push(item);
        }
        let before = if probes.probes.is_empty() {
            Vec::new()
        } else {
            match inherit::probe(core, caller, &probes).await {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(error = %e, "a change stream's visibility probes failed");
                    vec![Some(false); probes.probes.len()]
                }
            }
        };
        let mut sent = 0u64;
        for (j, p) in pending.iter().enumerate() {
            let ev = match (&p.mapped, &mapper) {
                (Some(m), Some(mapper)) if readable(p) => {
                    let id = inherit::key_id(&p.event.table, &m.key);
                    let now = records.contains_key(&id);
                    // A change the subscriber's view doesn't read sends
                    // nothing and leaves the key as it was (the change it
                    // reads comes as its own event); else known, else
                    // probed, else (present now) unknown.
                    let asked = probe_of
                        .get(&j)
                        .map(|(i, only)| (before.get(*i).copied().unwrap_or(Some(false)), *only));
                    let was = match asked {
                        Some((None, _)) => None,
                        Some((Some(v), false)) => Some(Some(v)),
                        _ => Some(known.get(&id)),
                    };
                    match was {
                        Some(was) => {
                            known.set(id, now);
                            mapped_event(p, m, mapper, &records, spec.full_document, was)
                        }
                        None => None,
                    }
                }
                (Some(_), Some(_)) => None,
                _ => shown(p, &seen, spec.full_document),
            };
            if let Some(ev) = ev {
                if !deliver(tx, ev) {
                    return Ok(());
                }
                sent += 1;
                quiet = tokio::time::Instant::now();
            }
        }
        metrics::counter!("sprig_api_change_events_sent_total").increment(sent);
    }
}

/// The REST request's spec: path variable `database`, query `objects`
/// (comma-separated, repeatable), `start_after`, `start_at_hlc`,
/// `full_document`; `Last-Event-ID` (SSE's resume) when no `start_after`.
#[must_use]
pub fn spec_of(database: &str, query: Option<&str>, last_event_id: Option<&str>) -> WatchSpec {
    let mut s = WatchSpec {
        database: database.to_owned(),
        ..WatchSpec::default()
    };
    for pair in query.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let v = percent_decode(v);
        match k {
            "objects" => s
                .objects
                .extend(v.split(',').filter(|x| !x.is_empty()).map(str::to_owned)),
            "start_after" => s.start_after = v,
            "start_at_hlc" => s.start_at_hlc = v.parse().unwrap_or(0),
            "full_document" => s.full_document = v == "true" || v == "1",
            _ => {}
        }
    }
    if s.start_after.is_empty()
        && let Some(id) = last_event_id
    {
        id.trim().clone_into(&mut s.start_after);
    }
    s
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < b.len() => match u8::from_str_radix(&s[i + 1..i + 3], 16) {
                Ok(x) => {
                    out.push(x);
                    i += 2;
                }
                Err(_) => out.push(b'%'),
            },
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hdr(req: &hyper::Request<hyper::body::Incoming>, name: &str) -> Option<String> {
    req.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}

/// `GET /v1/databases/{database}/changes` (see the module docs).
///
/// # Errors
/// [`open`]'s; 39791 for a WebSocket upgrade over HTTP/2.
pub async fn rest(
    core: &Arc<Core>,
    info: &super::ConnInfo,
    database: &str,
    mut req: hyper::Request<hyper::body::Incoming>,
) -> Result<hyper::Response<tonic::body::Body>> {
    use futures::StreamExt as _;
    use http_body_util::StreamBody;
    use hyper::body::Frame;
    use hyper::header::{self, HeaderValue};
    let caller = core
        .caller(
            info,
            hdr(&req, "authorization"),
            hdr(&req, super::rest::TENANT_HEADER),
            hdr(&req, "host"),
        )
        .await?;
    let mut spec = spec_of(
        database,
        req.uri().query(),
        hdr(&req, "last-event-id").as_deref(),
    );
    spec.space = hdr(&req, "sprig-space").filter(|s| !s.is_empty());
    let ws = hdr(&req, "upgrade").is_some_and(|u| u.eq_ignore_ascii_case("websocket"));
    let sse = hdr(&req, "accept").is_some_and(|a| a.contains("text/event-stream"));
    if ws && req.version() != hyper::Version::HTTP_11 {
        return Err(SprigError::new(
            SprigCode::TransportUnsupported,
            "ER_SPRIG_TRANSPORT_UNSUPPORTED: WebSocket change streams need HTTP/1.1",
        ));
    }
    let key = if ws {
        Some(hdr(&req, "sec-websocket-key").ok_or_else(|| {
            SprigError::new(
                SprigCode::AdminRequestInvalid,
                "a WebSocket upgrade without Sec-WebSocket-Key",
            )
        })?)
    } else {
        None
    };
    let rx = open(core, caller, spec).await?;
    if let Some(key) = key {
        let on = hyper::upgrade::on(&mut req);
        tokio::spawn(async move {
            match on.await {
                Ok(up) => ws_serve(hyper_util::rt::TokioIo::new(up), rx).await,
                Err(e) => tracing::debug!(error = %e, "WebSocket upgrade failed"),
            }
        });
        let mut r = hyper::Response::new(tonic::body::Body::empty());
        *r.status_mut() = hyper::StatusCode::SWITCHING_PROTOCOLS;
        let h = r.headers_mut();
        h.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        h.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
        if let Ok(v) = HeaderValue::from_str(&ws_accept(&key)) {
            h.insert("sec-websocket-accept", v);
        }
        return Ok(r);
    }
    let stream = futures::stream::unfold(Some(rx), move |rx| async move {
        let mut rx = rx?;
        let item = rx.recv().await?;
        let (bytes, next) = match item {
            Ok(ev) if sse => (sse_frame(&ev), Some(rx)),
            Ok(ev) => {
                let mut b = ev.json().to_string().into_bytes();
                b.push(b'\n');
                (Bytes::from(b), Some(rx))
            }
            Err(e) => {
                let (_, body) = sprig_api::status::to_rest(&e);
                let j = json!({ "error": body }).to_string();
                let b = if sse {
                    Bytes::from(format!("event: error\ndata: {j}\n\n"))
                } else {
                    Bytes::from(format!("{j}\n"))
                };
                (b, None)
            }
        };
        Some((Ok::<_, std::convert::Infallible>(Frame::data(bytes)), next))
    })
    .boxed();
    let mut r = hyper::Response::new(tonic::body::Body::new(StreamBody::new(stream)));
    let h = r.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(if sse {
            "text/event-stream"
        } else {
            "application/x-ndjson"
        }),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    Ok(r)
}

/// An SSE frame of `ev`.
#[must_use]
pub fn sse_frame(ev: &WatchEvent) -> Bytes {
    Bytes::from(format!(
        "id: {}\nevent: {}\ndata: {}\n\n",
        ev.resume_token,
        ev.op,
        ev.json()
    ))
}

// ---------------------------------------------------------------------
// WebSocket (RFC 6455), server side, text frames out; the client's frames
// are read for close and ping only.

/// `Sec-WebSocket-Accept` for `key`.
#[must_use]
pub fn ws_accept(key: &str) -> String {
    use base64::Engine as _;
    use sha1::Digest as _;
    let mut h = sha1::Sha1::new();
    h.update(key.trim().as_bytes());
    h.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    base64::engine::general_purpose::STANDARD.encode(h.finalize())
}

/// A server frame (unmasked) of `opcode` with `payload`.
#[must_use]
pub fn ws_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut f = vec![0x80 | opcode];
    let n = payload.len();
    if n < 126 {
        f.push(u8::try_from(n).unwrap_or(0));
    } else if let Ok(n16) = u16::try_from(n) {
        f.push(126);
        f.extend_from_slice(&n16.to_be_bytes());
    } else {
        f.push(127);
        f.extend_from_slice(&(n as u64).to_be_bytes());
    }
    f.extend_from_slice(payload);
    f
}

/// Serves an upgraded WebSocket: events as text frames until the client
/// closes or the stream ends (an error is a text frame `{"error": ...}`,
/// then a close frame).
pub async fn ws_serve<IO>(io: IO, mut rx: mpsc::Receiver<Result<WatchEvent>>)
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut r, mut w) = tokio::io::split(io);
    let (ctl_tx, mut ctl_rx) = mpsc::channel::<Vec<u8>>(8);
    // Reader: pings get pongs; a close (or the end) stops the stream.
    let reader = tokio::spawn(async move {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            match r.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
            while let Some((op, payload, used)) = ws_parse(&buf) {
                buf.drain(..used);
                match op {
                    0x8 => {
                        let _ = ctl_tx.send(ws_frame(0x8, &payload)).await;
                        return;
                    }
                    0x9 => {
                        let _ = ctl_tx.send(ws_frame(0xA, &payload)).await;
                    }
                    _ => {}
                }
            }
        }
    });
    loop {
        tokio::select! {
            c = ctl_rx.recv() => match c {
                Some(f) => {
                    let close = f.first() == Some(&0x88);
                    if w.write_all(&f).await.is_err() || close {
                        break;
                    }
                }
                None => break,
            },
            ev = rx.recv() => match ev {
                Some(Ok(e)) => {
                    let f = ws_frame(0x1, e.json().to_string().as_bytes());
                    if w.write_all(&f).await.is_err() {
                        break;
                    }
                }
                Some(Err(e)) => {
                    let (_, body) = sprig_api::status::to_rest(&e);
                    let t = json!({ "error": body }).to_string();
                    let _ = w.write_all(&ws_frame(0x1, t.as_bytes())).await;
                    let _ = w.write_all(&ws_frame(0x8, &1011u16.to_be_bytes())).await;
                    break;
                }
                None => {
                    let _ = w.write_all(&ws_frame(0x8, &1000u16.to_be_bytes())).await;
                    break;
                }
            },
        }
    }
    let _ = w.flush().await;
    reader.abort();
}

/// One client frame of `buf`: (opcode, unmasked payload, bytes used).
fn ws_parse(buf: &[u8]) -> Option<(u8, Vec<u8>, usize)> {
    if buf.len() < 2 {
        return None;
    }
    let op = buf[0] & 0x0F;
    let masked = buf[1] & 0x80 != 0;
    let mut n = usize::from(buf[1] & 0x7F);
    let mut at = 2;
    if n == 126 {
        n = usize::from(u16::from_be_bytes([*buf.get(2)?, *buf.get(3)?]));
        at = 4;
    } else if n == 127 {
        let mut b = [0u8; 8];
        b.copy_from_slice(buf.get(2..10)?);
        n = usize::try_from(u64::from_be_bytes(b)).ok()?;
        at = 10;
    }
    let mask = if masked {
        let m = [
            *buf.get(at)?,
            *buf.get(at + 1)?,
            *buf.get(at + 2)?,
            *buf.get(at + 3)?,
        ];
        at += 4;
        Some(m)
    } else {
        None
    };
    let body = buf.get(at..at + n)?;
    let payload = match mask {
        Some(m) => body.iter().enumerate().map(|(i, b)| b ^ m[i % 4]).collect(),
        None => body.to_vec(),
    };
    Some((op, payload, at + n))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression: the 20 ms batch window, a short heartbeat and a
    /// parent tenant's items all fire while the own tail waits on a new
    /// table's catalog lookup (30 ms here). Every change of the own feed
    /// must still come once, in order.
    #[tokio::test(start_paused = true)]
    async fn batch_windows_heartbeats_and_parent_items_never_drop_a_change() {
        use sprig_feed::testing::{SlowFeed, keys_once};
        let feed = SlowFeed::new(30, Duration::from_millis(30));
        let mut tail = own_feed(feed.tail().await);
        // A parent tenant's feed: an item every 7 ms.
        let (ptx, prx) = mpsc::channel(4);
        let tick = tokio::spawn(async move {
            let token = sprig_feed::testing::token(0);
            loop {
                tokio::time::sleep(Duration::from_millis(7)).await;
                if ptx
                    .send(Ok(FeedItem::Progress {
                        token: token.clone(),
                    }))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });
        let mut above = Some(prx);
        let (tx, _rx) = mpsc::channel(16);
        let mut own = Vec::new();
        let (mut heartbeats, mut parents) = (0, 0);
        let end = tokio::time::Instant::now() + Duration::from_secs(30);
        while tokio::time::Instant::now() < end && keys_once(&own).len() < 30 {
            let until = tokio::time::Instant::now() + Duration::from_millis(25);
            match gather(&mut tail, &mut above, until, &tx).await.unwrap() {
                Batch::Closed => unreachable!(),
                Batch::Heartbeat => heartbeats += 1,
                Batch::Items(items) => {
                    for (mine, i) in items {
                        if mine {
                            own.push(i);
                        } else {
                            parents += 1;
                        }
                    }
                }
            }
        }
        tick.abort();
        assert!(parents > 0);
        let _ = heartbeats;
        assert_eq!(keys_once(&own), (1..=30).collect::<Vec<_>>());
    }

    #[test]
    fn rest_specs() {
        let s = spec_of(
            "shop",
            Some("objects=docs,notes&objects=x&full_document=true&start_after=ab%20"),
            Some("cd"),
        );
        assert_eq!(s.objects, vec!["docs", "notes", "x"]);
        assert!(s.full_document);
        assert_eq!(s.start_after, "ab ");
        let s = spec_of("shop", None, Some("cd"));
        assert_eq!(s.start_after, "cd");
    }

    #[test]
    fn websocket_frames() {
        // RFC 6455's example.
        assert_eq!(
            ws_accept("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
        let f = ws_frame(0x1, b"hi");
        assert_eq!(f, vec![0x81, 2, b'h', b'i']);
        assert_eq!(ws_frame(0x1, &[0u8; 300])[1], 126);
        // A masked client close frame.
        let m = [1u8, 2, 3, 4];
        let payload = [0x03u8, 0xE8];
        let mut c = vec![0x88, 0x80 | 2];
        c.extend_from_slice(&m);
        c.extend(payload.iter().enumerate().map(|(i, b)| b ^ m[i % 4]));
        assert_eq!(ws_parse(&c), Some((0x8, payload.to_vec(), 8)));
        assert_eq!(ws_parse(&c[..5]), None);
    }

    #[test]
    fn sse() {
        let e = WatchEvent {
            resume_token: "t1".into(),
            op: "insert".into(),
            object: "docs".into(),
            ..WatchEvent::default()
        };
        let f = String::from_utf8(sse_frame(&e).to_vec()).unwrap_or_default();
        assert!(f.starts_with("id: t1\nevent: insert\ndata: {"), "{f}");
        assert!(f.ends_with("}\n\n"));
    }
}
