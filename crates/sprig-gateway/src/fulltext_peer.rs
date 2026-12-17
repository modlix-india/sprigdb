//! Full-text searches of shards this node holds no copy of (SE1655,
//! SE2251), through `sprig.internal.v1.FullTextPeer` on the peer listener.
//!
//! ```text
//! MATCH on a split table (the statement's node, engine::fulltext)
//!     shards held here: their own indexes, after a read barrier
//!     a shard held elsewhere: FullTextPeer.Stats to the node leading it
//!     the statistics summed; each shard's rows ranked with them:
//!     here, or FullTextPeer.Rank there (which answers its statistics again)
//! FullTextPeer (the shard's leader, mutual TLS)
//!     answers only while it holds a copy of the shard and the shard is one
//!     of the table's (else `moved`: the caller places the search again);
//!     the shard's index is made there when missing, built from its rows
//! ```
//!
//! A call that fails, or a leader not known yet, is tried again for up to
//! [`ASK_WAIT`]; `moved` goes back to the search, which reads the table's
//! map again.

use std::sync::OnceLock;
use std::time::Duration;

use sprig_api::proto::internal::full_text_peer_client::FullTextPeerClient;
use sprig_api::proto::internal::full_text_peer_server::{FullTextPeer, FullTextPeerServer};
use sprig_api::proto::internal::{
    FullTextHit, FullTextRankReply, FullTextShardRequest, FullTextStats, FullTextStatsReply,
    FullTextTerm,
};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::UnitId;
use sprig_search::ftindex::Hit;
use sprig_search::innodb::Stats;
use tokio::time::Instant;

use crate::engine::fulltext::{self, FtDef, RemoteShards, ShardAsk};
use crate::node_engine::{self, UnitLeader};

/// How long a shard's search keeps looking for the shard's leader and
/// asking it (an election's time, with margin).
const ASK_WAIT: Duration = Duration::from_secs(10);
/// The pause before asking again.
const ASK_PAUSE: Duration = Duration::from_millis(100);
/// How long one call may take (a shard's index built from its rows first).
const CALL_WAIT: Duration = Duration::from_secs(90);

/// Test clusters only (with `SPRIGDB_ENGINE_INSECURE_CLUSTER=true`):
/// `led` searches every shard this node doesn't lead through the peer
/// call, even where it holds a copy, so a three-node live test covers the
/// remote path.
pub const TEST_REMOTE_VAR: &str = "SPRIGDB_TEST_FULLTEXT_REMOTE";

fn test_remote() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        let on = std::env::var(TEST_REMOTE_VAR).is_ok_and(|v| v.trim() == "led");
        let insecure = std::env::var(node_engine::INSECURE_CLUSTER_VAR)
            .is_ok_and(|v| v.trim().eq_ignore_ascii_case("true"));
        if on && !insecure {
            tracing::warn!(
                "{TEST_REMOTE_VAR} ignored: test clusters only ({}=true)",
                node_engine::INSECURE_CLUSTER_VAR
            );
        }
        on && insecure
    })
}

// ----------------------------------------------------------------------
// Protobuf forms.
// ----------------------------------------------------------------------

/// Statistics as protobuf.
pub(crate) fn stats_pb(s: &Stats) -> FullTextStats {
    FullTextStats {
        rows: s.n,
        terms: s
            .terms
            .iter()
            .map(|((term, prefix), (live, raw))| FullTextTerm {
                term: term.clone(),
                prefix: *prefix,
                live: u64::try_from(*live).unwrap_or(u64::MAX),
                raw: u64::try_from(*raw).unwrap_or(u64::MAX),
            })
            .collect(),
    }
}

/// Protobuf statistics read back.
pub(crate) fn stats_of(p: &FullTextStats) -> Stats {
    let count = |v: u64| usize::try_from(v).unwrap_or(usize::MAX);
    Stats {
        n: p.rows,
        terms: p
            .terms
            .iter()
            .map(|t| ((t.term.clone(), t.prefix), (count(t.live), count(t.raw))))
            .collect(),
    }
}

fn hit_pb(h: Hit) -> FullTextHit {
    FullTextHit {
        key: h.key,
        pk: h.pk,
        score: h.score,
        seq: h.seq,
    }
}

fn hit_of(h: FullTextHit) -> Hit {
    Hit {
        key: h.key,
        pk: h.pk,
        score: h.score,
        seq: h.seq,
    }
}

/// A shard's search as a request (`rank`: the second phase's statistics and
/// page).
pub(crate) fn request_pb(
    ask: &ShardAsk,
    rank: Option<(&Stats, Option<usize>)>,
) -> Result<FullTextShardRequest> {
    let def_json = serde_json::to_string(&ask.def)
        .map_err(|e| SprigError::internal(format!("full-text index definition: {e}")))?;
    let (global, top) = match rank {
        Some((g, top)) => (Some(stats_pb(g)), top),
        None => (None, None),
    };
    Ok(FullTextShardRequest {
        def_json,
        layout: ask.layout.clone(),
        query: ask.query.clone(),
        boolean: ask.boolean,
        global,
        has_top: top.is_some(),
        top: top.map_or(0, |n| u64::try_from(n).unwrap_or(u64::MAX)),
    })
}

/// A request read back: the search, and the second phase's statistics and
/// page.
pub(crate) fn request_of(
    r: &FullTextShardRequest,
) -> Result<(ShardAsk, Option<Stats>, Option<usize>)> {
    let def: FtDef = serde_json::from_str(&r.def_json)
        .map_err(|e| SprigError::internal(format!("full-text index definition: {e}")))?;
    let ask = ShardAsk {
        def,
        layout: r.layout.clone(),
        query: r.query.clone(),
        boolean: r.boolean,
    };
    let top = r
        .has_top
        .then(|| usize::try_from(r.top).unwrap_or(usize::MAX));
    Ok((ask, r.global.as_ref().map(stats_of), top))
}

/// The refusal a reply carries.
fn refusal(code: u32, message: &str, retryable: bool) -> SprigError {
    let mut e = u16::try_from(code)
        .ok()
        .and_then(SprigCode::from_number)
        .map_or_else(
            || SprigError::internal(message.to_owned()),
            |c| SprigError::new(c, message.to_owned()),
        );
    e.retryable = retryable;
    e
}

/// The number a reply carries for `e`.
fn number_of(e: &SprigError) -> u32 {
    e.code().map_or(u32::from(e.protocol().mysql_errno), |c| {
        u32::from(c.number())
    })
}

fn moved_error() -> SprigError {
    SprigError::new(
        SprigCode::ShardMoved,
        "a full-text search's shard moved or isn't held where it was asked; placed again",
    )
}

// ----------------------------------------------------------------------
// The asking side.
// ----------------------------------------------------------------------

/// [`RemoteShards`] of the node: a shard held elsewhere is asked of the
/// node leading it.
#[derive(Debug, Default)]
pub struct NodeShards;

/// The runtime the calls run on (the search's thread may be a worker of
/// any runtime, or none, and waits off it).
fn runtime() -> Result<&'static tokio::runtime::Runtime> {
    static RT: OnceLock<Option<tokio::runtime::Runtime>> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("sprig-ft-peer")
            .enable_all()
            .build()
            .ok()
    })
    .as_ref()
    .ok_or_else(|| SprigError::internal("the full-text peer runtime could not start"))
}

/// Runs `fut` on [`runtime`] and waits for it on this thread.
fn wait<T: Send + 'static>(
    fut: impl std::future::Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let rt = runtime()?;
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    rt.spawn(async move {
        let _ = tx.send(fut.await);
    });
    rx.recv()
        .map_err(|_| SprigError::internal("a full-text shard search ended without an answer"))?
}

/// What one call answered.
pub(crate) enum Reply {
    Stats(FullTextStatsReply),
    Rank(FullTextRankReply),
}

/// One call to the node leading `unit`: `Ok(None)` when no leader is known
/// yet.
async fn call_once(unit: UnitId, req: &FullTextShardRequest, rank: bool) -> Result<Option<Reply>> {
    let node = match node_engine::unit_leader(unit.0) {
        UnitLeader::Node(n) => n,
        // Led here: this node holds a copy (only the test hook sends such
        // a shard here).
        UnitLeader::Here | UnitLeader::Any => return serve_here(req, rank).map(Some),
        UnitLeader::Unknown => return Ok(None),
    };
    let host = crate::forward::host().ok_or_else(|| {
        SprigError::new(
            SprigCode::ShardMoved,
            "this node can't reach a full-text shard's leader (no peer service); retry",
        )
    })?;
    let addr = crate::forward::peer_addr(host, node).await?;
    let ch = crate::forward::channel(host, &addr)?;
    let mut c = FullTextPeerClient::new(ch)
        .max_decoding_message_size(256 << 20)
        .max_encoding_message_size(64 << 20);
    let mut r = tonic::Request::new(req.clone());
    r.set_timeout(CALL_WAIT);
    let out = if rank {
        c.rank(r).await.map(|x| Reply::Rank(x.into_inner()))
    } else {
        c.stats(r).await.map(|x| Reply::Stats(x.into_inner()))
    };
    match out {
        Ok(x) => Ok(Some(x)),
        Err(s) => {
            crate::forward::forget_channel(&addr);
            Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "node {node} didn't answer a full-text shard search: {}",
                    s.message()
                ),
            ))
        }
    }
}

/// [`call_once`] until it answers or [`ASK_WAIT`] passes; a `moved` or
/// another refusal comes back as an error.
async fn call(unit: UnitId, req: FullTextShardRequest, rank: bool) -> Result<Reply> {
    let t0 = Instant::now();
    loop {
        let err = match call_once(unit, &req, rank).await {
            Ok(Some(r)) => {
                let (moved, code, message, retryable) = match &r {
                    Reply::Stats(x) => (x.moved, x.code, x.message.clone(), x.retryable),
                    Reply::Rank(x) => (x.moved, x.code, x.message.clone(), x.retryable),
                };
                if moved {
                    return Err(moved_error());
                }
                if code == 0 {
                    metrics::counter!("sprig_fulltext_remote_shard_searches_total").increment(1);
                    return Ok(r);
                }
                refusal(code, &message, retryable)
            }
            Ok(None) => SprigError::new(
                SprigCode::ShardMoved,
                format!("unit {}'s leader isn't known yet", unit.0),
            ),
            Err(e) => e,
        };
        if !err.retryable || t0.elapsed() >= ASK_WAIT {
            return Err(err);
        }
        tokio::time::sleep(ASK_PAUSE).await;
    }
}

impl RemoteShards for NodeShards {
    fn copy_here(&self, unit: UnitId) -> bool {
        // An engine that doesn't replicate holds every unit. A replica that
        // left the unit's configuration (moved off this node, not swept yet)
        // holds no copy: its state no longer follows the unit's commits.
        let held = node_engine::raft_node().is_none_or(|n| {
            let me = n.id();
            n.status(unit.0).is_some_and(|st| {
                st.applied > 0
                    && (st.voters.contains(&me)
                        || st.voters_outgoing.contains(&me)
                        || st.learners.contains(&me))
            })
        });
        if held && test_remote() {
            return matches!(
                node_engine::unit_leader(unit.0),
                UnitLeader::Here | UnitLeader::Any
            );
        }
        held
    }

    fn stats(&self, ask: &ShardAsk) -> Result<Stats> {
        let req = request_pb(ask, None)?;
        match wait(call(ask.def.unit(), req, false))? {
            Reply::Stats(r) => Ok(r.stats.as_ref().map(stats_of).unwrap_or_default()),
            Reply::Rank(_) => Err(SprigError::internal("full-text: a rank answer to stats")),
        }
    }

    fn rank(
        &self,
        ask: &ShardAsk,
        global: &Stats,
        top: Option<usize>,
    ) -> Result<(Vec<Hit>, Stats)> {
        let req = request_pb(ask, Some((global, top)))?;
        match wait(call(ask.def.unit(), req, true))? {
            Reply::Rank(r) => Ok((
                r.hits.into_iter().map(hit_of).collect(),
                r.stats.as_ref().map(stats_of).unwrap_or_default(),
            )),
            Reply::Stats(_) => Err(SprigError::internal("full-text: a stats answer to rank")),
        }
    }
}

// ----------------------------------------------------------------------
// The serving side.
// ----------------------------------------------------------------------

/// A request served by this node's full-text manager.
fn serve_here(req: &FullTextShardRequest, rank: bool) -> Result<Reply> {
    let m = fulltext::manager()
        .ok_or_else(|| SprigError::internal("this node's full-text indexes didn't start"))?;
    Ok(serve_with(m, req, rank))
}

/// A request served by `m` (also the tests' loop back): failures are in the
/// reply.
pub(crate) fn serve_with(m: &fulltext::Manager, req: &FullTextShardRequest, rank: bool) -> Reply {
    let answer = request_of(req).and_then(|(ask, global, top)| {
        if rank {
            let g = global.unwrap_or_default();
            m.serve_rank(&ask, &g, top).map(|(h, s)| (Some(h), s))
        } else {
            m.serve_stats(&ask).map(|s| (None, s))
        }
    });
    match answer {
        Ok((Some(hits), st)) => Reply::Rank(FullTextRankReply {
            hits: hits.into_iter().map(hit_pb).collect(),
            stats: Some(stats_pb(&st)),
            ..FullTextRankReply::default()
        }),
        Ok((None, st)) => Reply::Stats(FullTextStatsReply {
            stats: Some(stats_pb(&st)),
            ..FullTextStatsReply::default()
        }),
        Err(e) => {
            let moved = e.code() == Some(SprigCode::ShardMoved);
            let (code, message, retryable) = if moved {
                (0, String::new(), false)
            } else {
                (number_of(&e).max(1), e.message.clone(), e.retryable)
            };
            if rank {
                Reply::Rank(FullTextRankReply {
                    moved,
                    code,
                    message,
                    retryable,
                    ..FullTextRankReply::default()
                })
            } else {
                Reply::Stats(FullTextStatsReply {
                    moved,
                    code,
                    message,
                    retryable,
                    ..FullTextStatsReply::default()
                })
            }
        }
    }
}

/// The service on the peer listener.
#[derive(Debug, Default)]
pub struct FullTextPeerService;

impl FullTextPeerService {
    /// The tonic server for the peer listener.
    #[must_use]
    pub fn server() -> FullTextPeerServer<Self> {
        FullTextPeerServer::new(Self)
            .max_decoding_message_size(64 << 20)
            .max_encoding_message_size(256 << 20)
    }
}

/// Serves on a blocking thread (the index may be built, and its reads
/// wait for the shard's commits).
async fn serve_blocking(req: FullTextShardRequest, rank: bool) -> Result<Reply> {
    tokio::task::spawn_blocking(move || serve_here(&req, rank))
        .await
        .map_err(|e| SprigError::internal(format!("full-text shard search: {e}")))?
}

fn status(e: &SprigError) -> tonic::Status {
    tonic::Status::internal(e.message.clone())
}

#[async_trait::async_trait]
impl FullTextPeer for FullTextPeerService {
    async fn stats(
        &self,
        request: tonic::Request<FullTextShardRequest>,
    ) -> std::result::Result<tonic::Response<FullTextStatsReply>, tonic::Status> {
        match serve_blocking(request.into_inner(), false).await {
            Ok(Reply::Stats(r)) => Ok(tonic::Response::new(r)),
            Ok(Reply::Rank(_)) => Err(tonic::Status::internal("a rank answer to stats")),
            Err(e) => Err(status(&e)),
        }
    }

    async fn rank(
        &self,
        request: tonic::Request<FullTextShardRequest>,
    ) -> std::result::Result<tonic::Response<FullTextRankReply>, tonic::Status> {
        match serve_blocking(request.into_inner(), true).await {
            Ok(Reply::Rank(r)) => Ok(tonic::Response::new(r)),
            Ok(Reply::Stats(_)) => Err(tonic::Status::internal("a stats answer to rank")),
            Err(e) => Err(status(&e)),
        }
    }
}

/// A [`RemoteShards`] that answers every shard through `m`'s serving side
/// and the protobuf forms, as a peer would (tests).
#[cfg(test)]
pub(crate) struct LoopBack {
    pub m: std::sync::Weak<fulltext::Manager>,
    /// Calls answered.
    pub calls: std::sync::atomic::AtomicU64,
    /// Calls being served: while any is, the serving side holds every
    /// shard, the asking side none.
    pub serving: std::sync::atomic::AtomicU64,
    /// How long each call takes at least (a network's round trip).
    pub pause: Duration,
    /// The most calls served at once.
    pub most: std::sync::atomic::AtomicU64,
}

#[cfg(test)]
impl LoopBack {
    /// A loop back for `m`, its calls taking at least `pause`.
    pub(crate) fn new(m: &std::sync::Arc<fulltext::Manager>, pause: Duration) -> Self {
        Self {
            m: std::sync::Arc::downgrade(m),
            calls: std::sync::atomic::AtomicU64::new(0),
            serving: std::sync::atomic::AtomicU64::new(0),
            pause,
            most: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn serve(&self, m: &fulltext::Manager, req: &FullTextShardRequest, rank: bool) -> Reply {
        use std::sync::atomic::Ordering::SeqCst;
        self.calls.fetch_add(1, SeqCst);
        let now = self.serving.fetch_add(1, SeqCst) + 1;
        self.most.fetch_max(now, SeqCst);
        std::thread::sleep(self.pause);
        let r = serve_with(m, req, rank);
        self.serving.fetch_sub(1, SeqCst);
        r
    }
}

#[cfg(test)]
impl RemoteShards for LoopBack {
    fn copy_here(&self, unit: UnitId) -> bool {
        sprig_engine::shards::shard_of_unit(unit).is_none()
            || self.serving.load(std::sync::atomic::Ordering::SeqCst) > 0
    }

    fn stats(&self, ask: &ShardAsk) -> Result<Stats> {
        let m = self
            .m
            .upgrade()
            .ok_or_else(|| SprigError::internal("gone"))?;
        let req = request_pb(ask, None)?;
        let bytes = prost::Message::encode_to_vec(&req);
        let req: FullTextShardRequest = prost::Message::decode(bytes.as_slice())
            .map_err(|e| SprigError::internal(e.to_string()))?;
        match self.serve(&m, &req, false) {
            Reply::Stats(r) => {
                let r: FullTextStatsReply =
                    prost::Message::decode(prost::Message::encode_to_vec(&r).as_slice())
                        .map_err(|e| SprigError::internal(e.to_string()))?;
                if r.moved {
                    return Err(moved_error());
                }
                if r.code != 0 {
                    return Err(refusal(r.code, &r.message, r.retryable));
                }
                Ok(r.stats.as_ref().map(stats_of).unwrap_or_default())
            }
            Reply::Rank(_) => Err(SprigError::internal("rank answer")),
        }
    }

    fn rank(
        &self,
        ask: &ShardAsk,
        global: &Stats,
        top: Option<usize>,
    ) -> Result<(Vec<Hit>, Stats)> {
        let m = self
            .m
            .upgrade()
            .ok_or_else(|| SprigError::internal("gone"))?;
        let req = request_pb(ask, Some((global, top)))?;
        let req: FullTextShardRequest =
            prost::Message::decode(prost::Message::encode_to_vec(&req).as_slice())
                .map_err(|e| SprigError::internal(e.to_string()))?;
        match self.serve(&m, &req, true) {
            Reply::Rank(r) => {
                let r: FullTextRankReply =
                    prost::Message::decode(prost::Message::encode_to_vec(&r).as_slice())
                        .map_err(|e| SprigError::internal(e.to_string()))?;
                if r.moved {
                    return Err(moved_error());
                }
                if r.code != 0 {
                    return Err(refusal(r.code, &r.message, r.retryable));
                }
                Ok((
                    r.hits.into_iter().map(hit_of).collect(),
                    r.stats.as_ref().map(stats_of).unwrap_or_default(),
                ))
            }
            Reply::Stats(_) => Err(SprigError::internal("stats answer")),
        }
    }
}
