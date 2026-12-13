//! SQL stream appends into partition groups another node leads (SE939,
//! SE981).
//!
//! A stream's partitions live in its tenant's partition groups, whose
//! leaders the leader preferrer spreads over the voters on purpose
//! ([`crate::node_engine::preferred_leader`]) so Kafka producers can write
//! to each partition's leader. A SQL publish picks its partitions by key
//! (or round robin) without regard to where their groups are led, so on a
//! cluster most of its batches belong to groups led elsewhere, which this
//! node's log refuses (39110).
//!
//! ```text
//! run / append_routed (the publishing node)
//!     each batch's group: led here (or by no one alone) -> proposed here;
//!     led by node n -> StreamPeer.Append to n, one call per node with all
//!     of its batches; leader unknown, or a 39110 back -> looked up again
//!     after a short wait, until ROUTE_WAIT
//! StreamPeer.Append (the leader, on the peer listener, mutual TLS)
//!     the stream is the tenant's, every partition is in it, this node
//!     leads every batch's group now (39110 otherwise, retryable); from
//!     another tenant: crate::exec::stream_peer_check (scope or consent,
//!     residency); then the same proposal and wait as a local append
//! StreamPeer.EnsureInstance (the member's unit leader, SE984)
//!     a member's instance of an inherited stream, needed by a FOR TENANT
//!     publish or a broadcast on a node that doesn't lead the member's
//!     unit: the definition resolved again in the member's chain, the
//!     instance made there; the caller waits until its copy shows it
//! ```
//!
//! A statement whose batches all land in groups led by one node is one log
//! entry there, all or nothing, as before. Batches in groups led by
//! different nodes are appended per node: an error can leave the batches
//! of the nodes that answered appended (each a whole batch, never part of
//! one).
//!
//! Every batch of a publish is a batch of an idempotent producer of this
//! node's (SE2280): [`RouterProducer`], one per statement at a time, from a
//! pool, with its sequences per partition. A batch sent again (after a
//! 39110, a refusal that says nothing was appended, a call that failed in
//! transport or a wait that timed out) is then the same batch: the
//! partition's leader answers a duplicate with its first base offset and
//! appends nothing. Before, plain publishes carried no producer, so a batch
//! appended under a refusal that said otherwise, or sent again by a client
//! after an error the statement answered once other nodes had appended
//! theirs, landed twice.
//!
//! Once some of a statement's batches are appended, the rest are sent
//! again after every retryable failure for up to [`FINISH_WAIT`], so the
//! statement answers OK with every batch in, or a retryable error with
//! none (a client's retry is then exactly once). Only a refusal that will
//! not change (or a minute without the rest's leaders) after some were
//! appended answers 39442 (not retryable), naming the partitions in and
//! out: streams are append-only, the appended batches stay (SE2280's
//! recorded limit).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use sprig_api::proto::internal::stream_peer_client::StreamPeerClient;
use sprig_api::proto::internal::stream_peer_server::{StreamPeer, StreamPeerServer};
use sprig_api::proto::internal::{
    StreamAppendBatch, StreamAppendReply, StreamAppendRequest, StreamEnsureInstanceReply,
    StreamEnsureInstanceRequest,
};
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_kafka::broker::data::ProducerBatch;
use sprig_streams::seg::Key;
use sprig_streams::seg::batch::wrap_seq;
use sprig_streams::seg::kafka::{EngineStreams, encode_records};
use sprig_streams::seg::sql::{self as ssql, Answer, Plan};
use tokio::time::Instant;

use crate::node_engine::{self, UnitLeader};
use crate::tenant::TenantServices;

/// How long a publish keeps looking for its groups' leaders (an election's
/// time, with margin).
const ROUTE_WAIT: Duration = Duration::from_secs(5);

/// How long a publish whose batches are partly appended keeps sending the
/// rest (idempotent batches only, SE2280): leader elections, a node's
/// restart, a call's apply wait.
const FINISH_WAIT: Duration = Duration::from_secs(60);

/// The pause before looking a moved or unknown leader up again.
const ROUTE_PAUSE: Duration = Duration::from_millis(100);

/// How long an append waits to be applied (as a local SQL publish does).
const APPLY_WAIT: Duration = Duration::from_secs(30);

/// The node's tenant services, for the receiver's cross-tenant check.
static SVC: OnceLock<Arc<TenantServices>> = OnceLock::new();

/// Sets the tenant services the receiver checks cross-tenant appends with.
pub fn init(svc: &Arc<TenantServices>) {
    let _ = SVC.set(Arc::clone(svc));
}

/// Runs a planned statement of `tenant`'s stream for a session of tenant
/// `origin` (`tenant` for its own streams): a publish goes to its groups'
/// leaders ([`append_routed`]), after the origin's outbox rows of the same
/// partitions ([`crate::stream_outbox::drain_before`]); anything else runs
/// as [`ssql::run`] runs it.
///
/// # Errors
/// [`append_routed`]'s, [`crate::stream_outbox::drain_before`]'s, or
/// [`ssql::run`]'s.
pub async fn run(eng: &EngineStreams, tenant: u64, origin: u64, plan: Plan) -> Result<Answer> {
    let Plan::Publish { stream_id, batches } = plan else {
        return ssql::run(eng, tenant, plan).await;
    };
    let pool = Pool::live();
    let (producer, encoded, n) = stamp(pool, tenant, stream_id, &batches)?;
    // The origin's transactional publishes into these partitions that are
    // still in its outbox land first (SE1026).
    let keys: Vec<Key> = encoded.iter().map(|(k, _, _)| *k).collect();
    if let Err(e) = crate::stream_outbox::drain_before(eng, origin, &keys).await {
        // Nothing of this statement was sent: the producer goes back.
        pool.give(producer);
        return Err(e);
    }
    send(&Live { eng, origin }, pool, producer, encoded).await?;
    Ok(Answer::Ok(n))
}

/// A stamped publish: its producer, each partition's batch with its record
/// count, and the records in all.
type Stamped = (RouterProducer, Vec<(Key, Vec<u8>, i32)>, u64);

/// A publish's batches of stream `stream_id` of `tenant` as batches of a
/// producer from `pool` (SE2280): the producer, each partition's batch
/// with its record count, and the records in all.
///
/// # Errors
/// A batch could not be encoded.
fn stamp(
    pool: &Pool,
    tenant: u64,
    stream_id: u64,
    batches: &[(i32, Vec<sprig_proto_kafka::broker::data::ProduceRecord>)],
) -> Result<Stamped> {
    let producer = pool.take();
    let mut n = 0u64;
    let mut encoded = Vec::with_capacity(batches.len());
    for (p, recs) in batches {
        n += recs.len() as u64;
        let key = Key {
            tenant,
            stream: stream_id,
            partition: u32::try_from(*p).unwrap_or(0),
        };
        let count = i32::try_from(recs.len()).unwrap_or(i32::MAX);
        let bytes = match encode_records(recs, Some(producer.batch(key, count))) {
            Ok(b) => b,
            Err(e) => {
                pool.give(producer);
                return Err(e);
            }
        };
        encoded.push((key, bytes, count));
    }
    Ok((producer, encoded, n))
}

/// Sends a publish's stamped batches through `r` ([`routed`]). The
/// producer goes back to `pool` once every batch was appended; after a
/// failure it is dropped, since whether its batches were appended may be
/// unknown, and so its next sequences.
///
/// # Errors
/// [`routed`]'s.
async fn send(
    r: &dyn Routes,
    pool: &Pool,
    mut producer: RouterProducer,
    encoded: Vec<(Key, Vec<u8>, i32)>,
) -> Result<()> {
    let mut counts = Vec::with_capacity(encoded.len());
    let batches: Vec<(Key, Vec<u8>)> = encoded
        .into_iter()
        .map(|(k, b, c)| {
            counts.push((k, c));
            (k, b)
        })
        .collect();
    routed(r, &batches).await?;
    for (key, count) in counts {
        producer.appended(key, count);
    }
    pool.give(producer);
    Ok(())
}

/// Producer ids of routed SQL publishes (SE2280): bit 61 set and bit 62
/// clear (the stream outbox's have both, broadcast deliveries 62 only;
/// Kafka clients' `(milliseconds << 16) | broker` reach bit 61 in about a
/// thousand years), then this node's Raft id (16 bits) and a number
/// unique to the node (44 bits: milliseconds at the producer's making, or
/// one past the last).
const ROUTER_BIT: i64 = 1 << 61;

/// Idle router producers a node keeps.
const POOL_MAX: usize = 256;

/// A router producer's longest life: well inside the partitions'
/// producer expiry (7 days), so its state is never gone when it comes
/// back with a sequence above 0.
const PRODUCER_LIFE: Duration = Duration::from_secs(600);

/// An idempotent producer of this node for its routed SQL publishes
/// (SE2280). One statement holds it at a time, so per partition its
/// batches reach the partition's leader one after another, each with the
/// sequence after the last one appended; a batch sent again is a
/// duplicate there. Returned to the pool only after every batch of the
/// statement was appended (its next sequences are then known).
#[derive(Debug)]
pub(crate) struct RouterProducer {
    id: i64,
    next: HashMap<Key, i32>,
    born: std::time::Instant,
}

/// Idle router producers of node `node` (one per process; tests make
/// their own).
#[derive(Debug)]
pub(crate) struct Pool {
    node: u64,
    idle: Mutex<Vec<RouterProducer>>,
}

impl Pool {
    /// A pool of node `node`'s producers.
    pub(crate) fn new(node: u64) -> Self {
        Self {
            node,
            idle: Mutex::new(Vec::new()),
        }
    }

    /// This process's pool.
    fn live() -> &'static Self {
        static POOL: OnceLock<Pool> = OnceLock::new();
        POOL.get_or_init(|| Self::new(node_engine::raft_id_from_env().unwrap_or(0)))
    }

    fn idle(&self) -> std::sync::MutexGuard<'_, Vec<RouterProducer>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// An idle producer, or a new one.
    pub(crate) fn take(&self) -> RouterProducer {
        let now = std::time::Instant::now();
        let mut p = self.idle();
        while let Some(x) = p.pop() {
            if now.duration_since(x.born) < PRODUCER_LIFE {
                return x;
            }
        }
        drop(p);
        RouterProducer::fresh(self.node)
    }

    /// `p` back (dropped when the pool is full or `p` is old).
    pub(crate) fn give(&self, p: RouterProducer) {
        if p.born.elapsed() >= PRODUCER_LIFE {
            return;
        }
        let mut idle = self.idle();
        if idle.len() < POOL_MAX {
            idle.push(p);
        }
    }
}

impl RouterProducer {
    /// A producer never used, of node `node`.
    fn fresh(node: u64) -> Self {
        static LAST: AtomicI64 = AtomicI64::new(0);
        let now = sprig_streams::seg::now_ms();
        let n = LAST
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |l| {
                Some(now.max(l + 1))
            })
            .map_or(now, |l| now.max(l + 1));
        let node = i64::try_from(node & 0xffff).unwrap_or(0);
        Self {
            id: ROUTER_BIT | (node << 44) | (n & ((1 << 44) - 1)),
            next: HashMap::new(),
            born: std::time::Instant::now(),
        }
    }

    /// The producer fields of its next batch of `count` records into `key`.
    fn batch(&self, key: Key, count: i32) -> ProducerBatch {
        ProducerBatch {
            producer_id: self.id,
            epoch: 0,
            base_sequence: self.next.get(&key).copied().unwrap_or(0),
            count,
        }
    }

    /// Its batch of `count` records into `key` was appended.
    fn appended(&mut self, key: Key, count: i32) {
        let at = self.next.entry(key).or_insert(0);
        *at = wrap_seq(*at, count);
    }
}

/// Who appends a batch now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    Here,
    Node(u64),
    Unknown,
}

fn route(eng: &EngineStreams, key: Key) -> Route {
    match node_engine::unit_leader(eng.log().unit_of_part(key)) {
        UnitLeader::Here | UnitLeader::Any => Route::Here,
        UnitLeader::Node(n) => Route::Node(n),
        UnitLeader::Unknown => Route::Unknown,
    }
}

fn moved(e: &SprigError) -> bool {
    e.code() == Some(SprigCode::ShardMoved)
}

/// Whether a batch whose step failed with `e` is sent again. After a 39110
/// nothing was appended. Every other retryable failure (a call that failed
/// in transport, a wait that timed out: 39946; a refusal such as a 1213;
/// an unknown commit outcome) may have left it appended, so it is sent
/// again only when it is an
/// idempotent producer's batch, which the leader then answers as a
/// duplicate (SE2280).
fn resend(e: &SprigError, idempotent: bool) -> bool {
    moved(e) || (idempotent && (e.retryable || e.code() == Some(SprigCode::CommitOutcomeUnknown)))
}

/// Whether `batch` (a stored magic-2 batch) is an idempotent producer's.
fn has_producer(batch: &[u8]) -> bool {
    sprig_streams::seg::batch::Head::parse(batch).is_some_and(|h| h.producer_id >= 0)
}

/// The error a routed append answers when `e` stopped it: `e` itself while
/// none of its batches is in or may be in (`maybe`: a step of it failed
/// in a way that may have appended it); else 39442 (not retryable) naming
/// the partitions appended, those that may be, and the rest, since a
/// client sending the statement again would append those again. A
/// retryable answer so always means nothing of the statement is in.
fn stopped(
    e: SprigError,
    out: &[Option<i64>],
    maybe: &[bool],
    batches: &[(Key, Vec<u8>)],
) -> SprigError {
    if out.iter().all(Option::is_none) && !maybe.iter().any(|m| *m) {
        return e;
    }
    let (mut ins, mut unsure, mut outs) = (Vec::new(), Vec::new(), Vec::new());
    for (((k, _), b), m) in batches.iter().zip(out).zip(maybe) {
        if b.is_some() {
            ins.push(k.partition);
        } else if *m {
            unsure.push(k.partition);
        } else {
            outs.push(k.partition);
        }
    }
    let (tenant, stream) = batches
        .first()
        .map_or((0, 0), |(k, _)| (k.tenant, k.stream));
    metrics::counter!("sprig_stream_appends_forwarded_total", "result" => "partial").increment(1);
    tracing::warn!(
        tenant,
        stream,
        appended = ?ins,
        maybe_appended = ?unsure,
        not_appended = ?outs,
        error = %e.message,
        "a stream publish was appended in part (39442): the client was told not to retry"
    );
    SprigError::new(
        SprigCode::PartialCommit,
        format!(
            "ER_SPRIG_PARTIAL_COMMIT: the publish appended its records to partitions {ins:?} of \
             stream {stream}, may have appended those to {unsure:?} and didn't append those to \
             {outs:?} ({}); sending the statement again would append some twice",
            e.message
        ),
    )
}

/// Where a routed append's batches go: the live cluster's leaders, or a
/// model of them (tests).
#[async_trait::async_trait]
pub(crate) trait Routes: Sync {
    /// Who appends `key`'s batches now.
    fn route(&self, key: Key) -> Route;
    /// Proposes `batches` on this node and waits for them: each base.
    async fn here(&self, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>>;
    /// `StreamPeer.Append` of `batches` (one stream's) to node `node`.
    async fn call(&self, node: u64, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>>;
}

/// The live cluster, for a session of tenant `origin`.
struct Live<'a> {
    eng: &'a EngineStreams,
    origin: u64,
}

#[async_trait::async_trait]
impl Routes for Live<'_> {
    fn route(&self, key: Key) -> Route {
        route(self.eng, key)
    }
    async fn here(&self, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>> {
        append_here(self.eng, batches).await
    }
    async fn call(&self, node: u64, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>> {
        call(node, self.origin, batches).await
    }
}

/// Appends `batches` (one tenant's stream, at most one per partition)
/// through each batch's group leader, for a session of tenant `origin`;
/// each batch's base offset, in order.
///
/// # Errors
/// 39110 when a group has no reachable leader for [`ROUTE_WAIT`]; the
/// leader's refusal; the append's; 39442 when some batches were appended
/// and others not.
pub async fn append_routed(
    eng: &EngineStreams,
    origin: u64,
    batches: Vec<(Key, Vec<u8>)>,
) -> Result<Vec<i64>> {
    routed(&Live { eng, origin }, &batches).await
}

/// [`append_routed`] over `r`.
pub(crate) async fn routed(r: &dyn Routes, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>> {
    routed_with(r, batches, true).await
}

/// [`routed`]; `partial`: a failure after some batches were appended
/// answers 39442 ([`stopped`]; off only in the tests' model of the code
/// before SE2280).
async fn routed_with(
    r: &dyn Routes,
    batches: &[(Key, Vec<u8>)],
    partial: bool,
) -> Result<Vec<i64>> {
    let stopped = |e: SprigError, out: &[Option<i64>], maybe: &[bool]| {
        if partial {
            stopped(e, out, maybe, batches)
        } else {
            e
        }
    };
    let idempotent = batches.iter().all(|(_, b)| has_producer(b));
    let started = Instant::now();
    let mut out: Vec<Option<i64>> = vec![None; batches.len()];
    // Batches a failed step may have left appended (its answer was lost or
    // came back wrong): sent again, they are duplicates if so.
    let mut maybe = vec![false; batches.len()];
    let mut todo: Vec<usize> = (0..batches.len()).collect();
    loop {
        let mut here = Vec::new();
        let mut by_node: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        let mut again = Vec::new();
        for i in todo {
            match r.route(batches[i].0) {
                Route::Here => here.push(i),
                Route::Node(n) => by_node.entry(n).or_default().push(i),
                Route::Unknown => again.push(i),
            }
        }
        let mut last: Option<SprigError> = None;
        if !here.is_empty() {
            let mine: Vec<(Key, Vec<u8>)> = here.iter().map(|i| batches[*i].clone()).collect();
            match r.here(&mine).await {
                Ok(bases) => {
                    for (i, b) in here.iter().zip(bases) {
                        out[*i] = Some(b);
                    }
                }
                Err(e) if resend(&e, idempotent) => {
                    for i in &here {
                        maybe[*i] = true;
                    }
                    again.extend(here);
                    last = Some(e);
                }
                Err(e) => return Err(stopped(e, &out, &maybe)),
            }
        }
        let calls = by_node.into_iter().map(|(node, idx)| async move {
            let theirs: Vec<(Key, Vec<u8>)> = idx.iter().map(|i| batches[*i].clone()).collect();
            let r = r.call(node, &theirs).await;
            (idx, r)
        });
        let mut failed: Option<SprigError> = None;
        for (idx, res) in futures::future::join_all(calls).await {
            match res {
                Ok(bases) => {
                    for (i, b) in idx.iter().zip(bases) {
                        out[*i] = Some(b);
                    }
                }
                Err(e) if resend(&e, idempotent) => {
                    for i in &idx {
                        maybe[*i] = true;
                    }
                    again.extend(idx);
                    last = Some(e);
                }
                // The other calls' answers are counted first.
                Err(e) => failed = failed.or(Some(e)),
            }
        }
        if let Some(e) = failed {
            return Err(stopped(e, &out, &maybe));
        }
        if again.is_empty() {
            return Ok(out.into_iter().map(|b| b.unwrap_or(-1)).collect());
        }
        // Once some batches are in, the rest are sent until they land too
        // (each a duplicate if it already did), for longer: the statement
        // then answers as a whole (SE2280).
        let wait = if idempotent && (out.iter().any(Option::is_some) || maybe.iter().any(|m| *m)) {
            FINISH_WAIT
        } else {
            ROUTE_WAIT
        };
        if Instant::now() + ROUTE_PAUSE > started + wait {
            let key = batches[again[0]].0;
            let e = last.unwrap_or_else(|| {
                SprigError::new(
                    SprigCode::ShardMoved,
                    format!(
                        "ER_SPRIG_SHARD_MOVED: no leader known for stream {} partition {}'s group; retry",
                        key.stream, key.partition
                    ),
                )
            });
            return Err(stopped(e, &out, &maybe));
        }
        metrics::counter!("sprig_stream_appends_rerouted_total").increment(1);
        tokio::time::sleep(ROUTE_PAUSE).await;
        again.sort_unstable();
        todo = again;
    }
}

/// Whether `e` is the log refusing an idempotent producer's batch for its
/// sequence or epoch (Kafka's `OUT_OF_ORDER_SEQUENCE_NUMBER` 45,
/// `INVALID_PRODUCER_EPOCH` 47): it holds no state of the producer that
/// fits (expired, or the stream was made again), and nothing was appended.
#[must_use]
pub fn producer_refused(e: &SprigError) -> bool {
    e.message.starts_with("stream publish: ")
        && (e.message.ends_with("(45)") || e.message.ends_with("(47)"))
}

/// Proposes `batches` here (one log entry per unit, all of them or none)
/// and waits until they are applied: each base offset.
async fn append_here(eng: &EngineStreams, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>> {
    let pending = eng.propose_many(batches)?;
    let deadline = Instant::now() + APPLY_WAIT;
    let mut bases = Vec::with_capacity(pending.len());
    for p in pending {
        bases.push(eng.outcome(p, deadline).await.map_err(|e| {
            if e.code == sprig_proto_kafka::protocol::err::REQUEST_TIMED_OUT {
                // Not applied in time: it may still be (retryable; an
                // idempotent batch sent again is a duplicate).
                return SprigError::new(SprigCode::StreamSequencingTimeout, e.message);
            }
            SprigError::internal(format!("stream publish: {} ({})", e.message, e.code))
        })?);
    }
    Ok(bases)
}

/// `StreamPeer.Append` to node `node` with `batches`.
async fn call(node: u64, origin: u64, batches: &[(Key, Vec<u8>)]) -> Result<Vec<i64>> {
    let host = crate::forward::host().ok_or_else(|| {
        SprigError::new(
            SprigCode::ShardMoved,
            "ER_SPRIG_SHARD_MOVED: this node can't reach the partition group's leader (no peer \
             service); retry on the leader",
        )
    })?;
    let addr = crate::forward::peer_addr(host, node).await?;
    let ch = crate::forward::channel(host, &addr)?;
    let first = batches[0].0;
    let mut req = tonic::Request::new(StreamAppendRequest {
        tenant_id: first.tenant,
        stream_id: first.stream,
        batches: batches
            .iter()
            .map(|(k, b)| StreamAppendBatch {
                partition: k.partition,
                batch: b.clone(),
            })
            .collect(),
        origin_tenant_id: origin,
        from_gateway: format!("node {}", node_engine::raft_id_from_env().unwrap_or(0)),
    });
    req.set_timeout(APPLY_WAIT + Duration::from_secs(5));
    let reply = StreamPeerClient::new(ch)
        .max_decoding_message_size(64 << 20)
        .max_encoding_message_size(64 << 20)
        .append(req)
        .await;
    let r = match reply {
        Ok(r) => r.into_inner(),
        Err(s) => {
            crate::forward::forget_channel(&addr);
            metrics::counter!("sprig_stream_appends_forwarded_total", "result" => "transport")
                .increment(1);
            return Err(SprigError::new(
                SprigCode::StreamSequencingTimeout,
                format!(
                    "ER_SPRIG_STREAM_SEQUENCING_TIMEOUT: the partition group's leader (node \
                     {node}) didn't answer the append ({}); it may still be appended",
                    s.message()
                ),
            ));
        }
    };
    if r.code == 0 && r.base_offsets.len() == batches.len() {
        metrics::counter!("sprig_stream_appends_forwarded_total", "result" => "ok").increment(1);
        return Ok(r.base_offsets);
    }
    metrics::counter!("sprig_stream_appends_forwarded_total", "result" => "refused").increment(1);
    Err(refusal(r.code, r.message, r.retryable))
}

/// The error a peer answered: its `SprigCode`, or a standard error number of
/// the receiver's (1142 from its own cross-tenant check, 1146), kept.
fn refusal(code: u32, message: String, retryable: bool) -> SprigError {
    let mut e = match u16::try_from(code) {
        Ok(n) => match SprigCode::from_number(n) {
            Some(c) => SprigError::new(c, message),
            None if n > 0 && n < 39_000 => {
                let state = match n {
                    1142 => *b"42000",
                    1146 => *b"42S02",
                    _ => *b"HY000",
                };
                SprigError::standard(n, state, message)
            }
            None => SprigError::new(SprigCode::Internal, message),
        },
        Err(_) => SprigError::new(SprigCode::Internal, message),
    };
    e.retryable = retryable;
    e
}

/// The number a reply carries for `e`.
fn number_of(e: &SprigError) -> u32 {
    e.code().map_or(u32::from(e.protocol().mysql_errno), |c| {
        u32::from(c.number())
    })
}

/// Member `member`'s instance of `def`, made by the node leading the
/// member's unit (`StreamPeer.EnsureInstance`, SE984), then waited for here
/// until this node's copy of the member's unit shows it. `Some(made)`;
/// `None` when no leader is known yet (the caller looks again).
///
/// # Errors
/// 39110 (retryable) when that node no longer leads the unit or the instance
/// doesn't show here within [`ROUTE_WAIT`]; the receiver's refusal; 39946
/// when the call fails in transport.
pub async fn ensure_instance_remote(
    eng: &EngineStreams,
    member: TenantId,
    def: &sprig_inherit::msg::Definition,
) -> Result<Option<bool>> {
    let node = match node_engine::unit_leader(member.0) {
        UnitLeader::Node(n) => n,
        UnitLeader::Unknown => return Ok(None),
        // Led here (again): the caller's own attempt answers.
        UnitLeader::Here | UnitLeader::Any => {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                "ER_SPRIG_SHARD_MOVED: the member's unit moved; retry",
            ));
        }
    };
    let host = crate::forward::host().ok_or_else(|| {
        SprigError::new(
            SprigCode::ShardMoved,
            "ER_SPRIG_SHARD_MOVED: this node can't reach the member's unit leader (no peer \
             service); retry on the leader",
        )
    })?;
    let addr = crate::forward::peer_addr(host, node).await?;
    let ch = crate::forward::channel(host, &addr)?;
    let mut req = tonic::Request::new(StreamEnsureInstanceRequest {
        member_tenant_id: member.0,
        def_tenant_id: def.declarer.0,
        def_object_id: def.object_id,
        db: def.db_name.clone(),
        name: def.name.clone(),
        from_gateway: format!("node {}", node_engine::raft_id_from_env().unwrap_or(0)),
    });
    req.set_timeout(APPLY_WAIT + Duration::from_secs(5));
    let r = match StreamPeerClient::new(ch).ensure_instance(req).await {
        Ok(r) => r.into_inner(),
        Err(s) => {
            crate::forward::forget_channel(&addr);
            return Err(SprigError::new(
                SprigCode::StreamSequencingTimeout,
                format!(
                    "ER_SPRIG_STREAM_SEQUENCING_TIMEOUT: tenant {member}'s unit leader (node \
                     {node}) didn't answer making its stream instance ({})",
                    s.message()
                ),
            ));
        }
    };
    if r.code != 0 {
        return Err(refusal(r.code, r.message, r.retryable));
    }
    // This node reads the member's records from its own copy of the unit.
    let full = format!("{}.{}", def.db_name, def.name);
    let deadline = Instant::now() + ROUTE_WAIT;
    while eng.topic(member.0, &full)?.is_none() {
        if Instant::now() >= deadline {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: tenant {member}'s instance of {full} was made on node \
                     {node} but isn't applied here yet; retry"
                ),
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(Some(r.made))
}

/// The service on the peer listener.
#[derive(Debug, Default)]
pub struct StreamPeerService;

impl StreamPeerService {
    /// The tonic server for the peer listener.
    #[must_use]
    pub fn server() -> StreamPeerServer<Self> {
        StreamPeerServer::new(Self)
            .max_decoding_message_size(64 << 20)
            .max_encoding_message_size(64 << 20)
    }
}

#[async_trait::async_trait]
impl StreamPeer for StreamPeerService {
    async fn append(
        &self,
        request: tonic::Request<StreamAppendRequest>,
    ) -> std::result::Result<tonic::Response<StreamAppendReply>, tonic::Status> {
        let r = request.into_inner();
        let from = r.from_gateway.clone();
        let reply = match serve(r).await {
            Ok(_) if test_fault() => {
                let e = sprig_engine::txn::errors::deadlock();
                StreamAppendReply {
                    base_offsets: Vec::new(),
                    code: number_of(&e),
                    message: format!("{} (SPRIGDB_TEST_STREAM_PEER_FAULT)", e.message),
                    retryable: true,
                }
            }
            Ok(base_offsets) => StreamAppendReply {
                base_offsets,
                ..StreamAppendReply::default()
            },
            Err(e) => {
                tracing::debug!(from = %from, error = %e.message, "forwarded stream append refused");
                StreamAppendReply {
                    base_offsets: Vec::new(),
                    code: number_of(&e),
                    message: e.message,
                    retryable: e.retryable,
                }
            }
        };
        Ok(tonic::Response::new(reply))
    }

    async fn ensure_instance(
        &self,
        request: tonic::Request<StreamEnsureInstanceRequest>,
    ) -> std::result::Result<tonic::Response<StreamEnsureInstanceReply>, tonic::Status> {
        let r = request.into_inner();
        let made = match SVC.get() {
            None => Err(SprigError::new(
                SprigCode::ShardMoved,
                "ER_SPRIG_SHARD_MOVED: this node's tenant services are starting; retry",
            )),
            Some(svc) => {
                crate::exec::stream_peer_ensure_instance(
                    svc,
                    TenantId(r.member_tenant_id),
                    sprig_inherit::msg::DefKey {
                        tenant: TenantId(r.def_tenant_id),
                        object: r.def_object_id,
                    },
                    &r.db,
                    &r.name,
                )
                .await
            }
        };
        let reply = match made {
            Ok(made) => StreamEnsureInstanceReply {
                made,
                ..StreamEnsureInstanceReply::default()
            },
            Err(e) => {
                tracing::debug!(from = %r.from_gateway, error = %e.message, "stream instance request refused");
                StreamEnsureInstanceReply {
                    made: false,
                    code: number_of(&e),
                    message: e.message,
                    retryable: e.retryable,
                }
            }
        };
        Ok(tonic::Response::new(reply))
    }
}

/// Test only: with `SPRIGDB_TEST_STREAM_PEER_FAULT=<n>` (n > 0) every n-th
/// forwarded append this node served answers a retryable 1213 after its
/// batches were appended, as a refusal that came back late would (live
/// tests of SE2280's exactly once). Honoured only with
/// `SPRIGDB_ENGINE_INSECURE_CLUSTER=true` (test stacks); ignored, with a
/// warning, anywhere else.
fn test_fault() -> bool {
    static EVERY: OnceLock<u64> = OnceLock::new();
    static SEEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = *EVERY.get_or_init(|| {
        let n = std::env::var("SPRIGDB_TEST_STREAM_PEER_FAULT")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(0);
        if n == 0 {
            return 0;
        }
        let test = std::env::var("SPRIGDB_ENGINE_INSECURE_CLUSTER")
            .is_ok_and(|v| v.eq_ignore_ascii_case("true"));
        if test {
            tracing::warn!(every = n, "forwarded stream appends answer a retryable 1213 after appending, every n-th (SPRIGDB_TEST_STREAM_PEER_FAULT, test)");
            n
        } else {
            tracing::warn!("SPRIGDB_TEST_STREAM_PEER_FAULT is ignored: it is honoured only on test clusters (SPRIGDB_ENGINE_INSECURE_CLUSTER=true)");
            0
        }
    });
    n > 0 && SEEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % n == n - 1
}

/// The receiver's checks, then the append (see the module docs).
async fn serve(r: StreamAppendRequest) -> Result<Vec<i64>> {
    let eng = crate::kafka::engine::streams().ok_or_else(|| {
        SprigError::new(
            SprigCode::ShardMoved,
            "ER_SPRIG_SHARD_MOVED: this node has no stream engine; retry",
        )
    })?;
    let rec = eng.topic_by_id(r.tenant_id, r.stream_id)?.ok_or_else(|| {
        SprigError::new(
            SprigCode::StreamNotFound,
            format!(
                "ER_SPRIG_STREAM_NOT_FOUND: no stream {} in tenant {}",
                r.stream_id, r.tenant_id
            ),
        )
    })?;
    let mut seen = std::collections::BTreeSet::new();
    let mut batches = Vec::with_capacity(r.batches.len());
    for b in r.batches {
        if i64::from(b.partition) >= i64::from(rec.partitions) || !seen.insert(b.partition) {
            return Err(SprigError::internal(format!(
                "forwarded stream append: partition {} of stream {} ({} partitions) is out of \
                 range or repeated",
                b.partition, rec.name, rec.partitions
            )));
        }
        let key = Key {
            tenant: r.tenant_id,
            stream: r.stream_id,
            partition: b.partition,
        };
        if !matches!(route(&eng, key), Route::Here) {
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: this node doesn't lead stream {} partition {}'s group \
                     now; retry",
                    rec.name, b.partition
                ),
            ));
        }
        batches.push((key, b.batch));
    }
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    if r.origin_tenant_id != r.tenant_id {
        let svc = SVC.get().ok_or_else(|| {
            SprigError::new(
                SprigCode::ShardMoved,
                "ER_SPRIG_SHARD_MOVED: this node's tenant services are starting; retry",
            )
        })?;
        crate::exec::stream_peer_check(
            svc,
            TenantId(r.origin_tenant_id),
            TenantId(r.tenant_id),
            &rec.name,
        )
        .await?;
    }
    append_here(&eng, &batches).await
}

#[cfg(test)]
mod tests;
