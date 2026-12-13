//! Stream publishes inside an engine transaction into partition groups
//! another node leads (SE939, SE982).
//!
//! A transaction commits atomically only across units led where it runs
//! (`sprig_engine::txn::shared::cross`), and a stream's partition groups
//! are led all over the cluster ([`crate::stream_peer`]). So a batch whose
//! group is led elsewhere goes into the publishing tenant's stream outbox,
//! in the transaction, and is forwarded after the commit:
//!
//! ```text
//! publish_in (the session's transaction T of tenant P)
//!   a batch whose group is led here: a note of T (appended when T
//!     commits, atomically with its writes: as before)
//!   any other: a row of P's outbox, written by T
//!     P | object 'IS' | M | 1 | row id   -> target, stream, partition,
//!                                           records, sequence (none yet)
//!   after T commits (crate::engine::session): the forwarder is woken
//! forwarder (a task on every node; woken, and every 2 s)
//!   each tenant whose unit this node leads (node_engine::led_tenants),
//!   its rows in id order, up to PASS_ROWS:
//!     a row without a sequence: one transaction gives it the next
//!       sequence of P's outbox producer on its partition
//!       (P | 'IS' | M | 2 | target | stream | partition -> epoch, next)
//!     the batch, as that producer with that sequence, through the
//!       group's leader (stream_peer::append_routed)
//!     the row deleted
//!   a row that fails waits, and the later rows of its partition behind it
//! ```
//!
//! **Order with later publishes (SE1026).** A row is acknowledged at its
//! transaction's commit but lands when it is forwarded, which waits out a
//! leader's election. A later publish of the same tenant into the same
//! partition must not land before it (the client's acknowledged records
//! keep their order):
//!
//! ```text
//! a publish outside a transaction (stream_peer::run): first
//!   drain_before: the origin's rows for its partitions forwarded now, in
//!   row order; still there after ROUTE_WAIT -> 39110 (retryable), nothing
//!   appended
//! a publish inside a transaction into a group led here: a row too (not a
//!   note) when the origin's outbox, as the transaction reads it (its own
//!   rows included), has a row for that partition
//! ```
//!
//! Forwarding is one task at a time per origin on a node (the sweeper and
//! the drains share a lock), and a row's sequence is given from the row as
//! it is now (another pass may have given it one meanwhile), so a row is
//! never appended under two sequences.
//!
//! A row exists only if T committed. Its sequence is fixed before its first
//! append, so a row forwarded again after a crash (appended, not yet
//! deleted) is a duplicate the log answers without appending: once, and in
//! row order per partition. Row ids are `(milliseconds, node, counter)`:
//! one session's transactions are forwarded in commit order; concurrent
//! transactions' rows in the order they published.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys::{KeyPrefix, KeyRange, kind, memcmp};
use sprig_engine::txn::{Dir, Isolation, ReadMode, Txn, TxnOptions};
use sprig_streams::seg::Key;
use sprig_streams::seg::kafka::{EngineStreams, encode_records};
use sprig_streams::seg::sql::{self as ssql, Answer, Plan};

use crate::node_engine::{self, UnitLeader};

/// The publishing tenant's stream outbox object (`'I' 'S'`).
const OBJECT: u32 = 0x4953_0000;
/// `M | 1 | row id`: a row.
const ROWS: u16 = 1;
/// `M | 2 | target | stream | partition`: the outbox producer's epoch and
/// next sequence on that partition.
const SEQS: u16 = 2;

/// Rows one pass reads per tenant.
const PASS_ROWS: usize = 256;

/// How long a publish waits for the origin's earlier rows of its
/// partitions to land (an election's time, with margin; as
/// `stream_peer`'s route wait).
const DRAIN_WAIT: Duration = Duration::from_secs(5);

/// The pause between two drain passes whose rows didn't all land.
const DRAIN_PAUSE: Duration = Duration::from_millis(100);

/// A partition as the outbox keys it: tenant, stream, partition.
type Part = (u64, u64, u32);

fn part_of(k: Key) -> Part {
    (k.tenant, k.stream, k.partition)
}

/// Whether this node is one replica of several (rows are only ever
/// written then).
fn replicated() -> bool {
    static R: OnceLock<bool> = OnceLock::new();
    *R.get_or_init(node_engine::replicated_from_env)
}

/// The lock one origin's forwarding holds on this node.
fn forward_lock(origin: u64) -> Arc<tokio::sync::Mutex<()>> {
    static L: OnceLock<Mutex<HashMap<u64, Arc<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    let mut m = L
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    Arc::clone(m.entry(origin).or_default())
}

/// Producer ids of outbox forwards: bits 62 and 61 set (broadcast
/// deliveries have 62 only), then the publishing tenant.
const PRODUCER_BITS: i64 = (1 << 62) | (1 << 61);

/// The row layout's version.
const ROW_V1: u8 = 1;

fn prefix(tenant: u64, index: u16) -> Vec<u8> {
    KeyPrefix {
        tenant,
        shard: 0,
        object: OBJECT,
        kind: kind::META,
        index,
    }
    .to_vec()
}

fn seq_key(origin: u64, k: Key) -> Vec<u8> {
    let mut v = prefix(origin, SEQS);
    memcmp::put_u64(&mut v, k.tenant);
    memcmp::put_u64(&mut v, k.stream);
    memcmp::put_u64(&mut v, u64::from(k.partition));
    v
}

/// The outbox producer of tenant `origin`.
fn producer_id(origin: u64) -> i64 {
    PRODUCER_BITS | i64::try_from(origin & ((1u64 << 61) - 1)).unwrap_or(0)
}

/// A fresh row id: milliseconds, this node, a counter (increasing in this
/// process).
fn row_id() -> [u8; 16] {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    static LAST_MS: AtomicU64 = AtomicU64::new(0);
    let now = sprig_streams::seg::now_ms();
    let ms = u64::try_from(now)
        .unwrap_or(0)
        .max(LAST_MS.load(Ordering::Relaxed));
    LAST_MS.fetch_max(ms, Ordering::Relaxed);
    let node =
        u32::try_from(node_engine::raft_id_from_env().unwrap_or(0) & 0xffff_ffff).unwrap_or(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&ms.to_be_bytes());
    id[8..12].copy_from_slice(&node.to_be_bytes());
    id[12..].copy_from_slice(&n.to_be_bytes());
    id
}

/// One outbox row.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    key: Key,
    /// Records in the batch.
    count: i32,
    /// `(epoch, base sequence)` once given.
    seq: Option<(i16, i32)>,
    /// The batch, encoded without a producer.
    batch: Vec<u8>,
}

impl Row {
    fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(40 + self.batch.len());
        v.push(ROW_V1);
        v.push(u8::from(self.seq.is_some()));
        let (e, b) = self.seq.unwrap_or((0, 0));
        v.extend_from_slice(&e.to_be_bytes());
        v.extend_from_slice(&b.to_be_bytes());
        v.extend_from_slice(&self.count.to_be_bytes());
        v.extend_from_slice(&self.key.tenant.to_be_bytes());
        v.extend_from_slice(&self.key.stream.to_be_bytes());
        v.extend_from_slice(&self.key.partition.to_be_bytes());
        v.extend_from_slice(&self.batch);
        v
    }

    fn decode(v: &[u8]) -> Option<Self> {
        if v.len() < 32 || v[0] != ROW_V1 {
            return None;
        }
        let e = i16::from_be_bytes(v[2..4].try_into().ok()?);
        let b = i32::from_be_bytes(v[4..8].try_into().ok()?);
        Some(Self {
            seq: (v[1] == 1).then_some((e, b)),
            count: i32::from_be_bytes(v[8..12].try_into().ok()?),
            key: Key {
                tenant: u64::from_be_bytes(v[12..20].try_into().ok()?),
                stream: u64::from_be_bytes(v[20..28].try_into().ok()?),
                partition: u32::from_be_bytes(v[28..32].try_into().ok()?),
            },
            batch: v[32..].to_vec(),
        })
    }
}

/// Rows written by transactions not known to have ended: the commit wakes
/// the forwarder only then.
static PENDING: AtomicU64 = AtomicU64::new(0);

fn waker() -> &'static tokio::sync::Notify {
    static W: OnceLock<tokio::sync::Notify> = OnceLock::new();
    W.get_or_init(tokio::sync::Notify::new)
}

/// Called after a session's engine transaction committed: wakes the
/// forwarder when a transaction wrote outbox rows since it last ran.
pub fn after_commit() {
    if PENDING.load(Ordering::Relaxed) > 0 {
        waker().notify_one();
    }
}

/// Runs a planned statement of `tenant`'s stream inside `txn`, the engine
/// transaction of a session of tenant `origin`: a publish's batches whose
/// groups are led here are notes of `txn` (as
/// [`ssql::publish_in`]), the others rows of `origin`'s outbox, forwarded
/// after the commit; anything else runs as [`ssql::publish_in`] runs it.
///
/// # Errors
/// The records can't be encoded; the transaction is not active.
pub async fn publish_in(
    eng: &EngineStreams,
    tenant: u64,
    origin: u64,
    plan: Plan,
    txn: &mut Txn,
) -> Result<Answer> {
    let Plan::Publish { stream_id, batches } = plan else {
        return ssql::publish_in(eng, tenant, plan, txn).await;
    };
    let mut n = 0u64;
    let mut outboxed = false;
    let key_of = |p: &i32| Key {
        tenant,
        stream: stream_id,
        partition: u32::try_from(*p).unwrap_or(0),
    };
    // A note only into a group this node's engine leads now: one named
    // for this node whose replica hasn't started (or hasn't finished
    // taking the leadership) would refuse the commit (39110, "this node
    // doesn't lead the data's unit"); its batch goes through the outbox
    // instead, which waits out the election (SE1770).
    let led: Vec<bool> = batches
        .iter()
        .map(|(p, _)| {
            let unit = eng.log().unit_of_part(key_of(p));
            match node_engine::unit_leader(unit) {
                UnitLeader::Any => true,
                UnitLeader::Here => {
                    !replicated()
                        || eng
                            .log()
                            .engine()
                            .leader_epoch(sprig_engine::log::UnitId(unit))
                            != 0
                }
                _ => false,
            }
        })
        .collect();
    // The origin's partitions with a row waiting (read once, when a batch
    // would otherwise be a note): a note lands at the commit, before them.
    // Read before the statement writes anything, so an uncertainty
    // conflict restarts the read (`Txn::restarting`) where the
    // transaction has written nothing yet; before, a note written first
    // left the conflict a 1213 (SE2262).
    let waiting: BTreeSet<Part> = if replicated() && led.contains(&true) {
        txn.restarting(|t| waiting_parts(t, origin))?
    } else {
        BTreeSet::new()
    };
    for ((p, recs), led_now) in batches.iter().zip(led) {
        n += recs.len() as u64;
        let key = key_of(p);
        let batch = encode_records(recs, None)?;
        if led_now && !waiting.contains(&part_of(key)) {
            eng.log().append_in(txn, key, &batch)?;
            continue;
        }
        let row = Row {
            key,
            count: i32::try_from(recs.len()).unwrap_or(i32::MAX),
            seq: None,
            batch,
        };
        let mut k = prefix(origin, ROWS);
        k.extend_from_slice(&row_id());
        txn.put(k, row.encode())?;
        outboxed = true;
    }
    if outboxed {
        PENDING.fetch_add(1, Ordering::Relaxed);
        metrics::counter!("sprig_stream_outbox_rows_total").increment(1);
    }
    Ok(Answer::Ok(n))
}

/// Starts the forwarder (once per process).
pub fn start() {
    static STARTED: OnceLock<()> = OnceLock::new();
    if STARTED.set(()).is_err() {
        return;
    }
    tokio::spawn(async move {
        loop {
            let _ = tokio::time::timeout(Duration::from_secs(2), waker().notified()).await;
            PENDING.store(0, Ordering::Relaxed);
            let Some(eng) = crate::kafka::engine::streams() else {
                continue;
            };
            // Not replicated: every group is led here, nothing is ever put
            // in an outbox.
            let Some(tenants) = node_engine::led_tenants() else {
                continue;
            };
            for t in tenants {
                let mut last = None;
                if let Err(e) = Box::pin(forward_tenant(&eng, t, None, &mut last)).await {
                    tracing::debug!(tenant = t, error = %e.message, "stream outbox forward");
                }
            }
        }
    });
}

/// The partitions of `origin`'s rows `txn` reads (its own included).
fn waiting_parts(txn: &mut Txn, origin: u64) -> Result<BTreeSet<Part>> {
    let rows = txn.scan(
        &KeyRange {
            start: prefix(origin, ROWS),
            end: Some(prefix(origin, ROWS + 1)),
        },
        Dir::Forward,
        PASS_ROWS,
        ReadMode::Snapshot,
    )?;
    Ok(rows
        .iter()
        .filter_map(|(_, v)| Row::decode(v))
        .map(|r| part_of(r.key))
        .collect())
}

/// Before a publish of `origin` outside a transaction into `keys`: the
/// origin's rows of those partitions forwarded first, in row order, so the
/// publish lands after them (see the module docs).
///
/// # Errors
/// 39110 (retryable) when some are still there after [`DRAIN_WAIT`]:
/// nothing of the publish was appended.
pub async fn drain_before(eng: &EngineStreams, origin: u64, keys: &[Key]) -> Result<()> {
    if !replicated() || keys.is_empty() {
        return Ok(());
    }
    let only: BTreeSet<Part> = keys.iter().map(|k| part_of(*k)).collect();
    let deadline = tokio::time::Instant::now() + DRAIN_WAIT;
    let mut last: Option<SprigError> = None;
    loop {
        let left = Box::pin(forward_tenant(eng, origin, Some(&only), &mut last)).await?;
        if left == 0 {
            return Ok(());
        }
        metrics::counter!("sprig_stream_outbox_publish_waits_total").increment(1);
        if tokio::time::Instant::now() + DRAIN_PAUSE > deadline {
            let why = last.map_or_else(String::new, |e| format!(" ({})", e.message));
            return Err(SprigError::new(
                SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: {left} earlier publish(es) of this tenant into the same                      partition, committed in transactions, haven't reached the partition's leader                      yet{why}; nothing was appended; retry"
                ),
            ));
        }
        tokio::time::sleep(DRAIN_PAUSE).await;
    }
}

fn begin(eng: &EngineStreams) -> Result<Txn> {
    eng.log()
        .engine()
        .begin(TxnOptions::mysql().with_isolation(Isolation::ReadCommitted))
}

async fn commit(t: Txn) -> Result<()> {
    let gate = t.reply_gate();
    t.commit()?.wait_async().await?;
    gate.wait_async().await
}

/// Forwards tenant `origin`'s rows (see the module docs), only those of
/// partitions `only` when given; how many of those it read are still
/// there (a row's error in `last`).
async fn forward_tenant(
    eng: &EngineStreams,
    origin: u64,
    only: Option<&BTreeSet<Part>>,
    last: &mut Option<SprigError>,
) -> Result<usize> {
    let lock = forward_lock(origin);
    let _held = lock.lock().await;
    let rows = {
        let mut t = begin(eng)?;
        let rows = t.scan(
            &KeyRange {
                start: prefix(origin, ROWS),
                end: Some(prefix(origin, ROWS + 1)),
            },
            Dir::Forward,
            PASS_ROWS,
            ReadMode::Snapshot,
        )?;
        t.rollback();
        rows
    };
    let mut held: BTreeSet<Part> = BTreeSet::new();
    let mut left = 0usize;
    for (k, v) in rows {
        let Some(row) = Row::decode(&v) else {
            tracing::warn!(tenant = origin, "stream outbox row unreadable; removed");
            let mut t = begin(eng)?;
            t.delete(k.clone())?;
            commit(t).await?;
            continue;
        };
        let part = part_of(row.key);
        if only.is_some_and(|o| !o.contains(&part)) {
            continue;
        }
        if held.contains(&part) {
            left += 1;
            continue;
        }
        if let Err(e) = forward_row(eng, origin, &k, row).await {
            tracing::debug!(tenant = origin, stream = part.1, partition = part.2, error = %e.message, "stream outbox row waits");
            metrics::counter!("sprig_stream_outbox_retries_total").increment(1);
            held.insert(part);
            left += 1;
            *last = Some(e);
        }
    }
    Ok(left)
}

/// The outbox producer's `(epoch, next sequence)` on `key`'s partition.
fn read_seq(t: &mut Txn, origin: u64, key: Key) -> Result<(i16, i32)> {
    Ok(t.read_current(&seq_key(origin, key))?
        .filter(|b| b.len() == 6)
        .map_or((0, 0), |b| {
            (
                i16::from_be_bytes([b[0], b[1]]),
                i32::from_be_bytes([b[2], b[3], b[4], b[5]]),
            )
        }))
}

fn seq_bytes(epoch: i16, next: i32) -> Vec<u8> {
    let mut v = epoch.to_be_bytes().to_vec();
    v.extend_from_slice(&next.to_be_bytes());
    v
}

/// One row: its sequence (given once), the append, the delete.
async fn forward_row(eng: &EngineStreams, origin: u64, k: &[u8], mut row: Row) -> Result<()> {
    let (epoch, next) = {
        let mut t = begin(eng)?;
        let s = read_seq(&mut t, origin, row.key)?;
        t.rollback();
        s
    };
    // A row given a sequence of an older epoch (the producer started again
    // after a refusal) is given one again.
    if row.seq.is_none_or(|(e, _)| e != epoch) {
        let mut t = begin(eng)?;
        // The row and the producer as they are now: another pass (on a node
        // that led the unit before) may have given the row a sequence, or
        // forwarded it, meanwhile.
        let now = t.read_current(k)?.as_deref().and_then(Row::decode);
        let (epoch, next) = read_seq(&mut t, origin, row.key)?;
        match now {
            None => {
                t.rollback();
                return Ok(());
            }
            Some(now) if now.seq.is_some_and(|(e, _)| e == epoch) => {
                t.rollback();
                row = now;
            }
            Some(_) => {
                row.seq = Some((epoch, next));
                let after = i64::from(next) + i64::from(row.count);
                let after = i32::try_from(after % (i64::from(i32::MAX) + 1)).unwrap_or(0);
                t.put(seq_key(origin, row.key), seq_bytes(epoch, after))?;
                t.put(k.to_vec(), row.encode())?;
                commit(t).await?;
            }
        }
    }
    let (e, base) = row.seq.unwrap_or((epoch, next));
    let bytes = with_producer(&row.batch, producer_id(origin), e, base)?;
    match crate::stream_peer::append_routed(eng, origin, vec![(row.key, bytes)]).await {
        Ok(_) => {}
        Err(err) if crate::stream_peer::producer_refused(&err) => {
            // The log keeps no state of this producer that fits (expired
            // over a long stop, or the stream was made again): a new epoch
            // from sequence 0; the row is given a sequence again next time.
            let mut t = begin(eng)?;
            if read_seq(&mut t, origin, row.key)?.0 == e {
                t.put(seq_key(origin, row.key), seq_bytes(e.saturating_add(1), 0))?;
            }
            commit(t).await?;
            metrics::counter!("sprig_stream_outbox_producer_epochs_total").increment(1);
            return Err(err);
        }
        Err(err) if err.code() == Some(SprigCode::StreamNotFound) => {
            // The stream was dropped after the commit: nothing to deliver.
            tracing::warn!(
                tenant = origin,
                stream = row.key.stream,
                "stream outbox row for a dropped stream; removed"
            );
        }
        Err(err) => return Err(err),
    }
    let mut t = begin(eng)?;
    t.delete(k.to_vec())?;
    commit(t).await?;
    metrics::counter!("sprig_stream_outbox_forwarded_total").increment(1);
    Ok(())
}

/// `batch` as producer `pid`'s, at `epoch` from sequence `base`.
fn with_producer(batch: &[u8], pid: i64, epoch: i16, base: i32) -> Result<Vec<u8>> {
    let mut r = sprig_proto_kafka::wire::Reader::new(batch);
    let mut b = sprig_proto_kafka::records::RecordBatch::decode(&mut r, 64 << 20)
        .map_err(|e| SprigError::internal(format!("stream outbox batch: {e}")))?;
    b.producer_id = pid;
    b.producer_epoch = epoch;
    b.base_sequence = base;
    b.to_bytes()
        .map_err(|e| SprigError::internal(format!("stream outbox batch: {e}")))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn rows_round_trip() {
        let r = Row {
            key: Key {
                tenant: 7,
                stream: 9,
                partition: 3,
            },
            count: 2,
            seq: Some((1, 41)),
            batch: vec![1, 2, 3],
        };
        assert_eq!(Row::decode(&r.encode()), Some(r.clone()));
        let none = Row { seq: None, ..r };
        assert_eq!(Row::decode(&none.encode()), Some(none));
    }

    #[test]
    fn row_ids_increase_in_a_process() {
        let a = row_id();
        let b = row_id();
        assert!(a < b);
    }

    #[test]
    fn outbox_and_broadcast_producers_differ() {
        assert_ne!(producer_id(5) & (1 << 61), 0);
        assert!(producer_id(u64::MAX) > 0);
    }
}
