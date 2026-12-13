//! The broadcast log of inherited streams, exchanges and queues, as
//! engine records of the definition's declarer:
//!
//! ```text
//! INSERT INTO s FOR ALL TENANTS [WITH INSTANCE] [UNDER u] ... by P, or a
//! publish into an inherited exchange or queue with x-sprig-tenant = *
//! (AMQP, sprig.mq_publish):
//!   limits (39244): each record <= inherit.broadcast_max_bytes, fewer than
//!     inherit.broadcasts_per_hour of the definition in the last hour,
//!     members <= inherit.broadcast_max_members
//!   one log entry in the declarer A's unit, in P's engine transaction when
//!     one is open (it commits or rolls back with it), else on its own:
//!     A | object IB | M | 1 | def object | seq  -> the records, P, form, time
//!     A | object IB | C | 1 | def object        -> the last seq
//!   the definition listed under inherit-bcast-engine/<A>.<object> (DC tier)
//! fan-out (a task on every node, every 2 s or when woken), per listed
//!   definition, entries from its floor in seq order:
//!   members: in scope below P, inside UNDER, made no later than the
//!     entry; WITH INSTANCE: only those with an instance now
//!   each member m whose mark (the next seq it takes: offset of group
//!     __sprig_ib_<object>, instance m, in A's records) is <= seq:
//!     its instance made if needed; then ONE transaction moves the mark
//!     from what was read to seq + 1 (compare-and-set) and appends the
//!     records to m's stream instance (or puts them in m's queue outbox on
//!     the engine, routed by its vhost's forwarder): once, and in
//!     broadcast order, per member
//!   residency.cross_tenant_messaging_strict = on: a member whose home DC
//!     P's residency doesn't allow gets nothing (its mark moves on)
//!   a member whose delivery fails waits (1 s doubling to 5 min) and its
//!     later entries wait behind it; the others go on
//!   an entry every member took moves the floor; entries below the floor
//!     older than inherit.broadcast_retention_hours are removed
//! paced at inherit.broadcast_rate deliveries a second
//! inherit.broadcast_replay = on: a member's new instance gets the entries
//!   still in the log that it was below the publisher (and inside UNDER) for
//! ```
//!
//! Records keep the publisher's timestamps; each member's copy carries
//! `x-sprig-tenant` (the member), `x-sprig-origin-tenant` (P) and
//! `x-sprig-broadcast` (`<object>.<seq>`).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys::{KeyPrefix, KeyRange, kind, memcmp};
use sprig_engine::txn::{Dir, Isolation, LockRequest, ReadMode, Txn, TxnOptions};
use sprig_inherit::msg::settings as s;
use sprig_inherit::msg::{DefKey, DefKind, DefState, Definition, InstanceState};
use sprig_meta::{ListOpts, Record, Versioned};
use sprig_proto_amqp::message::Message;
use sprig_proto_kafka::broker::data::ProduceRecord;
use sprig_proto_kafka::records::Header;
use sprig_sql::lex::LexOptions;
use sprig_streams::seg::kafka::{EngineStreams, encode_records};

use crate::inherited::{self, broadcast::Form};
use crate::tenant::TenantServices;

/// The declarer's broadcast-log object (`'I' 'B'`).
const OBJECT: u32 = 0x4942_0000;
/// `M | 1 | def object | seq`: an entry.
const LOG: u16 = 1;
/// `M | 2 | def object`: the floor (every entry below it is delivered).
const FLOOR: u16 = 2;
/// `C | 1 | def object`: the last seq.
const SEQ: u16 = 1;
/// `M | 3 | def object | member`: the member's stream deliveries as an
/// idempotent producer ([`Producing`]).
const PRODUCING: u16 = 3;

/// Producer ids of broadcast deliveries: bit 62 set (bit 61 clear: the
/// stream outbox's have it), which Kafka clients' ids
/// (`(milliseconds << 16) | broker`) don't reach for millennia.
const PRODUCER_BIT: i64 = 1 << 62;

/// The longest a member waits after a retryable failure (a leader move,
/// an election).
const RETRYABLE_BACKOFF: Duration = Duration::from_secs(5);

/// The longest a failed member waits before its next try.
const MAX_BACKOFF: Duration = Duration::from_secs(300);

/// Entries one pass reads.
const PASS_ENTRIES: usize = 256;

/// The broadcast header.
const BROADCAST_HEADER: &str = "x-sprig-broadcast";

fn keyed(tenant: u64, index: u16, k: u8, def: u64) -> Vec<u8> {
    let mut v = KeyPrefix {
        tenant,
        shard: 0,
        object: OBJECT,
        kind: k,
        index,
    }
    .to_vec();
    memcmp::put_u64(&mut v, def);
    v
}

fn entry_key(tenant: u64, def: u64, seq: u64) -> Vec<u8> {
    let mut v = keyed(tenant, LOG, kind::META, def);
    memcmp::put_u64(&mut v, seq);
    v
}

fn group(def: u64) -> String {
    format!("__sprig_ib_{def}")
}

/// A member's stream deliveries of one definition, as an idempotent
/// producer (SE983): each batch carries the definition's producer id, this
/// epoch and the partition's next sequence, so a delivery made again after
/// a crash (appended, mark not yet moved) is a duplicate the log answers
/// without appending.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Producing {
    /// The member's instance the sequences are for (a new instance starts
    /// again at 0).
    stream: u64,
    /// The producer epoch.
    epoch: i16,
    /// Each partition's next sequence.
    seqs: BTreeMap<u32, i32>,
}

/// One partition's batch.
type KeyedBatch = (sprig_streams::seg::Key, Vec<u8>);

fn producing_key(a: u64, def: u64, member: u64) -> Vec<u8> {
    let mut v = keyed(a, PRODUCING, kind::META, def);
    memcmp::put_u64(&mut v, member);
    v
}

fn producer_id(def: u64) -> i64 {
    PRODUCER_BIT | i64::try_from(def & ((1u64 << 61) - 1)).unwrap_or(0)
}

/// The batches of one delivery as producer `st` (each partition's records
/// from its next sequence), and the state after them.
fn producer_batches(
    st: &Producing,
    pid: i64,
    key: (u64, u64),
    by_part: &BTreeMap<u32, Vec<ProduceRecord>>,
) -> Result<(Vec<KeyedBatch>, Producing)> {
    let mut next = st.clone();
    let mut out = Vec::with_capacity(by_part.len());
    for (p, recs) in by_part {
        let base = st.seqs.get(p).copied().unwrap_or(0);
        let count = i32::try_from(recs.len()).unwrap_or(i32::MAX);
        let batch = sprig_proto_kafka::broker::data::ProducerBatch {
            producer_id: pid,
            epoch: st.epoch,
            base_sequence: base,
            count,
        };
        out.push((
            sprig_streams::seg::Key {
                tenant: key.0,
                stream: key.1,
                partition: *p,
            },
            encode_records(recs, Some(batch))?,
        ));
        // Sequences wrap from i32::MAX to 0, as Kafka's do.
        let after = i64::from(base) + i64::from(count);
        next.seqs.insert(
            *p,
            i32::try_from(after % (i64::from(i32::MAX) + 1)).unwrap_or(0),
        );
    }
    Ok((out, next))
}

fn hex(b: &[u8]) -> String {
    use std::fmt::Write as _;
    b.iter()
        .fold(String::with_capacity(b.len() * 2), |mut s, x| {
            let _ = write!(s, "{x:02x}");
            s
        })
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len() / 2)
        .filter_map(|i| u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok())
        .collect()
}

/// A record as the log keeps it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Rec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    k: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    v: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    h: Vec<(String, Option<String>)>,
    ts: i64,
}

impl Rec {
    fn of(r: &ProduceRecord) -> Self {
        Self {
            k: r.key.as_deref().map(hex),
            v: r.value.as_deref().map(hex),
            h: r.headers
                .iter()
                .map(|h| (h.key.clone(), h.value.as_deref().map(hex)))
                .collect(),
            ts: r.timestamp_ms,
        }
    }

    fn record(&self) -> ProduceRecord {
        ProduceRecord {
            key: self.k.as_deref().map(unhex),
            value: self.v.as_deref().map(unhex),
            headers: self
                .h
                .iter()
                .map(|(k, v)| Header {
                    key: k.clone(),
                    value: v.as_deref().map(unhex),
                })
                .collect(),
            timestamp_ms: self.ts,
        }
    }
}

/// A log entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Entry {
    publisher: u64,
    origin: String,
    form: Form,
    committed_ms: u64,
    records: Vec<Rec>,
}

/// `inherit-bcast-engine/<declarer>.<object>`: a definition with log
/// entries to fan out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Listed {
    def: DefKey,
}

impl Versioned for Listed {
    const V: u32 = 1;
}

fn listed_key(svc: &TenantServices, def: DefKey) -> Result<sprig_meta::Key> {
    svc.locator.dc_store().tier().key(&format!(
        "inherit-bcast-engine/{}.{}",
        def.tenant, def.object
    ))
}

fn limit_err(m: &str) -> SprigError {
    SprigError::new(
        SprigCode::InheritBroadcastLimit,
        format!("ER_SPRIG_INHERIT_BROADCAST_LIMIT: {m}"),
    )
}

fn waker() -> &'static tokio::sync::Notify {
    static W: OnceLock<tokio::sync::Notify> = OnceLock::new();
    W.get_or_init(tokio::sync::Notify::new)
}

async fn commit(t: Txn) -> Result<()> {
    let gate = t.reply_gate();
    t.commit()?.wait_async().await?;
    gate.wait_async().await
}

fn begin(eng: &EngineStreams) -> Result<Txn> {
    eng.log()
        .engine()
        .begin(TxnOptions::mysql().with_isolation(Isolation::ReadCommitted))
}

fn read_u64(t: &mut Txn, k: &[u8]) -> Result<u64> {
    Ok(t.read_current(k)?
        .and_then(|b| <[u8; 8]>::try_from(&b[..]).ok())
        .map_or(0, u64::from_be_bytes))
}

/// Entries of `def` from `from`, at most `limit`, in seq order.
fn entries(
    t: &mut Txn,
    tenant: u64,
    def: u64,
    from: u64,
    limit: usize,
) -> Result<Vec<(u64, Entry)>> {
    let start = entry_key(tenant, def, from);
    let end = keyed(tenant, LOG, kind::META, def.saturating_add(1));
    let rows = t.scan(
        &KeyRange {
            start,
            end: Some(end),
        },
        Dir::Forward,
        limit,
        ReadMode::Snapshot,
    )?;
    let prefix = keyed(tenant, LOG, kind::META, def).len();
    let mut out = Vec::with_capacity(rows.len());
    for (k, v) in rows {
        let Ok((seq, _)) = memcmp::get_uint(&k[prefix..], 8) else {
            continue;
        };
        match serde_json::from_slice::<Entry>(&v) {
            Ok(e) => out.push((seq, e)),
            Err(e) => {
                tracing::warn!(def, seq, error = %e, "broadcast log entry unreadable; skipped");
            }
        }
    }
    Ok(out)
}

/// Checks a broadcast's limits.
///
/// # Errors
/// 39244; the directory's and the log's.
async fn check_limits(
    svc: &Arc<TenantServices>,
    eng: &EngineStreams,
    def: &Definition,
    publisher: TenantId,
    form: Form,
    records: &[ProduceRecord],
) -> Result<()> {
    let dcat = inherited::catalog(svc, def.declarer).await?;
    let mut ctx = dcat.object_ctx(&svc.dc, sprig_common::ids::ObjectId(def.object_id));
    if let Some(d) = dcat
        .databases
        .iter()
        .find(|d| d.name.eq_ignore_ascii_case(&def.db_name))
    {
        ctx = ctx.with_db(d.db_id);
    }
    let get =
        |k: &'static sprig_settings::Setting<u64>| svc.settings.get(k, &ctx, Some(&dcat.settings));
    let max_bytes = get(&s::BROADCAST_MAX_BYTES);
    for r in records {
        let (_, size) = sprig_streams::seg::kafka::record_size(r);
        if size > max_bytes {
            return Err(limit_err(&format!(
                "a broadcast record of {size} bytes is over inherit.broadcast_max_bytes \
                 ({max_bytes})"
            )));
        }
    }
    let per_hour = get(&s::BROADCASTS_PER_HOUR);
    let a = def.declarer.0;
    let mut t = begin(eng)?;
    let last = read_u64(&mut t, &keyed(a, SEQ, kind::COUNTERS, def.object_id))?;
    let since = sprig_inherit::msg::store::now_ms().saturating_sub(3_600_000);
    let recent = entries(
        &mut t,
        a,
        def.object_id,
        last.saturating_sub(per_hour),
        usize::try_from(per_hour.saturating_add(1)).unwrap_or(usize::MAX),
    )?
    .into_iter()
    .filter(|(_, e)| e.committed_ms >= since)
    .count() as u64;
    t.rollback();
    if recent >= per_hour {
        return Err(limit_err(&format!(
            "{}.{} took {recent} broadcasts in the last hour (inherit.broadcasts_per_hour = \
             {per_hour})",
            def.db_name, def.name
        )));
    }
    let max_members = get(&s::BROADCAST_MAX_MEMBERS);
    let m = inherited::broadcast::members(
        svc,
        def,
        publisher,
        form,
        sprig_inherit::msg::store::now_ms(),
    )
    .await?
    .len() as u64;
    if m > max_members {
        return Err(limit_err(&format!(
            "a broadcast would reach {m} members (inherit.broadcast_max_members = {max_members}); \
             publish per subtree (UNDER t) or per tenant"
        )));
    }
    Ok(())
}

/// Writes a broadcast's log entry: into `txn` (the publisher's engine
/// transaction) when given, else in a transaction of its own. The entry's
/// seq.
///
/// # Errors
/// 39244 (limits); the log's.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish(
    svc: &Arc<TenantServices>,
    eng: &EngineStreams,
    def: &Definition,
    publisher: TenantId,
    origin: &str,
    form: Form,
    records: &[ProduceRecord],
    txn: Option<&mut Txn>,
) -> Result<u64> {
    check_limits(svc, eng, def, publisher, form, records).await?;
    let a = def.declarer.0;
    let entry = Entry {
        publisher: publisher.0,
        origin: origin.to_owned(),
        form,
        committed_ms: sprig_inherit::msg::store::now_ms(),
        records: records.iter().map(Rec::of).collect(),
    };
    let body = serde_json::to_vec(&entry).map_err(|e| SprigError::internal(e.to_string()))?;
    let counter = Bytes::from(keyed(a, SEQ, kind::COUNTERS, def.object_id));
    let write = |t: &mut Txn, seq: u64| -> Result<()> {
        t.put(counter.to_vec(), seq.to_be_bytes().to_vec())?;
        t.put(entry_key(a, def.object_id, seq), body.clone())
    };
    let seq = if let Some(t) = txn {
        t.lock(&counter, LockRequest::write()).await?;
        let seq = read_u64(t, &counter)? + 1;
        write(t, seq)?;
        seq
    } else {
        let mut t = begin(eng)?;
        t.lock(&counter, LockRequest::write()).await?;
        let seq = read_u64(&mut t, &counter)? + 1;
        write(&mut t, seq)?;
        commit(t).await?;
        seq
    };
    let dc = svc.locator.dc_store();
    let k = listed_key(svc, def.key())?;
    dc.txn(sprig_meta::Txn {
        when: Vec::new(),
        then: vec![sprig_meta::Op::Put {
            key: k,
            value: Record::new(Listed { def: def.key() }).encode()?,
            lease: None,
        }],
        otherwise: Vec::new(),
    })
    .await?;
    metrics::counter!("sprig_inherit_broadcasts_total").increment(1);
    waker().notify_one();
    Ok(seq)
}

/// Starts this node's fan-out task (see the module docs).
pub(crate) fn start(svc: &Arc<TenantServices>) {
    static STARTED: OnceLock<()> = OnceLock::new();
    if STARTED.set(()).is_err() {
        return;
    }
    let weak = Arc::downgrade(svc);
    tokio::spawn(async move {
        let mut backoff: HashMap<(DefKey, TenantId), (Instant, Duration)> = HashMap::new();
        loop {
            let _ = tokio::time::timeout(Duration::from_secs(2), waker().notified()).await;
            let Some(svc) = weak.upgrade() else { return };
            let Some(eng) = crate::kafka::engine::streams() else {
                continue;
            };
            let Ok(list) = listed(&svc).await else {
                continue;
            };
            for def in list {
                if let Err(err) = Box::pin(fan_out(&svc, &eng, def, &mut backoff)).await {
                    tracing::debug!(def = %def, error = %err, "inherited stream broadcast fan-out");
                }
            }
        }
    });
}

async fn listed(svc: &TenantServices) -> Result<Vec<DefKey>> {
    let dc = svc.locator.dc_store();
    let prefix = dc.tier().key("inherit-bcast-engine/")?;
    let page = dc
        .list(
            &prefix,
            ListOpts {
                limit: 100_000,
                ..ListOpts::default()
            },
        )
        .await?;
    Ok(page
        .kvs
        .iter()
        .filter_map(|kv| Record::<Listed>::decode(&kv.value).ok().map(|r| r.body.def))
        .collect())
}

async fn unlist(svc: &TenantServices, def: DefKey) -> Result<()> {
    let dc = svc.locator.dc_store();
    dc.txn(sprig_meta::Txn {
        when: Vec::new(),
        then: vec![sprig_meta::Op::Delete(listed_key(svc, def)?)],
        otherwise: Vec::new(),
    })
    .await?;
    Ok(())
}

/// The definition `def` as its declarer's catalog has it now.
async fn definition(svc: &TenantServices, def: DefKey) -> Result<Option<Arc<Definition>>> {
    let cat = inherited::catalog(svc, def.tenant).await?;
    Ok(inherited::state_of(&cat)
        .defs
        .values()
        .find(|d| {
            d.object_id == def.object
                && matches!(d.kind, DefKind::Stream | DefKind::Exchange | DefKind::Queue)
        })
        .cloned())
}

/// The record header keeping a queue message's encoding.
const FMT_HEADER: &str = "x-sprig-fmt";
/// The record header keeping a queue message's properties.
const PROPS_HEADER: &str = "x-sprig-props";

/// A queue message as a log record: key = the routing key, value = the
/// body, the encoding and properties in two headers.
fn mq_record(m: &Message, key: &str) -> ProduceRecord {
    ProduceRecord {
        key: Some(key.as_bytes().to_vec()),
        value: Some(m.body.to_vec()),
        headers: vec![
            Header {
                key: FMT_HEADER.to_owned(),
                value: Some(vec![sprig_queues::msg::fmt_code(m.format)]),
            },
            Header {
                key: PROPS_HEADER.to_owned(),
                value: Some(m.props.to_vec()),
            },
        ],
        timestamp_ms: i64::try_from(sprig_inherit::msg::store::now_ms()).unwrap_or(0),
    }
}

/// [`mq_record`]'s message again, published to `exchange`.
fn mq_message(r: &ProduceRecord, exchange: &str) -> Result<Message> {
    let h = |k: &str| {
        r.headers
            .iter()
            .find(|h| h.key == k)
            .and_then(|h| h.value.clone())
            .unwrap_or_default()
    };
    sprig_queues::msg::rebuild(
        h(FMT_HEADER).first().copied().unwrap_or(0),
        exchange.to_owned(),
        String::from_utf8_lossy(r.key.as_deref().unwrap_or_default()).into_owned(),
        h(PROPS_HEADER).into(),
        r.value.clone().unwrap_or_default().into(),
    )
    .map_err(|e| SprigError::internal(e.to_string()))
}

fn streams() -> Result<Arc<EngineStreams>> {
    crate::kafka::engine::streams().ok_or_else(|| {
        SprigError::internal(
            "the broadcast log is kept on the SprigDB engine, which failed to start on this node; \
             see the node's log",
        )
    })
}

/// A broadcast of queue message `m` (routing key `key`, without its
/// `@*:` prefix) into exchange or queue definition `def`: its log entry,
/// in `txn` when given (the publisher's engine transaction). The seq.
///
/// # Errors
/// As [`publish`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_message(
    svc: &Arc<TenantServices>,
    def: &Definition,
    publisher: TenantId,
    origin: &str,
    form: Form,
    m: &Message,
    key: &str,
    txn: Option<&mut Txn>,
) -> Result<u64> {
    let eng = streams()?;
    publish(
        svc,
        &eng,
        def,
        publisher,
        origin,
        form,
        &[mq_record(m, key)],
        txn,
    )
    .await
}

/// Whether member `m` has an instance of `def` now.
async fn has_instance(
    svc: &TenantServices,
    eng: &EngineStreams,
    m: TenantId,
    def: &Definition,
) -> Result<bool> {
    if def.kind == DefKind::Stream {
        let full = format!("{}.{}", def.db_name, def.name);
        return Ok(eng.topic(m.0, &full)?.is_some());
    }
    // Instance rows aren't versioned: the store, not the snapshot.
    Ok(
        sprig_inherit::msg::MsgStore::new(Arc::clone(&svc.writers), m)
            .instance(def.key())
            .await?
            .is_some_and(|i| i.state == InstanceState::Active),
    )
}

/// Under `residency.cross_tenant_messaging_strict`: whether `publisher`'s
/// residency keeps its broadcasts out of member `m`'s home data center.
async fn kept_out(
    svc: &TenantServices,
    strict: bool,
    def: &Definition,
    publisher: TenantId,
    m: TenantId,
) -> bool {
    if !strict || m == publisher {
        return false;
    }
    let code = if def.kind == DefKind::Stream {
        SprigCode::StreamResidency
    } else {
        SprigCode::InheritResidency
    };
    // Anything but the residency refusal delivers (the directory read is
    // retried at the delivery).
    let Err(e) = inherited::check_residency(svc, publisher, m, code).await else {
        return false;
    };
    if e.code() != Some(code) {
        return false;
    }
    tracing::info!(def = %def.key(), member = %m, error = %e, "broadcast not delivered: residency");
    metrics::counter!("sprig_inherit_refused_total", "reason" => "residency").increment(1);
    true
}

/// One fan-out pass over definition `def`'s log.
#[allow(clippy::too_many_lines)]
async fn fan_out(
    svc: &Arc<TenantServices>,
    eng: &Arc<EngineStreams>,
    key: DefKey,
    backoff: &mut HashMap<(DefKey, TenantId), (Instant, Duration)>,
) -> Result<()> {
    let a = key.tenant.0;
    let Some(def) = definition(svc, key).await? else {
        // Dropped: nothing more to deliver; its entries go.
        clear(eng, a, key.object).await?;
        return unlist(svc, key).await;
    };
    if def.state != DefState::Active {
        return Ok(());
    }
    // The marks and the log are the declarer's: the node leading its unit
    // fans out (another node's moves would be refused, SE983).
    if !matches!(
        crate::node_engine::unit_leader(a),
        crate::node_engine::UnitLeader::Here | crate::node_engine::UnitLeader::Any
    ) {
        return Ok(());
    }
    let floor_key = keyed(a, FLOOR, kind::META, key.object);
    let (floor, newest, list) = {
        let mut t = begin(eng)?;
        let floor = read_u64(&mut t, &floor_key)?.max(1);
        let newest = read_u64(&mut t, &keyed(a, SEQ, kind::COUNTERS, key.object))?;
        let list = entries(&mut t, a, key.object, floor, PASS_ENTRIES)?;
        t.rollback();
        (floor, newest, list)
    };
    if list.is_empty() {
        return unlist(svc, key).await;
    }
    let g = group(key.object);
    let mut marks: HashMap<u64, i64> = eng
        .records()
        .offsets_on(a, &g)?
        .into_iter()
        .map(|(i, o)| (i, o.offset))
        .collect();
    let dcat = inherited::catalog(svc, key.tenant).await?;
    let ctx = dcat.setting_ctx(&svc.dc);
    let rate = svc.settings.get(
        &sprig_inherit::msg::settings::BROADCAST_RATE,
        &ctx,
        Some(&dcat.settings),
    );
    let pause = Duration::from_micros(1_000_000 / rate.max(1));
    let lex = LexOptions::mariadb();
    let strict = svc.settings.get(
        &s::CROSS_TENANT_MESSAGING_STRICT,
        &ctx,
        Some(&dcat.settings),
    ) == "on";
    let mut names: HashMap<TenantId, String> = HashMap::new();
    let mut blocked: std::collections::HashSet<TenantId> = std::collections::HashSet::new();
    let mut new_floor = floor;
    let mut contiguous = true;
    let mut tried: std::collections::BTreeSet<TenantId> = std::collections::BTreeSet::new();
    for (seq, entry) in &list {
        let seq = *seq;
        let members = inherited::broadcast::members(
            svc,
            &def,
            TenantId(entry.publisher),
            entry.form,
            entry.committed_ms,
        )
        .await?;
        let mut all = true;
        for m in members {
            let mark = marks.get(&m.0).copied().unwrap_or(1);
            if mark > i64::try_from(seq).unwrap_or(i64::MAX) {
                continue;
            }
            if blocked.contains(&m)
                || backoff
                    .get(&(key, m))
                    .is_some_and(|(at, _)| Instant::now() < *at)
            {
                all = false;
                blocked.insert(m);
                // Its lag keeps growing in the gauges while it waits.
                tried.insert(m);
                continue;
            }
            if entry.form.with_instance && !has_instance(svc, eng, m, &def).await? {
                continue;
            }
            tried.insert(m);
            let skip = kept_out(svc, strict, &def, TenantId(entry.publisher), m).await;
            let name = if let Some(n) = names.get(&m) {
                n.clone()
            } else {
                let n = inherited::tenant_name(svc, m).await?;
                names.insert(m, n.clone());
                n
            };
            match deliver(svc, eng, &def, m, &name, seq, mark, entry, &lex, skip).await {
                Ok(true) => {
                    marks.insert(m.0, i64::try_from(seq + 1).unwrap_or(i64::MAX));
                    backoff.remove(&(key, m));
                    metrics::counter!("sprig_inherit_broadcast_deliveries_total").increment(1);
                }
                Ok(false) => {
                    // Moved by another node's pass: read again next time.
                    all = false;
                    blocked.insert(m);
                }
                Err(e) => {
                    // A leader move or an election clears within seconds:
                    // never a long wait for one (SE983).
                    let cap = if e.retryable {
                        RETRYABLE_BACKOFF
                    } else {
                        MAX_BACKOFF
                    };
                    let wait = backoff
                        .get(&(key, m))
                        .map_or(Duration::from_secs(1), |(_, w)| (*w * 2).min(cap));
                    backoff.insert((key, m), (Instant::now() + wait, wait));
                    tracing::warn!(def = %key, member = %m, seq, error = %e, retry_in = ?wait, "broadcast delivery failed; the member's later broadcasts wait behind it");
                    all = false;
                    blocked.insert(m);
                }
            }
            tokio::time::sleep(pause).await;
        }
        if all && contiguous {
            new_floor = seq + 1;
        } else {
            contiguous = false;
        }
    }
    lag(key, newest, &list, &marks, &tried);
    if new_floor > floor {
        let retention_ms = svc
            .settings
            .get(
                &sprig_inherit::msg::settings::BROADCAST_RETENTION_HOURS,
                &ctx,
                Some(&dcat.settings),
            )
            .saturating_mul(3_600_000);
        let old = sprig_inherit::msg::store::now_ms().saturating_sub(retention_ms);
        let mut t = begin(eng)?;
        // The read first: a snapshot read after a write can't restart after
        // an uncertainty conflict, and the pass would end with 1213 (SE2262).
        let kept = entries(&mut t, a, key.object, 1, PASS_ENTRIES)?;
        t.put(floor_key.clone(), new_floor.to_be_bytes().to_vec())?;
        for (seq, e) in kept {
            if seq >= new_floor || e.committed_ms >= old {
                break;
            }
            t.delete(entry_key(a, key.object, seq))?;
        }
        commit(t).await?;
    }
    Ok(())
}

/// Each member's delivery lag after a pass (SE983):
/// `sprig_inherit_broadcast_member_lag_entries{def, member}` (entries it
/// has yet to take) and `sprig_inherit_broadcast_member_oldest_pending_seconds`
/// (how long the first of them has waited), for the members the pass
/// reached; and the largest of each over them, per definition.
fn lag(
    key: DefKey,
    newest: u64,
    list: &[(u64, Entry)],
    marks: &HashMap<u64, i64>,
    tried: &std::collections::BTreeSet<TenantId>,
) {
    let now = sprig_inherit::msg::store::now_ms();
    let (mut most, mut oldest) = (0u64, 0f64);
    for m in tried {
        let mark = u64::try_from(marks.get(&m.0).copied().unwrap_or(1)).unwrap_or(1);
        let behind = (newest + 1).saturating_sub(mark.max(1));
        let age = if behind == 0 {
            0.0
        } else {
            list.iter().find(|(s, _)| *s >= mark).map_or(0.0, |(_, e)| {
                #[allow(clippy::cast_precision_loss)] // seconds, for a gauge
                let secs = now.saturating_sub(e.committed_ms) as f64 / 1000.0;
                secs
            })
        };
        let (d, mm) = (key.to_string(), m.0.to_string());
        #[allow(clippy::cast_precision_loss)] // a count, for a gauge
        let behind_f = behind as f64;
        metrics::gauge!("sprig_inherit_broadcast_member_lag_entries", "def" => d.clone(), "member" => mm.clone())
            .set(behind_f);
        metrics::gauge!("sprig_inherit_broadcast_member_oldest_pending_seconds", "def" => d, "member" => mm)
            .set(age);
        most = most.max(behind);
        oldest = oldest.max(age);
    }
    #[allow(clippy::cast_precision_loss)] // a count, for a gauge
    let most_f = most as f64;
    metrics::gauge!("sprig_inherit_broadcast_lag_entries", "def" => key.to_string()).set(most_f);
    metrics::gauge!("sprig_inherit_broadcast_oldest_pending_seconds", "def" => key.to_string())
        .set(oldest);
}

/// Removes a dropped definition's log.
async fn clear(eng: &EngineStreams, a: u64, def: u64) -> Result<()> {
    let mut t = begin(eng)?;
    for (seq, _) in entries(&mut t, a, def, 0, 100_000)? {
        t.delete(entry_key(a, def, seq))?;
    }
    t.delete(keyed(a, FLOOR, kind::META, def))?;
    t.delete(keyed(a, SEQ, kind::COUNTERS, def))?;
    commit(t).await
}

/// One member's copy of entry `seq`: the mark moves from `mark` to the
/// next entry and the records go into its queue outbox, in one transaction
/// (with `skip`, only the mark moves); a stream's records go through
/// [`deliver_stream`]. `false` when the mark had moved.
#[allow(clippy::too_many_arguments)]
async fn deliver(
    svc: &Arc<TenantServices>,
    eng: &Arc<EngineStreams>,
    def: &Definition,
    m: TenantId,
    name: &str,
    seq: u64,
    mark: i64,
    entry: &Entry,
    lex: &LexOptions,
    skip: bool,
) -> Result<bool> {
    let id = format!("{}.{seq}", def.object_id);
    if !skip && def.kind == DefKind::Stream {
        return deliver_stream(svc, eng, def, m, name, seq, mark, entry, lex, &id).await;
    }
    let mut t = begin(eng)?;
    let mut queued = None;
    if !skip {
        // An exchange or queue: rows of the member's queue outbox on the
        // engine, which its vhost's forwarder routes with its bindings.
        let mcat = inherited::catalog(svc, m).await?;
        let chain = inherited::chain(svc, &mcat).await?;
        let (v, store) = inherited::mq::engine_vhost(svc, &chain, &def.db_name).await?;
        let exchange = if def.kind == DefKind::Exchange {
            def.name.clone()
        } else {
            String::new()
        };
        for r in &entry.records {
            let msg = mq_message(&r.record(), &exchange)?;
            let key = msg.routing_key.clone();
            let msg = inherited::mq::stamp(&msg, &key, name, &entry.origin)
                .map_err(|e| SprigError::internal(e.text))?;
            let msg = inherited::broadcast::with_header(&msg, BROADCAST_HEADER, &id)?;
            let row = inherited::mq::outbox_row(inherited::outbox::new_id(), &exchange, &msg);
            inherited::mq::txn_put(&mut t, store.txn_publish(&row))?;
        }
        queued = Some(v);
    }
    if !sprig_streams::seg::records::move_offset_on(
        &mut t,
        def.declarer.0,
        &group(def.object_id),
        m.0,
        0,
        0,
        if mark <= 1 { 0 } else { mark },
        i64::try_from(seq + 1).unwrap_or(i64::MAX),
        sprig_streams::seg::now_ms(),
    )
    .await?
    {
        t.rollback();
        return Ok(false);
    }
    commit(t).await?;
    if let Some(v) = queued {
        v.committed();
    }
    Ok(true)
}

/// One member's copy of entry `seq` into its stream instance (SE983).
/// The instance's partitions are in partition groups any node may lead,
/// and the mark in the declarer's unit, so the two can't be one
/// transaction: the records go first, through each group's leader
/// ([`crate::stream_peer::append_routed`]), as the definition's idempotent
/// producer ([`Producing`]); then one transaction in the declarer's unit
/// moves the mark and the producer's sequences. A crash between the two
/// delivers the entry again with the same sequences, which the log answers
/// as a duplicate: once per member, in broadcast order. `false` when the
/// mark had moved.
#[allow(clippy::too_many_arguments)]
async fn deliver_stream(
    svc: &Arc<TenantServices>,
    eng: &Arc<EngineStreams>,
    def: &Definition,
    m: TenantId,
    name: &str,
    seq: u64,
    mark: i64,
    entry: &Entry,
    lex: &LexOptions,
    id: &str,
) -> Result<bool> {
    super::streams::ensure_instance(svc, eng, m, def, lex).await?;
    let full = format!("{}.{}", def.db_name, def.name);
    let topic = eng
        .topic(m.0, &full)?
        .ok_or_else(|| SprigError::internal("an inherited stream instance went missing"))?;
    let parts = u32::try_from(topic.partitions.max(1)).unwrap_or(1);
    let mut by_part: BTreeMap<u32, Vec<ProduceRecord>> = BTreeMap::new();
    for (n, r) in entry.records.iter().enumerate() {
        let mut r = r.record();
        super::streams::stamp(&mut r, super::streams::TENANT_HEADER, name);
        super::streams::stamp(&mut r, super::streams::ORIGIN_HEADER, &entry.origin);
        super::streams::stamp(&mut r, BROADCAST_HEADER, id);
        let p = match r.key.as_deref() {
            Some(k) => sprig_streams::partition::for_key(k, parts).0,
            None => u32::try_from(n).unwrap_or(0) % parts,
        };
        by_part.entry(p).or_default().push(r);
    }
    produce_entry(
        eng,
        def.declarer.0,
        def.object_id,
        m.0,
        topic.stream_id,
        seq,
        mark,
        &by_part,
        |batches| crate::stream_peer::append_routed(eng, entry.publisher, batches),
    )
    .await
}

/// The member's mark (`expect`: 0 for none) and the definition's producer
/// state for it, as they are now.
fn mark_and_producer(
    eng: &EngineStreams,
    a: u64,
    def: u64,
    m: u64,
) -> Result<(i64, Option<Producing>)> {
    let mut t = begin(eng)?;
    // The producer first, then the mark: a delivery moves both in one
    // commit, so a mark read unmoved means the producer read is the one
    // that goes with it.
    let st = t
        .read_current(&producing_key(a, def, m))?
        .and_then(|b| serde_json::from_slice::<Producing>(&b).ok());
    let have = sprig_streams::seg::records::read_offset_on(&mut t, a, &group(def), m, 0, 0)?;
    t.rollback();
    Ok((have, st))
}

/// [`deliver_stream`]'s produce step: entry `seq`'s records `by_part`
/// into member `m`'s instance `stream`, as definition `def`'s producer,
/// for a pass that read the member's mark as `mark`; `append` sends the
/// batches (through each group's leader, live). `false` when the mark had
/// moved.
///
/// A batch's sequences come from the producer state that goes with the
/// mark the delivery moves, so every try of one entry sends the same
/// ones. A pass behind another (its mark read before the other's moves,
/// as a node that led the declarer's unit may still run one after a
/// leader move) stops before it appends: it would send entry `seq` at the
/// sequences of a later entry, which the log appends (the entry twice)
/// and then answers that later entry's batch as a duplicate (never
/// delivered) (SE2366).
#[allow(clippy::too_many_arguments)]
async fn produce_entry<F, Fut>(
    eng: &EngineStreams,
    a: u64,
    def: u64,
    m: u64,
    stream: u64,
    seq: u64,
    mark: i64,
    by_part: &BTreeMap<u32, Vec<ProduceRecord>>,
    append: F,
) -> Result<bool>
where
    F: FnOnce(Vec<KeyedBatch>) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<i64>>>,
{
    let expect = if mark <= 1 { 0 } else { mark };
    let (have, read) = mark_and_producer(eng, a, def, m)?;
    if have != expect {
        return Ok(false);
    }
    let mut st = read.clone().unwrap_or_default();
    if st.stream != stream {
        st = Producing {
            stream,
            ..Producing::default()
        };
    }
    let (batches, next) = producer_batches(&st, producer_id(def), (m, stream), by_part)?;
    if let Err(e) = append(batches).await {
        if crate::stream_peer::producer_refused(&e) {
            // The log keeps no state of this producer that fits (expired
            // over a long stop, or the instance was made again): a new
            // epoch, from sequence 0, on the next try. Only over the state
            // this try used, with the mark where it was: a pass that moved
            // on (or started the epoch already) keeps its own (SE2366).
            let mut t = begin(eng)?;
            let pkey = Bytes::from(producing_key(a, def, m));
            t.lock(&pkey, LockRequest::write()).await?;
            let now = t
                .read_current(&pkey)?
                .and_then(|b| serde_json::from_slice::<Producing>(&b).ok());
            let still =
                sprig_streams::seg::records::read_offset_on(&mut t, a, &group(def), m, 0, 0)?;
            if now == read && still == expect {
                let fresh = Producing {
                    stream,
                    epoch: st.epoch.saturating_add(1),
                    seqs: BTreeMap::new(),
                };
                t.put(
                    pkey.to_vec(),
                    serde_json::to_vec(&fresh).unwrap_or_default(),
                )?;
                commit(t).await?;
                metrics::counter!("sprig_inherit_broadcast_producer_epochs_total").increment(1);
            } else {
                t.rollback();
            }
        }
        return Err(e);
    }
    let mut t = begin(eng)?;
    t.put(
        producing_key(a, def, m),
        serde_json::to_vec(&next).unwrap_or_default(),
    )?;
    if !sprig_streams::seg::records::move_offset_on(
        &mut t,
        a,
        &group(def),
        m,
        0,
        0,
        expect,
        i64::try_from(seq + 1).unwrap_or(i64::MAX),
        sprig_streams::seg::now_ms(),
    )
    .await?
    {
        t.rollback();
        return Ok(false);
    }
    commit(t).await?;
    Ok(true)
}

/// With `inherit.broadcast_replay = on` on `def`: the entries still in its
/// log that member `t` was below the publisher (and inside `UNDER`) for,
/// delivered into `t`'s new instance in order, each once (the member's
/// mark).
pub(crate) fn replay(
    svc: Arc<TenantServices>,
    def: Arc<Definition>,
    t: TenantId,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(async move {
        match Box::pin(replay_inner(&svc, &def, t)).await {
            Ok(0) => {}
            Ok(n) => {
                tracing::info!(tenant = %t, def = %def.key(), replayed = n, "broadcasts replayed into a new instance");
            }
            Err(e) => {
                tracing::warn!(tenant = %t, def = %def.key(), error = %e, "broadcast replay failed");
            }
        }
    })
}

async fn replay_inner(svc: &Arc<TenantServices>, def: &Definition, t: TenantId) -> Result<usize> {
    let dcat = inherited::catalog(svc, def.declarer).await?;
    let mut ctx = dcat.object_ctx(&svc.dc, sprig_common::ids::ObjectId(def.object_id));
    if let Some(d) = dcat
        .databases
        .iter()
        .find(|d| d.name.eq_ignore_ascii_case(&def.db_name))
    {
        ctx = ctx.with_db(d.db_id);
    }
    if svc
        .settings
        .get(&s::BROADCAST_REPLAY, &ctx, Some(&dcat.settings))
        != "on"
    {
        return Ok(0);
    }
    let eng = streams()?;
    let a = def.declarer.0;
    let path = inherited::dir_entry(svc, t)
        .await?
        .map(|e| e.path_ids())
        .unwrap_or_default();
    let name = inherited::tenant_name(svc, t).await?;
    let strict = svc.settings.get(
        &s::CROSS_TENANT_MESSAGING_STRICT,
        &ctx,
        Some(&dcat.settings),
    ) == "on";
    let lex = LexOptions::mariadb();
    let marks_of = group(def.object_id);
    let mut replayed = 0;
    let mut mark = eng
        .records()
        .offsets_on(a, &marks_of)?
        .into_iter()
        .find(|(i, _)| *i == t.0)
        .map_or(1, |(_, o)| o.offset)
        .max(1);
    let mut from = u64::try_from(mark).unwrap_or(1);
    loop {
        let page = {
            let mut tx = begin(&eng)?;
            let l = entries(&mut tx, a, def.object_id, from, PASS_ENTRIES)?;
            tx.rollback();
            l
        };
        let Some(last) = page.last().map(|(q, _)| *q) else {
            return Ok(replayed);
        };
        for (seq, e) in &page {
            let below = t.0 == e.publisher || path.contains(&e.publisher);
            let inside = e.form.under.is_none_or(|u| path.contains(&u));
            if !(below && inside) {
                continue;
            }
            let skip = kept_out(svc, strict, def, TenantId(e.publisher), t).await;
            if !deliver(svc, &eng, def, t, &name, *seq, mark, e, &lex, skip).await? {
                // The fan-out took it meanwhile: it goes on from there.
                return Ok(replayed);
            }
            mark = i64::try_from(seq + 1).unwrap_or(i64::MAX);
            replayed += 1;
        }
        if page.len() < PASS_ENTRIES || last == u64::MAX {
            return Ok(replayed);
        }
        from = last + 1;
    }
}

/// One row of `SHOW INHERITED BROADCASTS`.
pub(crate) type ShowRow = Vec<Option<String>>;

/// `SHOW INHERITED BROADCASTS FOR kind db.name` over the engine log: the
/// newest 1,000 entries still kept, newest first. `Delivered` counts the
/// members whose mark is past the entry; `Pending` the members in reach
/// not yet past it while the entry is above the floor.
///
/// # Errors
/// The log's and the directory's.
pub(crate) async fn show(svc: &Arc<TenantServices>, def: &Definition) -> Result<Vec<ShowRow>> {
    let eng = streams()?;
    let a = def.declarer.0;
    let (floor, list) = {
        let mut t = begin(&eng)?;
        let floor = read_u64(&mut t, &keyed(a, FLOOR, kind::META, def.object_id))?.max(1);
        let newest = read_u64(&mut t, &keyed(a, SEQ, kind::COUNTERS, def.object_id))?;
        let list = entries(
            &mut t,
            a,
            def.object_id,
            newest.saturating_sub(999).max(1),
            1000,
        )?;
        t.rollback();
        (floor, list)
    };
    let marks: Vec<i64> = eng
        .records()
        .offsets_on(a, &group(def.object_id))?
        .into_iter()
        .map(|(_, o)| o.offset)
        .collect();
    let mut rows = Vec::with_capacity(list.len());
    for (seq, e) in list.into_iter().rev() {
        let past = i64::try_from(seq).unwrap_or(i64::MAX);
        let delivered = marks.iter().filter(|o| **o > past).count();
        let done = seq < floor;
        let pending = if done {
            0
        } else {
            inherited::broadcast::members(svc, def, TenantId(e.publisher), e.form, e.committed_ms)
                .await?
                .len()
                .saturating_sub(delivered)
        };
        rows.push(vec![
            Some(format!("{}.{seq}", def.object_id)),
            Some(e.publisher.to_string()),
            Some(e.committed_ms.to_string()),
            Some(
                if e.form.with_instance {
                    "with_instance"
                } else {
                    "all"
                }
                .to_owned(),
            ),
            e.form.under.map(|u| u.to_string()),
            Some(if done { "delivered" } else { "fanning_out" }.to_owned()),
            Some(delivered.to_string()),
            Some("0".to_owned()),
            None,
            Some(pending.to_string()),
        ]);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_keep_their_bytes_in_the_log() {
        let r = ProduceRecord {
            key: Some(b"k\x00\xff".to_vec()),
            value: None,
            headers: vec![
                Header {
                    key: "h".into(),
                    value: Some(b"v".to_vec()),
                },
                Header {
                    key: "n".into(),
                    value: None,
                },
            ],
            timestamp_ms: 42,
        };
        let back = Rec::of(&r).record();
        assert_eq!(back, r);
    }

    #[test]
    fn entries_sort_by_definition_then_seq() {
        let a = entry_key(7, 3, 2);
        let b = entry_key(7, 3, 10);
        let c = entry_key(7, 4, 1);
        assert!(a < b && b < c);
        assert!(keyed(7, LOG, kind::META, 4) <= c);
    }

    /// One partition of a member's instance under the log's own
    /// idempotence rules ([`PartState`]), and the entries its appended
    /// batches carried, in order.
    struct Log {
        part: std::sync::Mutex<sprig_streams::seg::part::PartState>,
        appended: std::sync::Mutex<Vec<String>>,
        _dir: sprig_streams::seg::testing::TempDir,
    }

    impl Log {
        fn new() -> Self {
            let dir = sprig_streams::seg::testing::TempDir::new("bcast-producer");
            let seal = sprig_engine::crypt::sealer_for_tenant(None, M);
            Self {
                part: std::sync::Mutex::new(sprig_streams::seg::part::PartState::new(
                    dir.path().to_path_buf(),
                    seal,
                )),
                appended: std::sync::Mutex::new(Vec::new()),
                _dir: dir,
            }
        }

        /// The append as the partition's leader answers it.
        fn append(&self, batches: Vec<KeyedBatch>) -> Result<Vec<i64>> {
            use sprig_streams::seg::part::Outcome;
            let mut bases = Vec::new();
            for (_, mut bytes) in batches {
                let entry = sprig_streams::seg::testing::records_of(&bytes)
                    .first()
                    .and_then(|r| r.2.clone())
                    .map(|v| String::from_utf8(v).unwrap())
                    .unwrap();
                let mut part = self.part.lock().unwrap();
                match part
                    .append(&mut bytes, 0, 1, false, 1 << 20, 4096, None)
                    .unwrap()
                {
                    Outcome::Appended { base, .. } => {
                        self.appended.lock().unwrap().push(entry);
                        bases.push(base);
                    }
                    Outcome::Duplicate { base, .. } => bases.push(base),
                    Outcome::Refused { code, message } => {
                        return Err(SprigError::internal(format!(
                            "stream publish: {message} ({code})"
                        )));
                    }
                }
            }
            Ok(bases)
        }

        fn entries(&self) -> Vec<String> {
            self.appended.lock().unwrap().clone()
        }
    }

    const A: u64 = 41;
    const DEF: u64 = 9;
    const M: u64 = 42;
    const STREAM: u64 = 7;

    struct Bed {
        eng: EngineStreams,
        _engine: sprig_engine::Engine,
        _dir: sprig_streams::seg::testing::TempDir,
    }

    fn bed() -> Bed {
        let dir = sprig_streams::seg::testing::TempDir::new("bcast-marks");
        let mut c = sprig_engine::EngineConfig::new(dir.path().join("engine"));
        c.store = sprig_engine::StoreKind::Mem;
        c.log.sync = sprig_engine::log::SyncMode::Off;
        c.checkpoint_interval = Duration::ZERO;
        let engine = sprig_engine::Engine::open(c).unwrap();
        let eng = EngineStreams::open(
            &engine,
            dir.path().join("streams"),
            sprig_streams::seg::SegConfig::default(),
            sprig_proto_kafka::topics::TopicDefaults::default(),
        )
        .unwrap();
        Bed {
            eng,
            _engine: engine,
            _dir: dir,
        }
    }

    /// Entry `seq`'s one record (`b<seq>`), on partition 0.
    fn records(seq: u64) -> BTreeMap<u32, Vec<ProduceRecord>> {
        let r = ProduceRecord {
            key: None,
            value: Some(format!("b{seq}").into_bytes()),
            headers: Vec::new(),
            timestamp_ms: 1,
        };
        BTreeMap::from([(0, vec![r])])
    }

    /// Entry `seq` delivered by a pass that read the member's mark as
    /// `mark`, its batches sent to `log`.
    async fn produce(b: &Bed, log: &Log, seq: u64, mark: i64) -> Result<bool> {
        produce_entry(
            &b.eng,
            A,
            DEF,
            M,
            STREAM,
            seq,
            mark,
            &records(seq),
            |batches| async move { log.append(batches) },
        )
        .await
    }

    /// SE2366: a pass behind another (it read the member's mark before
    /// the other moved it, as the former leader of the declarer's unit
    /// may, after a leader move) never sends an entry at a later entry's
    /// sequences: the log would append it twice and then answer the
    /// later entry as a duplicate, never delivered (b40 read twice and
    /// b43 in 5 of 6 members, `broadcast_fan_out_survives_a_kill_of_its_gateway`).
    #[tokio::test]
    async fn a_pass_behind_another_never_sends_an_entry_at_a_later_ones_sequence() {
        let b = bed();
        let log = Log::new();
        assert!(produce(&b, &log, 1, 1).await.unwrap());
        assert!(produce(&b, &log, 2, 2).await.unwrap());
        // The pass behind: entry 1 again, its mark read as 1.
        assert!(!produce(&b, &log, 1, 1).await.unwrap());
        assert!(produce(&b, &log, 3, 3).await.unwrap());
        assert_eq!(log.entries(), ["b1", "b2", "b3"]);
    }

    /// The pass behind that read the mark just before the other's moves
    /// sends the entry at its own sequences: a duplicate, and no mark
    /// moved twice.
    #[tokio::test]
    async fn a_pass_overtaken_while_it_sends_sends_a_duplicate() {
        let b = bed();
        let log = &Log::new();
        let bed = &b;
        let behind = produce_entry(
            &b.eng,
            A,
            DEF,
            M,
            STREAM,
            1,
            1,
            &records(1),
            |batches| async move {
                // The other pass delivers entries 1 and 2 meanwhile.
                assert!(produce(bed, log, 1, 1).await.unwrap());
                assert!(produce(bed, log, 2, 2).await.unwrap());
                log.append(batches)
            },
        )
        .await
        .unwrap();
        assert!(!behind);
        assert!(produce(bed, log, 3, 3).await.unwrap());
        assert_eq!(log.entries(), ["b1", "b2", "b3"]);
    }

    /// A refusal starts a new producer epoch only over the state the
    /// refused try used: a pass behind whose old epoch is refused leaves
    /// the epoch another pass started (and has delivered in) alone, or
    /// that pass's next entry would go at sequence 0 again, a duplicate
    /// never delivered.
    #[tokio::test]
    async fn a_refusal_behind_another_pass_keeps_its_producer() {
        let b = bed();
        let log = &Log::new();
        let bed = &b;
        // A producer state the log no longer holds (it expired): sequence
        // 5 first is refused.
        let mut t = begin(&b.eng).unwrap();
        let stale = Producing {
            stream: STREAM,
            epoch: 0,
            seqs: BTreeMap::from([(0, 5)]),
        };
        t.put(
            producing_key(A, DEF, M),
            serde_json::to_vec(&stale).unwrap(),
        )
        .unwrap();
        commit(t).await.unwrap();
        let behind = produce_entry(
            &b.eng,
            A,
            DEF,
            M,
            STREAM,
            1,
            1,
            &records(1),
            |batches| async move {
                // The other pass: refused, a new epoch, entry 1 in it.
                let e = produce(bed, log, 1, 1).await.unwrap_err();
                assert!(crate::stream_peer::producer_refused(&e), "{e}");
                assert!(produce(bed, log, 1, 1).await.unwrap());
                // This try's batch (epoch 0) now meets epoch 1.
                log.append(batches)
            },
        )
        .await;
        let e = behind.unwrap_err();
        assert!(crate::stream_peer::producer_refused(&e), "{e}");
        assert!(produce(bed, log, 2, 2).await.unwrap());
        assert_eq!(log.entries(), ["b1", "b2"]);
    }
}
