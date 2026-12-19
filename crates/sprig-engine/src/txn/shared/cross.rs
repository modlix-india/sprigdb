//! Commits across units: prepare records in the participants, a
//! transaction record in the anchor unit as the commit point, and
//! resolution afterwards.
//!
//! A transaction whose writes (or notes) fall in several units commits in
//! steps, each a log entry of one unit, so the protocol works on any
//! [`crate::log::Consensus`], replicated or not:
//!
//! 1. **Prepare.** Each participant (every unit but the anchor) gets a
//!    prepare record: its writes, notes and plain writes, and the other keys
//!    of the unit the transaction holds exclusively. The anchor is the unit
//!    with the most writes, so the fewest bytes are written twice.
//! 2. **Commit point.** The anchor's entry carries the anchor's own writes
//!    at the commit timestamp and the transaction record
//!    `COMMITTED(cts)`. Once that entry is durable the transaction has
//!    committed; until then it hasn't.
//! 3. **Resolve.** Each participant's entry applies its writes at the same
//!    commit timestamp and deletes its prepare record. When every
//!    participant is resolved, the record is deleted.
//!
//! **Waiting between steps.** On a log that makes entries durable in the
//! order they were proposed across units (the single-node log), the steps
//! are queued at once: a crash keeps a prefix, and every prefix recovers to
//! all or nothing. Otherwise the coordinator first writes the record as
//! `PENDING`, waits until it and every prepare record are durable, together
//! with every pending version the transaction read on another unit (the
//! commit dependency of early lock release), and only then writes the
//! commit point; participants are resolved once the commit point is
//! durable.
//!
//! **Readers.** Before the commit point a reader's view is older than any
//! commit timestamp the transaction can still take, so it simply doesn't see
//! the prepared writes; a locking reader or writer waits on the
//! transaction's exclusive locks, which it keeps until every participant is
//! resolved. From the commit point on, the participants' writes sit in the
//! pending overlay at the commit timestamp, tied to the commit point's
//! entry, until their own entries replace them.
//!
//! **Units with leaders (a replicated log).** There each unit's entries are
//! proposed by the node that leads it, leaderships move, and an entry a
//! node proposed can be lost to the next leader. So:
//!
//! - The outcome is what the anchor's log says. Only the anchor's leader
//!   may decide a transaction nobody finished: it writes `ABORTED` through
//!   the anchor's log, in the term in which it read the record
//!   ([`CommitPath::propose_led`]), and only when no coordinator on it is
//!   still running the transaction. Nobody infers an abort from a record
//!   it cannot find.
//! - A participant is finished by its own leader: the coordinator while it
//!   leads the unit, otherwise whichever node leads it next. A node that
//!   takes a unit's leadership reads the unit's prepare records back
//!   ([`TxnShared::load_cross_led`]), takes their locks again, and finishes
//!   each once its own copy of the anchor's record says `COMMITTED` or
//!   `ABORTED` (a final record never changes, so a copy that lags is only
//!   late). The finishing entry deletes the prepare record with the same
//!   write, and is proposed only while the prepare record is still there
//!   and in the term in which that was read: a participant is applied
//!   exactly once. An abort's finishing entry (the deletion alone) is
//!   proposed even when the record isn't there yet: the coordinator may
//!   have given up while the unit's prepare entry was on its way, and the
//!   deletion, behind it in the unit's log, removes it if it lands
//!   (SE1826).
//! - A participant counts as finished once its finishing entry is applied,
//!   not once it is proposed: a lost entry is proposed again.
//! - The record goes once the anchor's leader knows every participant
//!   finished (it applied their finishing entries itself, or it leads them
//!   and their prepare records are gone). Otherwise it stays.
//!
//! **Stale transactions.** A `PENDING` transaction whose coordinator is gone,
//! or silent for too long, is aborted by compare-and-set on its record,
//! under the anchor unit's commit latch, where the coordinator's own
//! commit-point step checks the record too: exactly one of them wins. After
//! a restart every unfinished transaction is resolved before the first new
//! one: a committed record finishes its participants; a pending or missing
//! one aborts them.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use sprig_common::{Result, SprigError};

use super::{TxnShared, lock_or_recover};
use crate::keys::{self, KeyRange};
use crate::locks::TxnId;
use crate::log::{Durability, Payload};
use crate::store::{Cf, IterOpts, ReadTier};
use crate::txn::CommitPath;
use crate::txn::durable::DurableTicket;
use crate::txn::hlc::Ts;
use crate::txn::mvcc::encode_value_into;
use crate::txn::participant::{
    ASK_OUTCOME_MS, OutcomeReq, PartRef, PrepareReq, REPUSH_MS, RemoteOutcome, ResolveReq,
    UnitParticipant,
};
use crate::txn::transaction::Extra;

/// How long a `PENDING` transaction may go without reaching its commit
/// point before a resolver aborts it (unless the stale time is set).
const STALE_MS: u64 = 30_000;

/// How long a prepared transaction may stay without an outcome in this
/// node's copy of the anchor's log, where another node leads the anchor,
/// before this node asks for the anchor's leadership to decide it.
const ASK_ANCHOR_MS: u64 = 2_000;

const RECORD: &[u8] = b"tr:";
/// The field of a unit's bookkeeping under which its prepare records are
/// kept (the store's apply path watches them: see `Engine::follower_read`).
pub(crate) const PREPARE: &[u8] = b"tp:";
const FORMAT: u8 = 1;

/// A point in the protocol where a test can stop the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrossStage {
    /// The prepare records are queued (durable, when the log needs waits).
    Prepared,
    /// The commit point is queued.
    CommitPoint,
    /// About to resolve the participant unit.
    Resolve(u64),
    /// A finished commit's locks are about to go on this node, the
    /// coordinator's or a participant's, at once or once its entries are
    /// durable. The fault's answer is ignored: a test reads the node's
    /// state here (SE2706). Only in this crate's unit tests: it costs
    /// nothing elsewhere.
    #[cfg(test)]
    Release,
}

/// What a test makes happen at a [`CrossStage`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrossFault {
    /// Nothing: the coordinator goes on.
    Go,
    /// The coordinator stops here as if its process had died: the commit
    /// call fails, and what it left is finished by a resolver or by
    /// recovery.
    CoordinatorLost,
    /// The participant's resolution is lost on the way (only at
    /// [`CrossStage::Resolve`]); a resolver redoes it later. On a unit
    /// with a leader this node's resolver loses it too while the fault is
    /// set (another node that takes the unit finishes it).
    Drop,
}

/// A test's choice of fault per stage.
pub type CrossFaults = Arc<dyn Fn(CrossStage) -> CrossFault + Send + Sync>;

/// The transaction record's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Pending,
    Committed(Ts),
    Aborted,
}

impl Outcome {
    /// `Some(true)`: committed; `Some(false)`: aborted; `None`: not known.
    fn committed(self) -> Option<bool> {
        match self {
            Outcome::Pending => None,
            Outcome::Committed(_) => Some(true),
            Outcome::Aborted => Some(false),
        }
    }
}

/// One unit's share of a commit across units.
#[derive(Debug, Clone, Default)]
pub(super) struct Share {
    pub(super) writes: Vec<(Bytes, Option<Bytes>)>,
    pub(super) extras: Vec<Extra>,
    pub(super) delete: Option<Vec<u8>>,
    /// Other keys of the unit the transaction holds exclusively.
    pub(super) locks: Vec<Bytes>,
}

impl Share {
    fn size(&self) -> usize {
        self.writes
            .iter()
            .map(|(k, v)| k.len() + 24 + v.as_ref().map_or(0, Bytes::len))
            .sum::<usize>()
            + self
                .extras
                .iter()
                .map(|e| match e {
                    Extra::Note(_, b) => b.len() + 8,
                    Extra::Put(_, k, v) => k.len() + v.len() + 8,
                    Extra::Delete(_, k) => k.len() + 8,
                })
                .sum::<usize>()
    }

    /// The entry that applies this share at `cts`.
    fn payload(&self, cts: Ts) -> Payload {
        let mut p = Payload::with_capacity(self.size() + 64);
        let mut val = Vec::new();
        for (k, v) in &self.writes {
            val.clear();
            encode_value_into(&mut val, v.as_deref());
            p.put(Cf::Data, &keys::versioned(k, cts), &val);
        }
        if let Some(k) = &self.delete {
            p.delete(Cf::Data, k);
        }
        for n in &self.extras {
            match n {
                Extra::Note(_, b) => p.note(b),
                Extra::Put(cf, k, v) => p.put(*cf, k, v),
                Extra::Delete(cf, k) => p.delete(*cf, k),
            }
        }
        p
    }
}

/// A commit across units the node knows of: its coordinator's, or one
/// recovery found unfinished.
#[derive(Debug)]
#[allow(clippy::struct_excessive_bools)]
struct Cross {
    /// The lock owner.
    txn: TxnId,
    /// More lock owners: a participant entry for several units of one
    /// transaction prepared here, each by its own proxy (SE1628).
    also: Vec<TxnId>,
    outcome: Outcome,
    units: Vec<u64>,
    /// Participants not yet resolved (or, after an abort, whose prepare
    /// record isn't deleted yet).
    unresolved: BTreeMap<u64, Share>,
    /// The commit point's entry (`Ready` once known durable).
    point: DurableTicket,
    /// The entry that wrote `ABORTED` into the record.
    abort: DurableTicket,
    /// The participants' finishing entries.
    finished: Vec<DurableTicket>,
    /// A live coordinator is driving it; resolvers leave it alone (except
    /// to abort it when it is stale).
    coordinated: bool,
    started_ms: u64,
    /// Whether the anchor holds a record for it.
    has_record: bool,
    /// Whether its locks were released.
    released: bool,
    durability: Option<Durability>,
    /// Participants whose finishing entry (the resolution or, after an
    /// abort, the deletion of the prepare record) is proposed and not yet
    /// known applied: the share, to propose again if the entry is lost,
    /// and the entry.
    resolving: BTreeMap<u64, (Share, DurableTicket)>,
    /// Participants this node saw finished: its own finishing entry for
    /// them was applied, or it leads them and their prepare record is gone.
    done: std::collections::BTreeSet<u64>,
    /// Units with leaders only. Its outcome is taken from the anchor's
    /// record rather than from this node's memory: it was read back from
    /// the store (a unit's leadership taken here, a restart), or its
    /// coordinator stopped before it knew the outcome.
    loaded: bool,
    /// Units with leaders only. The outcome is final and known here.
    sure: bool,
    /// When this node last asked for the anchor's leadership to decide it
    /// (or, with S2, the anchor's leader for the outcome).
    asked_ms: u64,
    /// S2: participant units led by other nodes. Their resolution is
    /// pushed to their leaders (`UnitPeer.Resolve`), never proposed here;
    /// each stays in `unresolved` until its leader says it is finished.
    remote: std::collections::BTreeSet<u64>,
    /// When a resolution was last pushed to each remote unit (physical ms).
    pushed: BTreeMap<u64, u64>,
    /// S2: this node's part of a transaction coordinated on another node
    /// (a participant entry): finished once the coordinator's resolution
    /// or the anchor's outcome arrives.
    part: bool,
    /// S2, a participant entry: its prepare timestamp. Reads of its unit
    /// at or above it wait for its outcome; reads below don't (SE1608).
    prepared_at: Ts,
}

impl Cross {
    /// Its lock owners here: `txn` and `also`.
    fn owners(&self) -> Vec<TxnId> {
        std::iter::once(self.txn)
            .chain(self.also.iter().copied())
            .collect()
    }
}

/// The participant units led elsewhere of a commit across units (S2):
/// each with the participant that reaches its leader and the transaction's
/// part there.
pub(crate) type Remotes = BTreeMap<u64, (Arc<dyn UnitParticipant>, PartRef)>;

/// What a participant's background call reported (S2), applied by the next
/// resolver pass.
enum Note {
    /// A remote unit's leader finished its part (or didn't yet).
    Resolved {
        key: (u64, u64),
        unit: u64,
        finished: bool,
    },
    /// The anchor's leader told the outcome.
    Outcome {
        key: (u64, u64),
        outcome: RemoteOutcome,
    },
}

/// A participant call a resolver pass decided on, made once it has let go
/// of the table's lock (an in-process participant answers at once).
enum Call {
    Resolve(ResolveReq),
    Ask(OutcomeReq),
    /// Holders an XA part's rows met when they passed to their own owners,
    /// besides the commit's own: checked once the table is unlocked
    /// (SE2334).
    Restored(Vec<(TxnId, Bytes)>),
}

/// The node's commits across units in progress, and the test switches.
pub(crate) struct CrossTable {
    /// Ordered, so a resolver's proposals come in the same order on every
    /// run (the simulator compares runs).
    map: Mutex<BTreeMap<(u64, u64), Cross>>,
    open: AtomicUsize,
    wait: AtomicBool,
    stale_ms: AtomicU64,
    faults: Mutex<Option<CrossFaults>>,
    /// Units whose leadership this node is taking right now: their
    /// prepare records are read back, and they count as led here for the
    /// resolver, before the unit's leader epoch is set.
    taking: Mutex<Vec<u64>>,
    /// S2: what participants' background calls reported.
    inbox: Arc<Mutex<Vec<Note>>>,
}

impl Default for CrossTable {
    fn default() -> Self {
        Self {
            map: Mutex::new(BTreeMap::new()),
            open: AtomicUsize::new(0),
            wait: AtomicBool::new(false),
            stale_ms: AtomicU64::new(STALE_MS),
            faults: Mutex::new(None),
            taking: Mutex::new(Vec::new()),
            inbox: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl std::fmt::Debug for CrossTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CrossTable")
            .field("open", &self.open.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// What a commit across units leaves the caller.
pub(crate) struct Committed {
    /// The commit timestamp.
    pub(crate) cts: Ts,
    /// What the reply waits for.
    pub(crate) ticket: DurableTicket,
    /// Entries queued after the reply's (the participants' resolutions on a
    /// log that needs waits): their tickets name each unit's entry.
    pub(crate) later: DurableTicket,
}

// ----- records ---------------------------------------------------------------

/// Whether `unit` holds a prepare record: its part of a commit across units
/// that isn't resolved there yet, which lands later with the transaction's
/// commit timestamp (the per-tenant change-feed merge holds the unit's
/// frontier while one is there, SE1681).
///
/// # Errors
/// The store failed.
pub fn has_prepare_records(store: &dyn crate::store::SortedStore, unit: u64) -> Result<bool> {
    let r = keys::KeyRange::prefix(&keys::unit_meta_key(unit, PREPARE));
    let mut it = store.iter(crate::store::Cf::Data, crate::store::IterOpts::range(&r));
    it.seek(&r.start);
    let found = it.valid();
    it.status()?.expect_ready()?;
    Ok(found)
}

/// What finishes each prepare record of `unit` left in `store` by a
/// restore's replay (N2 M17 step 6, SE1940): a replay to a moment `T` stops
/// at the first entry above it, so a participant's finishing entry, which
/// can come after later entries, may be missing. The anchor's restored
/// record decides, as at a restart: `COMMITTED(cts)` (its commit point is
/// at or below `T`, or it wasn't restored) gives the share's writes at
/// `cts` and the prepare record's delete; a pending or missing record gives
/// the delete alone. One payload per prepare record, in key order, with the
/// commit timestamp it applied at (`None`: dropped).
///
/// # Errors
/// The store failed, or a record doesn't decode.
pub fn finish_prepared(
    store: &dyn crate::store::SortedStore,
    unit: u64,
) -> Result<Vec<(Vec<u8>, Option<u64>)>> {
    let prefix = keys::unit_meta_key(unit, PREPARE);
    let r = keys::KeyRange::prefix(&prefix);
    let mut found: Vec<(u64, u64, Vec<u8>)> = Vec::new();
    {
        let mut it = store.iter(Cf::Data, crate::store::IterOpts::range(&r));
        it.seek(&r.start);
        while it.valid() {
            let id = &it.key()[prefix.len()..];
            if id.len() == 16 {
                let be = |b: &[u8]| u64::from_be_bytes(b.try_into().unwrap_or([0; 8]));
                found.push((be(&id[..8]), be(&id[8..]), it.value().to_vec()));
            }
            it.next();
        }
        it.status()?.expect_ready()?;
    }
    let mut out = Vec::with_capacity(found.len());
    for (anchor, txid, raw) in found {
        let share = decode_prepare(&raw)?;
        let rec = store
            .get(Cf::Data, &record_key(anchor, txid), ReadTier::All)?
            .expect_ready()?;
        let outcome = match rec {
            Some(b) => decode_record(&b)?.0,
            None => Outcome::Pending,
        };
        let (mut p, at) = match outcome {
            Outcome::Committed(cts) => (share.payload(cts), Some(cts.0)),
            Outcome::Pending | Outcome::Aborted => (Payload::with_capacity(64), None),
        };
        p.delete(Cf::Data, &prepare_key(unit, anchor, txid));
        out.push((p.into_bytes(), at));
    }
    Ok(out)
}

/// Adds to `p` the deletes of what a dropped tenant's `unit` keeps of its
/// XA branches and commits across units, outside the tenant's key range
/// (SE2336): its XA prepare records (`xa:`), its XA share records (`xs:`,
/// SE2290: a branch's part in this unit, whatever its record's unit), its
/// prepare records (`tp:`), and its transaction records (`tr:`) whose
/// units are all of its tenant. The first three hold row values. A transaction record naming a unit of
/// another tenant stays: that unit's resolver still reads the outcome
/// there, and deletes the record once every unit is resolved; it holds the
/// outcome and the units only. Returns how many records it kept so.
///
/// # Errors
/// The store failed.
pub fn delete_dropped_records(
    store: &dyn crate::store::SortedStore,
    unit: u64,
    p: &mut Payload,
) -> Result<usize> {
    for field in [
        super::super::xa::FIELD,
        super::super::xa::SHARE_FIELD,
        PREPARE,
    ] {
        let r = KeyRange::prefix(&keys::unit_meta_key(unit, field));
        p.delete_range(Cf::Data, &r.start, r.end.as_deref().unwrap_or_default());
    }
    let tenant = crate::shards::unit_tenant(crate::log::UnitId(unit));
    let r = KeyRange::prefix(&keys::unit_meta_key(unit, RECORD));
    let mut kept = 0;
    let mut it = store.iter(Cf::Data, IterOpts::range(&r));
    it.seek(&r.start);
    while it.valid() {
        let ours = decode_record(it.value()).map_or(true, |(_, units)| {
            units
                .iter()
                .all(|u| crate::shards::unit_tenant(crate::log::UnitId(*u)) == tenant)
        });
        if ours {
            p.delete(Cf::Data, it.key());
        } else {
            kept += 1;
        }
        it.next();
    }
    it.status()?.expect_ready()?;
    Ok(kept)
}

/// Whether `payload`, an entry of `unit`'s log, is a late part of a commit
/// across units (SE1940): the anchor's outcome record, or a participant's
/// finishing entry (its writes and its prepare record's delete). Such an
/// entry can come after entries with later timestamps in its unit's log
/// (its commit timestamp was taken before they were proposed), so a
/// restore to a moment between the two applies it past them.
#[must_use]
pub fn is_cross_part(unit: u64, payload: &[u8]) -> bool {
    let mut b = crate::store::StoreBatch::new();
    if crate::log::payload::decode_into(payload, &mut b).is_err() {
        return false;
    }
    let tr = keys::unit_meta_key(unit, RECORD);
    let tp = keys::unit_meta_key(unit, PREPARE);
    b.ops().iter().any(|o| match o {
        crate::store::BatchOp::Put {
            cf: Cf::Data, key, ..
        } => key.starts_with(&tr),
        crate::store::BatchOp::Delete { cf: Cf::Data, key } => key.starts_with(&tp),
        _ => false,
    })
}

/// What an entry of a unit's log does in the protocol of commits across
/// units, as a restore's replay needs to know it (SE2199).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)] // independent facts of one entry, each read on its own
pub struct CrossEntry {
    /// The highest commit timestamp a transaction record the entry writes
    /// says `COMMITTED` at: it is a commit point. A commit point whose
    /// anchor share has no versioned write has no other timestamp.
    pub committed: Option<u64>,
    /// It writes a prepare record: a participant's share, applied later by
    /// its finishing entry, or by a restore from its anchor's outcome.
    pub prepares: bool,
    /// It deletes a prepare record: a participant's finishing entry.
    pub finishes: bool,
    /// It deletes a transaction record (every participant had finished).
    pub forgets: bool,
    /// It deletes prepare records and does nothing else: the finishing
    /// entry of a share without writes, or of an abort. Its outcome is the
    /// same whether a restore applies it or its finish decides the prepare
    /// record (SE2297).
    pub bare: bool,
}

/// [`CrossEntry`] of `payload`, an entry of `unit`'s log.
#[must_use]
pub fn cross_entry(unit: u64, payload: &[u8]) -> CrossEntry {
    let mut out = CrossEntry::default();
    let mut b = crate::store::StoreBatch::new();
    if crate::log::payload::decode_into(payload, &mut b).is_err() {
        return out;
    }
    let tr = keys::unit_meta_key(unit, RECORD);
    let tp = keys::unit_meta_key(unit, PREPARE);
    let mut other = false;
    for o in b.ops() {
        match o {
            crate::store::BatchOp::Put {
                cf: Cf::Data,
                key,
                value,
            } if key.starts_with(&tr) => {
                other = true;
                if let Ok((Outcome::Committed(ts), _)) = decode_record(value) {
                    out.committed = out.committed.max(Some(ts.0));
                }
            }
            crate::store::BatchOp::Put {
                cf: Cf::Data, key, ..
            } if key.starts_with(&tp) => {
                other = true;
                out.prepares = true;
            }
            crate::store::BatchOp::Delete { cf: Cf::Data, key } if key.starts_with(&tp) => {
                out.finishes = true;
            }
            crate::store::BatchOp::Delete { cf: Cf::Data, key } if key.starts_with(&tr) => {
                out.forgets = true;
                other = true;
            }
            _ => other = true,
        }
    }
    out.bare = out.finishes && !other;
    out
}

/// The keys of the transaction records left in `unit` (a restore deletes
/// them once it has finished every prepare record, SE2199).
///
/// # Errors
/// The store failed.
pub fn transaction_records(
    store: &dyn crate::store::SortedStore,
    unit: u64,
) -> Result<Vec<Vec<u8>>> {
    let r = keys::KeyRange::prefix(&keys::unit_meta_key(unit, RECORD));
    let mut it = store.iter(Cf::Data, IterOpts::range(&r));
    it.seek(&r.start);
    let mut out = Vec::new();
    while it.valid() {
        out.push(it.key().to_vec());
        it.next();
    }
    it.status()?.expect_ready()?;
    Ok(out)
}

/// Renumbers a commit-across-units bookkeeping entry for a restore under
/// other ids (SE1940): `field` is the key after the unit's bookkeeping
/// prefix. A prepare record (`tp:anchor txid`) gets its anchor through
/// `unit`, and its value's keys through `key` and its notes' units through
/// `unit`; a transaction record (`tr:txid`) gets its units through `unit`.
/// An XA prepare record (`xa:xid`) or share record (`xs:xid`) gets its
/// value's keys through `key`, and a share's record unit through `unit`
/// (SE2290).
/// `None`: not such an entry (or it doesn't decode: left as it is).
#[must_use]
pub fn renumber_cross(
    field: &[u8],
    value: Option<&[u8]>,
    key: &dyn Fn(&[u8]) -> Vec<u8>,
    unit: &dyn Fn(u64) -> u64,
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    if let Some(r) = crate::txn::xa::renumber_xa(field, value, key, unit) {
        return Some(r);
    }
    if let Some(id) = field.strip_prefix(PREPARE) {
        if id.len() != 16 {
            return None;
        }
        let anchor = u64::from_be_bytes(id[..8].try_into().ok()?);
        let mut f = PREPARE.to_vec();
        f.extend_from_slice(&unit(anchor).to_be_bytes());
        f.extend_from_slice(&id[8..]);
        let v = match value {
            None => None,
            Some(raw) => {
                let mut s = decode_prepare(raw).ok()?;
                for (k, _) in &mut s.writes {
                    *k = Bytes::from(key(k));
                }
                for e in &mut s.extras {
                    match e {
                        Extra::Note(t, _) => *t = t.map(unit),
                        Extra::Put(_, k, _) | Extra::Delete(_, k) => *k = key(k),
                    }
                }
                if let Some(d) = &mut s.delete {
                    *d = key(d);
                }
                for k in &mut s.locks {
                    *k = Bytes::from(key(k));
                }
                Some(encode_prepare(&s))
            }
        };
        return Some((f, v));
    }
    if field.starts_with(RECORD) {
        let v = match value {
            None => None,
            Some(raw) => {
                let (outcome, units) = decode_record(raw).ok()?;
                let units: Vec<u64> = units.into_iter().map(unit).collect();
                Some(encode_record(outcome, &units))
            }
        };
        return Some((field.to_vec(), v));
    }
    None
}

fn record_key(anchor: u64, txid: u64) -> Vec<u8> {
    let mut f = Vec::with_capacity(RECORD.len() + 8);
    f.extend_from_slice(RECORD);
    f.extend_from_slice(&txid.to_be_bytes());
    keys::unit_meta_key(anchor, &f)
}

fn prepare_key(unit: u64, anchor: u64, txid: u64) -> Vec<u8> {
    let mut f = Vec::with_capacity(PREPARE.len() + 16);
    f.extend_from_slice(PREPARE);
    f.extend_from_slice(&anchor.to_be_bytes());
    f.extend_from_slice(&txid.to_be_bytes());
    keys::unit_meta_key(unit, &f)
}

fn put_len(out: &mut Vec<u8>, n: usize) {
    out.extend_from_slice(&u32::try_from(n).unwrap_or(u32::MAX).to_be_bytes());
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_len(out, b.len());
    out.extend_from_slice(b);
}

/// ```text
/// record := 0x01 | state u8 (0 pending, 1 committed, 2 aborted) | cts u64
///           | u32 units | unit u64*
/// ```
fn encode_record(outcome: Outcome, units: &[u64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(14 + 8 * units.len());
    out.push(FORMAT);
    let (state, ts) = match outcome {
        Outcome::Pending => (0, 0),
        Outcome::Committed(ts) => (1, ts.0),
        Outcome::Aborted => (2, 0),
    };
    out.push(state);
    out.extend_from_slice(&ts.to_be_bytes());
    put_len(&mut out, units.len());
    for u in units {
        out.extend_from_slice(&u.to_be_bytes());
    }
    out
}

/// ```text
/// prepare := 0x01 | u32 writes | write* | u32 extras | extra*
///            | 0x00 or 0x01 key (a reserved key the commit deletes)
///            | u32 locks | (u32 len | key)*
/// write   := u32 len | key | 0x00 u32 len value (put) or 0x01 (delete)
/// extra   := 0x00 tenant-flag u8 tenant u64 u32 len note
///          | 0x01 cf u8 key value (plain put) | 0x02 cf u8 key (plain delete)
/// ```
fn encode_prepare(s: &Share) -> Vec<u8> {
    let mut out = Vec::with_capacity(s.size() + 32);
    out.push(FORMAT);
    put_len(&mut out, s.writes.len());
    for (k, v) in &s.writes {
        put_bytes(&mut out, k);
        match v {
            Some(v) => {
                out.push(0);
                put_bytes(&mut out, v);
            }
            None => out.push(1),
        }
    }
    put_len(&mut out, s.extras.len());
    let cf = |c: &Cf| match c {
        Cf::Data => 0u8,
        Cf::Local => 1u8,
    };
    for e in &s.extras {
        match e {
            Extra::Note(t, b) => {
                out.push(0);
                out.push(u8::from(t.is_some()));
                out.extend_from_slice(&t.unwrap_or(0).to_be_bytes());
                put_bytes(&mut out, b);
            }
            Extra::Put(c, k, v) => {
                out.push(1);
                out.push(cf(c));
                put_bytes(&mut out, k);
                put_bytes(&mut out, v);
            }
            Extra::Delete(c, k) => {
                out.push(2);
                out.push(cf(c));
                put_bytes(&mut out, k);
            }
        }
    }
    match &s.delete {
        Some(k) => {
            out.push(1);
            put_bytes(&mut out, k);
        }
        None => out.push(0),
    }
    put_len(&mut out, s.locks.len());
    for k in &s.locks {
        put_bytes(&mut out, k);
    }
    out
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn bad() -> SprigError {
        SprigError::internal("malformed cross-unit commit record")
    }

    fn take(&mut self, n: usize) -> Result<&[u8]> {
        let (head, rest) = self.0.split_at_checked(n).ok_or_else(Self::bad)?;
        self.0 = rest;
        Ok(head)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u64(&mut self) -> Result<u64> {
        let mut b = [0; 8];
        b.copy_from_slice(self.take(8)?);
        Ok(u64::from_be_bytes(b))
    }

    fn len(&mut self) -> Result<usize> {
        let mut b = [0; 4];
        b.copy_from_slice(self.take(4)?);
        Ok(u32::from_be_bytes(b) as usize)
    }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        let n = self.len()?;
        Ok(self.take(n)?.to_vec())
    }

    fn cf(&mut self) -> Result<Cf> {
        match self.byte()? {
            0 => Ok(Cf::Data),
            1 => Ok(Cf::Local),
            _ => Err(Self::bad()),
        }
    }

    fn done(&self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Self::bad())
        }
    }
}

/// A transaction record: its outcome and its units.
type RecordBody = (Outcome, Vec<u64>);

fn decode_record(raw: &[u8]) -> Result<RecordBody> {
    let mut r = Reader(raw);
    if r.byte()? != FORMAT {
        return Err(Reader::bad());
    }
    let state = r.byte()?;
    let ts = r.u64()?;
    let outcome = match state {
        0 => Outcome::Pending,
        1 => Outcome::Committed(Ts(ts)),
        2 => Outcome::Aborted,
        _ => return Err(Reader::bad()),
    };
    let n = r.len()?;
    let mut units = Vec::with_capacity(n.min(1 << 10));
    for _ in 0..n {
        units.push(r.u64()?);
    }
    r.done()?;
    Ok((outcome, units))
}

/// The keys a prepare record (its stored value) will write when its
/// transaction finishes; empty when it doesn't decode.
pub(crate) fn prepared_write_keys(raw: &[u8]) -> Vec<Bytes> {
    decode_prepare(raw).map_or_else(
        |_| Vec::new(),
        |s| s.writes.into_iter().map(|(k, _)| k).collect(),
    )
}

/// The XIDs of the XA prepare records (`xa:`) that `unit`'s prepare
/// records in `path`'s store put once their commits are finished: branches
/// prepared, or being prepared, whose records aren't in the store yet
/// (SE2332).
pub(crate) fn xa_records_in_prepares(path: &dyn CommitPath, unit: u64) -> Result<Vec<Vec<u8>>> {
    let prefix = keys::unit_meta_key(unit, PREPARE);
    let mut it = path
        .store()
        .iter(Cf::Data, IterOpts::range(&KeyRange::prefix(&prefix)));
    it.seek_to_first();
    let mut out = Vec::new();
    while it.valid() {
        if let Ok(s) = decode_prepare(it.value()) {
            out.extend(TxnShared::xa_part_records(unit, &s.extras));
        }
        it.next();
    }
    it.status().and_then(crate::store::Read::expect_ready)?;
    Ok(out)
}

fn decode_prepare(raw: &[u8]) -> Result<Share> {
    let mut rd = Reader(raw);
    if rd.byte()? != FORMAT {
        return Err(Reader::bad());
    }
    let mut out = Share::default();
    let n = rd.len()?;
    for _ in 0..n {
        let k = Bytes::from(rd.bytes()?);
        let v = match rd.byte()? {
            0 => Some(Bytes::from(rd.bytes()?)),
            1 => None,
            _ => return Err(Reader::bad()),
        };
        out.writes.push((k, v));
    }
    let n = rd.len()?;
    for _ in 0..n {
        let e = match rd.byte()? {
            0 => {
                let has = rd.byte()? != 0;
                let t = rd.u64()?;
                Extra::Note(has.then_some(t), rd.bytes()?)
            }
            1 => {
                let cf = rd.cf()?;
                let k = rd.bytes()?;
                Extra::Put(cf, k, rd.bytes()?)
            }
            2 => {
                let cf = rd.cf()?;
                Extra::Delete(cf, rd.bytes()?)
            }
            _ => return Err(Reader::bad()),
        };
        out.extras.push(e);
    }
    out.delete = match rd.byte()? {
        0 => None,
        1 => Some(rd.bytes()?),
        _ => return Err(Reader::bad()),
    };
    let n = rd.len()?;
    for _ in 0..n {
        out.locks.push(Bytes::from(rd.bytes()?));
    }
    rd.done()?;
    Ok(out)
}

/// The anchor: the unit with the most writes (the lowest on a tie), so the
/// fewest writes go into prepare records.
#[cfg(test)]
fn anchor_of(shares: &BTreeMap<u64, Share>) -> u64 {
    anchor_where(shares, |_| true)
}

/// [`anchor_of`] among the units `ok` accepts.
fn anchor_where(shares: &BTreeMap<u64, Share>, ok: impl Fn(u64) -> bool) -> u64 {
    let mut best: Option<(usize, u64)> = None;
    for (u, s) in shares {
        if ok(*u) && best.is_none_or(|(n, _)| s.writes.len() > n) {
            best = Some((s.writes.len(), *u));
        }
    }
    best.map_or(0, |b| b.1)
}

/// Proposes `payload` to `unit` alone.
fn propose_one(
    path: &dyn CommitPath,
    unit: u64,
    payload: Vec<u8>,
    durability: Option<Durability>,
) -> Result<DurableTicket> {
    path.propose_many(vec![(unit, payload)], durability)?
        .pop()
        .ok_or_else(|| SprigError::internal("the log returned no ticket"))
}

/// Proposes `payload` to `unit` alone, only if this node still leads the
/// unit under `epoch` (see [`CommitPath::propose_led`]).
fn propose_led(
    path: &dyn CommitPath,
    unit: u64,
    epoch: u64,
    payload: Vec<u8>,
    durability: Option<Durability>,
) -> Result<DurableTicket> {
    path.propose_led(unit, epoch, payload, durability)
}

/// Whether the units of `path`'s log have leaders that change (a
/// replicated log): see the module docs.
fn has_leaders(path: &dyn CommitPath, unit: u64) -> bool {
    path.unit_has_leader(unit)
}

/// The anchor's record of `key` as this node's store holds it.
fn read_record(path: &dyn CommitPath, key: (u64, u64)) -> Result<Option<RecordBody>> {
    let raw = path
        .store()
        .get(Cf::Data, &record_key(key.0, key.1), ReadTier::All)?
        .expect_ready()?;
    raw.map(|r| decode_record(&r)).transpose()
}

/// Whether `unit`'s prepare record of `key` is in this node's store.
fn has_prepare(path: &dyn CommitPath, unit: u64, key: (u64, u64)) -> Result<bool> {
    Ok(path
        .store()
        .get(Cf::Data, &prepare_key(unit, key.0, key.1), ReadTier::All)?
        .expect_ready()?
        .is_some())
}

/// The log tickets `t` waits on.
fn log_parts<'a>(t: &'a DurableTicket, out: &mut Vec<&'a crate::log::Ticket>) {
    match t {
        DurableTicket::Log(l) => out.push(l),
        DurableTicket::Many(ts) => ts.iter().for_each(|t| log_parts(t, out)),
        DurableTicket::Ready | DurableTicket::Watch(..) => {}
    }
}

/// Whether `t`'s entries are in the store, not only durable: the node's
/// own log wakes durable waiters before it applies the group, and the
/// steps here read prepare records from the store (a record missing there
/// means its share is finished; one still there, that it isn't). A
/// replicated unit's tickets are done only once applied (SE2139).
fn applied(t: &DurableTicket) -> bool {
    let mut parts = Vec::new();
    log_parts(t, &mut parts);
    parts.iter().all(|l| l.is_applied_now())
}

/// Waits, after `t` is durable, until its entries are in the store
/// ([`applied`]). A wait that fails (the log closed, the unit's leadership
/// lost) leaves it: the entry is durable, and the unit's next leader reads
/// it back from its own store.
fn settle_applied(t: &DurableTicket) {
    if applied(t) {
        return;
    }
    let mut parts = Vec::new();
    log_parts(t, &mut parts);
    super::super::mvcc::off_worker(|| {
        for l in parts {
            let _ = l.wait_applied();
        }
    });
}

fn put_entry(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut p = Payload::with_capacity(key.len() + value.len() + 16);
    p.put(Cf::Data, key, value);
    p.into_bytes()
}

fn delete_entry(key: &[u8]) -> Vec<u8> {
    let mut p = Payload::with_capacity(key.len() + 16);
    p.delete(Cf::Data, key);
    p.into_bytes()
}

/// Queues a resolution push to remote unit `u` (S2) unless one went out in
/// the last [`REPUSH_MS`].
fn push_remote(
    c: &mut Cross,
    key: (u64, u64),
    u: u64,
    outcome: Outcome,
    now: u64,
    calls: &mut Vec<Call>,
) {
    let outcome = match outcome {
        Outcome::Committed(cts) => RemoteOutcome::Committed(cts),
        Outcome::Aborted => RemoteOutcome::Aborted,
        Outcome::Pending => return,
    };
    let last = c.pushed.get(&u).copied().unwrap_or(0);
    if last != 0 && now.saturating_sub(last) < REPUSH_MS {
        return;
    }
    c.pushed.insert(u, now.max(1));
    calls.push(Call::Resolve(ResolveReq {
        unit: u,
        tenant: crate::shards::unit_tenant(crate::log::UnitId(u)),
        anchor: key.0,
        txid: key.1,
        outcome,
    }));
}

/// Records `ABORTED` in the anchor's record, if it has one.
fn write_aborted(path: &dyn CommitPath, key: (u64, u64), c: &mut Cross) {
    if c.has_record {
        match propose_one(
            path,
            key.0,
            put_entry(
                &record_key(key.0, key.1),
                &encode_record(Outcome::Aborted, &c.units),
            ),
            c.durability,
        ) {
            Ok(t) => c.abort = t,
            // The log is closed: recovery finds the record pending and
            // aborts it.
            Err(_) => c.abort = DurableTicket::Ready,
        }
    }
}

impl TxnShared {
    // ----- switches -----------------------------------------------------------

    /// Makes commits across units wait between their steps even on a log
    /// that makes entries durable in order (tests run the replicated
    /// protocol on one node this way).
    pub fn set_cross_unit_wait(&self, on: bool) {
        self.cross.wait.store(on, Ordering::Relaxed);
    }

    /// How long a pending commit across units may go without reaching its
    /// commit point before a resolver aborts it.
    pub fn set_cross_unit_stale_ms(&self, ms: u64) {
        self.cross.stale_ms.store(ms, Ordering::Relaxed);
    }

    /// Sets (or clears) a test's faults for commits across units.
    pub fn set_cross_unit_faults(&self, faults: Option<CrossFaults>) {
        *lock_or_recover(&self.cross.faults) = faults;
    }

    /// Commits across units not yet finished (records not yet deleted).
    #[must_use]
    pub fn cross_unit_open(&self) -> usize {
        self.cross.open.load(Ordering::Acquire)
    }

    fn fault(&self, stage: CrossStage) -> CrossFault {
        let f = lock_or_recover(&self.cross.faults).clone();
        f.map_or(CrossFault::Go, |f| f(stage))
    }

    /// Whether the protocol's steps may be queued together.
    pub(super) fn ordered(&self, path: &dyn CommitPath) -> bool {
        path.durable_in_order() && !self.cross.wait.load(Ordering::Relaxed)
    }

    /// Whether a commit across units that `txn` coordinated still holds
    /// `txn`'s locks (its coordinator stopped part way; a resolver releases
    /// them).
    pub(crate) fn cross_holds_locks(&self, txn: TxnId) -> bool {
        self.cross.open.load(Ordering::Acquire) > 0
            && lock_or_recover(&self.cross.map)
                .values()
                .any(|c| (c.txn == txn || c.also.contains(&txn)) && !c.released)
    }

    /// Releases every lock owner of `c` now. An aborted commit across
    /// units keeps the locks of an owner that is a prepared XA branch
    /// listed here (SE2357): it was the branch's own `XA COMMIT` or `XA
    /// ROLLBACK`, refused part way (a unit's leadership moved), and the
    /// branch stays prepared, so its rows stay held. Before, the abort
    /// released them, a writer took a row, and the branch's next `XA
    /// COMMIT` wrote its older value over that writer's.
    fn release_cross(&self, c: &Cross) {
        #[cfg(test)]
        let _ = self.fault(CrossStage::Release);
        let keep = |t: TxnId| c.outcome == Outcome::Aborted && self.xa_listed_owner(t);
        if !keep(c.txn) {
            self.locks.release_all(c.txn);
        }
        for t in &c.also {
            if !keep(*t) {
                self.locks.release_all(*t);
            }
        }
        self.note_cross_released(c.txn, &c.also, c.outcome.committed());
    }

    /// Releases every lock owner of `c` once `ticket` is durable.
    fn hold_cross(&self, ticket: &DurableTicket, c: &Cross) {
        #[cfg(test)]
        let _ = self.fault(CrossStage::Release);
        self.hold_until_durable(ticket.clone(), c.txn);
        for t in &c.also {
            self.hold_until_durable(ticket.clone(), *t);
        }
        self.note_cross_released(c.txn, &c.also, c.outcome.committed());
    }

    // ----- the coordinator ------------------------------------------------------

    /// Commits `shares` (one per unit, two or more) atomically. `plain`:
    /// a session's `COMMIT` (see [`TxnShared::commit_full`], SE2370).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_across(
        &self,
        path: &dyn CommitPath,
        txn: TxnId,
        mut shares: BTreeMap<u64, Share>,
        durability: Option<Durability>,
        first: Option<u64>,
        dep: &DurableTicket,
        remote: &Remotes,
        plain: bool,
    ) -> Result<Committed> {
        // Locks and commit points live on each unit's leader, so every unit
        // must be led where the transaction runs. Units led by other nodes
        // are asked to move their leadership here, and the commit fails as
        // retryable meanwhile; a node that leads none of them only refuses
        // (its client belongs on another node). With S2 a unit served by a
        // participant on its leader stays where it is (SE142 off for it).
        let away: Vec<u64> = shares
            .keys()
            .copied()
            .filter(|u| path.leader_epoch_of(*u) == 0 && !remote.contains_key(u))
            .collect();
        if !away.is_empty() {
            // With sessions on any node (SE1628) leaderships stay where
            // they are: a unit that changed leaders under the transaction
            // (or the tenant's unit that anchored it) is served through its
            // participant on the retry. Asking for it here had every node
            // pull the tenant's unit back and forth.
            //
            // `XA COMMIT` and `XA ROLLBACK` of a branch across units (it
            // deletes a reserved key) run only on the leader of the
            // branch's record unit, and no participant can carry its
            // share records' deletions: they do ask, also with sessions
            // on any node, or the branch could never finish while its
            // units stay led by different nodes (SE2291).
            let xa = shares.values().any(|s| s.delete.is_some());
            if away.len() < shares.len() && (xa || !path.sessions_anywhere()) {
                for u in &away {
                    path.request_lead(*u);
                }
            }
            return Err(SprigError::new(
                sprig_common::SprigCode::ShardMoved,
                format!(
                    "the transaction's units are led by different nodes (units {away:?} are led \
                     elsewhere); their leadership is moving to one node; retry"
                ),
            ));
        }
        // Participants on other nodes need the protocol's waits.
        let ordered = self.ordered(path) && remote.is_empty();
        // A reserved key the commit deletes (an XA transaction's record)
        // goes with the commit point, so a crash can't leave it behind a
        // commit: its unit anchors. Otherwise the unit with most writes,
        // among the units led here (the commit point is this node's entry).
        let mut anchor = shares.iter().find(|(_, s)| s.delete.is_some()).map_or_else(
            || anchor_where(&shares, |u| !remote.contains_key(&u)),
            |(u, _)| *u,
        );
        // The outcome must be readable by whichever node leads a
        // participant next: when some units have leaders and others are
        // this node's own, a unit with a leader anchors.
        if !ordered && !has_leaders(path, anchor) && shares.keys().any(|u| has_leaders(path, *u)) {
            if shares.get(&anchor).is_some_and(|s| s.delete.is_some()) {
                return Err(SprigError::new(
                    sprig_common::SprigCode::ShardMoved,
                    "a prepared transaction recorded on this node can't finish together with \
                     writes to replicated units; retry",
                ));
            }
            anchor = anchor_where(&shares, |u| {
                has_leaders(path, u) && !remote.contains_key(&u)
            });
        }
        let units: Vec<u64> = shares.keys().copied().collect();
        // The epochs the commit starts under: it reaches its commit point
        // only if this node led every unit without a break until then.
        let epochs: Vec<(u64, u64)> = units
            .iter()
            .filter(|u| !remote.contains_key(u))
            .map(|u| (*u, path.leader_epoch_of(*u)))
            .collect();
        // A plain commit's doom is checked under these epochs (SE2370): a
        // take that doomed it after its first check either shows here, or
        // moved an epoch the commit point then refuses.
        if plain {
            self.doom_error(txn)?;
        }
        // Every other key the transaction holds exclusively goes into its
        // unit's prepare record, so a participant that learns the outcome
        // late keeps blocking writers of those keys too.
        for k in self.locks.exclusive_keys(txn) {
            let u = path.unit_of(&k);
            if u != anchor
                && let Some(s) = shares.get_mut(&u)
                && s.writes
                    .binary_search_by(|(w, _)| w.as_ref().cmp(k.as_ref()))
                    .is_err()
            {
                s.locks.push(k);
            }
        }
        let mine = shares.remove(&anchor).unwrap_or_default();
        let others = shares;
        // The record's id: a fresh timestamp of the node's clock, unique
        // here and above every id taken before a restart.
        let key = (anchor, self.hlc.now().0);
        let mut m = lock_or_recover(&self.cross.map);
        m.insert(
            key,
            Cross {
                txn,
                also: Vec::new(),
                outcome: Outcome::Pending,
                units,
                unresolved: others.clone(),
                point: DurableTicket::Ready,
                abort: DurableTicket::Ready,
                finished: Vec::new(),
                coordinated: true,
                started_ms: self.hlc.physical_ms(),
                has_record: !ordered,
                released: false,
                durability,
                resolving: BTreeMap::new(),
                done: std::collections::BTreeSet::new(),
                loaded: false,
                sure: false,
                asked_ms: 0,
                remote: remote.keys().copied().collect(),
                pushed: BTreeMap::new(),
                part: false,
                prepared_at: Ts(0),
            },
        );
        self.cross.open.fetch_add(1, Ordering::AcqRel);
        drop(m);
        let done = if ordered {
            self.across_ordered(path, txn, key, &mine, &others, durability, first)
        } else {
            self.across_waiting(
                path, txn, key, &mine, &others, durability, dep, &epochs, remote,
            )
        }?;
        // Waiters for its locks must open views that see it.
        self.wait_visible(done.cts);
        self.finish_cross(path, key, &done.ticket.clone().max(done.later.clone()));
        Ok(done)
    }

    /// The steps queued at once (a log durable in proposal order), under
    /// every unit's commit latch so each unit's entries keep timestamp order.
    #[allow(clippy::too_many_arguments)]
    fn across_ordered(
        &self,
        path: &dyn CommitPath,
        txn: TxnId,
        key: (u64, u64),
        mine: &Share,
        others: &BTreeMap<u64, Share>,
        durability: Option<Durability>,
        first: Option<u64>,
    ) -> Result<Committed> {
        let (anchor, txid) = key;
        let mut all: Vec<u64> = others.keys().copied().collect();
        all.push(anchor);
        all.sort_unstable();
        let latches: Vec<_> = all.iter().map(|u| self.latch(*u)).collect();
        let held: Vec<_> = latches.iter().map(|l| lock_or_recover(l)).collect();
        // A resolver may have found it stale before the latches were taken.
        if !self.cross_is(key, Outcome::Pending) {
            drop(held);
            return Err(self.abort_own(path, key, super::super::errors::deadlock()));
        }
        for (u, s) in others {
            if let Err(e) = propose_one(
                path,
                *u,
                put_entry(&prepare_key(*u, anchor, txid), &encode_prepare(s)),
                durability,
            ) {
                drop(held);
                return Err(self.abort_own(path, key, e));
            }
        }
        if self.fault(CrossStage::Prepared) == CrossFault::CoordinatorLost {
            drop(held);
            return Err(self.lose(key));
        }
        // SE2631: refused, it aborts as any failure before its point.
        if let Err(e) = self.pass_commit_gate(txn) {
            drop(held);
            return Err(self.abort_own(path, key, e));
        }
        let (cts, point) = match self.commit_point(path, key, mine, others, durability, None, &[]) {
            Ok(x) => x,
            Err(e) => {
                drop(held);
                return Err(self.abort_own(path, key, e));
            }
        };
        let mut tickets = vec![(anchor, point.clone())];
        let mut lost = self.fault(CrossStage::CommitPoint) == CrossFault::CoordinatorLost;
        if !lost {
            lost = self.resolve_all(
                path,
                key,
                cts,
                &point,
                others,
                durability,
                &mut tickets,
                &[],
                &[],
            );
        }
        self.commit_seq.fetch_add(1, Ordering::AcqRel);
        self.publish_commit_ts(cts);
        drop(held);
        if lost {
            return Err(self.lose(key));
        }
        // The notes' unit first: observers report outcomes under its entry.
        if let Some(f) = first
            && let Some(i) = tickets.iter().position(|(u, _)| *u == f)
        {
            let t = tickets.remove(i);
            tickets.insert(0, t);
        }
        Ok(Committed {
            cts,
            ticket: DurableTicket::all(tickets.into_iter().map(|(_, t)| t).collect()),
            later: DurableTicket::Ready,
        })
    }

    /// The steps with waits (a log whose units become durable
    /// independently). `epochs`: the leader epochs of the transaction's
    /// units when the commit began.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn across_waiting(
        &self,
        path: &dyn CommitPath,
        txn: TxnId,
        key: (u64, u64),
        mine: &Share,
        others: &BTreeMap<u64, Share>,
        durability: Option<Durability>,
        dep: &DurableTicket,
        epochs: &[(u64, u64)],
        remote: &Remotes,
    ) -> Result<Committed> {
        let (anchor, txid) = key;
        let units = self.cross_units(key);
        let far: Vec<u64> = remote.keys().copied().collect();
        let epoch_of = |u: u64| epochs.iter().find(|(x, _)| *x == u).map_or(0, |(_, e)| *e);
        let mut prepares = Vec::new();
        let mut waits = match propose_led(
            path,
            anchor,
            epoch_of(anchor),
            put_entry(
                &record_key(anchor, txid),
                &encode_record(Outcome::Pending, &units),
            ),
            durability,
        ) {
            Ok(t) => t,
            Err(e) => return Err(self.abort_own(path, key, e)),
        };
        for (u, s) in others {
            if remote.contains_key(u) {
                continue;
            }
            match propose_led(
                path,
                *u,
                epoch_of(*u),
                put_entry(&prepare_key(*u, anchor, txid), &encode_prepare(s)),
                durability,
            ) {
                Ok(t) => {
                    prepares.push(t.clone());
                    waits = waits.max(t);
                }
                Err(e) => return Err(self.abort_own(path, key, e)),
            }
        }
        // S2: each participant on another node prepares on its leader,
        // durable there before it answers with its prepare timestamp; the
        // commit timestamp goes above every one (SE1608).
        let mut prepared_at = Ts(0);
        for (u, (h, at)) in remote {
            let Some(s) = others.get(u) else { continue };
            let req = PrepareReq {
                anchor,
                txid,
                units: units.clone(),
                writes: s.writes.clone(),
                one_phase: false,
                durability,
            };
            match h.prepare(at, &req) {
                Ok(ts) => prepared_at = prepared_at.max(ts),
                Err(e) => return Err(self.abort_own(path, key, e.error)),
            }
        }
        // Whatever the transaction read on other units must be durable
        // before its commit point is.
        waits = waits.max(dep.clone());
        if let Err(e) = path.settle(&waits) {
            return Err(self.abort_own(path, key, e));
        }
        // A share whose resolution below fails is finished later by
        // reading its prepare record from the store (SE2139).
        settle_applied(&DurableTicket::all(prepares));
        if self.fault(CrossStage::Prepared) == CrossFault::CoordinatorLost {
            return Err(self.lose(key));
        }
        if prepared_at > Ts(0) {
            self.observe(prepared_at);
        }
        let (cts, point) = {
            let latch = self.latch(anchor);
            let _g = lock_or_recover(&latch);
            // Compare-and-set: a resolver may have aborted it meanwhile.
            if !self.cross_is(key, Outcome::Pending) {
                return Err(self.abort_own(path, key, super::super::errors::deadlock()));
            }
            // A unit whose leadership left this node (even if it came
            // back) no longer holds this transaction's locks: it must not
            // commit. The commit point itself is taken only in the term
            // the anchor was led under when the commit began.
            if let Some((u, _)) = epochs.iter().find(|(u, e)| path.leader_epoch_of(*u) != *e) {
                let e = SprigError::new(
                    sprig_common::SprigCode::ShardMoved,
                    format!("unit {u}'s leader changed while the transaction committed; retry"),
                );
                return Err(self.abort_own(path, key, e));
            }
            // SE2631: after the prepares (on other nodes too), so a
            // refusal aborts them, as any failure before the point does.
            if let Err(e) = self.pass_commit_gate(txn) {
                return Err(self.abort_own(path, key, e));
            }
            let (cts, point) = match self.commit_point(
                path,
                key,
                mine,
                others,
                durability,
                Some(epoch_of(anchor)),
                &far,
            ) {
                Ok(x) => x,
                Err(e) => return Err(self.abort_own(path, key, e)),
            };
            self.commit_seq.fetch_add(1, Ordering::AcqRel);
            self.publish_commit_ts(cts);
            (cts, point)
        };
        if self.fault(CrossStage::CommitPoint) == CrossFault::CoordinatorLost {
            return Err(self.lose(key));
        }
        // No participant applies before the commit point is durable.
        if let Err(e) = path.settle(&point) {
            self.lose(key);
            return Err(e);
        }
        let mut tickets = Vec::new();
        if self.resolve_all(
            path,
            key,
            cts,
            &point,
            others,
            durability,
            &mut tickets,
            epochs,
            &far,
        ) {
            return Err(self.lose(key));
        }
        // Participants on other nodes: their resolutions go out now, in
        // the background (confirmed ones leave `unresolved`).
        if !far.is_empty() {
            let now = self.hlc.physical_ms();
            let mut calls = Vec::new();
            if let Some(c) = lock_or_recover(&self.cross.map).get_mut(&key) {
                for u in &far {
                    c.pushed.insert(*u, now);
                    calls.push(Call::Resolve(ResolveReq {
                        unit: *u,
                        tenant: crate::shards::unit_tenant(crate::log::UnitId(*u)),
                        anchor,
                        txid,
                        outcome: RemoteOutcome::Committed(cts),
                    }));
                }
            }
            self.run_calls(path, calls);
        }
        Ok(Committed {
            cts,
            ticket: point,
            later: DurableTicket::all(tickets.into_iter().map(|(_, t)| t).collect()),
        })
    }

    /// Writes the commit point: the anchor's writes at a fresh commit
    /// timestamp and the record `COMMITTED(cts)`. Its versions, and the
    /// participants' (tied to this entry until they are resolved), enter
    /// the overlay. The caller holds the anchor's latch and publishes `cts`.
    #[allow(clippy::too_many_arguments)]
    fn commit_point(
        &self,
        path: &dyn CommitPath,
        key: (u64, u64),
        mine: &Share,
        others: &BTreeMap<u64, Share>,
        durability: Option<Durability>,
        epoch: Option<u64>,
        far: &[u64],
    ) -> Result<(Ts, DurableTicket)> {
        let (anchor, txid) = key;
        let units = self.cross_units(key);
        let cts = self.take_commit_ts();
        let mut p = mine.payload(cts);
        p.put(
            Cf::Data,
            &record_key(anchor, txid),
            &encode_record(Outcome::Committed(cts), &units),
        );
        let proposed = match epoch {
            Some(e) => propose_led(path, anchor, e, p.into_bytes(), durability),
            None => propose_one(path, anchor, p.into_bytes(), durability),
        };
        let point = match proposed {
            Ok(t) => t,
            Err(e) => {
                self.publish_commit_ts(cts);
                return Err(e);
            }
        };
        if let Some(c) = lock_or_recover(&self.cross.map).get_mut(&key) {
            c.outcome = Outcome::Committed(cts);
            c.point = point.clone();
            c.has_record = true;
        }
        self.pend(anchor, &mine.writes, cts, &point);
        // A participant on another node: its versions are its leader's.
        for (u, s) in others {
            if !s.writes.is_empty() && !far.contains(u) {
                self.overlay
                    .insert(cts, &point, s.writes.iter().map(|(k, v)| (k, v)));
            }
        }
        Ok((cts, point))
    }

    /// Resolves every participant in `others`; true if a fault stopped the
    /// coordinator. A dropped or refused resolution stays for a resolver.
    /// `epochs`: on units with leaders, the epochs the commit began under.
    #[allow(clippy::too_many_arguments)]
    fn resolve_all(
        &self,
        path: &dyn CommitPath,
        key: (u64, u64),
        cts: Ts,
        point: &DurableTicket,
        others: &BTreeMap<u64, Share>,
        durability: Option<Durability>,
        tickets: &mut Vec<(u64, DurableTicket)>,
        epochs: &[(u64, u64)],
        far: &[u64],
    ) -> bool {
        for (u, s) in others {
            if far.contains(u) {
                continue;
            }
            match self.fault(CrossStage::Resolve(*u)) {
                CrossFault::CoordinatorLost => return true,
                CrossFault::Drop => continue,
                CrossFault::Go => {}
            }
            // In the term the prepare record was written under: a leader
            // in between may have finished the unit already.
            let epoch = epochs.iter().find(|(x, _)| x == u).map(|(_, e)| *e);
            let mut met = Vec::new();
            let r = self.resolve_share(
                path,
                key,
                cts,
                point,
                *u,
                s,
                durability,
                epoch,
                &[],
                &mut met,
            );
            self.check_restored("an XA record finished here", met);
            if let Ok(t) = r {
                if let Some(c) = lock_or_recover(&self.cross.map).get_mut(&key) {
                    c.unresolved.remove(u);
                    c.finished.push(t.clone());
                    // With leaders the entry can still be lost: the unit
                    // is finished only once it is applied.
                    if has_leaders(path, *u) {
                        c.resolving.insert(*u, (s.clone(), t.clone()));
                    } else {
                        c.done.insert(*u);
                    }
                }
                tickets.push((*u, t));
            }
        }
        false
    }

    /// Queues participant `unit`'s resolution: its writes at `cts`, its
    /// notes and plain writes, and the deletion of its prepare record. Its
    /// versions in the overlay move from the commit point's entry to this
    /// one (or enter it, after a restart).
    #[allow(clippy::too_many_arguments)]
    fn resolve_share(
        &self,
        path: &dyn CommitPath,
        key: (u64, u64),
        cts: Ts,
        point: &DurableTicket,
        unit: u64,
        share: &Share,
        durability: Option<Durability>,
        epoch: Option<u64>,
        own: &[TxnId],
        met: &mut Vec<(TxnId, Bytes)>,
    ) -> Result<DurableTicket> {
        let mut p = share.payload(cts);
        p.delete(Cf::Data, &prepare_key(unit, key.0, key.1));
        let t = match epoch {
            Some(e) => propose_led(path, unit, e, p.into_bytes(), durability)?,
            None => propose_one(path, unit, p.into_bytes(), durability)?,
        };
        // An XA prepare's records put by this entry: their rows pass to
        // their own owners here before this commit's owner lets go of them
        // (SE2331). Other holders it meets are checked by the caller once
        // no lock of this table is held (SE2334).
        met.extend(self.hold_xa_part(path, unit, &share.extras, own));
        // An XA branch's share record goes with this entry (SE2290): its
        // own lock owner here goes once the entry is applied here (on a
        // replicated log a ticket is durable once its entry is applied;
        // SE2331: never only once it is queued).
        for e in &share.extras {
            if let Extra::Delete(_, k) = e
                && let Some(xid) = crate::txn::xa::share_xid(unit, k)
            {
                self.release_xa_share_at(unit, xid, &t);
            }
        }
        if !share.writes.is_empty() {
            let moved = self
                .overlay
                .retarget(share.writes.iter().map(|(k, _)| k), cts, point, &t);
            if moved == 0 {
                self.overlay
                    .insert(cts, &t, share.writes.iter().map(|(k, v)| (k, v)));
            }
            lock_or_recover(&self.unapplied).push_back((
                t.unit_key().unwrap_or(u64::MAX),
                t.index(),
                share.writes.iter().map(|(k, _)| k.clone()).collect(),
            ));
            // A commit entered the overlay: a locking scan here that read
            // these rows before and locks them once the share's locks go
            // (after this returns) reads them again (SE2706). Before, only a
            // commit this node coordinated moved the sequence, so on a
            // participant such a scan kept the old values (SE2659).
            self.commit_seq.fetch_add(1, Ordering::AcqRel);
        }
        Ok(t)
    }

    /// Adds one unit's committed versions to the overlay.
    fn pend(&self, _unit: u64, writes: &[(Bytes, Option<Bytes>)], cts: Ts, t: &DurableTicket) {
        if writes.is_empty() {
            return;
        }
        self.overlay
            .insert(cts, t, writes.iter().map(|(k, v)| (k, v)));
        lock_or_recover(&self.unapplied).push_back((
            t.unit_key().unwrap_or(u64::MAX),
            t.index(),
            writes.iter().map(|(k, _)| k.clone()).collect(),
        ));
    }

    fn cross_units(&self, key: (u64, u64)) -> Vec<u64> {
        lock_or_recover(&self.cross.map)
            .get(&key)
            .map(|c| c.units.clone())
            .unwrap_or_default()
    }

    fn cross_is(&self, key: (u64, u64), outcome: Outcome) -> bool {
        lock_or_recover(&self.cross.map)
            .get(&key)
            .is_some_and(|c| c.outcome == outcome)
    }

    /// The coordinator stops (a fault, or an outcome it can't learn):
    /// resolvers take over; the locks stay until they finish.
    fn lose(&self, key: (u64, u64)) -> SprigError {
        if let Some(c) = lock_or_recover(&self.cross.map).get_mut(&key) {
            c.coordinated = false;
        }
        super::super::errors::outcome_lost()
    }

    /// The coordinator aborts its own transaction before the commit point.
    fn abort_own(&self, path: &dyn CommitPath, key: (u64, u64), e: SprigError) -> SprigError {
        {
            let mut m = lock_or_recover(&self.cross.map);
            if let Some(c) = m.get_mut(&key) {
                if c.outcome == Outcome::Pending {
                    c.outcome = Outcome::Aborted;
                    write_aborted(path, key, c);
                }
                c.coordinated = false;
            }
        }
        self.drive_entry(path, key);
        e
    }

    /// After the coordinator's last step: releases the locks once every
    /// participant is resolved, and leaves the rest to the resolver.
    fn finish_cross(&self, path: &dyn CommitPath, key: (u64, u64), ticket: &DurableTicket) {
        let (all, txn) = {
            let mut m = lock_or_recover(&self.cross.map);
            let Some(c) = m.get_mut(&key) else { return };
            c.coordinated = false;
            // Participants on other nodes hold no lock here.
            let all = c.unresolved.keys().all(|u| c.remote.contains(u));
            if all {
                c.released = true;
            }
            (all, c.txn)
        };
        if all {
            if self.early_lock_release() {
                self.locks.release_all(txn);
            } else {
                self.hold_until_durable(ticket.clone(), txn);
            }
        }
        // Every participant resolved: the record can go (on a log durable
        // in order, at once). A lost resolution waits for a resolver.
        if all {
            self.drive_entry(path, key);
        }
    }

    // ----- the resolver ---------------------------------------------------------

    /// Moves every unfinished commit across units on: resolves participants
    /// whose commit point is durable, aborts stale pending transactions by
    /// compare-and-set, deletes records once their participants are done.
    /// Never blocks on the log.
    pub(crate) fn drive_cross(&self, path: &dyn CommitPath) {
        if self.cross.open.load(Ordering::Acquire) == 0 {
            return;
        }
        self.apply_notes();
        let keys: Vec<(u64, u64)> = lock_or_recover(&self.cross.map).keys().copied().collect();
        for k in keys {
            self.drive_entry(path, k);
        }
    }

    fn drive_entry(&self, path: &dyn CommitPath, key: (u64, u64)) {
        let mut calls = Vec::new();
        let part = lock_or_recover(&self.cross.map)
            .get(&key)
            .is_some_and(|c| c.part);
        if part {
            self.drive_part(path, key, &mut calls);
        } else if has_leaders(path, key.0) {
            self.drive_entry_led(path, key, &mut calls);
        } else {
            self.drive_entry_one(path, key, &mut calls);
        }
        self.run_calls(path, calls);
    }

    /// [`TxnShared::drive_entry`] for a transaction anchored in a unit no
    /// other node holds.
    #[allow(clippy::too_many_lines)]
    fn drive_entry_one(&self, path: &dyn CommitPath, key: (u64, u64), calls: &mut Vec<Call>) {
        let ordered = self.ordered(path);
        let now = self.hlc.physical_ms();
        let stale_ms = self.cross.stale_ms.load(Ordering::Relaxed);
        let stale = |c: &Cross| {
            c.outcome == Outcome::Pending
                && (!c.coordinated || now.saturating_sub(c.started_ms) >= stale_ms)
        };
        if lock_or_recover(&self.cross.map)
            .get(&key)
            .is_some_and(&stale)
        {
            // Compare-and-set under the anchor's latch, where the
            // coordinator checks the record before its commit point.
            let latch = self.latch(key.0);
            let _g = lock_or_recover(&latch);
            let mut m = lock_or_recover(&self.cross.map);
            if let Some(c) = m.get_mut(&key)
                && stale(c)
            {
                c.outcome = Outcome::Aborted;
                c.coordinated = false;
                write_aborted(path, key, c);
            }
        }
        let mut m = lock_or_recover(&self.cross.map);
        let Some(c) = m.get_mut(&key) else { return };
        if c.coordinated {
            return;
        }
        let now_ms = now;
        // S2: a participant's unit whose leadership moved to this node
        // since is finished here like a local one (no participant
        // elsewhere would take the call any more, SE2030).
        c.remote.retain(|u| path.unit_participant(*u).is_some());
        match c.outcome {
            Outcome::Pending => return,
            Outcome::Committed(cts) => {
                if !c.unresolved.is_empty() && (ordered || c.point.is_durable()) {
                    let own = c.owners();
                    let mut met = Vec::new();
                    for (u, s) in std::mem::take(&mut c.unresolved) {
                        if c.remote.contains(&u) {
                            push_remote(c, key, u, Outcome::Committed(cts), now_ms, calls);
                            c.unresolved.insert(u, s);
                            continue;
                        }
                        match self.resolve_share(
                            path,
                            key,
                            cts,
                            &c.point,
                            u,
                            &s,
                            c.durability,
                            None,
                            &own,
                            &mut met,
                        ) {
                            Ok(t) => c.finished.push(t),
                            Err(_) => {
                                c.unresolved.insert(u, s);
                            }
                        }
                    }
                    if !met.is_empty() {
                        calls.push(Call::Restored(met));
                    }
                }
            }
            Outcome::Aborted => {
                // Prepare records go only once `ABORTED` is durable, so a
                // coordinator that took over can't still commit.
                if !c.unresolved.is_empty() && (ordered || !c.has_record || c.abort.is_durable()) {
                    for (u, s) in std::mem::take(&mut c.unresolved) {
                        if c.remote.contains(&u) {
                            push_remote(c, key, u, Outcome::Aborted, now_ms, calls);
                            c.unresolved.insert(u, s);
                            continue;
                        }
                        match propose_one(
                            path,
                            u,
                            delete_entry(&prepare_key(u, key.0, key.1)),
                            c.durability,
                        ) {
                            Ok(t) => c.finished.push(t),
                            Err(_) => {
                                c.unresolved.insert(u, s);
                            }
                        }
                    }
                }
            }
        }
        let aborted = c.outcome == Outcome::Aborted;
        let local_done = c.unresolved.keys().all(|u| c.remote.contains(u));
        if local_done || aborted {
            // Aborted: nothing of it is visible; committed: every
            // participant's versions are in the overlay.
            if !c.released {
                c.released = true;
                if aborted || self.early_lock_release() {
                    self.release_cross(c);
                } else {
                    self.hold_cross(&DurableTicket::all(c.finished.clone()), c);
                }
            }
        }
        if c.unresolved.is_empty() && (ordered || c.finished.iter().all(DurableTicket::is_durable))
        {
            if c.has_record
                && propose_one(
                    path,
                    key.0,
                    delete_entry(&record_key(key.0, key.1)),
                    c.durability,
                )
                .is_err()
            {
                return;
            }
            m.remove(&key);
            self.cross.open.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// [`TxnShared::drive_entry`] for a transaction anchored in a unit with
    /// a leader (see the module docs). Never blocks on the log.
    #[allow(clippy::too_many_lines)]
    fn drive_entry_led(&self, path: &dyn CommitPath, key: (u64, u64), calls: &mut Vec<Call>) {
        let (anchor, txid) = key;
        let now = self.hlc.physical_ms();
        let stale_ms = self.cross.stale_ms.load(Ordering::Relaxed);
        // A coordinator here that has been silent too long: aborted in
        // memory under the anchor's latch, where its commit-point step
        // checks the entry (exactly one of them wins).
        let overdue = |c: &Cross| {
            c.coordinated
                && c.outcome == Outcome::Pending
                && now.saturating_sub(c.started_ms) >= stale_ms
        };
        if lock_or_recover(&self.cross.map)
            .get(&key)
            .is_some_and(&overdue)
        {
            let latch = self.latch(anchor);
            let _g = lock_or_recover(&latch);
            if let Some(c) = lock_or_recover(&self.cross.map).get_mut(&key)
                && overdue(c)
            {
                c.outcome = Outcome::Aborted;
                c.coordinated = false;
            }
        }
        let mut m = lock_or_recover(&self.cross.map);
        let Some(c) = m.get_mut(&key) else { return };
        if c.coordinated {
            return;
        }

        // 1. Finishing entries proposed earlier: applied, or lost and to
        // be proposed again.
        for (u, (share, t)) in std::mem::take(&mut c.resolving) {
            // In the store, not only durable: until then a record read
            // back here would still show the share unfinished (SE2139).
            if t.is_durable() && applied(&t) {
                c.done.insert(u);
            } else if t.is_lost() {
                c.unresolved.insert(u, share);
            } else {
                c.resolving.insert(u, (share, t));
            }
        }

        // 2. The outcome. A coordinator on this node decided an abort for
        // good (it never writes the commit point afterwards), and a commit
        // once its commit point is applied. Anything else is what the
        // anchor's record says.
        let anchor_epoch = path.leader_epoch_of(anchor);
        if !c.sure && !c.loaded {
            match c.outcome {
                Outcome::Aborted => c.sure = true,
                Outcome::Committed(_) if c.point.is_durable() => c.sure = true,
                Outcome::Committed(_) if !c.point.is_lost() => {}
                // The commit point was lost with the anchor's leadership
                // (or its fate is unknown), or the coordinator stopped
                // before it: the anchor's log knows.
                Outcome::Committed(_) | Outcome::Pending => {
                    c.loaded = true;
                    c.outcome = Outcome::Pending;
                    c.point = DurableTicket::Ready;
                }
            }
        }
        if !c.sure && c.loaded {
            if c.outcome == Outcome::Aborted {
                // This node's own `ABORTED` write.
                if c.abort.is_durable() {
                    c.sure = true;
                } else if c.abort.is_lost() {
                    c.outcome = Outcome::Pending;
                    c.abort = DurableTicket::Ready;
                }
            }
            if c.outcome == Outcome::Pending {
                // The epoch first, then the store: the decision below is
                // proposed only in the term the store was read under.
                match read_record(path, key) {
                    Err(e) => {
                        tracing::error!(anchor, txid, error = %e, "a cross-unit transaction record can't be read; its participants stay prepared");
                        return;
                    }
                    Ok(Some((Outcome::Committed(cts), units))) => {
                        c.outcome = Outcome::Committed(cts);
                        c.units = units;
                        c.has_record = true;
                        c.sure = true;
                    }
                    Ok(Some((Outcome::Aborted, units))) => {
                        c.outcome = Outcome::Aborted;
                        c.units = units;
                        c.has_record = true;
                        c.sure = true;
                    }
                    Ok(rec) => {
                        c.has_record = rec.is_some();
                        if let Some((_, units)) = rec {
                            c.units = units;
                        }
                        if anchor_epoch > 0 {
                            // This node leads the anchor and no coordinator
                            // here runs the transaction: nobody can still
                            // commit it. Decided through the anchor's log.
                            let mut units = c.units.clone();
                            for u in c.unresolved.keys().chain(c.resolving.keys()) {
                                if !units.contains(u) {
                                    units.push(*u);
                                }
                            }
                            if !units.contains(&anchor) {
                                units.push(anchor);
                            }
                            units.sort_unstable();
                            if let Ok(t) = propose_led(
                                path,
                                anchor,
                                anchor_epoch,
                                put_entry(
                                    &record_key(anchor, txid),
                                    &encode_record(Outcome::Aborted, &units),
                                ),
                                c.durability,
                            ) {
                                c.outcome = Outcome::Aborted;
                                c.abort = t;
                                c.units = units;
                                c.has_record = true;
                            }
                        } else if now.saturating_sub(c.asked_ms) >= stale_ms.clamp(1, ASK_ANCHOR_MS)
                        {
                            // Undecided for long where the anchor is led
                            // elsewhere (its record was lost with a leader,
                            // or its leader holds no prepare record of it):
                            // decide it here.
                            if path.unit_participant(anchor).is_some() {
                                // S2: the anchor's leader decides it there
                                // and tells; its leadership stays.
                                calls.push(Call::Ask(OutcomeReq {
                                    tenant: crate::shards::unit_tenant(crate::log::UnitId(anchor)),
                                    anchor,
                                    txid,
                                }));
                            } else if c.asked_ms != 0 {
                                tracing::warn!(
                                    anchor,
                                    txid,
                                    "a prepared cross-unit transaction has no outcome in the anchor's log; asking for the anchor's leadership to decide it"
                                );
                                path.request_lead(anchor);
                            }
                            c.asked_ms = now;
                        }
                    }
                }
            }
        }

        // 3. Participants this node leads, once the outcome is final:
        // finished while their prepare record is still there.
        if c.sure {
            let waiting: Vec<u64> = c.unresolved.keys().copied().collect();
            for u in waiting {
                let epoch = path.leader_epoch_of(u);
                if epoch == 0 || self.fault(CrossStage::Resolve(u)) != CrossFault::Go {
                    continue;
                }
                match has_prepare(path, u, key) {
                    Err(_) => continue,
                    // No prepare record here: finished. Not so after an
                    // abort: this node's coordinator may have given the
                    // transaction up while the unit's prepare entry was
                    // still on its way to the store (another unit's entry
                    // lost, or a leader changed), and a record that lands
                    // after the transaction is forgotten here stays for
                    // good, blocking the unit's readers elsewhere and its
                    // splits (SE1826). The deletion is proposed anyway:
                    // behind the prepare entry in the unit's log, it
                    // removes the record if it lands and does nothing if
                    // it never does (an abort applies nothing else).
                    Ok(false) if c.outcome != Outcome::Aborted => {
                        c.unresolved.remove(&u);
                        c.done.insert(u);
                        continue;
                    }
                    Ok(_) => {}
                }
                let Some(share) = c.unresolved.get(&u).cloned() else {
                    continue;
                };
                let mut met = Vec::new();
                let proposed = match c.outcome {
                    Outcome::Committed(cts) => self.resolve_share(
                        path,
                        key,
                        cts,
                        &c.point,
                        u,
                        &share,
                        c.durability,
                        Some(epoch),
                        &c.owners(),
                        &mut met,
                    ),
                    Outcome::Aborted => propose_led(
                        path,
                        u,
                        epoch,
                        delete_entry(&prepare_key(u, anchor, txid)),
                        c.durability,
                    ),
                    Outcome::Pending => continue,
                };
                if !met.is_empty() {
                    calls.push(Call::Restored(met));
                }
                if let Ok(t) = proposed {
                    c.unresolved.remove(&u);
                    c.finished.push(t.clone());
                    c.resolving.insert(u, (share, t));
                    // Its versions are in the overlay now: this node's
                    // clock and read views move past the commit.
                    if let (true, Outcome::Committed(cts)) = (c.loaded, c.outcome) {
                        self.observe(cts);
                    }
                }
            }
        }

        // 3b. S2: participants on other nodes, pushed by the anchor's
        // leader once the outcome is final (also those a record read back
        // here names: a coordinator that stopped leaves them to it).
        let far = if c.sure && anchor_epoch > 0 {
            let mut far: Vec<u64> = c.remote.iter().copied().collect();
            for u in &c.units {
                if *u != anchor
                    && !c.done.contains(u)
                    && !far.contains(u)
                    && path.leader_epoch_of(*u) == 0
                    && path.unit_participant(*u).is_some()
                {
                    far.push(*u);
                }
            }
            far.retain(|u| !c.done.contains(u));
            for u in &far {
                push_remote(c, key, *u, c.outcome, now, calls);
            }
            far
        } else {
            c.remote
                .iter()
                .copied()
                .filter(|u| !c.done.contains(u))
                .collect()
        };

        // 4. Locks: kept while a participant led here still waits to be
        // finished (its keys must stay blocked) or the outcome isn't known.
        // Locks on keys of units led elsewhere mean nothing.
        let taking = lock_or_recover(&self.cross.taking).clone();
        let led_waiting = c
            .unresolved
            .keys()
            .any(|u| path.leader_epoch_of(*u) > 0 || taking.contains(u));
        if !c.released && !led_waiting && (c.sure || c.loaded) {
            c.released = true;
            if matches!(c.outcome, Outcome::Committed(_)) && !self.early_lock_release() {
                let waits: Vec<DurableTicket> =
                    c.resolving.values().map(|(_, t)| t.clone()).collect();
                self.hold_cross(&DurableTicket::all(waits), c);
            } else {
                self.release_cross(c);
            }
        }

        // 5. The record goes once every participant is known finished
        // (this node saw its own finishing entry applied, or leads the
        // unit and finds no prepare record).
        let idle = c.unresolved.is_empty() && c.resolving.is_empty();
        if c.sure && c.has_record && anchor_epoch > 0 && idle {
            let known = c.units.iter().filter(|u| **u != anchor).all(|u| {
                c.done.contains(u)
                    || (has_leaders(path, *u)
                        && path.leader_epoch_of(*u) > 0
                        && matches!(has_prepare(path, *u, key), Ok(false)))
            });
            if known
                && propose_led(
                    path,
                    anchor,
                    anchor_epoch,
                    delete_entry(&record_key(anchor, txid)),
                    c.durability,
                )
                .is_ok()
            {
                c.has_record = false;
            }
        }

        // 6. Nothing left for this node: the entry goes (a unit's next
        // leader reads it back from the store). A record whose participants
        // other nodes finish stays in the anchor's log; the anchor's next
        // leader looks at it again.
        let in_flight = !c.sure && !c.loaded;
        let deciding = anchor_epoch > 0 && !c.sure;
        // S2: the anchor's leader keeps it until its remote participants
        // are finished, so the record goes.
        let far_waiting = anchor_epoch > 0 && !far.is_empty();
        if !led_waiting && c.resolving.is_empty() && !in_flight && !deciding && !far_waiting {
            if !c.released {
                self.release_cross(c);
            }
            m.remove(&key);
            self.cross.open.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// This node is taking `unit`'s leadership (`on`), or has taken it
    /// (its leader epoch is set).
    pub(crate) fn cross_taking(&self, unit: u64, on: bool) {
        let mut t = lock_or_recover(&self.cross.taking);
        t.retain(|u| *u != unit);
        if on {
            t.push(unit);
        }
    }

    /// This node takes `unit`'s leadership (everything its earlier leaders
    /// committed is in the store): the unit's prepare records come back
    /// with their locks, and the records of transactions it anchors with
    /// what they say. Call it between [`TxnShared::cross_taking`] on and
    /// off, before the unit's leader epoch is set, so whoever finds the
    /// unit led here finds its prepared transactions too; the resolver
    /// ([`TxnShared::drive_cross`]) finishes them afterwards.
    pub(crate) fn load_cross_led(&self, path: &dyn CommitPath, unit: u64) {
        let mut records: Vec<((u64, u64), RecordBody)> = Vec::new();
        let mut prepares: Vec<((u64, u64), Share)> = Vec::new();
        let be = |b: &[u8]| u64::from_be_bytes(b.try_into().unwrap_or([0; 8]));
        for (field, is_record) in [(RECORD, true), (PREPARE, false)] {
            let prefix = keys::unit_meta_key(unit, field);
            let mut it = path
                .store()
                .iter(Cf::Data, IterOpts::range(&KeyRange::prefix(&prefix)));
            it.seek_to_first();
            while it.valid() {
                let id = &it.key()[prefix.len()..];
                if is_record && id.len() == 8 {
                    match decode_record(it.value()) {
                        Ok(r) => records.push(((unit, be(id)), r)),
                        Err(e) => {
                            tracing::error!(anchor = unit, txid = be(id), error = %e, "a cross-unit transaction record can't be read; its participants are left prepared");
                        }
                    }
                } else if !is_record && id.len() == 16 {
                    match decode_prepare(it.value()) {
                        Ok(s) => prepares.push(((be(&id[..8]), be(&id[8..])), s)),
                        Err(e) => {
                            tracing::error!(unit, anchor = be(&id[..8]), txid = be(&id[8..]), error = %e, "a cross-unit prepare record can't be read; it is left prepared");
                        }
                    }
                }
                it.next();
            }
            if let Err(e) = it.status().and_then(crate::store::Read::expect_ready) {
                tracing::error!(unit, error = %e, "reading the unit's cross-unit commit records failed; they wait for its next leader");
                return;
            }
        }
        if records.is_empty() && prepares.is_empty() {
            return;
        }
        let fresh = |s: &Self, units: Vec<u64>, has_record: bool| Cross {
            txn: s.fresh_txn_id(),
            also: Vec::new(),
            outcome: Outcome::Pending,
            units,
            unresolved: BTreeMap::new(),
            point: DurableTicket::Ready,
            abort: DurableTicket::Ready,
            finished: Vec::new(),
            coordinated: false,
            started_ms: 0,
            has_record,
            released: false,
            durability: None,
            resolving: BTreeMap::new(),
            done: std::collections::BTreeSet::new(),
            loaded: true,
            sure: false,
            asked_ms: 0,
            remote: std::collections::BTreeSet::new(),
            pushed: BTreeMap::new(),
            part: false,
            prepared_at: Ts(0),
        };
        let mut met = Vec::new();
        {
            let mut m = lock_or_recover(&self.cross.map);
            let mut added = 0;
            for (k, (_, units)) in records {
                m.entry(k).or_insert_with(|| {
                    added += 1;
                    fresh(self, units, true)
                });
            }
            for (k, share) in prepares {
                let c = m.entry(k).or_insert_with(|| {
                    added += 1;
                    fresh(self, Vec::new(), false)
                });
                if !c.resolving.contains_key(&unit) {
                    // Its keys stay blocked until it is finished, and so do
                    // the rows of the XA records it puts: an XA prepare's
                    // share record, or its branch record, not yet in the
                    // store (SE2331; before, nothing held them until the
                    // part was finished, and nothing after).
                    let weight = Arc::new(AtomicUsize::new(share.writes.len()));
                    let xa = TxnShared::xa_part_rows(unit, &share.extras);
                    for key in share.writes.iter().map(|(k, _)| k).chain(&share.locks) {
                        self.restore_row(c.txn, &weight, key, &mut met);
                    }
                    for key in &xa {
                        self.restore_row(c.txn, &weight, key, &mut met);
                    }
                    c.released = false;
                    c.done.remove(&unit);
                    c.unresolved.entry(unit).or_insert(share);
                }
            }
            self.cross.open.fetch_add(added, Ordering::AcqRel);
        }
        self.check_restored("a commit across units taken over", met);
    }

    /// Whether `t` owns the locks of a commit across units here.
    pub(super) fn cross_owner(&self, t: TxnId) -> bool {
        self.cross.open.load(Ordering::Acquire) > 0
            && lock_or_recover(&self.cross.map)
                .values()
                .any(|c| c.txn == t || c.also.contains(&t))
    }

    /// Whether a transaction this node did not coordinate is prepared on
    /// `unit` and not yet finished here: its outcome may already be a
    /// commit this node's readers must not miss.
    pub(crate) fn cross_unfinished_on(&self, unit: u64) -> bool {
        self.cross.open.load(Ordering::Acquire) > 0
            && lock_or_recover(&self.cross.map)
                .values()
                .any(|c| c.loaded && c.unresolved.contains_key(&unit))
    }

    // ----- S2: the remote participant -----------------------------------------

    /// The stale time (`set_cross_unit_stale_ms`): a remote transaction's
    /// proxy whose coordinator has been silent this long is rolled back.
    pub(crate) fn cross_stale_ms(&self) -> u64 {
        self.cross.stale_ms.load(Ordering::Relaxed)
    }

    /// Applies what participants' background calls reported.
    fn apply_notes(&self) {
        let notes = std::mem::take(&mut *lock_or_recover(&self.cross.inbox));
        if notes.is_empty() {
            return;
        }
        let mut m = lock_or_recover(&self.cross.map);
        for n in notes {
            match n {
                Note::Resolved {
                    key,
                    unit,
                    finished,
                } => {
                    if let Some(c) = m.get_mut(&key)
                        && finished
                    {
                        c.unresolved.remove(&unit);
                        c.done.insert(unit);
                    }
                }
                Note::Outcome { key, outcome } => {
                    if let Some(c) = m.get_mut(&key)
                        && !c.sure
                        && !c.coordinated
                    {
                        match outcome {
                            RemoteOutcome::Committed(cts) => {
                                c.outcome = Outcome::Committed(cts);
                                c.sure = true;
                            }
                            RemoteOutcome::Aborted => {
                                c.outcome = Outcome::Aborted;
                                c.sure = true;
                            }
                            RemoteOutcome::Pending => {}
                        }
                    }
                }
            }
        }
    }

    /// Makes the participant calls a resolver pass decided on; their
    /// answers come back through the inbox.
    fn run_calls(&self, path: &dyn CommitPath, calls: Vec<Call>) {
        for call in calls {
            match call {
                Call::Restored(met) => self.check_restored("an XA record finished here", met),
                Call::Resolve(req) => {
                    let Some(h) = path.unit_participant(req.unit) else {
                        continue;
                    };
                    let inbox = Arc::clone(&self.cross.inbox);
                    let (key, unit) = ((req.anchor, req.txid), req.unit);
                    h.resolve(
                        req,
                        Box::new(move |finished| {
                            lock_or_recover(&inbox).push(Note::Resolved {
                                key,
                                unit,
                                finished,
                            });
                        }),
                    );
                }
                Call::Ask(req) => {
                    let Some(h) = path.unit_participant(req.anchor) else {
                        continue;
                    };
                    let inbox = Arc::clone(&self.cross.inbox);
                    let key = (req.anchor, req.txid);
                    h.outcome(
                        req,
                        Box::new(move |o| {
                            if let Some(outcome) = o {
                                lock_or_recover(&inbox).push(Note::Outcome { key, outcome });
                            }
                        }),
                    );
                }
            }
        }
    }

    /// The participant's side of a prepare (S2, `Engine::part_prepare`):
    /// the share's prepare record in `unit`'s log under `epoch`, durable
    /// before it returns, and a participant entry that owns `owner`'s
    /// locks of the unit from then on. The share's other exclusive keys of
    /// the unit go into the record too, as the coordinator's own prepares
    /// do.
    ///
    /// # Errors
    /// The log refused or lost the entry (the entry is gone again).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn part_prepare(
        &self,
        path: &dyn CommitPath,
        key: (u64, u64),
        owner: TxnId,
        unit: u64,
        epoch: u64,
        writes: Vec<(Bytes, Option<Bytes>)>,
        units: Vec<u64>,
        durability: Option<Durability>,
    ) -> Result<Ts> {
        let mut share = Share {
            writes,
            ..Share::default()
        };
        for k in self.locks.exclusive_keys(owner) {
            if path.unit_of(&k) == unit
                && share
                    .writes
                    .binary_search_by(|(w, _)| w.as_ref().cmp(k.as_ref()))
                    .is_err()
            {
                share.locks.push(k);
            }
        }
        let record = encode_prepare(&share);
        let mut share = Some(share);
        let mut merged = false;
        {
            let mut m = lock_or_recover(&self.cross.map);
            if let Some(c) = m.get_mut(&key) {
                // Another unit of the same transaction prepared here (two of
                // its units led by this node): one participant entry for
                // both, each unit's proxy keeping its locks (SE1628).
                if !c.part || c.outcome != Outcome::Pending || c.unresolved.contains_key(&unit) {
                    return Err(refused_prepare(key, unit, c));
                }
                if let Some(sh) = share.take() {
                    c.unresolved.insert(unit, sh);
                }
                c.also.push(owner);
                merged = true;
            }
        }
        if !merged {
            let mut m = lock_or_recover(&self.cross.map);
            let mut unresolved = BTreeMap::new();
            if let Some(sh) = share.take() {
                unresolved.insert(unit, sh);
            }
            m.insert(
                key,
                Cross {
                    txn: owner,
                    also: Vec::new(),
                    outcome: Outcome::Pending,
                    units,
                    unresolved,
                    point: DurableTicket::Ready,
                    abort: DurableTicket::Ready,
                    finished: Vec::new(),
                    coordinated: false,
                    started_ms: self.hlc.physical_ms(),
                    has_record: false,
                    released: false,
                    durability,
                    resolving: BTreeMap::new(),
                    done: std::collections::BTreeSet::new(),
                    loaded: true,
                    sure: false,
                    asked_ms: 0,
                    remote: std::collections::BTreeSet::new(),
                    pushed: BTreeMap::new(),
                    part: true,
                    prepared_at: Ts(0),
                },
            );
            self.cross.open.fetch_add(1, Ordering::AcqRel);
        }
        let landed = propose_led(
            path,
            unit,
            epoch,
            put_entry(&prepare_key(unit, key.0, key.1), &record),
            durability,
        )
        .and_then(|t| {
            path.settle(&t)?;
            // The resolution that follows this answer reads the store for
            // the record (SE2139).
            settle_applied(&t);
            Ok(())
        });
        if let Err(e) = landed {
            self.part_prepare_failed(key, unit, owner, merged);
            return Err(e);
        }
        // The prepare timestamp: above every read this node served of the
        // unit (each moved its clock), below the commit's (SE1608). With
        // several units the earliest stands for all (reads wait more, never
        // less).
        let ts = self.hlc.now();
        if let Some(c) = lock_or_recover(&self.cross.map).get_mut(&key)
            && (c.prepared_at == Ts(0) || ts < c.prepared_at)
        {
            c.prepared_at = ts;
        }
        Ok(ts)
    }

    /// Undoes [`Self::part_prepare`]'s entry for `unit` after its record
    /// failed to land: a merged unit leaves the entry; the entry's first
    /// unit removes it, unless another unit merged in meanwhile (its share
    /// landed: its proxy's locks become the entry's owner).
    fn part_prepare_failed(&self, key: (u64, u64), unit: u64, owner: TxnId, merged: bool) {
        let mut m = lock_or_recover(&self.cross.map);
        if merged {
            if let Some(c) = m.get_mut(&key) {
                c.unresolved.remove(&unit);
                c.also.retain(|t| *t != owner);
            }
            return;
        }
        let kept = m.get_mut(&key).is_some_and(|c| {
            if c.also.is_empty() {
                return false;
            }
            c.unresolved.remove(&unit);
            c.txn = c.also.remove(0);
            true
        });
        if !kept && m.remove(&key).is_some() {
            self.cross.open.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Whether a read of `unit` at `ts` must wait for a commit across
    /// units prepared here (S2): one whose prepare timestamp is at or below
    /// `ts`, or whose prepare timestamp isn't known (read back after a
    /// restart or a leadership change), and that isn't finished here yet.
    #[must_use]
    pub fn prepared_below(&self, unit: u64, ts: Ts) -> bool {
        self.cross.open.load(Ordering::Acquire) > 0
            && lock_or_recover(&self.cross.map).values().any(|c| {
                c.loaded
                    && c.unresolved.contains_key(&unit)
                    && (c.prepared_at == Ts(0) || c.prepared_at <= ts)
            })
    }

    /// The entries keeping reads of `unit` waiting, for a log line.
    pub(crate) fn describe_prepared(&self, unit: u64) -> String {
        self.describe_entries(|c| c.loaded && c.unresolved.contains_key(&unit))
    }

    /// Every commit across units still open here, for a test's or a log's
    /// message.
    #[must_use]
    pub fn describe_cross_open(&self) -> String {
        self.describe_entries(|_| true)
    }

    fn describe_entries(&self, keep: impl Fn(&Cross) -> bool) -> String {
        lock_or_recover(&self.cross.map)
            .iter()
            .filter(|(_, c)| keep(c))
            .map(|(k, c)| {
                format!(
                    "{k:?}: part {} sure {} record {} loaded {} pushed {:?} outcome {:?} units {:?} unresolved {:?} remote {:?} also {} coordinated {} resolving {:?} age {} ms",
                    c.part,
                    c.sure,
                    c.has_record,
                    c.loaded,
                    c.pushed,
                    c.outcome,
                    c.units,
                    c.unresolved.keys().collect::<Vec<_>>(),
                    c.remote,
                    c.also.len(),
                    c.coordinated,
                    c.resolving.keys().collect::<Vec<_>>(),
                    self.hlc.physical_ms().saturating_sub(c.started_ms),
                )
            })
            .collect::<Vec<_>>()
            .join("; ")
    }

    /// Whether this node has an entry for `key` (S2's resolution looks).
    pub(crate) fn part_known(&self, key: (u64, u64)) -> bool {
        lock_or_recover(&self.cross.map).contains_key(&key)
    }

    /// Whether `unit` holds `key`'s prepare record in this node's store.
    ///
    /// # Errors
    /// The store failed.
    #[allow(clippy::unused_self)]
    pub(crate) fn part_has_prepare(
        &self,
        path: &dyn CommitPath,
        unit: u64,
        key: (u64, u64),
    ) -> Result<bool> {
        has_prepare(path, unit, key)
    }

    /// The entry finishing `unit`'s part of `key` here, once proposed.
    pub(crate) fn part_finishing(&self, key: (u64, u64), unit: u64) -> Option<DurableTicket> {
        lock_or_recover(&self.cross.map)
            .get(&key)
            .and_then(|c| c.resolving.get(&unit).map(|(_, t)| t.clone()))
    }

    /// A final outcome for `key` from its coordinator or the anchor's
    /// leader (S2): this node finishes its part accordingly.
    pub(crate) fn part_outcome(&self, key: (u64, u64), outcome: RemoteOutcome) {
        let mut m = lock_or_recover(&self.cross.map);
        let Some(c) = m.get_mut(&key) else { return };
        if c.sure || c.coordinated {
            return;
        }
        match outcome {
            RemoteOutcome::Committed(cts) => c.outcome = Outcome::Committed(cts),
            RemoteOutcome::Aborted => c.outcome = Outcome::Aborted,
            RemoteOutcome::Pending => return,
        }
        c.sure = true;
    }

    /// A participant entry (S2): this node's part of a transaction another
    /// node coordinates. It is finished once its outcome is known: the
    /// coordinator's resolution, this node's copy of the anchor's record,
    /// or the anchor's leader's answer, asked after [`ASK_OUTCOME_MS`].
    /// Never blocks on the log.
    #[allow(clippy::too_many_lines)]
    fn drive_part(&self, path: &dyn CommitPath, key: (u64, u64), calls: &mut Vec<Call>) {
        let (anchor, txid) = key;
        let now = self.hlc.physical_ms();
        let mut m = lock_or_recover(&self.cross.map);
        let Some(c) = m.get_mut(&key) else { return };
        // 1. Finishing entries proposed earlier: applied, or lost.
        for (u, (share, t)) in std::mem::take(&mut c.resolving) {
            // In the store, not only durable: until then a record read
            // back here would still show the share unfinished (SE2139).
            if t.is_durable() && applied(&t) {
                c.done.insert(u);
            } else if t.is_lost() {
                c.unresolved.insert(u, share);
            } else {
                c.resolving.insert(u, (share, t));
            }
        }
        // 2. The outcome: a final record in this node's copy of the anchor,
        // else the anchor's leader's answer.
        if !c.sure {
            match read_record(path, key) {
                Ok(Some((Outcome::Committed(cts), _))) => {
                    c.outcome = Outcome::Committed(cts);
                    c.sure = true;
                }
                Ok(Some((Outcome::Aborted, _))) => {
                    c.outcome = Outcome::Aborted;
                    c.sure = true;
                }
                _ => {
                    if now.saturating_sub(c.started_ms) >= ASK_OUTCOME_MS
                        && now.saturating_sub(c.asked_ms) >= ASK_OUTCOME_MS
                    {
                        c.asked_ms = now;
                        calls.push(Call::Ask(OutcomeReq {
                            tenant: crate::shards::unit_tenant(crate::log::UnitId(anchor)),
                            anchor,
                            txid,
                        }));
                    }
                }
            }
        }
        let led = |u: u64| !has_leaders(path, u) || path.leader_epoch_of(u) > 0;
        // 3. The part, once the outcome is final: finished while its
        // prepare record is still there, in the term that read it.
        if c.sure {
            let waiting: Vec<u64> = c.unresolved.keys().copied().collect();
            for u in waiting {
                if !led(u) {
                    continue;
                }
                match has_prepare(path, u, key) {
                    Err(_) => continue,
                    Ok(false) if c.outcome != Outcome::Aborted => {
                        c.unresolved.remove(&u);
                        c.done.insert(u);
                        continue;
                    }
                    Ok(_) => {}
                }
                let Some(share) = c.unresolved.get(&u).cloned() else {
                    continue;
                };
                let epoch = has_leaders(path, u).then(|| path.leader_epoch_of(u));
                let mut met = Vec::new();
                let proposed = match c.outcome {
                    Outcome::Committed(cts) => self.resolve_share(
                        path,
                        key,
                        cts,
                        &c.point,
                        u,
                        &share,
                        c.durability,
                        epoch,
                        &c.owners(),
                        &mut met,
                    ),
                    Outcome::Aborted => {
                        let p = delete_entry(&prepare_key(u, anchor, txid));
                        match epoch {
                            Some(e) => propose_led(path, u, e, p, c.durability),
                            None => propose_one(path, u, p, c.durability),
                        }
                    }
                    Outcome::Pending => continue,
                };
                if !met.is_empty() {
                    calls.push(Call::Restored(met));
                }
                if let Ok(t) = proposed {
                    c.unresolved.remove(&u);
                    c.finished.push(t.clone());
                    c.resolving.insert(u, (share, t));
                    // Its versions are in the overlay: this node's clock
                    // and read views move past the commit (SE1608).
                    if let Outcome::Committed(cts) = c.outcome {
                        self.observe(cts);
                    }
                }
            }
        }
        // 4. Locks: kept while the part waits here to be finished.
        let taking = lock_or_recover(&self.cross.taking).clone();
        let led_waiting = c.unresolved.keys().any(|u| led(*u) || taking.contains(u));
        if !c.released && !led_waiting {
            c.released = true;
            if matches!(c.outcome, Outcome::Committed(_)) && !self.early_lock_release() {
                let waits: Vec<DurableTicket> =
                    c.resolving.values().map(|(_, t)| t.clone()).collect();
                self.hold_cross(&DurableTicket::all(waits), c);
            } else {
                self.release_cross(c);
            }
        }
        // 5. Nothing left here: the entry goes (a unit's next leader reads
        // its prepare record back).
        if !led_waiting && c.resolving.is_empty() {
            if !c.released {
                self.release_cross(c);
            }
            m.remove(&key);
            self.cross.open.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// The outcome of `key` on the anchor's leader (S2's `Outcome`): this
    /// node's entry if it has one; else the anchor's record; a transaction
    /// with neither a coordinator here nor a final record is aborted
    /// through the anchor's log first (SE402: only the anchor's leader
    /// decides, and nobody here can still commit it).
    ///
    /// # Errors
    /// The store or the log failed.
    pub(crate) fn anchor_outcome(
        &self,
        path: &dyn CommitPath,
        key: (u64, u64),
    ) -> Result<RemoteOutcome> {
        let answer = |c: &Cross| match c.outcome {
            Outcome::Committed(cts) if c.sure || c.point.is_durable() => {
                RemoteOutcome::Committed(cts)
            }
            Outcome::Aborted if c.sure || !c.has_record || c.abort.is_durable() => {
                RemoteOutcome::Aborted
            }
            _ => RemoteOutcome::Pending,
        };
        if let Some(c) = lock_or_recover(&self.cross.map).get(&key) {
            return Ok(answer(c));
        }
        let (anchor, txid) = key;
        let latch = self.latch(anchor);
        let g = lock_or_recover(&latch);
        // Again under the latch, where a coordinator's commit point checks.
        if let Some(c) = lock_or_recover(&self.cross.map).get(&key) {
            return Ok(answer(c));
        }
        let rec = read_record(path, key)?;
        let units = match rec {
            Some((Outcome::Committed(cts), _)) => return Ok(RemoteOutcome::Committed(cts)),
            Some((Outcome::Aborted, _)) => return Ok(RemoteOutcome::Aborted),
            Some((Outcome::Pending, units)) => units,
            None => vec![anchor],
        };
        let epoch = path.leader_epoch_of(anchor);
        let payload = put_entry(
            &record_key(anchor, txid),
            &encode_record(Outcome::Aborted, &units),
        );
        let t = if has_leaders(path, anchor) {
            propose_led(path, anchor, epoch, payload, None)?
        } else {
            propose_one(path, anchor, payload, None)?
        };
        drop(g);
        path.settle(&t)?;
        // The record goes once its participants are finished (the
        // resolver pushes to them).
        let mut m = lock_or_recover(&self.cross.map);
        if let std::collections::btree_map::Entry::Vacant(v) = m.entry(key) {
            v.insert(Cross {
                txn: self.fresh_txn_id(),
                also: Vec::new(),
                outcome: Outcome::Aborted,
                units,
                unresolved: BTreeMap::new(),
                point: DurableTicket::Ready,
                abort: t,
                finished: Vec::new(),
                coordinated: false,
                started_ms: self.hlc.physical_ms(),
                has_record: true,
                released: true,
                durability: None,
                resolving: BTreeMap::new(),
                done: std::collections::BTreeSet::new(),
                loaded: true,
                sure: true,
                asked_ms: 0,
                remote: std::collections::BTreeSet::new(),
                pushed: BTreeMap::new(),
                part: false,
                prepared_at: Ts(0),
            });
            self.cross.open.fetch_add(1, Ordering::AcqRel);
        }
        Ok(RemoteOutcome::Aborted)
    }

    // ----- recovery -------------------------------------------------------------

    /// Reads back unfinished commits across units after a restart (or a
    /// unit's snapshot ingest: `only` that unit's records) and resolves
    /// them before any new transaction runs.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn load_cross(&self, path: &dyn CommitPath, only: Option<u64>) {
        let all = keys::unit_meta_key(0, b"");
        let prefix = &all[..all.len() - 8];
        let mut records: Vec<((u64, u64), Result<RecordBody>)> = Vec::new();
        let mut prepares: Vec<(u64, (u64, u64), Result<Share>)> = Vec::new();
        {
            let mut it = path
                .store()
                .iter(Cf::Data, IterOpts::range(&KeyRange::prefix(prefix)));
            it.seek_to_first();
            while it.valid() {
                let rest = &it.key()[prefix.len()..];
                if rest.len() >= 8 {
                    let unit = u64::from_be_bytes(rest[..8].try_into().unwrap_or([0; 8]));
                    let field = &rest[8..];
                    let be = |b: &[u8]| u64::from_be_bytes(b.try_into().unwrap_or([0; 8]));
                    // Every record is read (a participant's anchor may be
                    // another unit); prepares of the unit asked for, or
                    // anchored there.
                    // A unit with a leader is read back by the node that
                    // leads it, when it takes the leadership
                    // (`load_cross_led`): this node's copy may lag, and
                    // only the leader may act on it.
                    if has_leaders(path, unit) {
                        it.next();
                        continue;
                    }
                    if let Some(id) = field.strip_prefix(RECORD)
                        && id.len() == 8
                    {
                        records.push(((unit, be(id)), decode_record(it.value())));
                    } else if let Some(id) = field.strip_prefix(PREPARE)
                        && id.len() == 16
                        && only.is_none_or(|u| u == unit || u == be(&id[..8]))
                    {
                        prepares.push((
                            unit,
                            (be(&id[..8]), be(&id[8..])),
                            decode_prepare(it.value()),
                        ));
                    }
                }
                it.next();
            }
            if let Err(e) = it.status().and_then(crate::store::Read::expect_ready) {
                tracing::error!(error = %e, "reading cross-unit commit records failed; they are left for the next start");
                return;
            }
        }
        // Only the records of the unit asked for, or of a prepare read.
        if let Some(u) = only {
            let wanted: std::collections::BTreeSet<(u64, u64)> =
                prepares.iter().map(|(_, k, _)| *k).collect();
            records.retain(|(k, _)| k.0 == u || wanted.contains(k));
        }
        if records.is_empty() && prepares.is_empty() {
            return;
        }
        let mut found: BTreeMap<(u64, u64), Cross> = BTreeMap::new();
        let fresh = |s: &Self, outcome: Outcome, units: Vec<u64>, has_record: bool| Cross {
            txn: s.fresh_txn_id(),
            also: Vec::new(),
            outcome,
            units,
            unresolved: BTreeMap::new(),
            point: DurableTicket::Ready,
            abort: DurableTicket::Ready,
            finished: Vec::new(),
            coordinated: false,
            started_ms: 0,
            has_record,
            released: false,
            durability: None,
            resolving: BTreeMap::new(),
            done: std::collections::BTreeSet::new(),
            loaded: true,
            sure: false,
            asked_ms: 0,
            remote: std::collections::BTreeSet::new(),
            pushed: BTreeMap::new(),
            part: false,
            prepared_at: Ts(0),
        };
        // A transaction with an unreadable record is left alone (its
        // participants stay prepared, holding nothing in memory) rather
        // than guessed at.
        let mut damaged = std::collections::BTreeSet::new();
        let mut committed_ts = Vec::new();
        for (key, r) in records {
            match r {
                Ok((outcome, units)) => {
                    if let Outcome::Committed(ts) = outcome {
                        committed_ts.push(ts);
                    }
                    let mut c = fresh(self, outcome, units, true);
                    // S2: participants on other nodes (an anchor no other
                    // node holds keeps its record until they finish).
                    if !has_leaders(path, key.0) {
                        for u in c.units.clone() {
                            if u != key.0 && path.unit_participant(u).is_some() {
                                c.remote.insert(u);
                                c.unresolved.insert(u, Share::default());
                            }
                        }
                    }
                    found.insert(key, c);
                }
                Err(e) => {
                    tracing::error!(anchor = key.0, txid = key.1, error = %e, "a cross-unit transaction record can't be read; its participants are left prepared");
                    damaged.insert(key);
                }
            }
        }
        for (unit, key, r) in prepares {
            match r {
                Ok(share) if !damaged.contains(&key) => {
                    // No record: the commit point was never written, so it
                    // aborts. Not so when the anchor has a leader: its
                    // record is in the anchor's log, which decides.
                    // Nor when the anchor is another node's (S2): its
                    // leader says.
                    let far = !has_leaders(path, key.0) && path.unit_participant(key.0).is_some();
                    let outcome = if has_leaders(path, key.0) || far {
                        Outcome::Pending
                    } else {
                        Outcome::Aborted
                    };
                    let c = found
                        .entry(key)
                        .or_insert_with(|| fresh(self, outcome, Vec::new(), false));
                    c.part |= far;
                    c.unresolved.insert(unit, share);
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::error!(unit, anchor = key.0, txid = key.1, error = %e, "a cross-unit prepare record can't be read; its transaction is left unresolved");
                    damaged.insert(key);
                }
            }
        }
        let mut keys = Vec::new();
        let mut met = Vec::new();
        {
            let mut m = lock_or_recover(&self.cross.map);
            for (k, c) in found {
                if damaged.contains(&k) {
                    continue;
                }
                if let std::collections::btree_map::Entry::Vacant(v) = m.entry(k) {
                    // Its participants hold their keys until resolved, and
                    // the rows of the XA records they put (SE2331).
                    for (u, share) in &c.unresolved {
                        let xa = TxnShared::xa_part_rows(*u, &share.extras);
                        let weight = Arc::new(AtomicUsize::new(share.writes.len()));
                        for key in share.writes.iter().map(|(k, _)| k).chain(&share.locks) {
                            self.restore_row(c.txn, &weight, key, &mut met);
                        }
                        for key in &xa {
                            self.restore_row(c.txn, &weight, key, &mut met);
                        }
                    }
                    v.insert(c);
                    keys.push(k);
                }
            }
            self.cross.open.fetch_add(keys.len(), Ordering::AcqRel);
        }
        self.check_restored("a commit across units read back", met);
        for k in keys {
            self.drive_entry(path, k);
        }
        // The clock moves above the recovered commits once their
        // participants' versions are in the overlay.
        for ts in committed_ts {
            self.observe(ts);
        }
    }
}

/// The refusal of a participant prepare that met an entry it can't join:
/// this node's own coordinator record (the unit's proxy stands where the
/// commit runs: leaderships moved under the transaction; retryable, the
/// retry serves the unit locally), a decided entry, or the unit prepared
/// already.
fn refused_prepare(key: (u64, u64), unit: u64, c: &Cross) -> SprigError {
    let why = if !c.part {
        "this node coordinates it"
    } else if c.outcome != Outcome::Pending {
        "it is decided here"
    } else {
        "the unit is prepared already"
    };
    tracing::warn!(
        anchor = key.0,
        txid = key.1,
        unit,
        why,
        "a remote participant's prepare met a transaction record it doesn't own"
    );
    let msg =
        format!("a remote participant's prepare met a transaction record it doesn't own ({why})");
    if c.part {
        SprigError::internal(msg)
    } else {
        SprigError::new(sprig_common::SprigCode::ShardMoved, format!("{msg}; retry"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    /// SE2199: a restore reads a commit point's timestamp from its record
    /// when the anchor share wrote no versioned key, and tells prepare
    /// records, finishing entries and records' deletions apart.
    #[test]
    fn a_restore_reads_each_cross_unit_step_of_an_entry() {
        let (u, other) = (12, 13);
        let point = put_entry(
            &record_key(u, 4),
            &encode_record(Outcome::Committed(Ts(77)), &[u, other]),
        );
        assert_eq!(
            cross_entry(u, &point),
            CrossEntry {
                committed: Some(77),
                ..CrossEntry::default()
            }
        );
        // Another unit's record, and records not committed, give nothing.
        assert_eq!(cross_entry(other, &point), CrossEntry::default());
        for o in [Outcome::Pending, Outcome::Aborted] {
            let e = put_entry(&record_key(u, 4), &encode_record(o, &[u, other]));
            assert_eq!(cross_entry(u, &e), CrossEntry::default());
        }
        let prep = put_entry(
            &prepare_key(other, u, 4),
            &encode_prepare(&Share::default()),
        );
        assert!(cross_entry(other, &prep).prepares);
        let fin = delete_entry(&prepare_key(other, u, 4));
        assert_eq!(
            cross_entry(other, &fin),
            CrossEntry {
                finishes: true,
                bare: true,
                ..CrossEntry::default()
            }
        );
        // A finishing entry with a write of its share is not bare.
        let mut p = Payload::with_capacity(64);
        p.put(Cf::Data, b"\x00\x00\x00\x00\x00\x00\x00\x07plain", b"v");
        p.delete(Cf::Data, &prepare_key(other, u, 4));
        assert_eq!(
            cross_entry(other, &p.into_bytes()),
            CrossEntry {
                finishes: true,
                ..CrossEntry::default()
            }
        );
        let gone = delete_entry(&record_key(u, 4));
        assert_eq!(
            cross_entry(u, &gone),
            CrossEntry {
                forgets: true,
                ..CrossEntry::default()
            }
        );
        assert_eq!(cross_entry(u, b"\x09junk"), CrossEntry::default());
    }

    #[test]
    fn records_round_trip() {
        for o in [
            Outcome::Pending,
            Outcome::Committed(Ts(77)),
            Outcome::Aborted,
        ] {
            let raw = encode_record(o, &[3, 9]);
            assert_eq!(decode_record(&raw).unwrap(), (o, vec![3, 9]));
            for cut in 0..raw.len() {
                assert!(decode_record(&raw[..cut]).is_err());
            }
        }
        let s = Share {
            writes: vec![(b("a"), Some(b("1"))), (b("b"), None)],
            extras: vec![
                Extra::Note(Some(5), b"n".to_vec()),
                Extra::Note(None, vec![]),
                Extra::Put(Cf::Local, b"k".to_vec(), b"v".to_vec()),
                Extra::Delete(Cf::Data, b"d".to_vec()),
            ],
            delete: Some(b"x".to_vec()),
            locks: vec![b("l")],
        };
        let raw = encode_prepare(&s);
        let back = decode_prepare(&raw).unwrap();
        assert_eq!(back.writes, s.writes);
        assert_eq!(back.delete, s.delete);
        assert_eq!(back.locks, s.locks);
        assert_eq!(format!("{:?}", back.extras), format!("{:?}", s.extras));
        for cut in 0..raw.len() {
            assert!(decode_prepare(&raw[..cut]).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn the_anchor_is_the_unit_with_most_writes() {
        let mut m = BTreeMap::new();
        let w = |n: usize| Share {
            writes: (0..n).map(|i| (b(&i.to_string()), None)).collect(),
            ..Share::default()
        };
        m.insert(4, w(1));
        m.insert(7, w(3));
        m.insert(9, w(3));
        assert_eq!(anchor_of(&m), 7);
        let mut n = BTreeMap::new();
        n.insert(5, w(0));
        n.insert(2, w(0));
        assert_eq!(anchor_of(&n), 2);
    }

    /// A commit path over replicated units this node leads, whose entries
    /// reach the store only when the test applies them (a unit's log in
    /// order), and whose units' entries can be lost (a leader changed).
    struct LedPath {
        store: crate::store::MemStore,
        shared: TxnShared,
        /// Per unit: its proposal progress, last index, entries not applied.
        units: Mutex<BTreeMap<u64, LedUnit>>,
    }

    /// A unit of [`LedPath`]: its proposal progress, its last index, and
    /// its entries not applied yet.
    type LedUnit = (crate::log::ProposalProgress, u64, Vec<(u64, Vec<u8>)>);

    impl LedPath {
        fn new(units: &[u64]) -> Self {
            Self {
                store: crate::store::MemStore::default(),
                shared: TxnShared::with_config(
                    crate::txn::UnitConfig::default(),
                    Arc::new(crate::txn::hlc::SystemClock),
                ),
                units: Mutex::new(units.iter().map(|u| (*u, Default::default())).collect()),
            }
        }

        /// Every entry of `unit` from here on is lost.
        fn lose(&self, unit: u64) {
            let m = lock_or_recover(&self.units);
            let (p, last, _) = &m[&unit];
            p.fail_from(last + 1, false);
        }

        /// Applies `unit`'s queued entries, in log order.
        fn apply(&self, unit: u64) {
            let mut m = lock_or_recover(&self.units);
            let (p, _, queued) = m.get_mut(&unit).unwrap();
            for (index, payload) in std::mem::take(queued) {
                let mut b = crate::store::StoreBatch::new();
                crate::log::payload::decode_into(&payload, &mut b).unwrap();
                crate::store::SortedStore::write(&self.store, &b, crate::store::WalMode::Off)
                    .unwrap();
                p.set_done(index);
            }
        }
    }

    impl CommitPath for LedPath {
        fn store(&self) -> &dyn crate::store::SortedStore {
            &self.store
        }
        fn shared(&self) -> &TxnShared {
            &self.shared
        }
        fn propose(&self, _payload: Vec<u8>, _d: Option<Durability>) -> Result<DurableTicket> {
            Err(SprigError::internal("a proposal names its unit"))
        }
        fn applied_index(&self) -> u64 {
            0
        }
        fn propose_many(
            &self,
            parts: Vec<(u64, Vec<u8>)>,
            _d: Option<Durability>,
        ) -> Result<Vec<DurableTicket>> {
            let mut m = lock_or_recover(&self.units);
            Ok(parts
                .into_iter()
                .map(|(u, payload)| {
                    let (p, last, queued) = m.get_mut(&u).unwrap();
                    *last += 1;
                    queued.push((*last, payload));
                    DurableTicket::Log(p.ticket(crate::log::UnitId(u), *last, Durability::Local))
                })
                .collect())
        }
        fn unit_has_leader(&self, _unit: u64) -> bool {
            true
        }
    }

    /// SE1826 (finding SE1829): the coordinator gives a commit across units
    /// up (the anchor's entries are lost: its leadership moved) while the
    /// participant's prepare entry, which this node still leads, hasn't
    /// reached the store. When it lands, it must not stay: before, the
    /// resolver took the missing record for a finished one and forgot the
    /// transaction, and the record then blocked the unit's follower reads
    /// (39110) and its splits' cutovers (39470) for as long as this node
    /// led it.
    #[test]
    fn an_abort_removes_a_prepare_record_that_lands_late() {
        let (anchor, unit) = (100u64, 200u64);
        let path = LedPath::new(&[anchor, unit]);
        path.lose(anchor);
        let mut shares = BTreeMap::new();
        shares.insert(
            anchor,
            Share {
                writes: vec![(b("a1"), Some(b("1"))), (b("a2"), Some(b("2")))],
                ..Share::default()
            },
        );
        shares.insert(
            unit,
            Share {
                writes: vec![(b("u1"), Some(b("3")))],
                ..Share::default()
            },
        );
        let txn = path.shared.fresh_txn_id();
        let r = path.shared.commit_across(
            &path,
            txn,
            shares,
            None,
            None,
            &DurableTicket::Ready,
            &Remotes::new(),
            false,
        );
        assert!(r.is_err(), "the anchor's entries were lost: aborted");
        // The participant's log goes on: its prepare entry lands, then
        // whatever the resolver proposed behind it.
        for _ in 0..4 {
            path.apply(unit);
            path.shared.drive_cross(&path);
        }
        assert!(
            !has_prepare_records(&path.store, unit).unwrap(),
            "the aborted transaction's prepare record stayed on the unit"
        );
        assert_eq!(path.shared.cross_unit_open(), 0, "nothing left open");
    }

    #[test]
    fn records_are_kept_per_unit() {
        assert!(record_key(3, 1).starts_with(&keys::unit_meta_key(3, RECORD)));
        assert!(prepare_key(4, 3, 1).starts_with(&keys::unit_meta_key(4, PREPARE)));
        assert_ne!(prepare_key(4, 3, 1), prepare_key(4, 3, 2));
    }
}
