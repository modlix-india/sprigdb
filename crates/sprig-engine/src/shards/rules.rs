//! Placement rules (SE1645): how an entry of a sharded object finds the
//! routing hash that picks its shard.
//!
//! An object that leaves shard 0 gets one rule, recorded in its split job
//! (and so in every source's split state), so every replica, and every
//! later split of its shards, places its entries the same way:
//!
//! ```text
//! (no rule)        every entry by the routing hash of its whole key after
//!                  the prefix (SE582): SQL tables, and MongoDB collections,
//!                  whose documents are keyed by `_id`
//! Dist(key)        a SQL row (a PRIMARY entry) by its leading primary-key
//!                  columns (N2P-12, SE1617); index entries by their own key
//! RedisSlot        a Redis database: every entry by the hash slot of the
//!                  Redis key it belongs to (SE1646), slot `s` at routing
//!                  hash `s << 50`, so a slot never straddles two shards and
//!                  shards' ranges are slot ranges
//! GraphVertex      a graph's data (its logical shard 1, `sprig-graph`'s
//!                  `engine_keys.rs`): every entry by the graph slot of the
//!                  element it belongs to (SE1651), the element id's low
//!                  10 bits, slot `s` at routing hash `s << 54`: a node's
//!                  record and label entries by the node, out-adjacency by
//!                  its source, in-adjacency by its destination, an edge's
//!                  record and type-scan entry by the edge id (new edge ids
//!                  carry their source's slot), index entries by their
//!                  element
//! QueueName        a tenant's queue messages (`QUEUES_OBJECT`, unversioned,
//!                  `sprig-queues`' `enginestore.rs`): each queue's
//!                  messages, id keys, lane states and forward ledger by
//!                  the queue's slot (SE1653), the routing hash of its id's
//!                  top 10 bits, slot `s` at routing hash `s << 54`; a
//!                  vhost's outbox and delayed messages stay in the
//!                  tenant's unit ([`queue_stays_home`])
//! ```
//!
//! The rules are a closed set inside the engine, not code a model crate
//! registers at run time: what routes a write must be the same on every
//! replica and in every build that reads the split state.

use crate::keys;

use super::{DistKey, route_hash};

/// Redis Cluster's slot count.
pub const REDIS_SLOTS: u16 = 16_384;

/// The bits a Redis slot is shifted by to make a routing hash: slot `s`
/// covers routing hashes `s << 50 .. (s + 1) << 50`.
pub const REDIS_SLOT_SHIFT: u32 = 50;

/// The engine objects graphs take: `sprig-graph`'s `GRAPH_OBJECT_BASE`
/// (`0x4752_0000`) plus a graph id up to `0xFFFF`.
pub const GRAPH_OBJECTS: std::ops::Range<u32> = 0x4752_0000..0x4753_0000;

/// The keyspace shard a graph's data is written under (its logical shard):
/// shard 1, in the tenant's unit until a split takes it out (SE1651). A
/// graph's names, ids, unique entries and statistics stay in shard 0.
pub const GRAPH_DATA_SHARD: u32 = 1;

/// The bits of an element id that are its graph slot (SE1651).
pub const GRAPH_SLOT_BITS: u32 = 10;

/// Graph slots: a graph splits into at most this many shards.
pub const GRAPH_SLOTS: u16 = 1 << GRAPH_SLOT_BITS;

/// The bits a graph slot is shifted by to make a routing hash.
pub const GRAPH_SLOT_SHIFT: u32 = 64 - GRAPH_SLOT_BITS;

/// A Redis collection uid that carries its key's slot in its low 14 bits
/// (SE1646): `UID_SLOTTED | n << 14 | slot`. Uids without the flag were
/// handed out before; their elements are placed by the uid's own hash.
pub const UID_SLOTTED: u64 = 1 << 63;

/// How the entries of an object that left shard 0 are placed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placement {
    /// A SQL table's distribution key (N2P-12).
    Dist(DistKey),
    /// A Redis database, by hash slot (SE1646).
    RedisSlot,
    /// A graph's data, by the graph slot of each entry's element (SE1651).
    GraphVertex,
    /// A tenant's queue messages, by the queue slot of each entry's queue
    /// (SE1653).
    QueueName,
}

impl Placement {
    /// The rule's tag in split records (a distribution key is written in
    /// its own section, as before the registry).
    pub(crate) fn tag(&self) -> u8 {
        match self {
            Placement::Dist(_) => 0,
            Placement::RedisSlot => 1,
            Placement::GraphVertex => 2,
            Placement::QueueName => 3,
        }
    }

    /// The rule a tag names (not a distribution key, whose columns are
    /// written apart).
    pub(crate) fn of_tag(tag: u8) -> Option<Placement> {
        match tag {
            1 => Some(Placement::RedisSlot),
            2 => Some(Placement::GraphVertex),
            3 => Some(Placement::QueueName),
            _ => None,
        }
    }

    /// The distribution key, when it is one.
    #[must_use]
    pub fn dist(&self) -> Option<&DistKey> {
        match self {
            Placement::Dist(d) => Some(d),
            Placement::RedisSlot | Placement::GraphVertex | Placement::QueueName => None,
        }
    }

    /// The routing hash of logical key `l` (no version suffix) under this
    /// rule. `None` for a key shorter than the prefix.
    #[must_use]
    pub fn hash(&self, l: &[u8]) -> Option<u64> {
        let user = l.get(keys::PREFIX_LEN..)?;
        match self {
            Placement::Dist(d) => {
                if l.get(16) == Some(&keys::kind::PRIMARY)
                    && let Some(p) = d.prefix(user)
                {
                    return Some(route_hash(p));
                }
                Some(route_hash(user))
            }
            Placement::RedisSlot => {
                let index = u16::from_be_bytes([l[17], l[18]]);
                Some(redis_entry_hash(l[16], index, user))
            }
            Placement::GraphVertex => Some(graph_entry_hash(l[16], user)),
            Placement::QueueName => queue_entry_hash(l),
        }
    }

    /// The keyspace shard the entries this rule places are written under
    /// (their logical shard): 1 for a graph's data, else 0.
    #[must_use]
    pub fn logical_shard(&self) -> u32 {
        match self {
            Placement::GraphVertex => GRAPH_DATA_SHARD,
            Placement::Dist(_) | Placement::RedisSlot | Placement::QueueName => 0,
        }
    }
}

impl Placement {
    /// The routing hash every key of logical range `[start, end)` has,
    /// when the rule places the whole range in one spot: one Redis
    /// collection's entries (`E`, `Z` or `M,3` under one uid, up to that
    /// uid's end or the next uid), or one graph element's adjacency or
    /// record (`A` or `P` under one id). `None`: it may span shards.
    #[must_use]
    pub fn range_hash(&self, start: &[u8], end: &[u8]) -> Option<u64> {
        if matches!(self, Placement::GraphVertex) {
            return graph_range_hash(start, end);
        }
        if matches!(self, Placement::QueueName) {
            return queue_range_hash(start, end);
        }
        if !matches!(self, Placement::RedisSlot)
            || start.len() < keys::PREFIX_LEN + 8
            || end.len() < keys::PREFIX_LEN + 8
            || start[..keys::PREFIX_LEN] != end[..keys::PREFIX_LEN]
            || !matches!(start[16], b'E' | b'Z')
        {
            return None;
        }
        let uid = u64_at(start, keys::PREFIX_LEN)?;
        let last = u64_at(end, keys::PREFIX_LEN)?;
        let whole =
            last == uid || (end.len() == keys::PREFIX_LEN + 8 && Some(last) == uid.checked_add(1));
        whole.then(|| uid_hash(uid))
    }
}

/// The rule an object gets when it leaves its shard by default, by its
/// id: Redis databases by slot, graphs by graph slot; anything else by its
/// whole key (or the distribution key its split names).
#[must_use]
pub fn default_rule(object: u32) -> Option<Placement> {
    if keys::REDIS_OBJECTS.contains(&object) {
        Some(Placement::RedisSlot)
    } else if GRAPH_OBJECTS.contains(&object) {
        Some(Placement::GraphVertex)
    } else if object == keys::QUEUES_OBJECT {
        Some(Placement::QueueName)
    } else {
        None
    }
}

/// Whether `rule` may place `object`: a Redis database needs the slot rule
/// and a graph the graph-slot rule, and only they take them.
#[must_use]
pub fn fits(object: u32, rule: Option<&Placement>) -> bool {
    let redis = keys::REDIS_OBJECTS.contains(&object);
    let graph = GRAPH_OBJECTS.contains(&object);
    let queues = object == keys::QUEUES_OBJECT;
    match rule {
        Some(Placement::RedisSlot) => redis,
        Some(Placement::GraphVertex) => graph,
        Some(Placement::QueueName) => queues,
        Some(Placement::Dist(_)) | None => !redis && !graph && !queues,
    }
}

/// The graph slot of element id `id` (SE1651): its low
/// [`GRAPH_SLOT_BITS`] bits.
#[must_use]
pub const fn graph_slot(id: u64) -> u16 {
    // Masked to 10 bits: always fits.
    #[allow(clippy::cast_possible_truncation)]
    let s = (id & (GRAPH_SLOTS as u64 - 1)) as u16;
    s
}

/// The routing hash of graph slot `slot`'s entries.
#[must_use]
pub const fn graph_slot_hash(slot: u16) -> u64 {
    ((slot as u64) & (GRAPH_SLOTS as u64 - 1)) << GRAPH_SLOT_SHIFT
}

/// The graph slot a routing hash lies in.
#[must_use]
pub const fn graph_slot_of_hash(h: u64) -> u16 {
    // 64 - 54 = 10 bits: always below 1024.
    #[allow(clippy::cast_possible_truncation)]
    let s = (h >> GRAPH_SLOT_SHIFT) as u16;
    s
}

/// An edge id from its counter's number `n` that carries graph slot
/// `slot` (its source's), so its record lands with its source.
#[must_use]
pub const fn graph_slotted_id(n: u64, slot: u16) -> u64 {
    (n << GRAPH_SLOT_BITS) | ((slot as u64) & (GRAPH_SLOTS as u64 - 1))
}

/// The routing hash of a graph data entry of kind `kind`, user key `user`
/// (the layout is `sprig-graph`'s `engine_keys.rs`):
///
/// ```text
/// P,0 | node                     the node's slot (its record)
/// P,1 | edge                     the edge id's slot (its record)
/// L,0 | labelset u32 | node      the node's slot (label scan)
/// L,1 | type u32 | edge          the edge id's slot (type scan)
/// A,0 | src | ...                the source's slot (out-adjacency)
/// A,1 | dst | ...                the destination's slot (in-adjacency)
/// S,n | key | element            the element's slot (index entry)
/// anything else                  slot 0
/// ```
///
/// A key that doesn't read goes to slot 0: placement never fails, and the
/// same bytes always give the same answer.
fn graph_entry_hash(kind: u8, user: &[u8]) -> u64 {
    let id = match kind {
        keys::kind::PRIMARY | keys::kind::ADJACENCY => u64_at(user, 0),
        keys::kind::LABELS => u64_at(user, 4),
        keys::kind::SECONDARY => user.len().checked_sub(8).and_then(|at| u64_at(user, at)),
        _ => None,
    };
    graph_slot_hash(id.map_or(0, graph_slot))
}

/// [`Placement::range_hash`] for a graph: a range under one element id
/// (one node's or edge's record, one vertex's adjacency, of every type or
/// of one) lies in that element's slot.
fn graph_range_hash(start: &[u8], end: &[u8]) -> Option<u64> {
    let p = keys::PREFIX_LEN;
    if start.len() < p + 8
        || end.len() < p + 8
        || start[..p] != end[..p]
        || !matches!(start[16], keys::kind::ADJACENCY | keys::kind::PRIMARY)
    {
        return None;
    }
    let id = u64_at(start, p)?;
    let last = u64_at(end, p)?;
    let whole = (last == id && end.len() > p + 8)
        || (end.len() == p + 8 && Some(last) == id.checked_add(1));
    whole.then(|| graph_slot_hash(graph_slot(id)))
}

/// The bits of a queue id's routing hash that are its queue slot (SE1653).
pub const QUEUE_SLOT_BITS: u32 = 10;

/// Queue slots: a tenant's queues split into at most this many shards.
pub const QUEUE_SLOTS: u16 = 1 << QUEUE_SLOT_BITS;

/// The bits a queue slot is shifted by to make a routing hash.
pub const QUEUE_SLOT_SHIFT: u32 = 64 - QUEUE_SLOT_BITS;

/// The queue slot of queue `queue` (its id): the top
/// [`QUEUE_SLOT_BITS`] bits of the routing hash of its id's bytes, so
/// queues spread evenly over the slots whatever their ids.
#[must_use]
pub fn queue_slot(queue: u64) -> u16 {
    queue_slot_of_hash(route_hash(&queue.to_be_bytes()))
}

/// The routing hash of queue slot `slot`'s entries.
#[must_use]
pub const fn queue_slot_hash(slot: u16) -> u64 {
    ((slot as u64) & (QUEUE_SLOTS as u64 - 1)) << QUEUE_SLOT_SHIFT
}

/// The queue slot a routing hash lies in.
#[must_use]
pub const fn queue_slot_of_hash(h: u64) -> u16 {
    // 64 - 54 = 10 bits: always below 1024.
    #[allow(clippy::cast_possible_truncation)]
    let s = (h >> QUEUE_SLOT_SHIFT) as u16;
    s
}

/// The per-queue entries of the queues object (`kind`, `index`), whose
/// user key starts `db u32 | queue u64` (`sprig-queues`' layout): a
/// queue's messages (`E,0`), id keys (`S,0`), lane states (`M,0`) and
/// forward ledger (`E,3`).
fn per_queue(kind: u8, index: u16) -> bool {
    matches!(
        (kind, index),
        (keys::kind::ELEMENTS, 0 | 3) | (keys::kind::SECONDARY | keys::kind::META, 0)
    )
}

/// Whether `key` (logical or placed) is an entry of the queues object
/// that a split leaves in the tenant's unit (SE1653): a vhost's outbox
/// (`E,2`) and delayed messages (`E,1`), which the vhost's forwarder
/// moves, and anything else that isn't one queue's.
#[must_use]
pub fn queue_stays_home(key: &[u8]) -> bool {
    key.len() >= keys::PREFIX_LEN
        && key[12..16] == keys::QUEUES_OBJECT.to_be_bytes()
        && !per_queue(key[16], u16::from_be_bytes([key[17], key[18]]))
}

/// The routing hash of a queues-object entry (logical key `l`): its
/// queue's slot; `None` for an entry that stays home
/// ([`queue_stays_home`]) or doesn't read (it is placed nowhere else).
fn queue_entry_hash(l: &[u8]) -> Option<u64> {
    if queue_stays_home(l) {
        return None;
    }
    u64_at(l, keys::PREFIX_LEN + 4).map(|q| queue_slot_hash(queue_slot(q)))
}

/// [`Placement::range_hash`] for queues: a range under one queue (of
/// one per-queue kind: its messages, a lane, its id keys) lies in that
/// queue's slot.
fn queue_range_hash(start: &[u8], end: &[u8]) -> Option<u64> {
    let p = keys::PREFIX_LEN + 4;
    if start.len() < p + 8 || end.len() < p + 8 || start[..p] != end[..p] || queue_stays_home(start)
    {
        return None;
    }
    let q = u64_at(start, p)?;
    let last = u64_at(end, p)?;
    let whole =
        (last == q && end.len() > p + 8) || (end.len() == p + 8 && Some(last) == q.checked_add(1));
    whole.then(|| queue_slot_hash(queue_slot(q)))
}

/// Redis Cluster's hash tag of `key`: the bytes between the first `{` and
/// the next `}` when not empty, else the whole key.
#[must_use]
pub fn hash_tag(key: &[u8]) -> &[u8] {
    if let Some(open) = key.iter().position(|b| *b == b'{')
        && let Some(close) = key[open + 1..].iter().position(|b| *b == b'}')
        && close > 0
    {
        return &key[open + 1..open + 1 + close];
    }
    key
}

/// Redis Cluster's slot of `key`: CRC16/XMODEM of its hash tag, mod 16384.
#[must_use]
pub fn redis_slot(key: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for b in hash_tag(key) {
        crc ^= u16::from(*b) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc & (REDIS_SLOTS - 1)
}

/// The routing hash of slot `slot`'s first entry.
#[must_use]
pub const fn slot_hash(slot: u16) -> u64 {
    (slot as u64) << REDIS_SLOT_SHIFT
}

/// The slot a routing hash lies in.
#[must_use]
pub const fn slot_of_hash(h: u64) -> u16 {
    // 64 - 50 = 14 bits: always below 16384.
    #[allow(clippy::cast_possible_truncation)]
    let s = (h >> REDIS_SLOT_SHIFT) as u16;
    s
}

/// A uid for a collection of a key in `slot`, from the pool's number `n`.
#[must_use]
pub const fn slotted_uid(n: u64, slot: u16) -> u64 {
    UID_SLOTTED | (n << 14) | (slot as u64 & 0x3FFF)
}

/// The routing hash of a collection's entries by its uid: its slot's for a
/// slotted uid, else the uid's own hash.
#[must_use]
pub fn uid_hash(uid: u64) -> u64 {
    if uid & UID_SLOTTED != 0 {
        #[allow(clippy::cast_possible_truncation)]
        slot_hash((uid & 0x3FFF) as u16)
    } else {
        route_hash(&uid.to_be_bytes())
    }
}

/// Reads a memcomparable byte string (`00` escaped as `00 FF`, ended by
/// `00 00`): its bytes, or `None` when it doesn't read.
fn get_str(input: &[u8]) -> Option<Vec<u8>> {
    keys::memcmp::get_bytes(input).ok().map(|(s, _)| s)
}

fn u64_at(user: &[u8], at: usize) -> Option<u64> {
    user.get(at..at + 8)
        .and_then(|b| b.try_into().ok())
        .map(u64::from_be_bytes)
}

/// The routing hash of a Redis database's entry of kind `kind`, index
/// `index`, user key `user` (the layout is `sprig-redis-engine`'s
/// `layout.rs`):
///
/// ```text
/// M,0 | str(key)            the key's slot (metadata)
/// M,1 | rk u64 | str(key)   the key's slot (scan index)
/// M,3 | uid                 the uid's (a dead collection)
/// E,* | uid | ...           the uid's (elements, field expiry)
/// Z,* | uid | ...           the uid's (score index)
/// X,* | at u64 | str(key)   the key's slot (expiry, hash due)
/// anything else             slot 0 (the uid counter, scripts)
/// ```
///
/// A key that doesn't read goes to slot 0: placement never fails, and the
/// same bytes always give the same answer.
fn redis_entry_hash(kind: u8, index: u16, user: &[u8]) -> u64 {
    let key_at = |at: usize| {
        slot_hash(
            user.get(at..)
                .and_then(get_str)
                .as_deref()
                .map_or(0, redis_slot),
        )
    };
    let uid_at = |at: usize| u64_at(user, at).map_or(0, uid_hash);
    match (kind, index) {
        (b'M', 0) => key_at(0),
        (b'M', 1) | (b'X', _) => key_at(8),
        (b'M', 3) | (b'E' | b'Z', _) => uid_at(0),
        _ => 0,
    }
}
