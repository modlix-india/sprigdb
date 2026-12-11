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
}

impl Placement {
    /// The rule's tag in split records (a distribution key is written in
    /// its own section, as before the registry).
    pub(crate) fn tag(&self) -> u8 {
        match self {
            Placement::Dist(_) => 0,
            Placement::RedisSlot => 1,
        }
    }

    /// The rule a tag names (not a distribution key, whose columns are
    /// written apart).
    pub(crate) fn of_tag(tag: u8) -> Option<Placement> {
        match tag {
            1 => Some(Placement::RedisSlot),
            _ => None,
        }
    }

    /// The distribution key, when it is one.
    #[must_use]
    pub fn dist(&self) -> Option<&DistKey> {
        match self {
            Placement::Dist(d) => Some(d),
            Placement::RedisSlot => None,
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
        }
    }
}

impl Placement {
    /// The routing hash every key of logical range `[start, end)` has,
    /// when the rule places the whole range in one spot: one Redis
    /// collection's entries (`E`, `Z` or `M,3` under one uid, up to that
    /// uid's end or the next uid). `None`: it may span shards.
    #[must_use]
    pub fn range_hash(&self, start: &[u8], end: &[u8]) -> Option<u64> {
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

/// The rule an object gets when it leaves shard 0 by default, by its id:
/// Redis databases by slot; anything else by its whole key (or the
/// distribution key its split names).
#[must_use]
pub fn default_rule(object: u32) -> Option<Placement> {
    keys::REDIS_OBJECTS
        .contains(&object)
        .then_some(Placement::RedisSlot)
}

/// Whether `rule` may place `object`: a Redis database needs the slot rule
/// and only a Redis database takes it.
#[must_use]
pub fn fits(object: u32, rule: Option<&Placement>) -> bool {
    let redis = keys::REDIS_OBJECTS.contains(&object);
    match rule {
        Some(Placement::RedisSlot) => redis,
        Some(Placement::Dist(_)) | None => !redis,
    }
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
