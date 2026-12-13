//! Reading and rewriting commit-log payloads (`sprig_engine::log::payload`'s
//! format) and the stream form of unit snapshots, for restoring a tenant
//! under another tenant id.
//!
//! A tenant's keys start with its 8-byte id; its unit's bookkeeping keys
//! are the reserved tenant's metadata prefix followed by the unit id.
//! Rewriting swaps both and leaves every other byte alone.

use sprig_engine::Cf;
use sprig_engine::keys::{self, PREFIX_LEN, VERSION_LEN};

/// Swaps one tenant id for another in keys.
#[derive(Debug, Clone)]
pub struct Rekey {
    from_tenant: u64,
    to_tenant: u64,
    from: [u8; 8],
    to: [u8; 8],
    meta_from: Vec<u8>,
    meta_to: Vec<u8>,
    /// Range ends just past each prefix: (old, new).
    ends: Vec<(Vec<u8>, Vec<u8>)>,
}

impl Rekey {
    /// From tenant `from` to tenant `to` (`None` when they're equal).
    #[must_use]
    pub fn new(from: u64, to: u64) -> Option<Rekey> {
        (from != to).then(|| {
            let (meta_from, meta_to) =
                (keys::unit_meta_key(from, b""), keys::unit_meta_key(to, b""));
            let end = |r: keys::KeyRange| r.end.unwrap_or_default();
            Rekey {
                from_tenant: from,
                to_tenant: to,
                from: from.to_be_bytes(),
                to: to.to_be_bytes(),
                ends: vec![
                    (end(keys::tenant_range(from)), end(keys::tenant_range(to))),
                    (
                        end(keys::KeyRange::prefix(&meta_from)),
                        end(keys::KeyRange::prefix(&meta_to)),
                    ),
                ],
                meta_from,
                meta_to,
            }
        })
    }

    /// From unit `from_unit` of tenant `from` to unit `to_unit` of tenant
    /// `to` (a shard unit or partition group renumbered with its tenant,
    /// SE1676): keys move to the new tenant, the unit's bookkeeping to the
    /// new unit. `None` when nothing changes.
    #[must_use]
    pub fn for_unit(from: u64, to: u64, from_unit: u64, to_unit: u64) -> Option<Rekey> {
        if from == to && from_unit == to_unit {
            return None;
        }
        let (meta_from, meta_to) = (
            keys::unit_meta_key(from_unit, b""),
            keys::unit_meta_key(to_unit, b""),
        );
        let end = |r: keys::KeyRange| r.end.unwrap_or_default();
        Some(Rekey {
            from_tenant: from,
            to_tenant: to,
            from: from.to_be_bytes(),
            to: to.to_be_bytes(),
            ends: vec![
                (end(keys::tenant_range(from)), end(keys::tenant_range(to))),
                (
                    end(keys::KeyRange::prefix(&meta_from)),
                    end(keys::KeyRange::prefix(&meta_to)),
                ),
            ],
            meta_from,
            meta_to,
        })
    }

    /// The end of a range: the old tenant's range end (just past its
    /// prefix) becomes the new one's; other keys as [`Rekey::key`].
    #[must_use]
    pub fn range_end(&self, key: &[u8]) -> Vec<u8> {
        for (old, new) in &self.ends {
            if !old.is_empty() && key == old.as_slice() {
                return new.clone();
            }
        }
        self.key(key)
    }

    /// The value stored under `key` (an old key) for the new tenant: a
    /// unit bookkeeping value that names its tenant (a split state or a
    /// split command, SE1675) moved; `None` when it stays as it is.
    #[must_use]
    pub fn value(&self, key: &[u8], value: &[u8]) -> Option<Vec<u8>> {
        let field = key.strip_prefix(self.meta_from.as_slice())?;
        // A commit across units' prepare record or transaction record: its
        // keys and units move too (SE1940).
        if let Some((_, v)) =
            sprig_engine::txn::renumber_cross(field, Some(value), &|k| self.key(k), &|u| {
                self.unit(u)
            })
        {
            return v;
        }
        sprig_engine::shards::retenant_value(field, value, self.from_tenant, self.to_tenant)
    }

    /// Unit `u` of the old tenant as the new tenant's (unchanged when it
    /// isn't one of the old tenant's units).
    fn unit(&self, u: u64) -> u64 {
        crate::units::renumber(u, self.from_tenant, self.to_tenant).unwrap_or(u)
    }

    /// `key` under the new tenant (unchanged when it isn't the old one's).
    #[must_use]
    pub fn key(&self, key: &[u8]) -> Vec<u8> {
        if key.starts_with(&self.meta_from) {
            let mut k = self.meta_to.clone();
            let field = &key[self.meta_from.len()..];
            // A prepare record's key names its anchor unit (SE1940).
            match sprig_engine::txn::renumber_cross(field, None, &|k| k.to_vec(), &|u| self.unit(u))
            {
                Some((f, _)) => k.extend_from_slice(&f),
                None => k.extend_from_slice(field),
            }
            k
        } else if key.starts_with(&self.from) {
            let mut k = self.to.to_vec();
            k.extend_from_slice(&key[8..]);
            k
        } else {
            key.to_vec()
        }
    }
}

fn varint(b: &[u8], at: &mut usize) -> Option<usize> {
    let mut v = 0usize;
    for shift in (0..64).step_by(7) {
        let x = *b.get(*at)?;
        *at += 1;
        v |= usize::from(x & 0x7F) << shift;
        if x < 0x80 {
            return Some(v);
        }
    }
    None
}

fn slice<'a>(b: &'a [u8], at: &mut usize) -> Option<&'a [u8]> {
    let n = varint(b, at)?;
    let s = b.get(*at..*at + n)?;
    *at += n;
    Some(s)
}

fn put_varint(out: &mut Vec<u8>, mut v: usize) {
    while v >= 0x80 {
        #[allow(clippy::cast_possible_truncation)]
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    #[allow(clippy::cast_possible_truncation)]
    out.push(v as u8);
}

fn put_slice(out: &mut Vec<u8>, s: &[u8]) {
    put_varint(out, s.len());
    out.extend_from_slice(s);
}

/// One payload operation, borrowed.
enum Op<'a> {
    Put(u8, &'a [u8], &'a [u8]),
    Delete(u8, &'a [u8]),
    Range(u8, &'a [u8], &'a [u8]),
    Note(&'a [u8]),
}

/// Walks a payload's operations; false when malformed.
fn walk<'a>(data: &'a [u8], mut f: impl FnMut(Op<'a>)) -> bool {
    if data.first() != Some(&1) {
        return false;
    }
    let mut at = 1usize;
    while at < data.len() {
        let code = data[at];
        at += 1;
        let op = (|| -> Option<Op<'a>> {
            Some(match code {
                1 => {
                    let cf = *data.get(at)?;
                    at += 1;
                    let k = slice(data, &mut at)?;
                    Op::Put(cf, k, slice(data, &mut at)?)
                }
                2 => {
                    let cf = *data.get(at)?;
                    at += 1;
                    Op::Delete(cf, slice(data, &mut at)?)
                }
                3 => {
                    let cf = *data.get(at)?;
                    at += 1;
                    let s = slice(data, &mut at)?;
                    Op::Range(cf, s, slice(data, &mut at)?)
                }
                4 => Op::Note(slice(data, &mut at)?),
                _ => return None,
            })
        })();
        match op {
            Some(op) => f(op),
            None => return false,
        }
    }
    true
}

/// The commit timestamp of an entry: the highest version timestamp among
/// its versioned writes, 0 when it has none (unversioned writes only, or
/// an empty entry).
#[must_use]
pub fn entry_ts(data: &[u8]) -> u64 {
    let data_cf = Cf::Data.code();
    let mut ts = 0u64;
    walk(data, |op| {
        if let Op::Put(cf, k, _) | Op::Delete(cf, k) = op
            && cf == data_cf
            && k.len() >= PREFIX_LEN + VERSION_LEN
            && !keys::is_unversioned(k)
            && let Some((_, t)) = keys::split_version(k)
        {
            ts = ts.max(t.0);
        }
    });
    ts
}

/// What an entry without versioned writes is: the kinds a restore's
/// replay knows how to place in time (SE2350), for its audit of the
/// entries a moment leaves out (SE2352). An entry of several kinds reads
/// as its first kind in this order; any operation of no known kind makes
/// it [`Untimed::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Untimed {
    /// A split's or merge's command (its unit's `split-cmd` field).
    Split,
    /// A closed timestamp (`closed_ts`).
    Closed,
    /// XA prepare records (`xa:`, and a share's `xs:`).
    Xa,
    /// Steps of a commit across units: transaction records (`tr:`) and
    /// prepare records (`tp:`).
    Cross,
    /// Unversioned writes in the tenant's range (queue messages).
    Plain,
    /// Range deletes (a dropped tenant's keys).
    Ranges,
    /// Notes that should carry a time and carry none: stream notes when no
    /// owner registered a note time, or notes of an owner the replay
    /// doesn't know. Counted as left out unplaced (SE2352).
    Notes,
    /// The engine's observation notes only: event notes and change hints
    /// ([`sprig_engine::observe`]), and time notes (an entry with one is
    /// placed by it, SE2353). They feed the live change log and
    /// notifications when the entry applies and change no key, so a
    /// restore, which replays no notifications and rebuilds no change
    /// history, leaves them out by design.
    Observe,
    /// No operation at all.
    Empty,
    /// Anything else: a bookkeeping field the replay doesn't know, a key
    /// without a version outside the unversioned objects, another column
    /// family, or a payload that doesn't decode. A moment replay that
    /// leaves such an entry out says so (SE2352).
    Unknown,
}

impl Untimed {
    /// Its name in logs.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Untimed::Split => "split",
            Untimed::Closed => "closed",
            Untimed::Xa => "xa",
            Untimed::Cross => "cross",
            Untimed::Plain => "plain",
            Untimed::Ranges => "ranges",
            Untimed::Notes => "notes",
            Untimed::Observe => "observe",
            Untimed::Empty => "empty",
            Untimed::Unknown => "unknown",
        }
    }
}

/// The unit bookkeeping fields a log entry can write, by kind.
const FIELDS: [(&[u8], Untimed); 6] = [
    (b"split-cmd", Untimed::Split),
    (b"closed_ts", Untimed::Closed),
    (b"xa:", Untimed::Xa),
    (b"xs:", Untimed::Xa),
    (b"tr:", Untimed::Cross),
    (b"tp:", Untimed::Cross),
];

/// The kind of `data`, an entry without versioned writes (SE2352).
#[must_use]
pub fn untimed_kind(data: &[u8]) -> Untimed {
    let data_cf = Cf::Data.code();
    let meta = keys::unit_meta_key(0, b"");
    let head = &meta[..PREFIX_LEN];
    let mut kind = Untimed::Empty;
    let mut unknown = false;
    let ok = walk(data, |op| {
        let k = match op {
            Op::Note(n) => {
                kind = kind.min(if is_observation(n) {
                    Untimed::Observe
                } else {
                    Untimed::Notes
                });
                return;
            }
            Op::Range(cf, _, _) => {
                unknown |= cf != data_cf;
                kind = kind.min(Untimed::Ranges);
                return;
            }
            Op::Put(cf, k, _) | Op::Delete(cf, k) => {
                if cf != data_cf {
                    unknown = true;
                    return;
                }
                k
            }
        };
        if k.len() >= PREFIX_LEN + 8 && k[..PREFIX_LEN] == *head {
            let field = &k[PREFIX_LEN + 8..];
            match FIELDS.iter().find(|(f, _)| field.starts_with(f)) {
                Some((_, u)) => kind = kind.min(*u),
                None => unknown = true,
            }
        } else if k.len() >= PREFIX_LEN && keys::is_unversioned(k) {
            kind = kind.min(Untimed::Plain);
        } else {
            unknown = true;
        }
    });
    if !ok || unknown {
        Untimed::Unknown
    } else {
        kind
    }
}

/// Whether note `n` is one of the engine's observation notes (an event
/// note or a change hint), which follow the entry they ride in.
fn is_observation(n: &[u8]) -> bool {
    sprig_engine::log::payload::time_note_ms(n).is_some()
        || sprig_engine::observe::event::decode(n).is_some()
        || sprig_engine::observe::hint::decode(n).is_some()
}

/// When `data`, an entry without versioned writes, was written, in
/// milliseconds: its time note's (SE2353: a queue owner's batch, a tenant's
/// drop, a restore's first entry), or, for an entry made only of notes, the
/// latest of its notes' times ([`sprig_engine::log::payload::note_time`],
/// SE2351; observation notes beside them follow them). `None` otherwise:
/// no time note, and something else than notes, no timed note, or a note
/// whose owner gives it no time.
#[must_use]
pub fn notes_ms(data: &[u8]) -> Option<u64> {
    let mut stamp: Option<u64> = None;
    let ok = walk(data, |op| {
        if let Op::Note(n) = op
            && let Some(ms) = sprig_engine::log::payload::time_note_ms(n)
        {
            stamp = stamp.max(Some(ms));
        }
    });
    if ok && stamp.is_some() {
        return stamp;
    }
    let mut at: Option<u64> = None;
    let mut all = true;
    let ok = walk(data, |op| match op {
        Op::Note(n) => match sprig_engine::log::payload::note_time(n) {
            Some(ms) => at = at.max(Some(ms)),
            None if is_observation(n) => {}
            None => all = false,
        },
        _ => all = false,
    });
    if ok && all { at } else { None }
}

/// The payload with every key moved to the new tenant. `None` when the
/// payload is malformed.
#[must_use]
pub fn rekey_payload(data: &[u8], r: &Rekey) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(data.len() + 16);
    out.push(1);
    let ok = walk(data, |op| match op {
        Op::Put(cf, k, v) => {
            out.push(1);
            out.push(cf);
            put_slice(&mut out, &r.key(k));
            match r.value(k, v) {
                Some(nv) => put_slice(&mut out, &nv),
                None => put_slice(&mut out, v),
            }
        }
        Op::Delete(cf, k) => {
            out.push(2);
            out.push(cf);
            put_slice(&mut out, &r.key(k));
        }
        Op::Range(cf, s, e) => {
            out.push(3);
            out.push(cf);
            put_slice(&mut out, &r.key(s));
            put_slice(&mut out, &r.range_end(e));
        }
        Op::Note(n) => {
            out.push(4);
            // A stream append names its tenant (SE1679).
            match sprig_engine::log::payload::retenant_note(n, r.from_tenant, r.to_tenant) {
                Some(m) => put_slice(&mut out, &m),
                None => put_slice(&mut out, n),
            }
        }
    });
    ok.then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_engine::log::payload::Payload;

    #[test]
    fn rekey_and_ts() {
        let mut k = keys::KeyPrefix {
            tenant: 7,
            shard: 0,
            object: 3,
            kind: keys::kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        k.extend_from_slice(b"row");
        let mut versioned = k.clone();
        keys::push_version(&mut versioned, keys::Ts(12345));
        let meta = keys::unit_meta_key(7, b"xa");
        let mut p = Payload::new();
        p.put(Cf::Data, &versioned, b"v");
        p.put(Cf::Data, &meta, b"m");
        p.delete(Cf::Data, &k);
        let data = p.into_bytes();
        assert_eq!(entry_ts(&data), 12345);
        let r = Rekey::new(7, 9).unwrap();
        let out = rekey_payload(&data, &r).unwrap();
        let mut keys_seen = Vec::new();
        assert!(walk(&out, |op| {
            if let Op::Put(_, k, _) | Op::Delete(_, k) = op {
                keys_seen.push(k.to_vec());
            }
        }));
        assert_eq!(keys_seen.len(), 3);
        assert!(keys_seen[0].starts_with(&9u64.to_be_bytes()));
        assert_eq!(keys_seen[1], keys::unit_meta_key(9, b"xa"));
        assert_eq!(&keys_seen[2][8..], &k[8..]);
        assert_eq!(entry_ts(&out), 12345);
        assert!(Rekey::new(3, 3).is_none());
        // A range over the whole tenant keeps covering the whole tenant.
        let t7 = keys::tenant_range(7);
        let t9 = keys::tenant_range(9);
        assert_eq!(r.key(&t7.start), t9.start);
        assert_eq!(r.range_end(t7.end.as_deref().unwrap()), t9.end.unwrap());
    }

    /// Every kind of entry without versioned writes a unit's log holds
    /// reads as its kind; anything else as unknown (SE2352).
    #[test]
    fn untimed_entries_read_as_their_kind() {
        let meta = |f: &[u8]| keys::unit_meta_key(7, f);
        let one = |f: &dyn Fn(&mut Payload)| {
            let mut p = Payload::new();
            f(&mut p);
            untimed_kind(&p.into_bytes())
        };
        let queue = keys::KeyPrefix {
            tenant: 7,
            shard: 0,
            object: keys::QUEUES_OBJECT,
            kind: keys::kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        let row = keys::KeyPrefix {
            tenant: 7,
            shard: 0,
            object: 3,
            kind: keys::kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        assert_eq!(
            one(&|p| p.put(Cf::Data, &meta(b"split-cmd"), b"c")),
            Untimed::Split
        );
        assert_eq!(
            one(&|p| p.put(Cf::Data, &meta(b"closed_ts"), b"t")),
            Untimed::Closed
        );
        assert_eq!(
            one(&|p| p.put(Cf::Data, &meta(b"xa:x1"), b"r")),
            Untimed::Xa
        );
        assert_eq!(one(&|p| p.delete(Cf::Data, &meta(b"xs:x1"))), Untimed::Xa);
        assert_eq!(
            one(&|p| p.put(Cf::Data, &meta(b"tr:1"), b"r")),
            Untimed::Cross
        );
        assert_eq!(one(&|p| p.delete(Cf::Data, &meta(b"tp:1"))), Untimed::Cross);
        assert_eq!(one(&|p| p.put(Cf::Data, &queue, b"m")), Untimed::Plain);
        // A participant's finishing entry with queue messages.
        assert_eq!(
            one(&|p| {
                p.delete(Cf::Data, &meta(b"tp:1"));
                p.put(Cf::Data, &queue, b"m");
            }),
            Untimed::Cross
        );
        let t = keys::tenant_range(7);
        assert_eq!(
            one(&|p| p.delete_range(Cf::Data, &t.start, t.end.as_deref().unwrap())),
            Untimed::Ranges
        );
        assert_eq!(one(&|p| p.note(b"KS\x01")), Untimed::Notes);
        // Observation notes are left out by design; beside a note that
        // needs a time, the entry still needs one.
        let ev = sprig_engine::observe::event::encode(b"k", b"v");
        let hint = sprig_engine::observe::hint::encode(
            b"k",
            sprig_engine::observe::hint::HintOp::Insert,
            b"",
        );
        assert_eq!(one(&|p| p.note(&ev)), Untimed::Observe);
        assert_eq!(one(&|p| p.note(&hint)), Untimed::Observe);
        assert_eq!(
            one(&|p| {
                p.note(&ev);
                p.note(b"KS\x01");
            }),
            Untimed::Notes
        );
        assert_eq!(one(&|_| {}), Untimed::Empty);
        // Unknown: a field no rule names, a row key without a version,
        // the node-local column family, a payload that doesn't decode.
        assert_eq!(
            one(&|p| p.put(Cf::Data, &meta(b"new-field"), b"x")),
            Untimed::Unknown
        );
        assert_eq!(one(&|p| p.put(Cf::Data, &row, b"x")), Untimed::Unknown);
        assert_eq!(one(&|p| p.put(Cf::Local, &queue, b"m")), Untimed::Unknown);
        assert_eq!(untimed_kind(&[9, 9]), Untimed::Unknown);
        // A time note places an entry of plain writes or range deletes.
        let mut p = Payload::new();
        p.put(Cf::Data, &queue, b"m");
        p.note(&sprig_engine::log::payload::time_note(1234));
        assert_eq!(notes_ms(&p.into_bytes()), Some(1234));
        // A note without a registered time places nothing.
        let mut p = Payload::new();
        p.note(b"KS\x01");
        assert_eq!(notes_ms(&p.into_bytes()), None);
    }
}
