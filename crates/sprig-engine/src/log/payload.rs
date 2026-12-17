//! What a log entry carries: the store writes a commit makes, in order.
//!
//! ```text
//! payload := 0x01 (format) | op*
//! op      := 0x01 put    | cf u8 | varint klen | key | varint vlen | value
//!          | 0x02 delete | cf u8 | varint klen | key
//!          | 0x03 range  | cf u8 | varint slen | start | varint elen | end
//!          | 0x04 note   | varint len | bytes          (ignored by apply)
//! ```
//!
//! The transaction layer builds one payload per commit (versioned keys at
//! the commit timestamp, already encoded); the apply step turns the entries
//! of a commit group into one store batch. Notes carry what later consumers
//! (the change log) need without the store seeing it.

use sprig_common::{Result, SprigError};

use crate::store::{Cf, StoreBatch};

/// Rewrites a payload note for a restore into another tenant (`from` to
/// `to`): `None` leaves it as it is. Set once by the notes' owner (the
/// stream log), SE1679.
pub type NoteRetenant = fn(&[u8], u64, u64) -> Option<Vec<u8>>;

static NOTE_RETENANT: std::sync::OnceLock<NoteRetenant> = std::sync::OnceLock::new();

/// Sets how notes move to another tenant (the stream log, when it opens).
pub fn set_note_retenant(f: NoteRetenant) {
    let _ = NOTE_RETENANT.set(f);
}

/// A note moved from tenant `from` to tenant `to` by its owner; `None`
/// when it stays as it is (another owner's note, or no owner registered).
#[must_use]
pub fn retenant_note(note: &[u8], from: u64, to: u64) -> Option<Vec<u8>> {
    NOTE_RETENANT.get().and_then(|f| f(note, from, to))
}

/// The time a payload note says it was written at, in milliseconds of its
/// writer's clock: `None` when its owner gives it none. Set once by the
/// notes' owner (the stream log), SE2351.
pub type NoteTime = fn(&[u8]) -> Option<u64>;

static NOTE_TIME: std::sync::OnceLock<NoteTime> = std::sync::OnceLock::new();

/// Sets how a note's time is read (the stream log, when it opens).
pub fn set_note_time(f: NoteTime) {
    let _ = NOTE_TIME.set(f);
}

/// The time `note` was written at, in milliseconds, by its owner: `None`
/// for a note without one (another owner's, or no owner registered). A
/// restore to a moment places a log entry made only of notes there
/// (SE2351): it has no versioned write of its own.
#[must_use]
pub fn note_time(note: &[u8]) -> Option<u64> {
    time_note_ms(note).or_else(|| NOTE_TIME.get().and_then(|f| f(note)))
}

/// What a time note starts with.
const TIME_NOTE: &[u8; 4] = b"TIM1";

/// A time note (SE2353): `TIM1` and `ms`, big-endian. A writer of entries
/// without versioned writes (a queue owner's batch, a tenant's drop, a
/// restore's first entry) adds one, so a restore to a moment can place the
/// entry at `ms`, when it was proposed. Every reader of notes skips it:
/// apply ignores notes, the stream log and the change log read only their
/// own tags.
#[must_use]
pub fn time_note(ms: u64) -> Vec<u8> {
    let mut v = Vec::with_capacity(12);
    v.extend_from_slice(TIME_NOTE);
    v.extend_from_slice(&ms.to_be_bytes());
    v
}

/// The time of a time note ([`time_note`]); `None` for any other note.
#[must_use]
pub fn time_note_ms(note: &[u8]) -> Option<u64> {
    let ms = note.strip_prefix(&TIME_NOTE[..])?;
    Some(u64::from_be_bytes(ms.try_into().ok()?))
}

/// Adds a time note at the wall clock's now to `p` (SE2353).
pub fn stamp(p: &mut Payload) {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    p.note(&time_note(ms));
}

pub(crate) const FORMAT: u8 = 1;
const PUT: u8 = 1;
const DELETE: u8 = 2;
const RANGE: u8 = 3;
pub(crate) const NOTE: u8 = 4;
/// A note kept in a blob file ([`super::blobs`]): only the log store's own
/// copy of an entry holds it, never what readers of the log get (they see
/// the note again), so the readers below refuse it as corrupt.
pub(crate) const BLOB: u8 = 5;

/// A payload under construction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Payload {
    buf: Vec<u8>,
}

impl Default for Payload {
    fn default() -> Self {
        Self::new()
    }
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

fn put_slice(out: &mut Vec<u8>, b: &[u8]) {
    put_varint(out, b.len());
    out.extend_from_slice(b);
}

impl Payload {
    /// An empty payload.
    #[must_use]
    pub fn new() -> Self {
        Self::with_capacity(64)
    }

    /// An empty payload with room for `n` bytes.
    #[must_use]
    pub fn with_capacity(n: usize) -> Self {
        let mut buf = Vec::with_capacity(n + 1);
        buf.push(FORMAT);
        Self { buf }
    }

    /// Adds a put.
    pub fn put(&mut self, cf: Cf, key: &[u8], value: &[u8]) {
        self.buf.extend_from_slice(&[PUT, cf.code()]);
        put_slice(&mut self.buf, key);
        put_slice(&mut self.buf, value);
    }

    /// Adds a delete.
    pub fn delete(&mut self, cf: Cf, key: &[u8]) {
        self.buf.extend_from_slice(&[DELETE, cf.code()]);
        put_slice(&mut self.buf, key);
    }

    /// Adds a range delete of `[start, end)`.
    pub fn delete_range(&mut self, cf: Cf, start: &[u8], end: &[u8]) {
        self.buf.extend_from_slice(&[RANGE, cf.code()]);
        put_slice(&mut self.buf, start);
        put_slice(&mut self.buf, end);
    }

    /// Adds opaque bytes the apply step skips.
    pub fn note(&mut self, bytes: &[u8]) {
        self.buf.push(NOTE);
        put_slice(&mut self.buf, bytes);
    }

    /// Encoded length.
    #[must_use]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Whether no operation was added.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buf.len() <= 1
    }

    /// The encoded bytes.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn bad() -> SprigError {
        SprigError::internal("log payload is corrupt")
    }

    fn byte(&mut self) -> Result<u8> {
        let (&b, rest) = self.0.split_first().ok_or_else(Self::bad)?;
        self.0 = rest;
        Ok(b)
    }

    fn varint(&mut self) -> Result<usize> {
        let mut v = 0usize;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            v |= usize::from(b & 0x7F) << shift;
            if b < 0x80 {
                return Ok(v);
            }
        }
        Err(Self::bad())
    }

    fn slice(&mut self) -> Result<&'a [u8]> {
        let n = self.varint()?;
        if self.0.len() < n {
            return Err(Self::bad());
        }
        let (h, t) = self.0.split_at(n);
        self.0 = t;
        Ok(h)
    }

    fn cf(&mut self) -> Result<Cf> {
        Cf::from_code(self.byte()?).ok_or_else(Self::bad)
    }
}

/// Appends the store operations of one payload to `batch`.
///
/// # Errors
/// The payload is malformed.
pub fn decode_into(data: &[u8], batch: &mut StoreBatch) -> Result<()> {
    decode_some(data, &mut 0, batch, usize::MAX, usize::MAX).map(|_| ())
}

/// [`decode_into`] in parts: the operations from byte `*pos` of `data` (0:
/// its start, with the format byte) until `batch` holds `max_ops`
/// operations or `max_bytes` bytes; `*pos` is then where the next call
/// goes on. True once the payload is done (SE1754: a large entry is applied
/// in parts).
///
/// # Errors
/// The payload is malformed.
pub fn decode_some(
    data: &[u8],
    pos: &mut usize,
    batch: &mut StoreBatch,
    max_ops: usize,
    max_bytes: usize,
) -> Result<bool> {
    let mut r = Reader(data.get(*pos..).ok_or_else(Reader::bad)?);
    if *pos == 0 && r.byte()? != FORMAT {
        return Err(Reader::bad());
    }
    while !r.0.is_empty() {
        if batch.ops().len() >= max_ops || batch.bytes() >= max_bytes {
            *pos = data.len() - r.0.len();
            return Ok(false);
        }
        match r.byte()? {
            PUT => {
                let cf = r.cf()?;
                let k = r.slice()?;
                let v = r.slice()?;
                batch.put(cf, k, v);
            }
            DELETE => {
                let cf = r.cf()?;
                batch.delete(cf, r.slice()?);
            }
            RANGE => {
                let cf = r.cf()?;
                let s = r.slice()?;
                let e = r.slice()?;
                batch.delete_range(cf, s, e);
            }
            NOTE => {
                r.slice()?;
            }
            _ => return Err(Reader::bad()),
        }
    }
    *pos = data.len();
    Ok(true)
}

/// The payload's only operation when it is exactly one put: its column
/// family, key and value.
#[must_use]
pub(crate) fn single_put(data: &[u8]) -> Option<(Cf, &[u8], &[u8])> {
    let mut r = Reader(data);
    if r.byte().ok()? != FORMAT || r.byte().ok()? != PUT {
        return None;
    }
    let cf = r.cf().ok()?;
    let k = r.slice().ok()?;
    let v = r.slice().ok()?;
    r.0.is_empty().then_some((cf, k, v))
}

/// The key of the payload's first put into `cf` that `f` accepts (SE2362:
/// a commit's timestamp is in its versioned keys). `None` when there is
/// none, or the payload is malformed.
pub(crate) fn find_put(data: &[u8], cf: Cf, f: impl Fn(&[u8]) -> bool) -> Option<&[u8]> {
    let mut r = Reader(data);
    if r.byte().ok()? != FORMAT {
        return None;
    }
    while !r.0.is_empty() {
        match r.byte().ok()? {
            PUT => {
                let c = r.cf().ok()?;
                let k = r.slice().ok()?;
                r.slice().ok()?;
                if c == cf && f(k) {
                    return Some(k);
                }
            }
            DELETE => {
                r.cf().ok()?;
                r.slice().ok()?;
            }
            RANGE => {
                r.cf().ok()?;
                r.slice().ok()?;
                r.slice().ok()?;
            }
            NOTE | BLOB => {
                r.slice().ok()?;
            }
            _ => return None,
        }
    }
    None
}

/// One operation of a payload as stored: its code, all its bytes, and for a
/// note or a blob reference the bytes it carries.
pub(crate) type RawOp<'a> = (u8, &'a [u8], &'a [u8]);

/// Splits a payload into its operations, in order (blob references
/// included).
///
/// # Errors
/// The payload is malformed.
pub(crate) fn split(data: &[u8]) -> Result<Vec<RawOp<'_>>> {
    let mut r = Reader(data);
    if r.byte()? != FORMAT {
        return Err(Reader::bad());
    }
    let mut out = Vec::new();
    while !r.0.is_empty() {
        let start = r.0;
        let code = r.byte()?;
        let body: &[u8] = match code {
            PUT | RANGE => {
                r.cf()?;
                r.slice()?;
                r.slice()?;
                &[]
            }
            DELETE => {
                r.cf()?;
                r.slice()?;
                &[]
            }
            NOTE | BLOB => r.slice()?,
            _ => return Err(Reader::bad()),
        };
        let used = start.len() - r.0.len();
        out.push((code, &start[..used], body));
    }
    Ok(out)
}

/// Appends a note or a blob reference carrying `bytes` to an encoded
/// payload.
pub(crate) fn push_op(out: &mut Vec<u8>, code: u8, bytes: &[u8]) {
    out.push(code);
    put_slice(out, bytes);
}

/// Whether one payload writes under `prefix`: a put or a delete of a key
/// that starts with it, or a range delete that overlaps the keys that do.
/// Notes (and blob references) write nothing to the store.
///
/// # Errors
/// The payload is malformed.
pub fn writes_under(data: &[u8], prefix: &[u8]) -> Result<bool> {
    let mut r = Reader(data);
    if r.byte()? != FORMAT {
        return Err(Reader::bad());
    }
    while !r.0.is_empty() {
        match r.byte()? {
            PUT => {
                r.cf()?;
                let k = r.slice()?;
                r.slice()?;
                if k.starts_with(prefix) {
                    return Ok(true);
                }
            }
            DELETE => {
                r.cf()?;
                if r.slice()?.starts_with(prefix) {
                    return Ok(true);
                }
            }
            RANGE => {
                r.cf()?;
                let s = r.slice()?;
                let e = r.slice()?;
                if s.starts_with(prefix) || (s < prefix && e > prefix) {
                    return Ok(true);
                }
            }
            NOTE | BLOB => {
                r.slice()?;
            }
            _ => return Err(Reader::bad()),
        }
    }
    Ok(false)
}

/// The notes of one payload, in order (what [`Payload::note`] added).
///
/// # Errors
/// The payload is malformed.
pub fn notes(data: &[u8]) -> Result<Vec<&[u8]>> {
    let mut r = Reader(data);
    if r.byte()? != FORMAT {
        return Err(Reader::bad());
    }
    let mut out = Vec::new();
    while !r.0.is_empty() {
        match r.byte()? {
            PUT | RANGE => {
                r.cf()?;
                r.slice()?;
                r.slice()?;
            }
            DELETE => {
                r.cf()?;
                r.slice()?;
            }
            NOTE => out.push(r.slice()?),
            _ => return Err(Reader::bad()),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::BatchOp;

    /// A time note (SE2353) goes through today's readers unchanged: apply
    /// (`decode_into`) gives the same batch as without it, and the change
    /// log's and the engine's observation readers don't take it for theirs.
    /// So a node on a build before SE2353 applies such an entry as before.
    #[test]
    fn a_time_note_is_skipped_by_every_reader_of_notes() {
        let n = time_note(1_797_000_000_123);
        assert_eq!(time_note_ms(&n), Some(1_797_000_000_123));
        assert_eq!(note_time(&n), Some(1_797_000_000_123));
        assert_eq!(time_note_ms(b"TIM1"), None);
        let mut a = Payload::new();
        a.put(Cf::Data, b"q1", b"m");
        a.delete_range(Cf::Data, b"q0", b"q1");
        let mut b = a.clone();
        b.note(&n);
        let (mut ba, mut bb) = (StoreBatch::new(), StoreBatch::new());
        decode_into(&a.into_bytes(), &mut ba).unwrap();
        decode_into(&b.clone().into_bytes(), &mut bb).unwrap();
        assert_eq!(ba.ops(), bb.ops());
        assert_eq!(notes(&b.into_bytes()).unwrap(), vec![n.as_slice()]);
        assert!(crate::observe::event::decode(&n).is_none());
        assert!(crate::observe::hint::decode(&n).is_none());
    }

    #[test]
    fn round_trip() {
        let mut p = Payload::new();
        p.put(Cf::Data, b"k1", &vec![7u8; 300]);
        p.note(b"txn 9");
        p.delete(Cf::Local, b"k2");
        p.delete_range(Cf::Data, b"a", b"b");
        let mut b = StoreBatch::new();
        decode_into(&p.into_bytes(), &mut b).unwrap();
        assert_eq!(
            b.ops(),
            &[
                BatchOp::Put {
                    cf: Cf::Data,
                    key: b"k1".to_vec(),
                    value: vec![7u8; 300]
                },
                BatchOp::Delete {
                    cf: Cf::Local,
                    key: b"k2".to_vec()
                },
                BatchOp::DeleteRange {
                    cf: Cf::Data,
                    start: b"a".to_vec(),
                    end: b"b".to_vec()
                },
            ]
        );
        assert!(decode_into(&[1, 9], &mut StoreBatch::new()).is_err());
        let mut p = Payload::new();
        p.put(Cf::Data, b"k", b"v");
        p.note(b"one");
        p.delete_range(Cf::Data, b"a", b"b");
        p.note(b"two");
        let bytes = p.into_bytes();
        assert_eq!(notes(&bytes).unwrap(), vec![&b"one"[..], &b"two"[..]]);
        assert!(decode_into(&[1, 1, 0, 5, b'x'], &mut StoreBatch::new()).is_err());
    }

    /// Decoding in parts (SE1754) gives the operations of one decode, in
    /// order, each part at most the limit (or the bytes limit's first
    /// operation past it).
    #[test]
    fn decoding_in_parts_gives_the_same_operations() {
        let mut p = Payload::new();
        for i in 0u32..1000 {
            if i % 3 == 0 {
                p.delete(Cf::Data, &i.to_be_bytes());
            } else {
                p.put(
                    Cf::Data,
                    &i.to_be_bytes(),
                    &[u8::try_from(i % 251).unwrap_or(0); 40],
                );
            }
            if i % 100 == 0 {
                p.note(b"n");
            }
        }
        let bytes = p.into_bytes();
        let mut whole = StoreBatch::new();
        decode_into(&bytes, &mut whole).unwrap();
        for (ops, by) in [(7, usize::MAX), (usize::MAX, 500), (1, 1)] {
            let mut got: Vec<BatchOp> = Vec::new();
            let mut pos = 0;
            let mut parts = 0;
            loop {
                let mut b = StoreBatch::new();
                let done = decode_some(&bytes, &mut pos, &mut b, ops, by).unwrap();
                assert!(b.ops().len() <= ops, "{} ops", b.ops().len());
                got.extend(b.ops().iter().cloned());
                parts += 1;
                if done {
                    break;
                }
            }
            assert_eq!(got, whole.ops(), "limits {ops}/{by}");
            assert!(parts > 1);
        }
        // A batch already full takes nothing, and the next call goes on.
        let mut b = StoreBatch::new();
        let mut pos = 0;
        assert!(!decode_some(&bytes, &mut pos, &mut b, 0, usize::MAX).unwrap());
        assert_eq!(pos, 1);
        assert!(decode_some(&bytes, &mut pos, &mut b, usize::MAX, usize::MAX).unwrap());
        assert_eq!(b.ops(), whole.ops());
    }

    #[test]
    fn writes_under_a_prefix() {
        let one = |f: &dyn Fn(&mut Payload)| {
            let mut p = Payload::new();
            p.note(b"n");
            f(&mut p);
            p.into_bytes()
        };
        let put = one(&|p| p.put(Cf::Data, b"pq1", b"v"));
        assert!(writes_under(&put, b"pq").unwrap());
        assert!(!writes_under(&put, b"pr").unwrap());
        let del = one(&|p| p.delete(Cf::Data, b"pq1"));
        assert!(writes_under(&del, b"pq").unwrap());
        // A range over the prefix, one inside it, and one beside it.
        let over = one(&|p| p.delete_range(Cf::Data, b"a", b"z"));
        assert!(writes_under(&over, b"pq").unwrap());
        let inside = one(&|p| p.delete_range(Cf::Data, b"pq1", b"pq9"));
        assert!(writes_under(&inside, b"pq").unwrap());
        let beside = one(&|p| p.delete_range(Cf::Data, b"a", b"pp"));
        assert!(!writes_under(&beside, b"pq").unwrap());
        let notes_only = one(&|_| {});
        assert!(!writes_under(&notes_only, b"").unwrap());
        assert!(writes_under(&[1, 9], b"pq").is_err());
    }
}
