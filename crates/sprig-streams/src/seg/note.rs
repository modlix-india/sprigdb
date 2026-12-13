//! What the stream log puts in the engine's log: payload notes.
//!
//! ```text
//! note   := "KS" | version 1 | op
//! op     := 0x01 append | tenant u64 | stream u64 | partition u32
//!                       | flags u8 (bit 0: log-append time) | now_ms i64 | batch
//!         | 0x02 restore | tenant u64 | stream u64 | partition u32
//!                       | now_ms i64 | base i64 | log_start i64 | batch
//!                       (empty: a mark only; SE1678)
//! ```
//!
//! Notes of other owners (anything not starting with the tag) are
//! skipped.

use super::part::PartKey;

const TAG: &[u8; 3] = b"KS\x01";
const APPEND: u8 = 1;
const RESTORE: u8 = 2;
const FIXED: usize = 3 + 1 + 8 + 8 + 4 + 1 + 8;
const RESTORE_FIXED: usize = 3 + 1 + 8 + 8 + 4 + 8 + 8 + 8;

/// A decoded note.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op<'a> {
    /// Append one batch.
    Append {
        /// The partition.
        key: PartKey,
        /// The proposer's clock (log-append time, producer expiry).
        now_ms: i64,
        /// Stamp log-append time.
        log_append_time: bool,
        /// The batch as checked by the front end.
        batch: &'a [u8],
    },
    /// A restore's batch at the offset it had, or (with no batch) its mark
    /// (SE1678).
    Restore {
        /// The partition.
        key: PartKey,
        /// The proposer's clock (producer expiry).
        now_ms: i64,
        /// The batch's offset (a mark: where an empty partition starts).
        base: i64,
        /// Where the log starts once the mark applies (a mark only).
        log_start: i64,
        /// A stored batch; empty for a mark.
        batch: &'a [u8],
    },
}

/// Encodes a restore's batch at `base`, or (with an empty `batch`) a mark:
/// the partition's next offset moves up to `base` and its log start up to
/// `log_start`.
#[must_use]
pub fn encode_restore(
    key: PartKey,
    now_ms: i64,
    base: i64,
    log_start: i64,
    batch: &[u8],
) -> Vec<u8> {
    let mut v = Vec::with_capacity(RESTORE_FIXED + batch.len());
    v.extend_from_slice(TAG);
    v.push(RESTORE);
    v.extend_from_slice(&key.tenant.to_be_bytes());
    v.extend_from_slice(&key.stream.to_be_bytes());
    v.extend_from_slice(&key.partition.to_be_bytes());
    v.extend_from_slice(&now_ms.to_be_bytes());
    v.extend_from_slice(&base.to_be_bytes());
    v.extend_from_slice(&log_start.to_be_bytes());
    v.extend_from_slice(batch);
    v
}

/// Encodes an append.
#[must_use]
pub fn encode_append(key: PartKey, now_ms: i64, log_append_time: bool, batch: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(FIXED + batch.len());
    v.extend_from_slice(TAG);
    v.push(APPEND);
    v.extend_from_slice(&key.tenant.to_be_bytes());
    v.extend_from_slice(&key.stream.to_be_bytes());
    v.extend_from_slice(&key.partition.to_be_bytes());
    v.push(u8::from(log_append_time));
    v.extend_from_slice(&now_ms.to_be_bytes());
    v.extend_from_slice(batch);
    v
}

/// When a stream note was proposed, in milliseconds of its proposer's
/// clock (an append's, or a restore's batch or mark): a restore to a moment
/// replays the note when this is at or before the moment (SE2351). `None`
/// for another owner's note or a malformed one.
#[must_use]
pub fn time_ms(n: &[u8]) -> Option<u64> {
    match decode(n)? {
        Op::Append { now_ms, .. } | Op::Restore { now_ms, .. } => u64::try_from(now_ms).ok(),
    }
}

/// Whether a payload note is a stream append (the notes a replicated
/// node's log store keeps in note blobs).
#[must_use]
pub fn is_append(n: &[u8]) -> bool {
    n.len() >= FIXED && &n[..3] == TAG && n[3] == APPEND
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[at..at + 8]);
    u64::from_be_bytes(a)
}

/// A stream note moved from tenant `from` to tenant `to` (a restore into
/// another tenant replaying archived appends, SE1679): `None` for another
/// owner's note or one of another tenant.
#[must_use]
pub fn retenant(n: &[u8], from: u64, to: u64) -> Option<Vec<u8>> {
    let ok = n.len() >= 12 && &n[..3] == TAG && matches!(n[3], APPEND | RESTORE);
    if !ok || u64_at(n, 4) != from || from == to {
        return None;
    }
    let mut v = n.to_vec();
    v[4..12].copy_from_slice(&to.to_be_bytes());
    Some(v)
}

fn i64_at(b: &[u8], at: usize) -> Option<i64> {
    Some(i64::from_be_bytes(b.get(at..at + 8)?.try_into().ok()?))
}

/// Decodes a note; `None` for another owner's note or a malformed one.
#[must_use]
pub fn decode(n: &[u8]) -> Option<Op<'_>> {
    if n.len() >= RESTORE_FIXED && &n[..3] == TAG && n[3] == RESTORE {
        let mut p = [0u8; 4];
        p.copy_from_slice(&n[20..24]);
        return Some(Op::Restore {
            key: PartKey {
                tenant: u64_at(n, 4),
                stream: u64_at(n, 12),
                partition: u32::from_be_bytes(p),
            },
            now_ms: i64_at(n, 24)?,
            base: i64_at(n, 32)?,
            log_start: i64_at(n, 40)?,
            batch: &n[48..],
        });
    }
    if n.len() < FIXED || &n[..3] != TAG || n[3] != APPEND {
        return None;
    }
    let mut p = [0u8; 4];
    p.copy_from_slice(&n[20..24]);
    Some(Op::Append {
        key: PartKey {
            tenant: u64_at(n, 4),
            stream: u64_at(n, 12),
            partition: u32::from_be_bytes(p),
        },
        log_append_time: n[24] & 1 != 0,
        now_ms: i64::from_be_bytes(n[25..33].try_into().ok()?),
        batch: &n[33..],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A time note (SE2353) isn't the stream log's: today's decoder skips
    /// it, and a restore into another tenant leaves it as it is.
    #[test]
    fn a_time_note_is_not_a_stream_note() {
        let n = sprig_engine::log::payload::time_note(1234);
        assert_eq!(decode(&n), None);
        assert_eq!(retenant(&n, 1, 2), None);
        assert_eq!(time_ms(&n), None);
        assert!(!is_append(&n));
        let a = encode_append(
            PartKey {
                tenant: 1,
                stream: 2,
                partition: 0,
            },
            777,
            false,
            b"b",
        );
        assert_eq!(time_ms(&a), Some(777));
    }

    #[test]
    fn round_trip() {
        let k = PartKey {
            tenant: 9,
            stream: 77,
            partition: 3,
        };
        let n = encode_append(k, 1234, true, b"bytes");
        assert_eq!(
            decode(&n),
            Some(Op::Append {
                key: k,
                now_ms: 1234,
                log_append_time: true,
                batch: b"bytes"
            })
        );
        assert_eq!(decode(b"txn 9"), None);
        assert_eq!(decode(&n[..10]), None);
    }
}
