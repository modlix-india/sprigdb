//! Frames: everything one node sends another in one driver turn.
//!
//! ```text
//! magic 'R' | version 1 | from u64 | to u64 | epoch u64 | seq u64
//! | ack_epoch u64 | n_acks u16 | acks u64...
//! | n_items u32 | items: kind u8 | group u64 | len u32 | bytes
//! ```
//! Integers are little-endian. Kind 0 is a raft-rs message: the sender's
//! applied index (`u64`), then the message (protobuf). Kind 1 is a quiesce
//! notice (`term u64 | index u64`). Kind 2 is a snapshot chunk (`id u64 |
//! offset u64 | total u64 | bytes`). Kind 3 is a snapshot offer (`id u64 |
//! total u64 | index u64 | term u64 | epoch u64 | hash u64 | start u8`) and
//! kind 4 its answer (`id u64 | total u64 | index u64 | term u64 | epoch u64
//! | offset u64`): a leader asks a follower how much of a snapshot file it
//! holds, so a broken transfer resumes there (SE1308). A node of a build
//! before kinds 3 and 4 drops a frame that holds one (the frame doesn't
//! decode), so offers and answers always travel in frames of their own, and
//! a leader whose offer goes unanswered sends the whole file as before.
//! Later fields (SE1528): an offer ends with `window u64`, the bytes the
//! leader keeps on their way (0: it wants no confirmations), and an answer
//! with `kind u8` ([`HaveKind`]); a follower confirms what it wrote only to
//! a leader whose offer asked, so a leader of an older build never takes a
//! confirmation for a request to go back.
//! Bodies longer than these fields are read up to them (later builds may
//! add fields at the end).
//!
//! Kind 5 (SE2006) asks the group's leader to close the group's timestamp
//! at or above `ts u64` (a reader on the sender waits on the unit). It too
//! travels in frames of its own: a build before it drops such a frame.
//!
//! The applied index lets a replica that was removed (and left a
//! tombstone) tell a leader that re-added it, having applied past the
//! removal, from one that hasn't applied the removal yet.
//!
//! `epoch` is the sender's incarnation (random per start) and `seq` counts
//! its frames to this receiver. `acks` are the seqs of the receiver's frames
//! (of incarnation `ack_epoch`) the sender processed since its last frame to
//! the receiver: what leader leases are built from.
//!
//! An ack with the top bit set is no seq but the sender's monotonic time
//! when it sent the frame, in microseconds since it started (SE1822): the
//! receiver notices from it that its own clock stood still (a VM its host
//! stopped; [`crate::clockwatch`]). A build before it takes it for the seq
//! of a frame it never sent, and ignores it.

use bytes::Bytes;
use protobuf::Message as _;
use raft::prelude::{Entry, Message};

use crate::transport::FrameBytes;
use crate::{GroupId, NodeId};

const MAGIC: u8 = b'R';
const VERSION: u8 = 1;
const MAX_ACKS: usize = 64;
/// Marks the ack that carries the sender's time.
const STAMP_TAG: u64 = 1 << 63;

/// One item of a frame.
#[derive(Debug, Clone)]
pub(crate) enum Item {
    /// A raft-rs message of a group, with the sender's applied index.
    Raft(GroupId, u64, Message),
    /// The group's leader quiesced it at `term` with its log ending at
    /// `index`.
    Quiesce {
        group: GroupId,
        term: u64,
        index: u64,
    },
    /// Bytes of a snapshot file sent ahead of its `MsgSnapshot`: `data`
    /// goes at `offset` of snapshot `id` of `group`, `total` bytes in all.
    SnapChunk {
        group: GroupId,
        id: u64,
        offset: u64,
        total: u64,
        data: Vec<u8>,
    },
    /// A leader is about to send (`start`), or has sent (not `start`), the
    /// file of snapshot `snap` of `group`, whose bytes hash to `hash`
    /// ([`crate::snapfile::Fingerprint`]): how much of it does the
    /// follower hold? `start` also lets the follower drop its other
    /// unfinished files of the group and begin this one.
    SnapOffer {
        group: GroupId,
        snap: SnapId,
        hash: u64,
        start: bool,
        /// The bytes the leader keeps on their way to the follower at most
        /// (SE1528): the follower confirms what it wrote every quarter of
        /// it. 0 (an offer of an older build): no confirmations.
        window: u64,
    },
    /// A follower holds the first `offset` bytes of snapshot `snap`'s file
    /// of `group` (0: none of it). Sent in answer to a [`Item::SnapOffer`],
    /// and when a chunk arrives past what it holds (chunks went missing:
    /// the leader goes back to `offset`).
    SnapHave {
        group: GroupId,
        snap: SnapId,
        offset: u64,
        kind: HaveKind,
    },
    /// A reader on the sender waits on `group`, which the receiver leads:
    /// close its timestamp at or above `ts` (SE2006).
    CloseWant { group: GroupId, ts: u64 },
}

/// What a [`Item::SnapHave`] tells its leader (SE1528).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum HaveKind {
    /// Where the follower stands, the leader goes on from there; from a
    /// follower that doesn't confirm what it writes (an older build, or a
    /// leader that asked for no confirmations).
    #[default]
    Plain,
    /// The same, from a follower that confirms what it writes: the leader
    /// keeps at most its window unconfirmed.
    Confirming,
    /// The follower wrote `offset` bytes so far: not a request to go back.
    Written,
}

impl HaveKind {
    fn byte(self) -> u8 {
        match self {
            HaveKind::Plain => 0,
            HaveKind::Confirming => 1,
            HaveKind::Written => 2,
        }
    }

    fn from_byte(b: Option<u8>) -> Self {
        match b {
            Some(1) => HaveKind::Confirming,
            Some(2) => HaveKind::Written,
            // Absent (an older build) or unknown: where it stands.
            _ => HaveKind::Plain,
        }
    }
}

/// Which snapshot file a resumable transfer carries: the sending node's
/// file `id` (a counter of its incarnation `epoch`, random per start),
/// `total` bytes long, of the snapshot at `index` and `term`. Two transfers
/// with the same identity carry the same bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SnapId {
    pub(crate) id: u64,
    pub(crate) total: u64,
    pub(crate) index: u64,
    pub(crate) term: u64,
    pub(crate) epoch: u64,
}

impl SnapId {
    fn put(&self, b: &mut Vec<u8>) {
        for v in [self.id, self.total, self.index, self.term, self.epoch] {
            put_u64(b, v);
        }
    }

    fn read(r: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            id: r.u64()?,
            total: r.u64()?,
            index: r.u64()?,
            term: r.u64()?,
            epoch: r.u64()?,
        })
    }
}

/// A decoded frame.
#[derive(Debug, Clone, Default)]
pub(crate) struct Frame {
    pub(crate) from: NodeId,
    pub(crate) to: NodeId,
    pub(crate) epoch: u64,
    pub(crate) seq: u64,
    pub(crate) ack_epoch: u64,
    pub(crate) acks: Vec<u64>,
    /// The sender's monotonic time at sending, in microseconds since it
    /// started (SE1822); `None` from a build before it.
    pub(crate) stamp: Option<u64>,
    pub(crate) items: Vec<Item>,
}

fn put_u64(b: &mut Vec<u8>, v: u64) {
    b.extend_from_slice(&v.to_le_bytes());
}

/// A frame being encoded: the bytes so far, and the pieces finished.
struct Out {
    frame: FrameBytes,
    cur: Vec<u8>,
}

impl Out {
    /// Appends `b`: copied when short, else a piece of its own that shares
    /// `b`'s bytes.
    fn share(&mut self, b: &Bytes) {
        if b.len() < FrameBytes::SHARE_MIN {
            self.cur.extend_from_slice(b);
        } else {
            self.frame.put(std::mem::take(&mut self.cur));
            self.frame.share(b.clone());
        }
    }
}

fn put_varint(b: &mut Vec<u8>, mut v: usize) {
    while v >= 0x80 {
        b.push(u8::try_from(v & 0x7f).unwrap_or(0) | 0x80);
        v >>= 7;
    }
    b.push(u8::try_from(v).unwrap_or(0));
}

/// A frame item's body for a raft-rs message: `len u32 | applied u64 |
/// message`. A message holding an entry whose data is
/// [`FrameBytes::SHARE_MIN`] bytes or more is written field by field in
/// protobuf's own order, the data shared: the bytes are exactly what
/// `write_to_bytes` gives (SE1750).
fn put_message(out: &mut Out, applied: u64, m: &Message) {
    if !m
        .entries
        .iter()
        .any(|e| e.data.len() >= FrameBytes::SHARE_MIN)
    {
        let at = out.cur.len();
        out.cur.extend_from_slice(&[0; 4]);
        put_u64(&mut out.cur, applied);
        if m.write_to_vec(&mut out.cur).is_err() {
            out.cur.truncate(at + 12);
        }
        let n = u32::try_from(out.cur.len() - at - 4).unwrap_or(0);
        out.cur[at..at + 4].copy_from_slice(&n.to_le_bytes());
        return;
    }
    // Fields 1 to 6, the entries (7), then the rest.
    let pre = Message {
        msg_type: m.msg_type,
        to: m.to,
        from: m.from,
        term: m.term,
        log_term: m.log_term,
        index: m.index,
        ..Message::default()
    };
    let post = Message {
        commit: m.commit,
        commit_term: m.commit_term,
        snapshot: m.snapshot.clone(),
        request_snapshot: m.request_snapshot,
        reject: m.reject,
        reject_hint: m.reject_hint,
        context: m.context.clone(),
        deprecated_priority: m.deprecated_priority,
        priority: m.priority,
        unknown_fields: m.unknown_fields.clone(),
        ..Message::default()
    };
    let pre = pre.write_to_bytes().unwrap_or_default();
    let post = post.write_to_bytes().unwrap_or_default();
    // Each entry as (bytes before its data, the data shared, bytes after).
    let mut pieces: Vec<(Vec<u8>, Option<&Bytes>, Vec<u8>)> = Vec::with_capacity(m.entries.len());
    for e in &m.entries {
        let mut head = vec![0x3a]; // field 7, length-delimited
        if e.data.len() < FrameBytes::SHARE_MIN {
            let b = e.write_to_bytes().unwrap_or_default();
            put_varint(&mut head, b.len());
            head.extend_from_slice(&b);
            pieces.push((head, None, Vec::new()));
            continue;
        }
        // Fields 1 to 3, the data (4), then the context (6) and sync_log (5).
        let before = Entry {
            entry_type: e.entry_type,
            term: e.term,
            index: e.index,
            ..Entry::default()
        }
        .write_to_bytes()
        .unwrap_or_default();
        let after = Entry {
            context: e.context.clone(),
            sync_log: e.sync_log,
            unknown_fields: e.unknown_fields.clone(),
            ..Entry::default()
        }
        .write_to_bytes()
        .unwrap_or_default();
        let mut data_len = Vec::with_capacity(6);
        put_varint(&mut data_len, e.data.len());
        put_varint(
            &mut head,
            before.len() + 1 + data_len.len() + e.data.len() + after.len(),
        );
        head.extend_from_slice(&before);
        head.push(0x22); // field 4, length-delimited
        head.extend_from_slice(&data_len);
        pieces.push((head, Some(&e.data), after));
    }
    let n = 8
        + pre.len()
        + post.len()
        + pieces
            .iter()
            .map(|(h, d, a)| h.len() + d.map_or(0, Bytes::len) + a.len())
            .sum::<usize>();
    out.cur
        .extend_from_slice(&u32::try_from(n).unwrap_or(0).to_le_bytes());
    put_u64(&mut out.cur, applied);
    out.cur.extend_from_slice(&pre);
    for (head, data, after) in pieces {
        out.cur.extend_from_slice(&head);
        if let Some(d) = data {
            out.share(d);
        }
        out.cur.extend_from_slice(&after);
    }
    out.cur.extend_from_slice(&post);
}

impl Frame {
    /// The frame in one buffer.
    #[cfg(test)]
    pub(crate) fn encode(&self) -> Vec<u8> {
        self.encode_parts().into_vec()
    }

    /// The frame in pieces: large entries' data shared, not copied (SE1750).
    pub(crate) fn encode_parts(&self) -> FrameBytes {
        let mut out = Out {
            frame: FrameBytes::default(),
            cur: Vec::with_capacity(64 + self.items.len() * 64),
        };
        let b = &mut out.cur;
        b.push(MAGIC);
        b.push(VERSION);
        for v in [self.from, self.to, self.epoch, self.seq, self.ack_epoch] {
            put_u64(b, v);
        }
        let acks = &self.acks[self.acks.len().saturating_sub(MAX_ACKS)..];
        let n = acks.len() + usize::from(self.stamp.is_some());
        b.extend_from_slice(&u16::try_from(n).unwrap_or(0).to_le_bytes());
        for a in acks {
            put_u64(b, *a);
        }
        if let Some(t) = self.stamp {
            put_u64(b, STAMP_TAG | (t & !STAMP_TAG));
        }
        b.extend_from_slice(&u32::try_from(self.items.len()).unwrap_or(0).to_le_bytes());
        for it in &self.items {
            let b = &mut out.cur;
            match it {
                Item::Raft(g, applied, m) => {
                    out.cur.push(0);
                    put_u64(&mut out.cur, *g);
                    put_message(&mut out, *applied, m);
                }
                Item::Quiesce { group, term, index } => {
                    b.push(1);
                    put_u64(b, *group);
                    b.extend_from_slice(&16u32.to_le_bytes());
                    put_u64(b, *term);
                    put_u64(b, *index);
                }
                Item::SnapChunk {
                    group,
                    id,
                    offset,
                    total,
                    data,
                } => {
                    b.push(2);
                    put_u64(b, *group);
                    b.extend_from_slice(&u32::try_from(data.len() + 24).unwrap_or(0).to_le_bytes());
                    put_u64(b, *id);
                    put_u64(b, *offset);
                    put_u64(b, *total);
                    b.extend_from_slice(data);
                }
                Item::SnapOffer {
                    group,
                    snap,
                    hash,
                    start,
                    window,
                } => {
                    b.push(3);
                    put_u64(b, *group);
                    b.extend_from_slice(&57u32.to_le_bytes());
                    snap.put(b);
                    put_u64(b, *hash);
                    b.push(u8::from(*start));
                    put_u64(b, *window);
                }
                Item::SnapHave {
                    group,
                    snap,
                    offset,
                    kind,
                } => {
                    b.push(4);
                    put_u64(b, *group);
                    b.extend_from_slice(&49u32.to_le_bytes());
                    snap.put(b);
                    put_u64(b, *offset);
                    b.push(kind.byte());
                }
                Item::CloseWant { group, ts } => {
                    b.push(5);
                    put_u64(b, *group);
                    b.extend_from_slice(&8u32.to_le_bytes());
                    put_u64(b, *ts);
                }
            }
        }
        out.frame.put(out.cur);
        out.frame
    }

    /// `None` for anything malformed.
    #[cfg(test)]
    pub(crate) fn decode(bytes: &[u8]) -> Option<Frame> {
        Self::decode_from(bytes, None)
    }

    /// [`Frame::decode`], with the data of a message's large entries
    /// ([`FrameBytes::SHARE_MIN`] bytes or more) kept in `bytes`, not
    /// copied out of it; the message's smaller byte fields are copied, so
    /// only a large entry keeps the frame's buffer (SE1750).
    pub(crate) fn decode_shared(bytes: &Bytes) -> Option<Frame> {
        Self::decode_from(bytes, Some(bytes))
    }

    fn decode_from(bytes: &[u8], shared: Option<&Bytes>) -> Option<Frame> {
        let mut r = Reader { b: bytes, at: 0 };
        if r.u8()? != MAGIC || r.u8()? != VERSION {
            return None;
        }
        let mut f = Frame {
            from: r.u64()?,
            to: r.u64()?,
            epoch: r.u64()?,
            seq: r.u64()?,
            ack_epoch: r.u64()?,
            ..Frame::default()
        };
        let n = usize::from(r.u16()?);
        for _ in 0..n {
            let a = r.u64()?;
            if a & STAMP_TAG == 0 {
                f.acks.push(a);
            } else {
                f.stamp = Some(a & !STAMP_TAG);
            }
        }
        let n = r.u32()?;
        for _ in 0..n {
            let kind = r.u8()?;
            let group = r.u64()?;
            let len = usize::try_from(r.u32()?).ok()?;
            let body = r.take(len)?;
            match kind {
                0 => {
                    let mut br = Reader { b: body, at: 0 };
                    let applied = br.u64()?;
                    let m = match shared {
                        Some(all) if len - 8 >= FrameBytes::SHARE_MIN => {
                            let at = r.at - len + 8;
                            let mut m =
                                Message::parse_from_carllerche_bytes(&all.slice(at..r.at)).ok()?;
                            detach_small(&mut m);
                            m
                        }
                        _ => Message::parse_from_bytes(body.get(8..)?).ok()?,
                    };
                    f.items.push(Item::Raft(group, applied, m));
                }
                1 => {
                    let mut br = Reader { b: body, at: 0 };
                    f.items.push(Item::Quiesce {
                        group,
                        term: br.u64()?,
                        index: br.u64()?,
                    });
                }
                2 => {
                    let mut br = Reader { b: body, at: 0 };
                    let (id, offset, total) = (br.u64()?, br.u64()?, br.u64()?);
                    f.items.push(Item::SnapChunk {
                        group,
                        id,
                        offset,
                        total,
                        data: body.get(24..)?.to_vec(),
                    });
                }
                3 => {
                    let mut br = Reader { b: body, at: 0 };
                    f.items.push(Item::SnapOffer {
                        group,
                        snap: SnapId::read(&mut br)?,
                        hash: br.u64()?,
                        start: br.u8()? != 0,
                        // Absent in an older build's offer.
                        window: br.u64().unwrap_or(0),
                    });
                }
                4 => {
                    let mut br = Reader { b: body, at: 0 };
                    f.items.push(Item::SnapHave {
                        group,
                        snap: SnapId::read(&mut br)?,
                        offset: br.u64()?,
                        kind: HaveKind::from_byte(br.u8()),
                    });
                }
                5 => {
                    let mut br = Reader { b: body, at: 0 };
                    f.items.push(Item::CloseWant {
                        group,
                        ts: br.u64()?,
                    });
                }
                _ => return None,
            }
        }
        (r.at == bytes.len()).then_some(f)
    }
}

/// Copies the byte fields of `m` (parsed sharing its frame's buffer) that
/// are shorter than [`FrameBytes::SHARE_MIN`]: what stays shared is only a
/// large entry's data and a whole snapshot's.
fn detach_small(m: &mut Message) {
    let copy = |b: &mut Bytes| {
        if !b.is_empty() && b.len() < FrameBytes::SHARE_MIN {
            *b = Bytes::copy_from_slice(b);
        }
    };
    for e in &mut m.entries {
        copy(&mut e.data);
        copy(&mut e.context);
    }
    copy(&mut m.context);
    if let Some(s) = m.snapshot.as_mut() {
        copy(&mut s.data);
    }
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.at.checked_add(n)?;
        let s = self.b.get(self.at..end)?;
        self.at = end;
        Some(s)
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|s| s[0])
    }
    fn u16(&mut self) -> Option<u16> {
        self.take(2)
            .map(|s| u16::from_le_bytes(s.try_into().unwrap_or([0; 2])))
    }
    fn u32(&mut self) -> Option<u32> {
        self.take(4)
            .map(|s| u32::from_le_bytes(s.try_into().unwrap_or([0; 4])))
    }
    fn u64(&mut self) -> Option<u64> {
        self.take(8)
            .map(|s| u64::from_le_bytes(s.try_into().unwrap_or([0; 8])))
    }
}

/// The sender node of an encoded frame, without decoding the rest.
#[cfg(test)]
pub(crate) fn frame_from(b: &[u8]) -> Option<NodeId> {
    let mut r = Reader { b, at: 0 };
    if r.u8()? != MAGIC || r.u8()? != VERSION {
        return None;
    }
    r.u64()
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft::prelude::{Entry, MessageType};

    /// A frame holding one Raft item whose message bytes are `message`.
    fn frame_with(message: &[u8]) -> Vec<u8> {
        let mut b = Frame {
            from: 1,
            to: 2,
            ..Frame::default()
        }
        .encode();
        // The item count, then the item by hand.
        let at = b.len() - 4;
        b[at..].copy_from_slice(&1u32.to_le_bytes());
        b.push(0);
        put_u64(&mut b, 42);
        b.extend_from_slice(&u32::try_from(message.len() + 8).unwrap_or(0).to_le_bytes());
        put_u64(&mut b, 0);
        b.extend_from_slice(message);
        b
    }

    /// A peer's bytes can't take the node down through the message parser:
    /// groups nested as deep as a frame allows are refused (the parser
    /// skips an unknown group with a loop and takes no group inside it),
    /// and so is every truncation of a real frame and plain noise.
    #[test]
    fn hostile_messages_are_refused_not_crashed_on() {
        // A well-formed message still decodes through the helper.
        let mut msg = Message::default();
        msg.set_msg_type(MessageType::MsgHeartbeat);
        msg.term = 3;
        let good = frame_with(&msg.write_to_bytes().unwrap_or_default());
        assert!(Frame::decode(&good).is_some());
        // Field 100 as a group (tag 803), opened again and again, in an
        // unknown field and inside a known nested message (the snapshot,
        // field 9) alike.
        let open_group = [0xa3u8, 0x06];
        let mut deep = Vec::new();
        for _ in 0..2_000_000 {
            deep.extend_from_slice(&open_group);
        }
        assert!(Frame::decode(&frame_with(&deep)).is_none());
        let mut inside = vec![0x4a]; // field 9, length-delimited
        let mut len = deep.len();
        while len >= 0x80 {
            inside.push(u8::try_from(len & 0x7f).unwrap_or(0) | 0x80);
            len >>= 7;
        }
        inside.push(u8::try_from(len).unwrap_or(0));
        inside.extend_from_slice(&deep);
        assert!(Frame::decode(&frame_with(&inside)).is_none());
        // One unknown group that closes is skipped; the message stands.
        let mut closed = msg.write_to_bytes().unwrap_or_default();
        closed.extend_from_slice(&[0xa3, 0x06, 0xa4, 0x06]);
        assert!(Frame::decode(&frame_with(&closed)).is_some());
        // Every prefix of a real frame, and noise after a valid header.
        for cut in 0..good.len() {
            assert!(Frame::decode(&good[..cut]).is_none(), "prefix {cut}");
        }
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        for round in 0..2000 {
            let mut noise = Vec::new();
            for _ in 0..(round % 97) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                noise.push(x.to_le_bytes()[0]);
            }
            // Refused or decoded, never a panic.
            let _ = Frame::decode(&frame_with(&noise));
            let mut raw = vec![MAGIC, VERSION];
            raw.extend_from_slice(&noise);
            let _ = Frame::decode(&raw);
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)] // every item kind, one after another
    fn frames_round_trip() {
        let mut msg = Message::default();
        msg.set_msg_type(MessageType::MsgAppend);
        msg.from = 1;
        msg.to = 2;
        msg.term = 7;
        let entry = Entry {
            index: 9,
            data: b"hello".to_vec().into(),
            ..Entry::default()
        };
        msg.mut_entries().push(entry);
        let frame = Frame {
            from: 1,
            to: 2,
            epoch: 3,
            seq: 4,
            ack_epoch: 5,
            acks: vec![10, 11],
            stamp: Some(123_456),
            items: vec![
                Item::Raft(42, 77, msg.clone()),
                Item::Quiesce {
                    group: 43,
                    term: 7,
                    index: 9,
                },
            ],
        };
        let b = frame.encode();
        assert_eq!(frame_from(&b), Some(1));
        let got = Frame::decode(&b).expect("decodes");
        assert_eq!(
            (got.from, got.to, got.epoch, got.seq, got.ack_epoch),
            (1, 2, 3, 4, 5)
        );
        assert_eq!(got.acks, vec![10, 11]);
        assert_eq!(got.stamp, Some(123_456));
        // A build before stamps reads the stamp as one more ack (a seq it
        // never sent): the frame still decodes for it.
        let mut r = Reader {
            b: &b,
            at: 2 + 5 * 8,
        };
        assert_eq!(r.u16(), Some(3));
        let old: Vec<u64> = (0..3).filter_map(|_| r.u64()).collect();
        assert_eq!(old[..2], [10, 11]);
        assert_eq!(old[2], STAMP_TAG + 123_456);
        // No stamp: none decoded.
        let plain = Frame {
            stamp: None,
            ..frame.clone()
        };
        let got = Frame::decode(&plain.encode()).expect("decodes");
        assert_eq!((got.acks, got.stamp), (vec![10, 11], None));
        match &got.items[0] {
            Item::Raft(g, applied, dm) => {
                assert_eq!((*g, *applied), (42, 77));
                assert_eq!(dm, &msg);
            }
            _ => panic!("wrong item"),
        }
        assert!(matches!(
            got.items[1],
            Item::Quiesce {
                group: 43,
                term: 7,
                index: 9
            }
        ));
        // A snapshot chunk round-trips.
        let chunk = Frame {
            from: 1,
            to: 2,
            items: vec![Item::SnapChunk {
                group: 44,
                id: 3,
                offset: 1 << 20,
                total: 5 << 20,
                data: vec![7; 1000],
            }],
            ..Frame::default()
        };
        match &Frame::decode(&chunk.encode()).expect("decodes").items[..] {
            [
                Item::SnapChunk {
                    group: 44,
                    id: 3,
                    offset,
                    total,
                    data,
                },
            ] => {
                assert_eq!((*offset, *total), (1 << 20, 5 << 20));
                assert_eq!(data, &vec![7u8; 1000]);
            }
            other => panic!("{other:?}"),
        }
        // Offers and answers round-trip; a longer body (a later build's
        // extra field) still reads.
        let snap = SnapId {
            id: 5,
            total: 9 << 20,
            index: 77,
            term: 3,
            epoch: 0xfeed,
        };
        let resume = Frame {
            from: 1,
            to: 2,
            items: vec![
                Item::SnapOffer {
                    group: 44,
                    snap,
                    hash: 0xabcd,
                    start: true,
                    window: 8 << 20,
                },
                Item::SnapHave {
                    group: 44,
                    snap,
                    offset: 3 << 20,
                    kind: HaveKind::Written,
                },
            ],
            ..Frame::default()
        };
        let enc = resume.encode();
        match &Frame::decode(&enc).expect("decodes").items[..] {
            [
                Item::SnapOffer {
                    group: 44,
                    snap: s1,
                    hash: 0xabcd,
                    start: true,
                    window: w,
                },
                Item::SnapHave {
                    group: 44,
                    snap: s2,
                    offset,
                    kind: HaveKind::Written,
                },
            ] => {
                assert_eq!((*s1, *s2, *offset, *w), (snap, snap, 3 << 20, 8 << 20));
            }
            other => panic!("{other:?}"),
        }
        // A close request round-trips (SE2006).
        let want = Frame {
            from: 3,
            to: 1,
            items: vec![
                Item::CloseWant { group: 44, ts: 9 },
                Item::CloseWant {
                    group: 45,
                    ts: u64::MAX - 1,
                },
            ],
            ..Frame::default()
        };
        match &Frame::decode(&want.encode()).expect("decodes").items[..] {
            [
                Item::CloseWant { group: 44, ts: 9 },
                Item::CloseWant { group: 45, ts },
            ] => assert_eq!(*ts, u64::MAX - 1),
            other => panic!("{other:?}"),
        }
        // An older build's offer and answer (no window, no kind): no
        // confirmations asked, and an answer says where the follower stands.
        let mut older = Frame {
            from: 1,
            to: 2,
            ..Frame::default()
        }
        .encode();
        let at = older.len() - 4;
        older[at..].copy_from_slice(&2u32.to_le_bytes());
        older.push(3);
        put_u64(&mut older, 44);
        older.extend_from_slice(&49u32.to_le_bytes());
        snap.put(&mut older);
        put_u64(&mut older, 0xabcd);
        older.push(1);
        older.push(4);
        put_u64(&mut older, 44);
        older.extend_from_slice(&48u32.to_le_bytes());
        snap.put(&mut older);
        put_u64(&mut older, 7);
        assert!(matches!(
            &Frame::decode(&older).expect("decodes").items[..],
            [
                Item::SnapOffer {
                    window: 0,
                    start: true,
                    ..
                },
                Item::SnapHave {
                    offset: 7,
                    kind: HaveKind::Plain,
                    ..
                }
            ]
        ));
        let mut longer_have = Frame {
            from: 1,
            to: 2,
            ..Frame::default()
        }
        .encode();
        let at = longer_have.len() - 4;
        longer_have[at..].copy_from_slice(&1u32.to_le_bytes());
        longer_have.push(4);
        put_u64(&mut longer_have, 44);
        longer_have.extend_from_slice(&56u32.to_le_bytes());
        snap.put(&mut longer_have);
        put_u64(&mut longer_have, 7);
        put_u64(&mut longer_have, 0xdead);
        assert!(matches!(
            &Frame::decode(&longer_have).expect("decodes").items[..],
            [Item::SnapHave { offset: 7, .. }]
        ));
        // Truncated or padded frames are refused.
        assert!(Frame::decode(&b[..b.len() - 1]).is_none());
        let mut longer = b.clone();
        longer.push(0);
        assert!(Frame::decode(&longer).is_none());
    }

    /// A frame encoded the way builds before SE1750 did: each message by
    /// `write_to_bytes`, all in one buffer.
    fn encode_whole(f: &Frame) -> Vec<u8> {
        let mut b = Frame {
            items: Vec::new(),
            ..f.clone()
        }
        .encode();
        let at = b.len() - 4;
        b[at..].copy_from_slice(&u32::try_from(f.items.len()).unwrap_or(0).to_le_bytes());
        for it in &f.items {
            let Item::Raft(g, applied, m) = it else {
                panic!("only raft items here");
            };
            b.push(0);
            put_u64(&mut b, *g);
            let bytes = m.write_to_bytes().unwrap_or_default();
            b.extend_from_slice(&u32::try_from(bytes.len() + 8).unwrap_or(0).to_le_bytes());
            put_u64(&mut b, *applied);
            b.extend_from_slice(&bytes);
        }
        b
    }

    /// A message to followers carrying large entries: their data goes into
    /// the frame shared (the same buffer, not a copy), the frame's bytes are
    /// exactly what whole-message encoding gives, and a receiver's shared
    /// decode keeps only the large entries' data in the frame's buffer.
    #[test]
    #[allow(clippy::too_many_lines)] // one message's whole round trip
    fn large_entries_travel_shared_and_encode_as_before() {
        let big = |n: usize, seed: u8| -> Bytes {
            (0..n)
                .map(|i| u8::try_from(i % 251).unwrap_or(0) ^ seed)
                .collect::<Vec<u8>>()
                .into()
        };
        let mut msg = Message::default();
        msg.set_msg_type(MessageType::MsgAppend);
        msg.from = 1;
        msg.to = 2;
        msg.term = 7;
        msg.log_term = 6;
        msg.index = 99;
        msg.commit = 98;
        msg.commit_term = 6;
        msg.context = b"ctx".to_vec().into();
        msg.priority = -3;
        let small = Entry {
            index: 100,
            term: 7,
            data: b"small".to_vec().into(),
            ..Entry::default()
        };
        let large = Entry {
            index: 101,
            term: 7,
            data: big(FrameBytes::SHARE_MIN + 5, 1),
            ..Entry::default()
        };
        let mut conf = Entry {
            index: 102,
            term: 7,
            data: big(3 * FrameBytes::SHARE_MIN, 2),
            context: b"c".to_vec().into(),
            sync_log: true,
            ..Entry::default()
        };
        conf.set_entry_type(raft::prelude::EntryType::EntryConfChangeV2);
        let empty = Entry {
            index: 103,
            term: 7,
            ..Entry::default()
        };
        for e in [&small, &large, &conf, &empty] {
            msg.mut_entries().push(e.clone());
        }
        let mut beat = Message::default();
        beat.set_msg_type(MessageType::MsgHeartbeat);
        beat.term = 7;
        let frame = Frame {
            from: 1,
            to: 2,
            epoch: 3,
            seq: 4,
            ack_epoch: 5,
            acks: vec![8],
            stamp: None,
            items: vec![
                Item::Raft(42, 77, msg.clone()),
                Item::Raft(43, 78, beat.clone()),
                Item::Raft(44, 79, msg.clone()),
            ],
        };
        let parts = frame.encode_parts();
        let whole = encode_whole(&frame);
        assert_eq!(parts.len(), whole.len());
        // Each large entry's data is a piece of its own, twice (two items).
        for e in [&large, &conf] {
            let shared = parts
                .parts()
                .iter()
                .filter(|p| p.as_ptr() == e.data.as_ptr() && p.len() == e.data.len())
                .count();
            assert_eq!(shared, 2, "entry {} shared", e.index);
        }
        let joined = parts.into_vec();
        assert_eq!(joined, whole, "the same bytes as whole-message encoding");
        // Both decoders give the messages back.
        let buf = Bytes::from(joined);
        for got in [
            Frame::decode(&buf).expect("decodes"),
            Frame::decode_shared(&buf).expect("decodes shared"),
        ] {
            let ms: Vec<&Message> = got
                .items
                .iter()
                .map(|it| match it {
                    Item::Raft(_, _, m) => m,
                    _ => panic!("wrong item"),
                })
                .collect();
            assert_eq!(ms, vec![&msg, &beat, &msg]);
        }
        // Shared: the large entries' data lie inside the frame's buffer,
        // everything shorter is copied out of it.
        let inside = |b: &Bytes| {
            let (lo, hi) = (buf.as_ptr() as usize, buf.as_ptr() as usize + buf.len());
            b.is_empty() || (b.as_ptr() as usize >= lo && (b.as_ptr() as usize) < hi)
        };
        let got = Frame::decode_shared(&buf).expect("decodes shared");
        let Item::Raft(_, _, m) = &got.items[0] else {
            panic!("wrong item");
        };
        assert!(inside(&m.entries[1].data) && inside(&m.entries[2].data));
        assert!(!inside(&m.entries[0].data) && !inside(&m.entries[2].context));
        assert!(!inside(&m.context));
        // A frame of small messages is one piece.
        let small_only = Frame {
            from: 1,
            to: 2,
            items: vec![Item::Raft(43, 78, beat)],
            ..Frame::default()
        };
        assert_eq!(small_only.encode_parts().parts().len(), 1);
    }
}
