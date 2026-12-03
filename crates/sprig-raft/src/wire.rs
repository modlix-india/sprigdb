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
//! Bodies longer than these fields are read up to them (later builds may
//! add fields at the end).
//!
//! The applied index lets a replica that was removed (and left a
//! tombstone) tell a leader that re-added it, having applied past the
//! removal, from one that hasn't applied the removal yet.
//!
//! `epoch` is the sender's incarnation (random per start) and `seq` counts
//! its frames to this receiver. `acks` are the seqs of the receiver's frames
//! (of incarnation `ack_epoch`) the sender processed since its last frame to
//! the receiver: what leader leases are built from.

use protobuf::Message as _;
use raft::prelude::Message;

use crate::{GroupId, NodeId};

const MAGIC: u8 = b'R';
const VERSION: u8 = 1;
const MAX_ACKS: usize = 64;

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
    },
    /// A follower holds the first `offset` bytes of snapshot `snap`'s file
    /// of `group` (0: none of it). Sent in answer to a [`Item::SnapOffer`],
    /// and when a chunk arrives past what it holds (chunks went missing:
    /// the leader goes back to `offset`).
    SnapHave {
        group: GroupId,
        snap: SnapId,
        offset: u64,
    },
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
    pub(crate) items: Vec<Item>,
}

fn put_u64(b: &mut Vec<u8>, v: u64) {
    b.extend_from_slice(&v.to_le_bytes());
}

impl Frame {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(64 + self.items.len() * 64);
        b.push(MAGIC);
        b.push(VERSION);
        for v in [self.from, self.to, self.epoch, self.seq, self.ack_epoch] {
            put_u64(&mut b, v);
        }
        let acks = &self.acks[self.acks.len().saturating_sub(MAX_ACKS)..];
        b.extend_from_slice(&u16::try_from(acks.len()).unwrap_or(0).to_le_bytes());
        for a in acks {
            put_u64(&mut b, *a);
        }
        b.extend_from_slice(&u32::try_from(self.items.len()).unwrap_or(0).to_le_bytes());
        for it in &self.items {
            match it {
                Item::Raft(g, applied, m) => {
                    b.push(0);
                    put_u64(&mut b, *g);
                    let bytes = m.write_to_bytes().unwrap_or_default();
                    b.extend_from_slice(&u32::try_from(bytes.len() + 8).unwrap_or(0).to_le_bytes());
                    put_u64(&mut b, *applied);
                    b.extend_from_slice(&bytes);
                }
                Item::Quiesce { group, term, index } => {
                    b.push(1);
                    put_u64(&mut b, *group);
                    b.extend_from_slice(&16u32.to_le_bytes());
                    put_u64(&mut b, *term);
                    put_u64(&mut b, *index);
                }
                Item::SnapChunk {
                    group,
                    id,
                    offset,
                    total,
                    data,
                } => {
                    b.push(2);
                    put_u64(&mut b, *group);
                    b.extend_from_slice(&u32::try_from(data.len() + 24).unwrap_or(0).to_le_bytes());
                    put_u64(&mut b, *id);
                    put_u64(&mut b, *offset);
                    put_u64(&mut b, *total);
                    b.extend_from_slice(data);
                }
                Item::SnapOffer {
                    group,
                    snap,
                    hash,
                    start,
                } => {
                    b.push(3);
                    put_u64(&mut b, *group);
                    b.extend_from_slice(&49u32.to_le_bytes());
                    snap.put(&mut b);
                    put_u64(&mut b, *hash);
                    b.push(u8::from(*start));
                }
                Item::SnapHave {
                    group,
                    snap,
                    offset,
                } => {
                    b.push(4);
                    put_u64(&mut b, *group);
                    b.extend_from_slice(&48u32.to_le_bytes());
                    snap.put(&mut b);
                    put_u64(&mut b, *offset);
                }
            }
        }
        b
    }

    /// `None` for anything malformed.
    pub(crate) fn decode(bytes: &[u8]) -> Option<Frame> {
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
            f.acks.push(r.u64()?);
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
                    let m = Message::parse_from_bytes(&body[8..]).ok()?;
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
                    });
                }
                4 => {
                    let mut br = Reader { b: body, at: 0 };
                    f.items.push(Item::SnapHave {
                        group,
                        snap: SnapId::read(&mut br)?,
                        offset: br.u64()?,
                    });
                }
                _ => return None,
            }
        }
        (r.at == bytes.len()).then_some(f)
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
                },
                Item::SnapHave {
                    group: 44,
                    snap,
                    offset: 3 << 20,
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
                },
                Item::SnapHave {
                    group: 44,
                    snap: s2,
                    offset,
                },
            ] => {
                assert_eq!((*s1, *s2, *offset), (snap, snap, 3 << 20));
            }
            other => panic!("{other:?}"),
        }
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
}
