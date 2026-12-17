//! The preface, the frame header, and the frame codec.
//!
//! ```text
//! preface (client, once) = "SPRIG" 0x00 family=0x01 reserved=0x00
//! frame  = header (12 bytes, little-endian) || body (length bytes)
//! header = length  u32   body bytes on the wire; at most max_frame_bytes
//!          kind    u8    Kind; 128..=255 are optional kinds
//!          flags   u8    bit 0 compressed, bit 1 last frame of a response
//!          channel u16   0 = the connection; 1.. = sessions
//!          request u32   chosen by the client
//! compressed body = uncompressed length u32 LE || codec output
//! ```

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::ProtocolError;

/// The client's first eight bytes.
pub const PREFACE: [u8; 8] = *b"SPRIG\0\x01\x00";

/// The protocol family the preface names. Versions within the family are
/// negotiated by `Hello` and `Welcome`.
pub const FAMILY: u8 = 1;

/// The frame header's length in bytes.
pub const HEADER_LEN: usize = 12;

/// `native.max_frame_bytes`'s default: 16 MiB.
pub const DEFAULT_MAX_FRAME_BYTES: u32 = 16 << 20;

/// Bodies shorter than this are never compressed.
pub const COMPRESS_MIN_BYTES: usize = 1024;

/// The zstd level used for bodies: fast, still well ahead of lz4 on text.
const ZSTD_LEVEL: i32 = 1;

/// Checks the client's preface.
///
/// # Errors
///
/// [`ProtocolError::BadPreface`] when the bytes aren't the preface, and
/// [`ProtocolError::UnsupportedFamily`] when they name another family.
pub fn check_preface(bytes: &[u8; 8]) -> Result<(), ProtocolError> {
    if bytes[..6] != PREFACE[..6] {
        return Err(ProtocolError::BadPreface);
    }
    if bytes[6] != FAMILY {
        return Err(ProtocolError::UnsupportedFamily(bytes[6]));
    }
    Ok(())
}

/// A frame's kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    /// 1, client: versions, codecs, driver.
    Hello,
    /// 2, server: the chosen version, mechanisms, limits.
    Welcome,
    /// 3, client: the first login message.
    AuthStart,
    /// 4, server: a login challenge.
    AuthChallenge,
    /// 5, client: the answer to a challenge.
    AuthResponse,
    /// 6, server: the login succeeded.
    AuthOk,
    /// 7, client: a request.
    Request,
    /// 8, server: a result's columns.
    ResultHeader,
    /// 9, server: rows in row format v1.
    RowBatch,
    /// 10, server: a request finished.
    Done,
    /// 11, server: a request failed.
    Error,
    /// 12, client: cancel a request.
    Cancel,
    /// 13, client: more window for a result.
    Credit,
    /// 14, either side.
    Ping,
    /// 15, either side.
    Pong,
    /// 16, either side: the connection is closing.
    Goaway,
    /// 17, server: a change-feed event (phase 3).
    Event,
    /// 128..=255: a kind a later version may add, ignored by receivers that
    /// don't know it once versions are negotiated.
    Optional(u8),
}

impl Kind {
    /// The first optional kind number.
    pub const FIRST_OPTIONAL: u8 = 128;

    /// 128, server: the tenant's layout, the answer to a `layout` request
    /// on channel 0 (`messages::Layout`). In the optional range, so a
    /// receiver that never asks for it never has to know it.
    pub const LAYOUT: Self = Self::Optional(128);

    /// The kind for a header byte.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::UnknownKind`] for 0 and for 18..=127.
    pub fn from_u8(b: u8) -> Result<Self, ProtocolError> {
        Ok(match b {
            1 => Self::Hello,
            2 => Self::Welcome,
            3 => Self::AuthStart,
            4 => Self::AuthChallenge,
            5 => Self::AuthResponse,
            6 => Self::AuthOk,
            7 => Self::Request,
            8 => Self::ResultHeader,
            9 => Self::RowBatch,
            10 => Self::Done,
            11 => Self::Error,
            12 => Self::Cancel,
            13 => Self::Credit,
            14 => Self::Ping,
            15 => Self::Pong,
            16 => Self::Goaway,
            17 => Self::Event,
            b if b >= Self::FIRST_OPTIONAL => Self::Optional(b),
            b => return Err(ProtocolError::UnknownKind(b)),
        })
    }

    /// The header byte.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::Hello => 1,
            Self::Welcome => 2,
            Self::AuthStart => 3,
            Self::AuthChallenge => 4,
            Self::AuthResponse => 5,
            Self::AuthOk => 6,
            Self::Request => 7,
            Self::ResultHeader => 8,
            Self::RowBatch => 9,
            Self::Done => 10,
            Self::Error => 11,
            Self::Cancel => 12,
            Self::Credit => 13,
            Self::Ping => 14,
            Self::Pong => 15,
            Self::Goaway => 16,
            Self::Event => 17,
            Self::Optional(b) => b,
        }
    }

    /// The kind's name, for errors and metrics.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Hello => "Hello",
            Self::Welcome => "Welcome",
            Self::AuthStart => "AuthStart",
            Self::AuthChallenge => "AuthChallenge",
            Self::AuthResponse => "AuthResponse",
            Self::AuthOk => "AuthOk",
            Self::Request => "Request",
            Self::ResultHeader => "ResultHeader",
            Self::RowBatch => "RowBatch",
            Self::Done => "Done",
            Self::Error => "Error",
            Self::Cancel => "Cancel",
            Self::Credit => "Credit",
            Self::Ping => "Ping",
            Self::Pong => "Pong",
            Self::Goaway => "Goaway",
            Self::Event => "Event",
            Self::Optional(_) => "Optional",
        }
    }
}

/// Header flag: the body is compressed with the connection's codec.
pub const FLAG_COMPRESSED: u8 = 0b01;
/// Header flag: the last frame of a response.
pub const FLAG_LAST: u8 = 0b10;
const KNOWN_FLAGS: u8 = FLAG_COMPRESSED | FLAG_LAST;

/// A frame header as it is on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    /// Body bytes on the wire.
    pub length: u32,
    /// The frame's kind.
    pub kind: Kind,
    /// [`FLAG_COMPRESSED`], [`FLAG_LAST`].
    pub flags: u8,
    /// 0 for the connection, else the session's channel.
    pub channel: u16,
    /// The request the frame belongs to.
    pub request: u32,
}

impl Header {
    /// Reads a header.
    ///
    /// # Errors
    ///
    /// An unknown kind below 128 or unknown flag bits.
    pub fn decode(b: &[u8; HEADER_LEN]) -> Result<Self, ProtocolError> {
        let mut b = &b[..];
        let length = b.get_u32_le();
        let kind = Kind::from_u8(b.get_u8())?;
        let flags = b.get_u8();
        if flags & !KNOWN_FLAGS != 0 {
            return Err(ProtocolError::UnknownFlags(flags));
        }
        let channel = b.get_u16_le();
        let request = b.get_u32_le();
        Ok(Self {
            length,
            kind,
            flags,
            channel,
            request,
        })
    }

    /// Writes the header.
    pub fn encode(&self, dst: &mut impl BufMut) {
        dst.put_u32_le(self.length);
        dst.put_u8(self.kind.as_u8());
        dst.put_u8(self.flags);
        dst.put_u16_le(self.channel);
        dst.put_u32_le(self.request);
    }
}

/// A frame with its body uncompressed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// The frame's kind.
    pub kind: Kind,
    /// Whether this is the last frame of a response ([`FLAG_LAST`]).
    pub last: bool,
    /// 0 for the connection, else the session's channel.
    pub channel: u16,
    /// The request the frame belongs to.
    pub request: u32,
    /// The body, uncompressed.
    pub body: Bytes,
}

impl Frame {
    /// A frame with a raw body (row batches, empty bodies).
    #[must_use]
    pub fn new(kind: Kind, channel: u16, request: u32, body: impl Into<Bytes>) -> Self {
        Self {
            kind,
            last: false,
            channel,
            request,
            body: body.into(),
        }
    }

    /// A frame whose body is a protobuf message.
    #[must_use]
    pub fn message(kind: Kind, channel: u16, request: u32, msg: &impl prost::Message) -> Self {
        Self::new(kind, channel, request, msg.encode_to_vec())
    }

    /// The same frame, marked as the last of its response.
    #[must_use]
    pub fn last(mut self) -> Self {
        self.last = true;
        self
    }

    /// Decodes the body as the message `M`.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadMessage`] when the body isn't an `M`.
    pub fn decode<M: prost::Message + Default>(&self) -> Result<M, ProtocolError> {
        M::decode(self.body.as_ref()).map_err(|e| ProtocolError::BadMessage {
            kind: self.kind.name(),
            detail: e.to_string(),
        })
    }
}

/// A body codec, negotiated once per connection by `Hello` and `Welcome`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Compression {
    /// Bodies are never compressed.
    #[default]
    None,
    /// LZ4 block format.
    Lz4,
    /// Zstandard.
    Zstd,
}

impl Compression {
    /// The codec named in `Hello`, `None` for a name this version doesn't
    /// know (the server skips it).
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "lz4" => Some(Self::Lz4),
            "zstd" => Some(Self::Zstd),
            _ => None,
        }
    }

    /// The name sent in `Welcome`, empty for none.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }

    /// The first codec in the client's order that the server allows
    /// (`native.compression`), or none.
    #[must_use]
    pub fn negotiate(client: &[String], server: &[Compression]) -> Self {
        client
            .iter()
            .filter_map(|n| Self::from_name(n))
            .find(|c| *c != Self::None && server.contains(c))
            .unwrap_or(Self::None)
    }
}

/// Cuts frames out of received bytes and writes frames, compressing and
/// decompressing bodies with the connection's codec.
#[derive(Debug, Clone)]
pub struct FrameCodec {
    max_frame_bytes: u32,
    compression: Compression,
}

impl Default for FrameCodec {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_FRAME_BYTES)
    }
}

impl FrameCodec {
    /// A codec with no compression and the given body limit.
    #[must_use]
    pub const fn new(max_frame_bytes: u32) -> Self {
        Self {
            max_frame_bytes,
            compression: Compression::None,
        }
    }

    /// Switches to the negotiated codec (after `Welcome`).
    pub fn set_compression(&mut self, compression: Compression) {
        self.compression = compression;
    }

    /// The negotiated codec.
    #[must_use]
    pub const fn compression(&self) -> Compression {
        self.compression
    }

    /// The body limit.
    #[must_use]
    pub const fn max_frame_bytes(&self) -> u32 {
        self.max_frame_bytes
    }

    fn too_large(&self, len: usize) -> ProtocolError {
        ProtocolError::FrameTooLarge {
            len: u64::try_from(len).unwrap_or(u64::MAX),
            max: self.max_frame_bytes,
        }
    }

    fn within_limit(&self, len: usize) -> bool {
        u32::try_from(len).is_ok_and(|l| l <= self.max_frame_bytes)
    }

    /// Takes one frame from the front of `buf`, or returns `None` when `buf`
    /// doesn't hold a whole frame yet (it then reserves room for the rest).
    ///
    /// # Errors
    ///
    /// Any [`ProtocolError`] in the header or a compressed body. The
    /// connection can't continue after one: the stream's framing is lost.
    pub fn decode(&self, buf: &mut BytesMut) -> Result<Option<Frame>, ProtocolError> {
        let Some(head) = buf.first_chunk::<HEADER_LEN>() else {
            return Ok(None);
        };
        let header = Header::decode(head)?;
        if header.length > self.max_frame_bytes {
            return Err(ProtocolError::FrameTooLarge {
                len: u64::from(header.length),
                max: self.max_frame_bytes,
            });
        }
        // u32 always fits usize on the 64-bit targets SprigDB builds for.
        let len = usize::try_from(header.length).map_err(|_| self.too_large(usize::MAX))?;
        if buf.len() < HEADER_LEN + len {
            buf.reserve(HEADER_LEN + len - buf.len());
            return Ok(None);
        }
        buf.advance(HEADER_LEN);
        let raw = buf.split_to(len).freeze();
        let body = if header.flags & FLAG_COMPRESSED == 0 {
            raw
        } else {
            self.decompress(&raw)?
        };
        Ok(Some(Frame {
            kind: header.kind,
            last: header.flags & FLAG_LAST != 0,
            channel: header.channel,
            request: header.request,
            body,
        }))
    }

    /// Appends `frame` to `dst`, compressing its body when the connection
    /// has a codec, the body is at least [`COMPRESS_MIN_BYTES`], and
    /// compression makes it shorter.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::FrameTooLarge`] when the body is over the limit (the
    /// sender must split results into batches below it).
    pub fn encode(&self, frame: &Frame, dst: &mut BytesMut) -> Result<(), ProtocolError> {
        if !self.within_limit(frame.body.len()) {
            return Err(self.too_large(frame.body.len()));
        }
        let mut flags = if frame.last { FLAG_LAST } else { 0 };
        let compressed =
            if self.compression != Compression::None && frame.body.len() >= COMPRESS_MIN_BYTES {
                self.compress(&frame.body)
                    .filter(|c| c.len() < frame.body.len())
            } else {
                None
            };
        let body: &[u8] = match &compressed {
            Some(c) => {
                flags |= FLAG_COMPRESSED;
                c
            }
            None => &frame.body,
        };
        let length = u32::try_from(body.len()).map_err(|_| self.too_large(body.len()))?;
        dst.reserve(HEADER_LEN + body.len());
        Header {
            length,
            kind: frame.kind,
            flags,
            channel: frame.channel,
            request: frame.request,
        }
        .encode(dst);
        dst.put_slice(body);
        Ok(())
    }

    /// The compressed form: the uncompressed length, then the codec's bytes.
    /// `None` when the codec fails (the body is then sent as it is).
    fn compress(&self, body: &[u8]) -> Option<Vec<u8>> {
        let len = u32::try_from(body.len()).ok()?;
        let packed = match self.compression {
            Compression::None => return None,
            Compression::Lz4 => lz4_flex::block::compress(body),
            Compression::Zstd => zstd::bulk::compress(body, ZSTD_LEVEL).ok()?,
        };
        let mut out = Vec::with_capacity(4 + packed.len());
        out.put_u32_le(len);
        out.extend_from_slice(&packed);
        Some(out)
    }

    fn decompress(&self, raw: &[u8]) -> Result<Bytes, ProtocolError> {
        let bad = |what: &str| ProtocolError::BadCompression(what.to_owned());
        let Some((len, packed)) = raw.split_first_chunk::<4>() else {
            return Err(bad("shorter than its length prefix"));
        };
        let declared = u32::from_le_bytes(*len);
        if declared > self.max_frame_bytes {
            return Err(ProtocolError::FrameTooLarge {
                len: u64::from(declared),
                max: self.max_frame_bytes,
            });
        }
        let declared = usize::try_from(declared).map_err(|_| self.too_large(usize::MAX))?;
        let out = match self.compression {
            Compression::None => return Err(ProtocolError::UnexpectedCompression),
            Compression::Lz4 => {
                let mut out = vec![0u8; declared];
                let n = lz4_flex::block::decompress_into(packed, &mut out)
                    .map_err(|e| ProtocolError::BadCompression(e.to_string()))?;
                out.truncate(n);
                out
            }
            Compression::Zstd => zstd::bulk::decompress(packed, declared)
                .map_err(|e| ProtocolError::BadCompression(e.to_string()))?,
        };
        if out.len() != declared {
            return Err(bad("length differs from its prefix"));
        }
        Ok(Bytes::from(out))
    }
}

#[cfg(test)]
mod tests;
