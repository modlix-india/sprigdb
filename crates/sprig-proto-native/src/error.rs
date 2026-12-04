//! What makes a peer's bytes invalid.

use sprig_common::error::{SprigCode, SprigError};

/// A violation of the native protocol by the peer. Each one ends the
/// connection with a `Goaway` carrying 39150 `ER_SPRIG_NATIVE_PROTOCOL`
/// errors of a statement are never protocol errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProtocolError {
    /// The connection didn't start with the preface.
    #[error("not a SprigDB native protocol client (bad preface)")]
    BadPreface,
    /// The preface named a protocol family this server doesn't speak.
    #[error("unsupported protocol family {0}")]
    UnsupportedFamily(u8),
    /// A frame body longer than the connection's limit.
    #[error("frame of {len} bytes is over the limit of {max} bytes")]
    FrameTooLarge {
        /// The declared or decompressed length.
        len: u64,
        /// The connection's `native.max_frame_bytes`.
        max: u32,
    },
    /// A frame kind below 128 that this version doesn't define.
    #[error("unknown frame kind {0}")]
    UnknownKind(u8),
    /// Flag bits this version doesn't define.
    #[error("unknown frame flags {0:#04x}")]
    UnknownFlags(u8),
    /// A compressed frame on a connection that negotiated no codec.
    #[error("compressed frame without a negotiated codec")]
    UnexpectedCompression,
    /// A compressed body that doesn't decompress.
    #[error("compressed body is invalid: {0}")]
    BadCompression(String),
    /// A control body that isn't the message its kind names.
    #[error("bad {kind} body: {detail}")]
    BadMessage {
        /// The frame kind's name.
        kind: &'static str,
        /// What the decoder said.
        detail: String,
    },
    /// Row format v1 bytes that don't match their column types.
    #[error("bad row data: {0}")]
    BadRows(String),
}

impl From<ProtocolError> for SprigError {
    fn from(e: ProtocolError) -> Self {
        SprigError::new(SprigCode::NativeProtocol, e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_common::error::ErrorKind;

    #[test]
    fn maps_to_39150() {
        let e: SprigError = ProtocolError::UnknownKind(9).into();
        assert_eq!(e.kind, ErrorKind::Sprig(SprigCode::NativeProtocol));
        assert_eq!(SprigCode::NativeProtocol.number(), 39150);
        assert!(!e.retryable);
        assert_eq!(e.message, "unknown frame kind 9");
    }
}
