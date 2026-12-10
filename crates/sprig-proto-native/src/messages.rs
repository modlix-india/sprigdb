//! The control messages (`proto/sprig/native/v1/native.proto`).
//!
//! The Rust code in `src/gen/` is generated: change the `.proto` file and run
//! `SPRIG_NATIVE_REGEN=1 cargo test -p sprig-proto-native --test codegen`.

#[allow(
    missing_docs,
    unreachable_pub,
    clippy::pedantic,
    clippy::all,
    rust_2018_idioms
)]
mod generated {
    include!("gen/sprig.native.v1.rs");
}

pub use generated::*;

use crate::ProtocolError;
use crate::rows::WireType;

impl ColumnType {
    /// The row coder's type for this column type.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadRows`] for `UNSPECIFIED`.
    pub fn wire(self) -> Result<WireType, ProtocolError> {
        let n = u8::try_from(self as i32).unwrap_or(0);
        WireType::from_u8(n)
    }

    /// The column type for a row coder type.
    #[must_use]
    pub fn from_wire(t: WireType) -> Self {
        Self::try_from(i32::from(t.as_u8())).unwrap_or(Self::Unspecified)
    }
}

/// The first byte of a read-your-writes token this version writes.
const RYW_TOKEN_V1: u8 = 1;

/// The read-your-writes token (`Done.ryw_token`, `ReadOptions.ryw_token`)
/// for the HLC timestamp `ts`: a version byte, then `ts` big-endian.
/// Clients keep tokens as opaque bytes.
#[must_use]
pub fn ryw_token(ts: u64) -> Vec<u8> {
    let mut t = Vec::with_capacity(9);
    t.push(RYW_TOKEN_V1);
    t.extend_from_slice(&ts.to_be_bytes());
    t
}

/// The HLC timestamp a read-your-writes token carries; 0 for an empty
/// token.
///
/// # Errors
///
/// [`ProtocolError::BadMessage`] for bytes that aren't a token.
pub fn ryw_ts(token: &[u8]) -> Result<u64, ProtocolError> {
    match token {
        [] => Ok(0),
        [RYW_TOKEN_V1, ts @ ..] => <[u8; 8]>::try_from(ts)
            .map(u64::from_be_bytes)
            .map_err(|_| bad_token("its length")),
        [v, ..] => Err(bad_token(&format!("version {v}"))),
    }
}

fn bad_token(what: &str) -> ProtocolError {
    ProtocolError::BadMessage {
        kind: "ryw_token",
        detail: format!("not a read-your-writes token from this server ({what})"),
    }
}

/// The row coder's types for a list of protobuf enum values, as
/// `SqlRequest.param_types` carries them.
///
/// # Errors
///
/// [`ProtocolError::BadRows`] for a value that isn't a known column type.
pub fn wire_types(values: &[i32]) -> Result<Vec<WireType>, ProtocolError> {
    values
        .iter()
        .map(|v| {
            ColumnType::try_from(*v)
                .map_err(|_| ProtocolError::BadRows(format!("unknown column type {v}")))?
                .wire()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_types_match_wire_types_one_to_one() {
        for n in 1..=23u8 {
            let w = WireType::from_u8(n).unwrap();
            let c = ColumnType::from_wire(w);
            assert_ne!(c, ColumnType::Unspecified, "{n}");
            assert_eq!(c.wire().unwrap(), w);
        }
        assert!(ColumnType::Unspecified.wire().is_err());
        assert!(WireType::from_u8(24).is_err());
    }

    #[test]
    fn ryw_tokens_round_trip() {
        for ts in [0, 1, 0x0123_4567_89ab_cdef, u64::MAX] {
            let t = ryw_token(ts);
            assert_eq!(t.len(), 9);
            assert_eq!(ryw_ts(&t).unwrap(), ts);
        }
        assert_eq!(ryw_ts(&[]).unwrap(), 0);
        assert!(ryw_ts(&[1, 2, 3]).is_err());
        assert!(ryw_ts(&[2, 0, 0, 0, 0, 0, 0, 0, 1]).is_err());
    }

    #[test]
    fn param_types_decode() {
        let t = wire_types(&[ColumnType::Int64 as i32, ColumnType::String as i32]).unwrap();
        assert_eq!(t, vec![WireType::Int64, WireType::String]);
        assert!(wire_types(&[99]).is_err());
        assert!(wire_types(&[0]).is_err());
    }
}
