//! The SprigDB native protocol, version 1.
//!
//! The `native` listener (port 54726 by default) speaks this protocol over TLS
//! from the first byte (ALPN `sprig/1`), or over plain TCP when the listener's
//! TLS is `off`. This crate holds the parts that need no gateway:
//!
//! - [`frame`]: the client's preface, the 12-byte frame header, the frame
//!   kinds and flags, and [`frame::FrameCodec`], which cuts frames out of a
//!   byte buffer and writes them, compressing bodies when the connection
//!   negotiated a codec;
//! - [`messages`]: the protobuf bodies of the control frames (`Hello`,
//!   `AuthStart`, `Request`, `Done`, `Error`, ...), generated from
//!   `proto/sprig/native/v1/native.proto`;
//! - [`rows`]: row format v1, the compact binary form of result rows and
//!   statement parameters;
//! - [`ProtocolError`]: everything that makes a peer's bytes invalid. It maps
//!   to `ER_SPRIG_NATIVE_PROTOCOL` (39150).
//!
//! The wire, in short:
//!
//! ```text
//! client                                  server
//!   preface "SPRIG\0" 0x01 0x00 ─────────►
//!   Hello (versions, codecs) ────────────►
//!                         ◄──────────────── Welcome (version, mechanisms, limits)
//!   AuthStart (SCRAM / BEARER / EXTERNAL) ►
//!                         ◄──────────────── AuthChallenge     (SCRAM only)
//!   AuthResponse ────────────────────────►                    (SCRAM only)
//!                         ◄──────────────── AuthOk
//!   Request{open_channel 1} on channel 0 ─►
//!                         ◄──────────────── Done
//!   Request{sql} on channel 1, request 7 ─►
//!                         ◄──────────────── ResultHeader, RowBatch..., Done
//! ```

pub mod frame;
pub mod messages;
pub mod rows;

mod error;

pub use error::ProtocolError;

/// The protocol version this crate speaks.
pub const PROTOCOL_VERSION: u32 = 1;

/// The ALPN protocol id offered on the TLS handshake.
pub const ALPN: &[u8] = b"sprig/1";

/// The listener's default port. It lies in the operating systems' ephemeral range, so packages reserve it
/// (`net.ipv4.ip_local_reserved_ports`).
pub const DEFAULT_PORT: u16 = 54726;
