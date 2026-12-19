//! The SprigDB native protocol on 54726 (`listener.native.*`): frames
//! from `sprig-proto-native`, sessions and statements on the same path as
//! every other port.
//!
//! ```text
//! client                                         server
//! TLS from the first byte (ALPN sprig/1), unless listener.native.tls = off
//! preface "SPRIG\0" 01 00, Hello          ->
//!                                         <-     Welcome: version, codec, logins, limits
//! AuthStart (AuthChallenge/AuthResponse)  <->    AuthOk | Error, then close
//! Request{open_channel n} on 0            ->     Done | Error on 0
//! Request{sql} on n (pipelined)           ->     ResultHeader, RowBatch*, Done | Error
//! Credit, Cancel on n; Ping               ->     more rows; Done{cancelled}; Pong
//! Request{close_channel n} on 0           ->     Done on 0
//! ```
//!
//! - **Same path.** A channel is a gateway session opened as HTTP's SQL
//!   opens one (`SHOW PROCESSLIST` lists it as `native`; `KILL` reaches
//!   it), running statements through the executor as a MySQL 8.4 client:
//!   privileges, row-level security, name virtualization, workload capture
//!   and error numbers are the wire's.
//! - **Logins** use the accounts and verifiers of every port
//!   ([`login`]): SCRAM-SHA-256, BEARER (API keys, issuers' tokens), and
//!   EXTERNAL (client certificates).
//! - **Results** stream as row format v1, in batches of
//!   `native.batch_rows` rows or 1 MiB, each within the request's byte
//!   window, which the client widens with `Credit`.
//! - **Limits** ([`Limits`]) come from the `native.*` settings, read when
//!   a connection opens: a change applies to new connections.
//! - **Metrics**: `sprig_native_*` (connections, channels, logins,
//!   requests, frames, goaways).

mod channel;
mod conn;
mod convert;
mod halves;
mod layout;
pub mod login;
mod sink;
#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use sprig_common::Result;
use sprig_common::ids::DcId;
use sprig_proto_native::frame::{Compression, DEFAULT_MAX_FRAME_BYTES};
use sprig_settings::{Apply, HardBounds, LiveSettings, Scopes, Setting, SettingCtx};

pub use self::login::{GatewayAuth, NativeAuth};
use crate::frontend::{ClientConn, Frontend, GatewayContext, Protocol};
use crate::http::sql::SqlEngine;

/// The protocol version this server speaks.
pub const PROTOCOL_VERSION: u32 = sprig_proto_native::PROTOCOL_VERSION;

type Text = Cow<'static, str>;

macro_rules! key {
    ($(#[$doc:meta])* $name:ident: $t:ty = $key:literal, $default:expr, $hard:expr, $text:literal) => {
        $(#[$doc])*
        pub static $name: Setting<$t> = Setting {
            key: $key,
            default: $default,
            scopes: Scopes::PROCESS,
            hard: $hard,
            apply: Apply::Live,
            operator_only: false,
            owner: 4,
            doc: $text,
        };
        sprig_settings::register!($name);
    };
}

key!(
    /// `native.max_frame_mb`: the largest frame body, both ways.
    MAX_FRAME_MB: u64 = "native.max_frame_mb", 16, HardBounds::range(1, 256),
    "Largest native-protocol frame body, both ways, in MiB"
);
key!(
    /// `native.max_channels`: channels a connection may have open.
    MAX_CHANNELS: u64 = "native.max_channels", 64, HardBounds::range(1, 1024),
    "Channels (sessions) one native connection may have open"
);
key!(
    /// `native.max_pipelined`: requests in flight per channel.
    MAX_PIPELINED: u64 = "native.max_pipelined", 128, HardBounds::range(1, 4096),
    "Requests in flight per native channel; more are refused one by one"
);
key!(
    /// `native.initial_window_kb`: a result's window before `Credit`.
    INITIAL_WINDOW_KB: u64 = "native.initial_window_kb", 1024, HardBounds::range(16, 65_536),
    "Bytes of a native result sent before the client's first Credit, in KiB"
);
key!(
    /// `native.batch_rows`: rows per `RowBatch`.
    BATCH_ROWS: u64 = "native.batch_rows", 500, HardBounds::range(1, 100_000),
    "Rows per native RowBatch frame (a batch also ends at 1 MiB)"
);
key!(
    /// `native.compression`: body codecs the server accepts.
    COMPRESSION: Text = "native.compression", Cow::Borrowed("lz4,zstd"),
    HardBounds::one_of(&["lz4,zstd", "lz4", "zstd", "none"]),
    "Frame compression the native listener accepts; the client picks among them"
);
key!(
    /// `native.idle_timeout_seconds`: an idle connection closes after this.
    IDLE_TIMEOUT_SECONDS: u64 = "native.idle_timeout_seconds", 28_800, HardBounds::range(10, 604_800),
    "Seconds a native connection with nothing in flight may stay silent before it closes (4031)"
);

/// What the server allows each connection.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Largest frame body, both ways.
    pub max_frame_bytes: u32,
    /// Channels open at once.
    pub max_channels: u16,
    /// Requests in flight per channel.
    pub max_pipelined: usize,
    /// A result's window before the client's first `Credit`.
    pub initial_window_bytes: u32,
    /// Rows per `RowBatch`.
    pub batch_rows: usize,
    /// Body codecs the server accepts, in no order (the client's wins).
    pub compression: Vec<Compression>,
    /// An idle connection (no frame, nothing in flight) closes after this.
    pub idle_timeout: Duration,
}

impl Limits {
    /// The `native.*` settings as they are now.
    #[must_use]
    pub fn from_settings(live: &LiveSettings, dc: &DcId) -> Self {
        let ctx = SettingCtx::process(dc);
        let mb = u32::try_from(live.get(&MAX_FRAME_MB, &ctx)).unwrap_or(16);
        let kb = u32::try_from(live.get(&INITIAL_WINDOW_KB, &ctx)).unwrap_or(1024);
        let compression = match live.get(&COMPRESSION, &ctx).as_ref() {
            "lz4" => vec![Compression::Lz4],
            "zstd" => vec![Compression::Zstd],
            "none" => Vec::new(),
            _ => vec![Compression::Lz4, Compression::Zstd],
        };
        Self {
            max_frame_bytes: mb.saturating_mul(1 << 20),
            max_channels: u16::try_from(live.get(&MAX_CHANNELS, &ctx)).unwrap_or(64),
            max_pipelined: usize::try_from(live.get(&MAX_PIPELINED, &ctx)).unwrap_or(128),
            initial_window_bytes: kb.saturating_mul(1 << 10),
            batch_rows: usize::try_from(live.get(&BATCH_ROWS, &ctx)).unwrap_or(500),
            compression,
            idle_timeout: Duration::from_secs(live.get(&IDLE_TIMEOUT_SECONDS, &ctx)),
        }
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_channels: 64,
            max_pipelined: 128,
            initial_window_bytes: 1 << 20,
            batch_rows: 500,
            compression: vec![Compression::Lz4, Compression::Zstd],
            idle_timeout: Duration::from_secs(28_800),
        }
    }
}

/// The native protocol's front end.
pub struct NativeFrontend {
    engine: Arc<SqlEngine>,
    auth: Arc<dyn NativeAuth>,
    limits: Limits,
    settings: Option<(LiveSettings, DcId)>,
    server_version: String,
    connections: AtomicU64,
}

impl std::fmt::Debug for NativeFrontend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeFrontend")
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl NativeFrontend {
    /// Statements run by `engine`'s executor and sessions; logins checked
    /// by `auth`.
    #[must_use]
    pub fn new(engine: Arc<SqlEngine>, auth: Arc<dyn NativeAuth>) -> Self {
        Self {
            engine,
            auth,
            limits: Limits::default(),
            settings: None,
            server_version: format!("SprigDB {}", env!("CARGO_PKG_VERSION")),
            connections: AtomicU64::new(0),
        }
    }

    /// The same front end with fixed `limits` (no settings).
    #[must_use]
    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self.settings = None;
        self
    }

    /// The same front end with its limits read from the `native.*`
    /// settings of `dc` as each connection opens.
    #[must_use]
    pub fn with_settings(mut self, live: LiveSettings, dc: DcId) -> Self {
        self.settings = Some((live, dc));
        self
    }

    /// The limits of a connection opening now.
    fn limits(&self) -> Limits {
        match &self.settings {
            Some((live, dc)) => Limits::from_settings(live, dc),
            None => self.limits.clone(),
        }
    }

    fn next_connection_id(&self) -> u64 {
        self.connections.fetch_add(1, Ordering::Relaxed) + 1
    }
}

#[async_trait]
impl Frontend for NativeFrontend {
    fn protocol(&self) -> Protocol {
        Protocol::Native
    }

    async fn serve(&self, conn: ClientConn, _ctx: Arc<GatewayContext>) -> Result<()> {
        conn::serve(self, conn).await
    }
}
