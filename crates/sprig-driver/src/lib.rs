//! The Rust driver for SprigDB's native protocol (port 54726): one
//! connection, many sessions, every model through SDSQL (SprigDB SQL).
//!
//! ```no_run
//! # async fn demo() -> sprig_driver::Result<()> {
//! use sprig_driver::{Config, Connection, Login, Value};
//!
//! let cfg = Config::new(
//!     "db.example.com",
//!     Login::Password { user: "acme.app".into(), password: "secret".into() },
//! );
//! let conn = Connection::connect(&cfg).await?;
//! let shop = conn.session(Some("shop")).await?;
//! let rows = shop
//!     .query_params("SELECT id, name FROM customers WHERE id = ?", &[Value::Int(42)])
//!     .await?;
//! for row in &rows.rows {
//!     println!("{row:?}");
//! }
//! // A second session runs beside the first, over the same connection.
//! let reports = conn.session(Some("shop")).await?;
//! let n = reports.query("SELECT COUNT(*) FROM orders").await?;
//! # let _ = n;
//! # Ok(())
//! # }
//! ```
//!
//! - **Connections** ([`Connection`]): TLS from the first byte with ALPN
//!   `sprig/1` (or plain TCP for a listener with TLS off), body
//!   compression (lz4 or zstd), and a login by password (SCRAM-SHA-256),
//!   token (`BEARER`) or client certificate (`EXTERNAL`).
//! - **Sessions** ([`Session`]): each is one server session (its own
//!   database, variables, transaction and prepared statements). Requests on
//!   one session answer in order and may be pipelined; sessions run side by
//!   side.
//! - **Results** ([`ResultSet`]) arrive in row batches. The driver widens
//!   each result's window (`Credit`) as it reads the rows, so a large result
//!   streams without filling either side's memory.
//! - **Pools** ([`Pool`]): sessions over a few connections, handed out
//!   with [`Pool::get`] and back when dropped. A session inside a
//!   transaction is closed rather than reused.
//! - **Clusters** ([`Cluster`], SE2495): seed addresses, the tenant's
//!   layout, and sessions as channels on a few sockets to the node that
//!   serves the tenant, with no hop between nodes; a session reopens on the
//!   new leader after a failure, and reader sessions read from copies.
//! - **Read your writes**: each result carries the session's token
//!   ([`ResultSet::ryw_token`]); [`Session::read_after`] on another session,
//!   on any connection, makes its reads see those writes.
//! - **Errors** ([`Error`]) carry the server's number, SQLSTATE and whether
//!   a retry may help. When the server ends the connection (a drain, the
//!   tenant moved to another node: 39000, 39502), requests fail with
//!   [`Error::Closed`] and its reason; connect again, through any node.

mod cluster;
mod config;
mod connection;
mod error;
mod halves;
mod pool;
mod session;
mod tls;

pub use cluster::{
    Cluster, ClusterLayout, ClusterOptions, ClusterSession, ClusterStatement, ReadFrom,
    SocketStatus,
};
pub use config::{Config, DEFAULT_LIVENESS_TIMEOUT, DEFAULT_PORT, Login, Tls};
pub use connection::{Connection, LoggedIn, ServerInfo};
pub use error::{Error, Result, ServerError};
pub use pool::{Pool, PoolConfig, PoolStatus, PooledSession};
pub use session::{Column, Limits, ResultSet, Session, Statement};
pub use sprig_proto_native::frame::Compression;
pub use sprig_proto_native::messages::{Layout, UnitLayout};
pub use sprig_proto_native::rows::{Date, DateTime, Decimal, Time, Value, WireType};
pub use tls::ALPN;
