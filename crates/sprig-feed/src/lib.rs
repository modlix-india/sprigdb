//! `sprig-feed`: the shapes of change events: events, their values,
//! transaction ids and resume tokens.
//!
//! Layer: 2 operations.
//!
//! - [`event`]: a committed change as consumers see it (logical database
//!   and table names and ids, never physical schema names);
//! - [`value`]: the column values events carry;
//! - [`gtid`]: transaction ids and positions;
//! - [`token`]: resume tokens.
//!
//! The storage engine's change streams (`sprig-streams`, the gateway's
//! `/changes`) build these events. (The MariaDB-era feed, which decoded
//! them from cluster binlogs with tails, merges, shared dumps and
//! subscriptions, went in P3 with the binlog reader.)

pub mod event;
pub mod gtid;
pub mod token;
pub mod value;

pub use event::{ChangeEvent, DdlKind, EventId, Image, Op, ShardRef};
pub use gtid::{Gtid, GtidPos};
pub use token::ResumeToken;
pub use value::{Date, DateTime, Time, Timestamp, Value};
