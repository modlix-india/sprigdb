//! DC failover and recovery: DC leases and self-fencing, the global
//! failover decision, promotion and epochs, and recovery after an outage.
//!
//! The pieces, by who runs them:
//!
//! - **every controller of a DC**: `sprig_meta::dclease::DcLease` keeps the
//!   DC lease; [`service`] serves `Permits.Renew`, `Peer.Ping` and
//!   `Observer.ObserveDc` from it ([`observe`] is the observer's half);
//! - **the global leader**: [`global::GlobalFailover`], the decision
//!   (records in [`record`], pure rules in [`decision`]) and
//!   [`promote`], the per-tenant promotion with its commit point;
//! - **the returning DC's leader**: [`recovery::ReturningDc`] fences moved
//!   tenants before the DC grants permits again; [`recovery`] also has the
//!   diverged-transaction report and the stepped return of traffic;
//! - **gateways, agents, workers**: `sprig_meta::permit::PermitHolder`
//!   and its watchdog, renewed through [`client::HttpPermitSource`].
//!
//! Settings are [`settings`]. (MariaDB cluster failover, its
//! `cluster_failover` loop and the Sprig 2PC relay fence went in P3 slice
//! 5c.)
//!
//! In the controller role ([`role`]): every controller keeps
//! the DC lease and serves the internal routes; the DC leader publishes
//! the observe targets and runs the return of its DC; the global leader
//! runs the decision. [`nodes`] is the MariaDB side (standby replication,
//! the copy fence, standby lags, the diverged report); [`manual`] is
//! `sprigctl tenant failover` and `sprigctl tenant standby`.

pub mod client;
pub mod decision;
pub mod global;
pub mod manual;
pub mod nodes;
pub mod observe;
pub mod promote;
pub mod record;
pub mod recovery;
pub mod role;
pub mod service;
pub mod settings;
pub mod two_tier;

pub use global::{GlobalFailover, ObserverClient};
pub use promote::{Guard, PromoteHooks, Promotion};
pub use record::{FailoverRecord, FailoverState, Verdict, VerdictKind};
pub use settings::FailoverSettings;
