//! The DC lease and permits.
//!
//! - **every controller of a DC**: `sprig_meta::dclease::DcLease` keeps the
//!   DC lease; [`service`] serves `Permits.Renew` and `Peer.Ping` from it;
//!   [`role`] starts both and, on the DC leader, publishes the DC's
//!   controllers for the other DCs ([`observe`]);
//! - **gateways and workers**: `sprig_meta::permit::PermitHolder` and its
//!   watchdog, renewed through `sprig_meta::permit::http::HttpPermitSource`.
//!
//! Settings are [`settings`]. (MariaDB cluster failover went in P3 slice
//! 5c; the tenant DC failover with K3 in slice 13: the global decision and
//! its observers, promotions to standby DCs and their epochs, the returning
//! DC's fences and traffic steps, `sprigctl tenant failover|standby`.)

pub mod observe;
pub mod role;
pub mod service;
pub mod settings;
