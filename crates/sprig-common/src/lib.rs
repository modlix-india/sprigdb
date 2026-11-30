//! `sprig-common`: the foundations every SprigDB crate shares.
//!
//! Layer 1 (foundations).
//!
//! - [`error`]: [`SprigError`], [`Result`] and protocol rendering;
//! - [`ids`]: identifier newtypes;
//! - [`config`]: process configuration from `sprigdb.toml`;
//! - [`time`]: the [`time::Clock`] every component reads time through;
//! - [`telemetry`]: tracing setup, metrics and health endpoints;
//! - [`names`]: physical MariaDB schema, account and internal names;
//! - [`audit`]: the audit spool, shipper and sinks;
//! - [`https`]: the Admin API over TLS;
//! - [`incidents`]: the process's error counts for the administration
//!   agent's intake.
//!
//! Not here yet: `certwatch`.

pub mod audit;
pub mod config;
pub mod cpu;
pub mod error;
pub mod https;
pub mod ids;
pub mod incidents;
pub mod memgov;
pub mod memory;
pub mod names;
pub mod net;
pub mod outbound;
pub mod secret_file;
pub mod telemetry;
pub mod time;

use std::fmt;

pub use config::ProcessConfig;
pub use error::{ErrorKind, Result, SprigCode, SprigError};
pub use telemetry::Health;
pub use tokio_util::sync::CancellationToken;

/// A server role: one subcommand of the `sprigdb` binary (guide 5.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// `sprigdb gateway`: client listeners and sessions.
    Gateway,
    /// `sprigdb controller`: reconcilers and leader election.
    Controller,
    /// `sprigdb worker`: the job runtime.
    Worker,
    /// `sprigdb agent`: the node agent for VMs.
    Agent,
    /// `sprigdb operator`: the Kubernetes operator.
    Operator,
}

impl Role {
    /// Every role.
    pub const ALL: [Role; 5] = [
        Role::Gateway,
        Role::Controller,
        Role::Worker,
        Role::Agent,
        Role::Operator,
    ];

    /// The subcommand and log name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Role::Gateway => "gateway",
            Role::Controller => "controller",
            Role::Worker => "worker",
            Role::Agent => "agent",
            Role::Operator => "operator",
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What the `sprigdb` binary hands a role when it starts it.
#[derive(Debug, Clone)]
pub struct RoleContext {
    /// The process configuration.
    pub config: ProcessConfig,
    /// Readiness and liveness, served on the telemetry port.
    pub health: Health,
    /// Cancelled on SIGTERM or SIGINT: the role drains and returns.
    pub shutdown: CancellationToken,
}
