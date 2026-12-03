//! `sprig-balancer`: placement, rebalancing, and split and merge scheduling.
//!
//! Layer: 2 operations.
//!
//! Placement and rebalancing:
//!
//! | Part | Module |
//! |---|---|
//! | The decision log | [`decisions`] |
//! | Load collection | [`load`] |
//! | Engine units over nodes: replica and home moves | [`nodes`] |
//! | Capacity, utilization and pressure | [`model`] |
//! | Constraints and `feasible()` | [`constraints`] |
//! | `place()` and the rebalance planner | [`plan`] |
//! | Scheduling, guardrails, Galera writer weights | [`schedule`], [`writers`] |
//! | Recommendations and `explain placement` | [`recommend`], [`explain`] |
//! | Fleet simulator | `sprig-testkit::fleet` |
//! | Schema caps and the creation rate limit | [`model`], [`constraints`], [`ratelimit`] |
//!
//! Automatic split, merge and move are in [`shards`]. A new tenant's engine unit
//! is placed on nodes by [`units`].
//!
//! The planner is pure and deterministic over a [`model::FleetView`]; the
//! controller builds the view from etcd, probes, storage scans and gateway
//! load reports, and the [`schedule::Scheduler`] turns plans into decisions
//! and jobs through a [`schedule::MoveExecutor`] (the mover's executor and
//! the shard jobs' scheduling went with sprig-mover in P3 slice 13).

pub mod constraints;
pub mod decisions;
pub mod explain;
pub mod judge;
pub mod load;
pub mod model;
pub mod nodes;
pub mod pins;
pub mod plan;
pub mod ratelimit;
pub mod recommend;
pub mod schedule;
pub mod settings;
pub mod shards;
pub mod thrash;
pub mod units;
pub mod writers;

pub use decisions::{DECISIONS_MODULE, DecisionLog, MemDecisionLog, NewDecision, Outcome};
pub use model::{ClusterView, FleetView, LoadVector, ShardKey, ShardView, Timestamp};
pub use plan::{PlacementPolicy, PlanReport, PlannedMove, Planner};
pub use schedule::{MoveExecutor, MoveOrder, MoveStatus, MoveTicket, Scheduler};
pub use settings::{BalancerMode, BalancerSettings};

#[cfg(test)]
pub(crate) mod testutil;
