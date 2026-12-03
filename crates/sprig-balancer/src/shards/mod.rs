//! Automatic split, merge and move: when a group's shards
//! split or merge and where the split points go. (Which proposals became
//! mover jobs went with sprig-mover in P3 slice 13.)
//!
//! | Part | Module |
//! |---|---|
//! | Shard sizes; gateway write sketches | [`stats`], [`sketch`] |
//! | Size histograms by index dives, refinement, heavy hashes | [`stats`] |
//! | `choose_split` with hot-key isolation | [`split`] |
//! | Triggers, sustain windows, cooldowns | [`triggers`] |
//! | Merge rules | [`triggers`] |
//!
//! The controller's sharding loop (`sprig-controller::sharding`) gathers
//! the inputs, runs these, submits jobs to the mover and records each
//! decision in the tenant's decision log.

// Short names (a, b, c, h, p, s) read best in the split arithmetic.
#![allow(
    clippy::many_single_char_names,
    clippy::similar_names,
    clippy::too_many_lines
)]

pub mod settings;
pub mod sketch;
pub mod split;
pub mod stats;
pub mod triggers;

pub use settings::{ShardingMode, ShardingSettings};
pub use sketch::{HashRange, SketchCollector, WriteSketch, WriteSketches};
pub use split::{Bucket, HashHistogram, NoSplit, SplitPlan, Weight, choose_split};
pub use triggers::{GroupStat, Proposal, Reason, ShardJob, ShardStat, evaluate};
