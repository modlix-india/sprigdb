//! `sprig-vector`: vector search.
//!
//! Layer: 2 data layer.
//!
//! A translator onto the one execution layer, not an engine: every
//! statement runs through the caller's [`sprig_kv::SqlRunner`] (in the
//! gateway, the user's executor session), so names, privileges and the
//! router apply, and a sharded table's `ORDER BY distance LIMIT n` runs on
//! each shard and is merged by distance in the gateway.
//!
//! - [`index`]: standalone indexes (Vectors API): table, definition in the
//!   table comment, the HNSW graph on and off.
//! - [`items`]: upserts and deletes, dimension checks, `dotProduct`
//!   normalization, metadata stored as the document store stores documents.
//! - [`plan`]: the planner (exact, prefiltered exact, ANN, ANN
//!   with over-fetch).
//! - [`search`]: running a plan: the per-shard SQL, residual filters with
//!   MongoDB's semantics, re-queries, scores; automatic graphs.
//! - [`brute`]: exact distances in Rust, the reference of the tests and of
//!   recall validation.
//! - [`hnsw`]: the HNSW graph the engine keeps per unit and vector index.
//! - [`memory`]: what a graph holds, estimated before it exists (placement,
//!   the index budget).
//! - [`recall`]: a graph's recall for one query against an exact scan.
//! - [`quant`]: int8, binary and product quantisers (short codes a walk
//!   compares instead of full vectors).
//! - [`vamana`]: the Vamana graph (one level, few hops), built in parallel
//!   batches, part by part past the build memory.
//! - [`disk`]: an index in a file read through a page cache: the Vamana
//!   graph with full vectors on disk, codes in memory, a delta graph.
//! - [`memgov`]: index memory that follows the node's load.
//! - [`store`]: one index's graph in memory or in a file, behind one set
//!   of calls.

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::missing_errors_doc,
    clippy::many_single_char_names
)]

pub mod brute;
pub mod disk;
pub mod hnsw;
pub mod index;
pub mod items;
pub mod memgov;
pub mod memory;
pub mod plan;
pub mod quant;
pub mod recall;
pub mod search;
pub mod store;
pub mod vamana;

pub use index::{AnnMode, AnnState, IndexDef, Metric, Similarity};
pub use plan::{Plan, Settings};
pub use search::{Hit, SearchOutcome, SearchSpec};

use sprig_common::SprigError;
use sprig_kv::SqlError;

/// A backend error as SprigDB's (its number and message kept).
#[must_use]
pub fn backend(e: SqlError) -> SprigError {
    SprigError::standard(e.errno.unwrap_or(1105), *b"HY000", e.message)
}
