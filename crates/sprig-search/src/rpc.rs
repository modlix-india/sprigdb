//! A search's operations over one query, and their answers: what the
//! gateway's front ends ask of an index and read back.
//!
//! ```text
//! each op over the same query: top k, all (up to a window), every (all,
//! with every term a prefix or fuzzy term matches), count, facet
//! ```
//!
//! (The wire messages to the MariaDB-era copies, `QueryRequest`,
//! `QueryReply`, `Wait` and `WireError`, and `execute` over a Tantivy
//! index of copies went in P3 with those copies.)

use serde::{Deserialize, Serialize};

use crate::hits::{Bucket, Hit, Scoring};

/// One piece of work over the query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Op {
    /// The best `k` hits.
    Top {
        /// Hits.
        k: usize,
        /// Statistics.
        scoring: Scoring,
    },
    /// Every hit, 39827 past `max`.
    All {
        /// `search.max_window`.
        max: usize,
    },
    /// Every hit, 39827 past `max`, with each prefix and fuzzy term
    /// expanded to every term it matches (a bound caller's candidates).
    Every {
        /// `search.max_window`.
        max: usize,
    },
    /// The number of hits.
    Count,
    /// A facet's buckets.
    Facet {
        /// The field.
        path: String,
        /// Buckets.
        n: usize,
        /// Number boundaries.
        bounds: Option<Vec<f64>>,
    },
}

/// One op's answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Answer {
    /// Hits, best first.
    Hits(Vec<Hit>),
    /// A count.
    Count(u64),
    /// Facet buckets.
    Buckets(Vec<Bucket>),
}
