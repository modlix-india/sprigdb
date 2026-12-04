//! A search's answers: hits, how they were scored, and facet buckets.
//!
//! The storage engine's apply-time full-text indexes ([`crate::eval`],
//! [`crate::ftindex`]) answer every search; these are the shapes the
//! gateway's front ends read.

use crate::schema::Key;

/// How scores are computed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Scoring {
    /// Statistics of the whole index (`search.scoring = global`).
    Global,
    /// Statistics of the part of the index that holds the hit (`local`).
    Local,
    /// Statistics of the documents the query matches, and of no other: a
    /// caller that row-level security binds searches within the hits it
    /// may see, so its scores depend on nothing it can't read.
    Matched,
    /// No statistics of the index: every term weighs the same. A bound
    /// caller's search that matches more than the gateway rechecks.
    Plain,
}

/// One hit.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Hit {
    /// BM25 score.
    pub score: f32,
    /// The partition.
    pub part: u32,
    /// The key.
    pub key: Key,
}

/// One facet bucket.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Bucket {
    /// The value (keyword) or the lower boundary (numbers).
    pub value: serde_json::Value,
    /// Matching documents.
    pub count: u64,
}
