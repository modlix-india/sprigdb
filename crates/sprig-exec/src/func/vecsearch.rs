//! Nearest-neighbour searches the host serves for the planner's vector
//! path: `ORDER BY VEC_DISTANCE_EUCLIDEAN(c, q) LIMIT k` (or `_COSINE`)
//! reads the rows a vector index finds nearest `q` instead of every row,
//! and the statement's own sort ranks them by their exact distance.

use sprig_engine::row::Value;

use crate::error::SqlError;

/// The distance a search ranks by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VecMetric {
    /// `VEC_DISTANCE_EUCLIDEAN`.
    Euclidean,
    /// `VEC_DISTANCE_COSINE`.
    Cosine,
}

impl VecMetric {
    /// The metric of a distance function's name (upper case).
    #[must_use]
    pub fn of_function(name: &str) -> Option<Self> {
        match name {
            "VEC_DISTANCE_EUCLIDEAN" => Some(Self::Euclidean),
            "VEC_DISTANCE_COSINE" => Some(Self::Cosine),
            _ => None,
        }
    }
}

/// What one search names: the table's column and the distance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VecSpec {
    /// The table's database.
    pub schema: String,
    /// The table.
    pub table: String,
    /// The vector column.
    pub column: String,
    /// The distance.
    pub metric: VecMetric,
}

/// The rows a search found.
#[derive(Debug, Clone)]
pub struct VecHits {
    /// The index's name (for `EXPLAIN`).
    pub index: String,
    /// The rows' primary keys, nearest first.
    pub keys: Vec<Vec<Value>>,
    /// The index may hold more rows than were asked for.
    pub more: bool,
}

/// The host's vector indexes.
pub trait VectorIndexes: Send + Sync + std::fmt::Debug {
    /// Up to `want` rows nearest `q` by `spec`, through an index whose
    /// walk keeps `ef` candidates; `None` when no index can answer (none,
    /// still building, failed): the planner then reads every row.
    ///
    /// # Errors
    /// The index failed, or didn't catch up with the latest commits.
    fn nearest(
        &self,
        spec: &VecSpec,
        q: &[f32],
        want: usize,
        ef: usize,
    ) -> Result<Option<VecHits>, SqlError>;
}
