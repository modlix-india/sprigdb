//! `sprig-search`: full-text search on the storage engine's apply-time
//! indexes (Tantivy files per index and unit).
//!
//! Layer: 2 data layer.
//!
//! - [`def`], index definitions (SQL, Atlas, MongoDB `text`);
//! - [`ddl`], `CREATE`, `ALTER`, `DROP` and `SHOW SEARCH INDEX`, search
//!   analyzers, and MySQL `FULLTEXT` DDL;
//! - [`analyze`], analyzers;
//! - [`schema`], Tantivy schemas and keys;
//! - [`query`], the query AST and its parsers;
//! - [`hits`], hits, scoring and facet buckets;
//! - [`highlight`], highlights from fetched text;
//! - [`eval`], a search query over an index of `InnoDB`'s kind (the
//!   storage engine's apply-time full-text indexes): candidates, checks;
//! - [`ftindex`], the files of one apply-time full-text index (a `FULLTEXT`
//!   key of an engine table on one unit);
//! - [`innodb`], SQL `MATCH ... AGAINST` as `InnoDB` serves it (word rules,
//!   both query languages, relevance);
//! - [`sqlscan`], `MATCH ... AGAINST` and `sprig_search()` in SQL text;
//! - [`rpc`], a search's operations and their answers;
//! - [`settings`], the `search.*` keys;
//! - [`ft`], [`ft_query`], [`ft_agg`]: Redis `FT.*` arguments, the
//!   Redis Search query language and `FT.AGGREGATE`'s pipeline.
//!
//! The library holds no connections of its own. (The MariaDB-era copies
//! kept current from the binlog feed, `copy` and `placement`, went in P3
//! with the gateway's copy host: search indexes are the storage engine's
//! apply-time full-text indexes. The Tantivy indexes those copies held,
//! `partition`, `build`, `search` and `rpc::execute`, went after them.)

// Single-letter names follow Lucene and MySQL notation (q, t, f, d);
// the parsers are long tables.
#![allow(clippy::many_single_char_names, clippy::too_many_lines)]

pub mod analyze;
pub mod ddl;
pub mod def;
pub mod eval;
pub mod ft;
pub mod ft_agg;
pub mod ft_query;
pub mod ftindex;
pub mod highlight;
pub mod hits;
pub mod innodb;
pub mod mongo_score;
pub mod query;
pub mod rpc;
pub mod schema;
pub mod sealdir;
pub mod settings;
pub mod sqlscan;

pub use def::{FieldDef, FieldKind, Flavor, IndexDef, Model, Source};
pub use hits::{Bucket, Hit, Scoring};
pub use query::SearchQuery;
pub use schema::{IndexSchema, Key, KeyPart, Val};
