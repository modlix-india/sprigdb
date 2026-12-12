//! `sprig-shard`: key normalization and hashing, collations, a tenant's
//! home DC, ID blocks and sharding pins.
//!
//! Layer: 2 operations.
//!
//! - [`key`], [`normalize`], [`collation`], [`hash`]: key specs and
//!   values, canonical bytes, collation weights computed in Rust, and
//!   `routing_hash` (`xxh3_64`); `tests/vectors.txt` pins the hash.
//! - [`colocate`]: joins across data models, the SQL part: the type map
//!   from SQL types to key classes, MySQL's comparison type for `a = b`,
//!   and `colocated` under SQL's or MongoDB's rules.
//! - [`home`]: a tenant's home DC in the directory.
//! - [`ids`]: ID blocks for `AUTO_INCREMENT`, from the catalog records.
//! - [`pins`]: sharding pins (`SPRIG PIN`): the pin types, the conflict
//!   rules (39410) and the split-group rule (39411).
//! - [`lookup::publish`]: the wait for every gateway to load a catalog
//!   version.
//!
//! The MariaDB parts (table groups, shard maps, lookup tables, foreign keys
//! across groups, reference copies, the whole-tenant map and the schema
//! names) are gone with the MariaDB data path (SE1710).

pub mod collation;
pub mod colocate;
pub mod hash;
pub mod home;
pub mod ids;
pub mod key;
pub mod lookup;
pub mod normalize;
pub mod pins;
pub mod residency;

pub use collation::{Charset, Collation, CollationId};
pub use hash::{hash_key, routing_hash};
pub use key::{
    DateTimeParts, DecimalRef, GroupKind, KeyClass, KeySpec, KeyValue, KeyValueOwned,
    MemberRouting, RoutingHash, pad_binary,
};
pub use normalize::{NormOutcome, Normalizer, StdNormalizer};
