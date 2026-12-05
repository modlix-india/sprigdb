//! The catalog's four tables' rows: databases, objects, settings and
//! schema versions, as typed values. They are kept as the engine's catalog
//! records by [`rec::CoreRecords`] (SE1720: the MariaDB `Store` over the
//! catalog schema is gone), and the same calls serve versioned changes
//! ([`crate::version`]), unversioned commits of transient states
//! ("Intermediate states (`creating`) commit without a version") and
//! cache loads.
//!
//! Conventions the store keeps:
//! - **Ids are never reused.** `CoreRecords::next_ids` hands out ids from
//!   the internal counters `sprig.next_*_id` atomically.
//! - **Tombstones.** A drop sets `state = 'dropped'`, which frees the name
//!   (`live_name` becomes NULL). A setting reset that leaves a row empty
//!   keeps it as an empty row with the change's version, so incremental
//!   loads see the reset; `CoreRecords::purge` removes tombstones, their
//!   settings rows and empty rows, and raises `sprig.purged_version` so
//!   caches older than it reload in full.
//! - **Versions.** Every write takes the version it records
//!   (`changed_version`, or `version` for settings): the change's version
//!   inside [`change`](crate::version::Versioner::change), or the current
//!   committed version for an unversioned commit (`CoreRecords::versions`).
//! - Nothing here checks privileges, bounds or `sprig.` keys: those are
//!   the callers' (the setting writer and the privilege checks).

use std::fmt;
use std::time::SystemTime;

use serde_json::Value as Json;
use sprig_common::ids::{DbId, GroupId, JobId, ObjectId, TenantId, UserId};
use sprig_common::{Result, SprigError};
use sprig_settings::{Bounds, Entry};

use crate::version::VersionKind;

pub mod rec;

macro_rules! sql_enum {
    ($(#[$doc:meta])* $name:ident { $($(#[$vdoc:meta])* $variant:ident = $text:literal,)* }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub enum $name { $($(#[$vdoc])* $variant,)* }

        impl $name {
            /// Every value, in the column's order.
            pub const ALL: &'static [$name] = &[$($name::$variant),*];

            /// The column's text.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self { $($name::$variant => $text,)* }
            }

            /// Parses the column's text.
            ///
            /// # Errors
            /// `Internal` for a value this build doesn't know.
            pub fn parse(s: &str) -> Result<Self> {
                match s {
                    $($text => Ok($name::$variant),)*
                    other => Err(SprigError::internal(format!(
                        concat!("unknown ", stringify!($name), " {:?}"), other
                    ))),
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }
    };
}

sql_enum! {
    /// `databases.state`.
    DbState {
        /// Inserted, not yet created on the shards.
        Creating = "creating",
        /// In use.
        Active = "active",
        /// Being dropped.
        Dropping = "dropping",
        /// A tombstone: the name is free, the id is not.
        Dropped = "dropped",
    }
}

sql_enum! {
    /// `objects.state`.
    ObjectState {
        /// Inserted, DDL not yet applied.
        Creating = "creating",
        /// In use.
        Active = "active",
        /// An `ALTER` is being applied.
        Altering = "altering",
        /// Being dropped.
        Dropping = "dropping",
        /// A tombstone.
        Dropped = "dropped",
    }
}

sql_enum! {
    /// `objects.namespace`: names are unique per database and namespace.
    Namespace {
        /// Tables, views, sequences, collections, key-value namespaces.
        Relation = "relation",
        /// Stored procedures.
        Procedure = "procedure",
        /// SQL and logic functions (`SELECT f(x)` binds either).
        Function = "function",
        /// Triggers.
        Trigger = "trigger",
        /// Events.
        Event = "event",
        /// Types.
        Type = "type",
        /// Search indexes.
        SearchIndex = "search_index",
        /// Logic validations, triggers after commit and schedules.
        Logic = "logic",
        /// Property graphs.
        Graph = "graph",
    }
}

sql_enum! {
    /// `objects.kind`.
    ObjectKind {
        /// A table.
        Table = "table",
        /// A view.
        View = "view",
        /// A sequence.
        Sequence = "sequence",
        /// A document collection.
        Collection = "collection",
        /// A key-value namespace, Redis databases included.
        KvNamespace = "kv_namespace",
        /// A stored procedure.
        Procedure = "procedure",
        /// A SQL function.
        Function = "function",
        /// A trigger.
        Trigger = "trigger",
        /// An event.
        Event = "event",
        /// A type.
        Type = "type",
        /// A search index.
        SearchIndex = "search_index",
        /// A logic function.
        LogicFunction = "logic_function",
        /// A logic validation.
        LogicValidation = "logic_validation",
        /// A logic trigger after commit.
        LogicTrigger = "logic_trigger",
        /// A logic schedule.
        LogicSchedule = "logic_schedule",
        /// A property graph.
        Graph = "graph",
    }
}

impl ObjectKind {
    /// The namespace objects of this kind live in.
    #[must_use]
    pub const fn namespace(self) -> Namespace {
        match self {
            ObjectKind::Table
            | ObjectKind::View
            | ObjectKind::Sequence
            | ObjectKind::Collection
            | ObjectKind::KvNamespace => Namespace::Relation,
            ObjectKind::Procedure => Namespace::Procedure,
            ObjectKind::Function | ObjectKind::LogicFunction => Namespace::Function,
            ObjectKind::Trigger => Namespace::Trigger,
            ObjectKind::Event => Namespace::Event,
            ObjectKind::Type => Namespace::Type,
            ObjectKind::SearchIndex => Namespace::SearchIndex,
            ObjectKind::LogicValidation | ObjectKind::LogicTrigger | ObjectKind::LogicSchedule => {
                Namespace::Logic
            }
            ObjectKind::Graph => Namespace::Graph,
        }
    }
}

/// `objects.flags`, a `SET`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ObjectFlags(u8);

impl ObjectFlags {
    /// The invisible primary key was added.
    pub const GIPK_ADDED: ObjectFlags = ObjectFlags(1);
    /// A system-versioned table.
    pub const SYSTEM_VERSIONED: ObjectFlags = ObjectFlags(2);
    /// Inheritable by descendants.
    pub const INHERITABLE: ObjectFlags = ObjectFlags(4);
    /// A Redis database (`kv_namespace`).
    pub const REDIS: ObjectFlags = ObjectFlags(8);
    /// Row-level security on.
    pub const RLS: ObjectFlags = ObjectFlags(16);

    const NAMES: [(ObjectFlags, &'static str); 5] = [
        (Self::GIPK_ADDED, "gipk_added"),
        (Self::SYSTEM_VERSIONED, "system_versioned"),
        (Self::INHERITABLE, "inheritable"),
        (Self::REDIS, "redis"),
        (Self::RLS, "rls"),
    ];

    /// No flags.
    #[must_use]
    pub const fn empty() -> Self {
        Self(0)
    }

    /// Whether every flag of `other` is set.
    #[must_use]
    pub const fn contains(self, other: ObjectFlags) -> bool {
        self.0 & other.0 == other.0
    }

    /// The column's text: names joined by commas.
    #[must_use]
    pub fn to_sql(self) -> String {
        Self::NAMES
            .iter()
            .filter(|(f, _)| self.contains(*f))
            .map(|(_, n)| *n)
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Parses the column's text.
    ///
    /// # Errors
    /// `Internal` for a flag this build doesn't know.
    pub fn parse(s: &str) -> Result<Self> {
        let mut out = Self(0);
        for part in s.split(',').filter(|p| !p.is_empty()) {
            let (f, _) = Self::NAMES
                .iter()
                .find(|(_, n)| *n == part)
                .ok_or_else(|| SprigError::internal(format!("unknown object flag {part:?}")))?;
            out = out | *f;
        }
        Ok(out)
    }
}

impl std::ops::BitOr for ObjectFlags {
    type Output = ObjectFlags;
    fn bitor(self, rhs: ObjectFlags) -> ObjectFlags {
        ObjectFlags(self.0 | rhs.0)
    }
}

/// The scope of a `settings` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SettingScope {
    /// The tenant (`scope_id` 0); also holds the internal `sprig.` keys.
    Tenant,
    /// A database.
    Database(DbId),
    /// An object.
    Object(ObjectId),
    /// A read-only copy of an ancestor's tenant-scope row.
    Ancestor(TenantId),
}

impl SettingScope {
    /// `scope_kind` and `scope_id`.
    #[must_use]
    pub fn to_sql(self) -> (&'static str, u64) {
        match self {
            SettingScope::Tenant => ("tenant", 0),
            SettingScope::Database(d) => ("database", u64::from(d.0)),
            SettingScope::Object(o) => ("object", o.0),
            SettingScope::Ancestor(t) => ("ancestor", t.0),
        }
    }

    /// Parses `scope_kind` and `scope_id`.
    ///
    /// # Errors
    /// `Internal` for an unknown kind or an id out of range.
    pub fn parse(kind: &str, id: u64) -> Result<Self> {
        Ok(match kind {
            "tenant" => SettingScope::Tenant,
            "database" => SettingScope::Database(DbId(u32::try_from(id).map_err(|_| {
                SprigError::internal(format!("database scope id {id} out of range"))
            })?)),
            "object" => SettingScope::Object(ObjectId(id)),
            "ancestor" => SettingScope::Ancestor(TenantId(id)),
            other => {
                return Err(SprigError::internal(format!(
                    "unknown setting scope {other:?}"
                )));
            }
        })
    }
}

/// An id counter in the internal keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Counter {
    /// `sprig.next_db_id`.
    Database,
    /// `sprig.next_object_id`.
    Object,
    /// `sprig.next_<name>_id`, for other modules (`user`, `role`, ...).
    /// The module inserts its row in its first migration.
    Other(&'static str),
}

impl Counter {
    /// The internal key.
    #[must_use]
    pub fn key(self) -> String {
        match self {
            Counter::Database => "sprig.next_db_id".to_owned(),
            Counter::Object => "sprig.next_object_id".to_owned(),
            Counter::Other(name) => format!("sprig.next_{name}_id"),
        }
    }
}

/// A `databases` row.
#[derive(Debug, Clone, PartialEq)]
pub struct DatabaseRow {
    /// The id; never reused.
    pub db_id: DbId,
    /// The name as the client spelled it.
    pub name: String,
    /// The lookup form (lower case if `lower_case_table_names = 1`).
    pub name_key: String,
    /// Default character set.
    pub default_charset: String,
    /// Default collation.
    pub default_collation: String,
    /// Table group new tables join by default.
    pub default_group_id: GroupId,
    /// Lifecycle state.
    pub state: DbState,
    /// Options, a JSON object.
    pub options: Json,
    /// Creation time (UTC).
    pub created_at: SystemTime,
    /// The creating user.
    pub created_by: Option<UserId>,
    /// Catalog version of the last change.
    pub changed_version: u64,
}

/// An `objects` row.
#[derive(Debug, Clone, PartialEq)]
pub struct ObjectRow {
    /// The id; never reused.
    pub object_id: ObjectId,
    /// The owning database.
    pub db_id: DbId,
    /// The namespace; must equal `kind.namespace()`.
    pub namespace: Namespace,
    /// The name as the client spelled it.
    pub name: String,
    /// The lookup form.
    pub name_key: String,
    /// What the object is.
    pub kind: ObjectKind,
    /// For a trigger or search index, the object it belongs to.
    pub parent_id: Option<ObjectId>,
    /// Lifecycle state.
    pub state: ObjectState,
    /// The current `schema_versions.version`.
    pub schema_version: u64,
    /// Flags.
    pub flags: ObjectFlags,
    /// The DDL job working on the object.
    pub pending_job_id: Option<JobId>,
    /// Creation time (UTC).
    pub created_at: SystemTime,
    /// Catalog version of the last change.
    pub changed_version: u64,
}

/// A `settings` row.
#[derive(Debug, Clone, PartialEq)]
pub struct SettingRow {
    /// The scope.
    pub scope: SettingScope,
    /// Dotted `snake_case` key.
    pub key: String,
    /// The value; `None` when the row only sets bounds. Internal keys hold
    /// any JSON; registry keys hold a scalar.
    pub value: Option<Json>,
    /// Bounds on narrower scopes.
    pub bounds: Option<Bounds>,
    /// `user:7`, `op:<subject>` or `system`; at most 288 characters.
    pub set_by: String,
    /// When (UTC).
    pub set_at: SystemTime,
    /// Catalog version of the last change.
    pub version: u64,
}

impl SettingRow {
    /// An internal (`sprig.`) key.
    #[must_use]
    pub fn is_internal(&self) -> bool {
        self.key.starts_with("sprig.")
    }

    /// A tombstone left by a reset: no value and no bounds.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.value.is_none() && self.bounds.is_none()
    }

    /// The row as resolution reads it.
    ///
    /// # Errors
    /// `Internal` if the value is not a setting scalar.
    pub fn entry(&self) -> Result<Entry> {
        let value = self
            .value
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| {
                SprigError::internal(format!("setting {}: not a scalar value: {e}", self.key))
            })?;
        Ok(Entry {
            value,
            bounds: self.bounds.clone(),
        })
    }
}

/// A `schema_versions` row.
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaVersionRow {
    /// The object.
    pub object_id: ObjectId,
    /// Its schema version.
    pub version: u64,
    /// The statement as accepted, with logical names.
    pub ddl: String,
    /// `SHOW CREATE` after apply, without automatic indexes.
    pub create_sql: Option<String>,
    /// SHA-256 of `create_sql`.
    pub create_sql_hash: Option<[u8; 32]>,
    /// The DDL job.
    pub ddl_job_id: Option<JobId>,
    /// The user who ran it.
    pub applied_by: Option<UserId>,
    /// When (UTC).
    pub applied_at: SystemTime,
    /// Catalog version of the change.
    pub changed_version: u64,
}

/// The internal versions of a catalog.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Versions {
    /// `sprig.catalog_version`.
    pub catalog: u64,
    /// `sprig.auth_version`.
    pub auth: u64,
    /// `sprig.purged_version`: incremental loads from older versions must
    /// reload in full.
    pub purged: u64,
}

impl Versions {
    /// The version of `kind`.
    #[must_use]
    pub fn get(&self, kind: VersionKind) -> u64 {
        match kind {
            VersionKind::Catalog => self.catalog,
            VersionKind::Auth => self.auth,
        }
    }
}

/// Rows read in one consistent snapshot, for the cache loader.
#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    /// The versions in the snapshot.
    pub versions: Versions,
    /// `Some(v)`: only rows changed after `v` (an incremental load).
    /// `None`: every row (a full load), also when the caller asked for an
    /// incremental load from before `sprig.purged_version`.
    pub since: Option<u64>,
    /// `databases` rows.
    pub databases: Vec<DatabaseRow>,
    /// `objects` rows.
    pub objects: Vec<ObjectRow>,
    /// `settings` rows, internal keys included.
    pub settings: Vec<SettingRow>,
}

/// What a tombstone purge removed (`CoreRecords::purge`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PurgeReport {
    /// Dropped databases removed.
    pub databases: u64,
    /// Dropped objects removed.
    pub objects: u64,
    /// Settings rows removed: empty rows and rows of removed scopes.
    pub settings: u64,
    /// `schema_versions` rows of removed objects.
    pub schema_versions: u64,
}

/// Refuses an object row whose kind lives in another namespace.
fn check_namespace(r: &ObjectRow) -> Result<()> {
    if r.kind.namespace() == r.namespace {
        Ok(())
    } else {
        Err(SprigError::internal(format!(
            "object kind {} lives in namespace {}, not {}",
            r.kind,
            r.kind.namespace(),
            r.namespace
        )))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn enums_round_trip() {
        for s in DbState::ALL {
            assert_eq!(DbState::parse(s.as_str()).unwrap(), *s);
        }
        for s in ObjectState::ALL {
            assert_eq!(ObjectState::parse(s.as_str()).unwrap(), *s);
        }
        for n in Namespace::ALL {
            assert_eq!(Namespace::parse(n.as_str()).unwrap(), *n);
        }
        for k in ObjectKind::ALL {
            assert_eq!(ObjectKind::parse(k.as_str()).unwrap(), *k);
        }
        assert!(ObjectKind::parse("index").is_err());
        assert_eq!(ObjectKind::LogicFunction.namespace(), Namespace::Function);
        assert_eq!(ObjectKind::LogicSchedule.namespace(), Namespace::Logic);
        assert_eq!(ObjectKind::KvNamespace.namespace(), Namespace::Relation);
    }

    #[test]
    fn flags_round_trip() {
        let f = ObjectFlags::REDIS | ObjectFlags::GIPK_ADDED;
        assert_eq!(f.to_sql(), "gipk_added,redis");
        assert_eq!(ObjectFlags::parse("gipk_added,redis").unwrap(), f);
        assert_eq!(ObjectFlags::parse("").unwrap(), ObjectFlags::empty());
        assert!(f.contains(ObjectFlags::REDIS));
        assert!(!f.contains(ObjectFlags::RLS));
        assert!(ObjectFlags::parse("sharded").is_err());
    }

    #[test]
    fn scopes_round_trip() {
        for s in [
            SettingScope::Tenant,
            SettingScope::Database(DbId(3)),
            SettingScope::Object(ObjectId(u64::MAX)),
            SettingScope::Ancestor(TenantId(7)),
        ] {
            let (k, id) = s.to_sql();
            assert_eq!(SettingScope::parse(k, id).unwrap(), s);
        }
        assert!(SettingScope::parse("database", u64::MAX).is_err());
        assert!(SettingScope::parse("cluster", 1).is_err());
        assert_eq!(Counter::Other("user").key(), "sprig.next_user_id");
    }

    #[test]
    fn setting_entries_need_scalars() {
        let mut r = SettingRow {
            scope: SettingScope::Tenant,
            key: "auto_index.max_per_table".to_owned(),
            value: Some(serde_json::json!(6)),
            bounds: Some(Bounds::max(5.0)),
            set_by: "user:7".to_owned(),
            set_at: SystemTime::UNIX_EPOCH,
            version: 3,
        };
        let e = r.entry().unwrap();
        assert_eq!(e.value, Some(sprig_settings::Value::Int(6)));
        assert_eq!(e.bounds.unwrap().max, Some(5.0));
        r.value = Some(serde_json::json!({"a": 1}));
        assert!(r.entry().is_err());
        r.value = None;
        r.bounds = None;
        assert!(r.is_empty());
        assert!(!r.is_internal());
    }
}
