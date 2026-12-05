//! The physical side of the DDL path: statements on the tenant's cluster
//! ([`DdlExecutor`]) and what the reconciler reads there.
//!
//! An executor is bound to one tenant's cluster (the default placement
//! keeps every database of a tenant on the catalog's cluster). The gateway and the
//! controller pass the engine's executor, and unit tests
//! [`MemExecutor`](super::mem::MemExecutor).
//!
//! Errors tell the DDL path what happened:
//! - a server error ([`ErrorKind::Backend`](sprig_common::ErrorKind)) is
//!   definite: MariaDB 10.6+ DDL is atomic, so nothing changed;
//! - 39030 `ER_SPRIG_BACKEND_UNAVAILABLE` means the statement was never
//!   sent: nothing changed;
//! - anything else (39032 `ER_SPRIG_OUTCOME_UNKNOWN`, timeouts) leaves the
//!   outcome unknown, and the reconciler decides from the physical state.

use sprig_common::ids::{ClusterId, TenantId};
use sprig_common::names::{SchemaName, quote};
use sprig_common::{ErrorKind, Result, SprigCode, SprigError};

use crate::store::{DatabaseRow, ObjectKind};

/// What a physical statement does, so in-memory executors can model it and
/// logs can say it without parsing SQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// `CREATE DATABASE` of the statement's schema.
    CreateSchema,
    /// `ALTER DATABASE` of the statement's schema.
    AlterSchema,
    /// `DROP DATABASE` of the statement's schema.
    DropSchema,
    /// Creates (or replaces) an object in the schema.
    Create {
        /// Its kind.
        kind: ObjectKind,
        /// Its name.
        name: String,
    },
    /// Changes an object's definition (`ALTER`, `CREATE INDEX`, ...).
    Alter {
        /// Its kind.
        kind: ObjectKind,
        /// Its name.
        name: String,
    },
    /// Drops objects of one kind from the schema.
    Drop {
        /// Their kind.
        kind: ObjectKind,
        /// Their names.
        names: Vec<String>,
    },
    /// Renames tables, possibly across schemas: `(from schema, from name,
    /// to schema, to name)` in order.
    Rename {
        /// The moves.
        moves: Vec<(SchemaName, String, SchemaName, String)>,
    },
    /// Empties a table.
    Truncate {
        /// The table.
        name: String,
    },
    /// Re-creates an object from its own `SHOW CREATE` text, read on
    /// another shard (the undo of a replaced routine, view or event):
    /// `CREATE OR REPLACE` with the definer as written, which executors
    /// must not change.
    Restore {
        /// Its kind.
        kind: ObjectKind,
        /// Its name.
        name: String,
    },
}

impl Effect {
    /// Whether the statement acts on the schema itself (runs without a
    /// default database).
    #[must_use]
    pub fn on_schema(&self) -> bool {
        matches!(
            self,
            Effect::CreateSchema | Effect::AlterSchema | Effect::DropSchema
        )
    }
}

/// One statement for the tenant's cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalDdl {
    /// The schema the statement acts on, or runs in (its default
    /// database).
    pub schema: SchemaName,
    /// The SQL, with physical schema names.
    pub sql: String,
    /// What it does.
    pub effect: Effect,
}

/// A schema's defaults.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaInfo {
    /// Default character set.
    pub charset: String,
    /// Default collation.
    pub collation: String,
}

/// An object found in a physical schema.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PhysicalObject {
    /// Its kind.
    pub kind: ObjectKind,
    /// Its name.
    pub name: String,
    /// For a trigger, its table.
    pub parent: Option<String>,
}

/// Runs DDL on, and reads the physical state of, one tenant's cluster.
#[async_trait::async_trait]
pub trait DdlExecutor: Send + Sync {
    /// Runs one statement: with `stmt.schema` as the default database,
    /// unless it acts on the schema itself.
    ///
    /// # Errors
    /// See the module docs.
    async fn execute(&self, stmt: &PhysicalDdl) -> Result<()>;

    /// The schema's defaults, or `None` if it doesn't exist.
    ///
    /// # Errors
    /// 39030 if the cluster is unreachable.
    async fn schema(&self, schema: &SchemaName) -> Result<Option<SchemaInfo>>;

    /// `SHOW CREATE <kind>` text of an object, or `None` if it doesn't
    /// exist. Physical schema names in it are left as they are.
    ///
    /// # Errors
    /// 39030 if the cluster is unreachable.
    async fn show_create(
        &self,
        schema: &SchemaName,
        kind: ObjectKind,
        name: &str,
    ) -> Result<Option<String>>;

    /// Every table, view, sequence, routine, trigger and event in the
    /// schema, internal (`__sprig_`) objects included, sorted.
    ///
    /// # Errors
    /// 39030 if the cluster is unreachable.
    async fn objects(&self, schema: &SchemaName) -> Result<Vec<PhysicalObject>>;

    /// Every data schema of `tenant` on the cluster (`t<tenant>_d...`).
    ///
    /// # Errors
    /// 39030 if the cluster is unreachable.
    async fn tenant_schemas(&self, tenant: TenantId) -> Result<Vec<SchemaName>>;

    /// Whether a DDL statement is running in the schema right now (the
    /// reconciler skips such schemas).
    ///
    /// # Errors
    /// 39030 if the cluster is unreachable.
    async fn busy(&self, _schema: &SchemaName) -> Result<bool> {
        Ok(false)
    }

    /// The shard schemas a statement on `target` in database `db` changes.
    /// The default is the single-cluster placement: the database's default
    /// group, from `databases.options.shards`, all on this executor's
    /// cluster. Executors that know table groups (the gateway, from the
    /// shard maps) return a table's group shards, and every shard schema
    /// of the database for routines, events and views.
    ///
    /// # Errors
    /// The shard maps are unreadable.
    async fn shards(
        &self,
        tenant: TenantId,
        db: &DatabaseRow,
        _target: ShardTarget<'_>,
    ) -> Result<Vec<SchemaName>> {
        Ok(super::shard_schemas(tenant, db))
    }

    /// The cluster a shard schema lives on, when this executor routes by
    /// schema; recorded in multi-shard jobs so the reconciler reaches every
    /// shard.
    fn cluster_of(&self, _schema: &SchemaName) -> Option<ClusterId> {
        None
    }

    /// Waits while a split, merge or shard move holds one of `shards`, the
    /// shards a multi-shard job is about to change. The engine calls it after the job's intent
    /// row is written, so a split admitted later sees the job and waits;
    /// one admitted earlier is seen here. The default has no mover jobs to
    /// wait for.
    ///
    /// # Errors
    /// 39470 when the wait runs out; 39110 when a job already replaced one
    /// of `shards` (the caller's layout is stale: retry); store errors.
    async fn wait_for_shard_jobs(&self, _tenant: TenantId, _shards: &[SchemaName]) -> Result<()> {
        Ok(())
    }
}

/// What a statement acts on, for [`DdlExecutor::shards`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardTarget<'a> {
    /// A table (also a trigger's table, an index's table): its group's
    /// shards.
    Table(&'a str),
    /// Routines, events, views and sequences: every shard schema of the
    /// database.
    Database,
}

/// Whether an executor error left the statement's outcome unknown. A
/// statement the storage engine can't run (39960) is refused before it
/// changes anything: a known outcome, rolled back at once like a server's
/// error (SE1480; it was left to the reconciler, logged as unknown).
#[must_use]
pub fn outcome_unknown(e: &SprigError) -> bool {
    !matches!(
        e.kind,
        ErrorKind::Backend { .. } | ErrorKind::Standard { .. }
    ) && !matches!(
        e.code(),
        Some(SprigCode::BackendUnavailable | SprigCode::NotOnEngine)
    )
}

/// The SQL keyword of a kind in `SHOW CREATE` and `DROP`.
#[must_use]
pub fn kind_keyword(kind: ObjectKind) -> &'static str {
    match kind {
        ObjectKind::View => "VIEW",
        ObjectKind::Sequence => "SEQUENCE",
        ObjectKind::Procedure => "PROCEDURE",
        ObjectKind::Function => "FUNCTION",
        ObjectKind::Trigger => "TRIGGER",
        ObjectKind::Event => "EVENT",
        _ => "TABLE",
    }
}

/// `DROP <kind> IF EXISTS` of objects in a schema: what the reconciler runs
/// to roll a drop forward.
#[must_use]
pub fn drop_sql(schema: &SchemaName, kind: ObjectKind, names: &[String]) -> String {
    let s = quote(&schema.to_string());
    let list: Vec<String> = names.iter().map(|n| format!("{s}.{}", quote(n))).collect();
    match kind {
        // One name per statement for these.
        ObjectKind::Procedure | ObjectKind::Function | ObjectKind::Trigger | ObjectKind::Event => {
            format!(
                "DROP {} IF EXISTS {}",
                kind_keyword(kind),
                list.first().map_or("", String::as_str)
            )
        }
        _ => format!("DROP {} IF EXISTS {}", kind_keyword(kind), list.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SE1480: the engine's refusal is a known outcome; a lost backend
    /// isn't refused, and an internal error stays unknown.
    #[test]
    fn a_refusal_is_a_known_outcome() {
        let refused = SprigError::new(SprigCode::NotOnEngine, "functional key parts");
        assert!(!outcome_unknown(&refused));
        assert!(!outcome_unknown(&SprigError::standard(
            1072,
            *b"42000",
            "Key column 'x' doesn't exist in table"
        )));
        assert!(!outcome_unknown(&SprigError::new(
            SprigCode::BackendUnavailable,
            "down"
        )));
        assert!(outcome_unknown(&SprigError::new(
            SprigCode::Internal,
            "bug"
        )));
    }
}
