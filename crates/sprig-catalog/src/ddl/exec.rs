//! The physical side of the DDL path: statements on the tenant's cluster
//! ([`DdlExecutor`]) and what the reconciler reads there.
//!
//! An executor is bound to one tenant's cluster (the default placement
//! keeps every database of a tenant on the catalog's cluster). The gateway passes one that runs
//! on the session's backend account; the controller and tests use
//! [`MariaExecutor`] over a pool, and unit tests [`MemExecutor`](super::mem::MemExecutor).
//!
//! Errors tell the DDL path what happened:
//! - a server error ([`ErrorKind::Backend`](sprig_common::ErrorKind)) is
//!   definite: MariaDB 10.6+ DDL is atomic, so nothing changed;
//! - 39030 `ER_SPRIG_BACKEND_UNAVAILABLE` means the statement was never
//!   sent: nothing changed;
//! - anything else (39032 `ER_SPRIG_OUTCOME_UNKNOWN`, timeouts) leaves the
//!   outcome unknown, and the reconciler decides from the physical state.

use std::time::Duration;

use mysql_async::prelude::Queryable;
use mysql_async::{Pool, Row};
use sprig_common::ids::{ClusterId, TenantId};
use sprig_common::names::{SchemaName, quote};
use sprig_common::{ErrorKind, Result, SprigCode, SprigError};

use crate::pool_wait::Bounded as _;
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

/// A [`DdlExecutor`] that sends each statement to the cluster of its
/// schema: a [`MariaExecutor`] per shard schema, and a default one (the
/// catalog's cluster) for every other schema. The controller's reconciler
/// and the live tests use it for multi-shard jobs; the gateway has its own
/// (it adds stored programs' definers).
#[derive(Debug, Clone)]
pub struct RoutedExecutor {
    default: MariaExecutor,
    routes: std::collections::BTreeMap<SchemaName, (ClusterId, MariaExecutor)>,
    /// What [`DdlExecutor::shards`] answers, per table (lowercase); `None`
    /// key for routines and other database-wide objects.
    layout: std::collections::BTreeMap<Option<String>, Vec<SchemaName>>,
}

impl RoutedExecutor {
    /// Every schema on `default`.
    #[must_use]
    pub fn new(default: MariaExecutor) -> Self {
        Self {
            default,
            routes: std::collections::BTreeMap::new(),
            layout: std::collections::BTreeMap::new(),
        }
    }

    /// `schema` lives on `cluster`, reached through `exec`.
    #[must_use]
    pub fn route(mut self, schema: SchemaName, cluster: ClusterId, exec: MariaExecutor) -> Self {
        self.routes.insert(schema, (cluster, exec));
        self
    }

    /// Statements on `table` (`None`: database-wide objects) go to these
    /// shard schemas.
    #[must_use]
    pub fn layout(mut self, table: Option<&str>, shards: Vec<SchemaName>) -> Self {
        self.layout
            .insert(table.map(str::to_ascii_lowercase), shards);
        self
    }

    fn on(&self, schema: &SchemaName) -> &MariaExecutor {
        self.routes.get(schema).map_or(&self.default, |(_, e)| e)
    }
}

#[async_trait::async_trait]
impl DdlExecutor for RoutedExecutor {
    async fn execute(&self, stmt: &PhysicalDdl) -> Result<()> {
        self.on(&stmt.schema).execute(stmt).await
    }

    async fn schema(&self, schema: &SchemaName) -> Result<Option<SchemaInfo>> {
        self.on(schema).schema(schema).await
    }

    async fn show_create(
        &self,
        schema: &SchemaName,
        kind: ObjectKind,
        name: &str,
    ) -> Result<Option<String>> {
        self.on(schema).show_create(schema, kind, name).await
    }

    async fn objects(&self, schema: &SchemaName) -> Result<Vec<PhysicalObject>> {
        self.on(schema).objects(schema).await
    }

    async fn tenant_schemas(&self, tenant: TenantId) -> Result<Vec<SchemaName>> {
        let mut all = self.default.tenant_schemas(tenant).await?;
        for s in self.routes.keys() {
            if s.tenant() == tenant && !all.contains(s) {
                all.push(*s);
            }
        }
        all.sort();
        Ok(all)
    }

    async fn busy(&self, schema: &SchemaName) -> Result<bool> {
        self.on(schema).busy(schema).await
    }

    async fn shards(
        &self,
        tenant: TenantId,
        db: &DatabaseRow,
        target: ShardTarget<'_>,
    ) -> Result<Vec<SchemaName>> {
        let key = match target {
            ShardTarget::Table(t) => Some(t.to_ascii_lowercase()),
            ShardTarget::Database => None,
        };
        let mine = |v: &Vec<SchemaName>| v.iter().all(|s| s.db() == Some(db.db_id));
        match self.layout.get(&key).filter(|v| mine(v)) {
            Some(v) => Ok(v.clone()),
            None => Ok(super::shard_schemas(tenant, db)),
        }
    }

    fn cluster_of(&self, schema: &SchemaName) -> Option<ClusterId> {
        self.routes.get(schema).map(|(c, _)| c.clone())
    }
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

/// [`DdlExecutor`] over a `mysql_async` pool to the tenant's cluster.
#[derive(Debug, Clone)]
pub struct MariaExecutor {
    pool: Pool,
    ddl_timeout: Duration,
    read_timeout: Duration,
}

impl MariaExecutor {
    /// Default deadline of one DDL statement.
    pub const DDL_TIMEOUT: Duration = Duration::from_secs(600);
    /// Default deadline of one metadata read.
    pub const READ_TIMEOUT: Duration = Duration::from_secs(10);

    /// Runs on `pool`.
    #[must_use]
    pub fn new(pool: Pool) -> Self {
        Self {
            pool,
            ddl_timeout: Self::DDL_TIMEOUT,
            read_timeout: Self::READ_TIMEOUT,
        }
    }

    /// The same executor with other deadlines.
    #[must_use]
    pub fn with_timeouts(mut self, ddl: Duration, read: Duration) -> Self {
        self.ddl_timeout = ddl;
        self.read_timeout = read;
        self
    }

    async fn conn(&self) -> Result<mysql_async::Conn> {
        match tokio::time::timeout(self.read_timeout, self.pool.get_conn_bounded()).await {
            Ok(Ok(c)) => Ok(c),
            Ok(Err(e)) => Err(unavailable("cluster unreachable").with_source(e)),
            Err(_) => Err(unavailable("cluster connection timed out")),
        }
    }

    async fn read<T, F>(&self, what: &'static str, f: F) -> Result<T>
    where
        F: AsyncFnOnce(&mut mysql_async::Conn) -> std::result::Result<T, mysql_async::Error>,
    {
        let mut c = self.conn().await?;
        match tokio::time::timeout(self.read_timeout, f(&mut c)).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => Err(read_err(what, e)),
            Err(_) => Err(unavailable("metadata read timed out")),
        }
    }
}

fn unavailable(msg: &str) -> SprigError {
    SprigError::new(SprigCode::BackendUnavailable, msg.to_owned())
}

fn server_err(e: &mysql_async::Error) -> Option<SprigError> {
    match e {
        mysql_async::Error::Server(s) => {
            let mut state = *b"HY000";
            if s.state.len() == 5 {
                state.copy_from_slice(s.state.as_bytes());
            }
            Some(SprigError::backend(s.code, state, s.message.clone()))
        }
        _ => None,
    }
}

fn read_err(what: &'static str, e: mysql_async::Error) -> SprigError {
    server_err(&e).unwrap_or_else(|| unavailable(what).with_source(e))
}

#[async_trait::async_trait]
impl DdlExecutor for MariaExecutor {
    async fn execute(&self, stmt: &PhysicalDdl) -> Result<()> {
        let mut c = self.conn().await?;
        if !stmt.effect.on_schema() {
            // Selecting the schema sends nothing that changes state.
            match tokio::time::timeout(
                self.read_timeout,
                c.query_drop(format!("USE {}", quote(&stmt.schema.to_string()))),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => return Err(read_err("USE", e)),
                Err(_) => return Err(unavailable("USE timed out")),
            }
        }
        match tokio::time::timeout(self.ddl_timeout, c.query_drop(stmt.sql.as_str())).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(server_err(&e).unwrap_or_else(|| {
                SprigError::new(
                    SprigCode::OutcomeUnknown,
                    "the backend was lost during DDL; the outcome is unknown",
                )
                .with_source(e)
            })),
            Err(_) => Err(SprigError::new(
                SprigCode::OutcomeUnknown,
                format!(
                    "DDL timed out after {} s; the outcome is unknown",
                    self.ddl_timeout.as_secs()
                ),
            )),
        }
    }

    async fn schema(&self, schema: &SchemaName) -> Result<Option<SchemaInfo>> {
        let name = schema.to_string();
        let row: Option<(String, String)> = self
            .read("schema lookup", async |c| {
                c.exec_first(
                    "SELECT DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME \
                     FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
                    (name,),
                )
                .await
            })
            .await?;
        Ok(row.map(|(charset, collation)| SchemaInfo { charset, collation }))
    }

    async fn show_create(
        &self,
        schema: &SchemaName,
        kind: ObjectKind,
        name: &str,
    ) -> Result<Option<String>> {
        let sql = format!(
            "SHOW CREATE {} {}.{}",
            kind_keyword(kind),
            quote(&schema.to_string()),
            quote(name)
        );
        let r: std::result::Result<Option<Row>, SprigError> = self
            .read("SHOW CREATE", async |c| c.query_first::<Row, _>(sql).await)
            .await;
        let row = match r {
            Ok(Some(row)) => row,
            Ok(None) => return Ok(None),
            // Missing table, view, routine, trigger, event, schema.
            Err(e)
                if matches!(
                    e.kind,
                    ErrorKind::Backend {
                        errno: 1146 | 1049 | 1305 | 1360 | 1539 | 4091,
                        ..
                    }
                ) =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let cols = row.columns_ref();
        let idx = cols.iter().position(|c| {
            let n = c.name_str();
            n.starts_with("Create ") || n == "SQL Original Statement"
        });
        let Some(idx) = idx else {
            return Err(SprigError::internal(format!(
                "SHOW CREATE {} returned no create column",
                kind_keyword(kind)
            )));
        };
        let v: Option<Option<String>> = row.get_opt(idx).and_then(std::result::Result::ok);
        Ok(v.flatten())
    }

    async fn objects(&self, schema: &SchemaName) -> Result<Vec<PhysicalObject>> {
        let name = schema.to_string();
        let n2 = name.clone();
        let n3 = name.clone();
        let n4 = name.clone();
        let tables: Vec<(String, String)> = self
            .read("tables", async |c| {
                c.exec(
                    "SELECT TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = ?",
                    (name,),
                )
                .await
            })
            .await?;
        let routines: Vec<(String, String)> = self
            .read("routines", async |c| {
                c.exec(
                    "SELECT ROUTINE_NAME, ROUTINE_TYPE FROM information_schema.ROUTINES \
                     WHERE ROUTINE_SCHEMA = ?",
                    (n2,),
                )
                .await
            })
            .await?;
        let triggers: Vec<(String, String)> = self
            .read("triggers", async |c| {
                c.exec(
                    "SELECT TRIGGER_NAME, EVENT_OBJECT_TABLE FROM information_schema.TRIGGERS \
                     WHERE EVENT_OBJECT_SCHEMA = ?",
                    (n3,),
                )
                .await
            })
            .await?;
        let events: Vec<String> = self
            .read("events", async |c| {
                c.exec(
                    "SELECT EVENT_NAME FROM information_schema.EVENTS WHERE EVENT_SCHEMA = ?",
                    (n4,),
                )
                .await
            })
            .await?;
        let mut out = Vec::new();
        for (n, t) in tables {
            let kind = match t.as_str() {
                "VIEW" | "SYSTEM VIEW" => ObjectKind::View,
                "SEQUENCE" => ObjectKind::Sequence,
                _ => ObjectKind::Table,
            };
            out.push(PhysicalObject {
                kind,
                name: n,
                parent: None,
            });
        }
        for (n, t) in routines {
            let kind = if t == "FUNCTION" {
                ObjectKind::Function
            } else {
                ObjectKind::Procedure
            };
            out.push(PhysicalObject {
                kind,
                name: n,
                parent: None,
            });
        }
        for (n, table) in triggers {
            out.push(PhysicalObject {
                kind: ObjectKind::Trigger,
                name: n,
                parent: Some(table),
            });
        }
        for n in events {
            out.push(PhysicalObject {
                kind: ObjectKind::Event,
                name: n,
                parent: None,
            });
        }
        out.sort();
        Ok(out)
    }

    async fn tenant_schemas(&self, tenant: TenantId) -> Result<Vec<SchemaName>> {
        // SHOW DATABASES lists directories; it opens no tables.
        let pattern = format!("t{tenant}\\_d%");
        let names: Vec<String> = self
            .read("schema list", async |c| {
                c.query(format!("SHOW DATABASES LIKE '{pattern}'")).await
            })
            .await?;
        Ok(names
            .iter()
            .filter_map(|n| n.parse::<SchemaName>().ok())
            .filter(|s| s.tenant() == tenant)
            .collect())
    }

    async fn busy(&self, schema: &SchemaName) -> Result<bool> {
        let name = schema.to_string();
        let n: Option<u64> = self
            .read("processlist", async |c| {
                c.exec_first(
                    "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE DB = ? \
                     AND COMMAND = 'Query' AND ID <> CONNECTION_ID() AND \
                     (INFO LIKE 'CREATE%' OR INFO LIKE 'ALTER%' OR INFO LIKE 'DROP%' \
                      OR INFO LIKE 'RENAME%' OR INFO LIKE 'TRUNCATE%')",
                    (name,),
                )
                .await
            })
            .await?;
        Ok(n.unwrap_or(0) > 0)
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
