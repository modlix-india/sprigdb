//! Validations, after-commit triggers, schedules and computed fields in a
//! tenant session.
//!
//! ```text
//! CREATE VALIDATION | TRIGGER ... AFTER COMMIT | SCHEDULE on an engine
//!   database: a validation runs in the engine's write path, a trigger
//!   from the change log, a schedule from the gateway's runner; on any
//!   other database 39960 (its routines and triggers went to MariaDB,
//!   which isn't served: SE1216)
//! ALTER TABLE t ADD c TYPE AS (f(args)), f a logic function: f's body as
//!   one expression replaces the call, and the statement runs as ordinary
//!   DDL (a generated column through the DDL engine)
//! ```

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_catalog::ddl::{database_key, object_key};
use sprig_catalog::store::{Namespace, ObjectKind};
use sprig_common::ids::ClusterId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_logic::catalog::BindingRow;
use sprig_logic::declare::{Declaration, Kind};
use sprig_logic::deploy::{Session, ShardSessions};
use sprig_logic::service;
use sprig_logic::{LogicStore, enforce};
use sprig_proto_mysql::StatusFlags;
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::packets::OkPacket;

use super::PassSession;
use super::tenant::{Step, scrub_typed};
use crate::pipeline::{ExecCtx, ResultSink, RowFormat};
use crate::tenant::session::LocalWarning;

/// The MariaDB shards a deploy reached: none can be reached now (no
/// MariaDB cluster is served, SE1216), so each session answers 39960.
pub(super) struct CtlShards {
    pub(super) list: Vec<(String, ClusterId)>,
}

#[async_trait]
impl ShardSessions for CtlShards {
    fn schemas(&self) -> Vec<String> {
        self.list.iter().map(|(s, _)| s.clone()).collect()
    }

    async fn session<'a>(&'a mut self, _schema: &str) -> Result<&'a mut (dyn Session + 'static)> {
        Err(super::no_backend())
    }
}

impl PassSession {
    /// Answers a bound declaration's outcome: OK with its notes, or the
    /// error.
    async fn answer(
        &mut self,
        r: Result<Vec<String>>,
        status: StatusFlags,
        out: &mut dyn ResultSink,
    ) -> Result<Step> {
        match r {
            Ok(notes) => {
                let n = notes.len();
                if let Some(ts) = self.tenant.as_deref_mut() {
                    ts.warnings = Some(
                        notes
                            .into_iter()
                            .map(|m| LocalWarning {
                                level: "Note",
                                code: 1105,
                                message: m,
                            })
                            .collect(),
                    );
                }
                let mut ok = OkPacket::new(status);
                ok.warnings = u16::try_from(n).unwrap_or(u16::MAX);
                out.ok(ok).await?;
                Ok(Step {
                    errored: false,
                    status: Some(status),
                })
            }
            Err(e) => {
                let shown = SprigError {
                    kind: e.kind,
                    message: e.message.clone(),
                    retryable: e.retryable,
                    source: None,
                };
                out.error(&scrub_typed(shown)).await?;
                Ok(Step {
                    errored: true,
                    status: None,
                })
            }
        }
    }

    /// `CREATE VALIDATION | TRIGGER ... AFTER COMMIT | SCHEDULE` (see the
    /// module docs). Returns the client's notes.
    #[allow(clippy::too_many_lines)]
    pub(super) async fn logic_deploy_bound(
        &mut self,
        cx: &mut crate::pipeline::ExecCtx<'_>,
        decl: Declaration,
    ) -> Result<Vec<String>> {
        // An after-commit trigger on an engine table runs from the change
        // log (`exec::change_trigger`); a validation in the engine's write
        // path (`engine_seam::routine::validation`).
        if matches!(decl.kind, Kind::Trigger | Kind::Validation)
            && let Some(db) = decl
                .table
                .as_ref()
                .and_then(|t| t.db.clone())
                .or_else(|| decl.db.clone())
                .or_else(|| self.current_logical())
            && self.engine_database_named(&db)
        {
            if decl.kind == Kind::Validation {
                return Box::pin(self.logic_deploy_validation(cx, decl, &db)).await;
            }
            return Box::pin(self.logic_deploy_change_trigger(decl, &db)).await;
        }
        // A schedule of an engine database runs from the gateway's runner
        // (`crate::engine_schedules`).
        if decl.kind == Kind::Schedule
            && let Some(db) = decl.db.clone().or_else(|| self.current_logical())
            && self.engine_database_named(&db)
        {
            return Box::pin(self.logic_deploy_schedule(decl, &db)).await;
        }
        // Anything else was compiled into MariaDB routines and triggers,
        // and no MariaDB cluster is served (SE1216).
        let db = decl
            .table
            .as_ref()
            .and_then(|t| t.db.clone())
            .or_else(|| decl.db.clone())
            .or_else(|| self.current_logical())
            .ok_or_else(|| SprigError::standard(1046, *b"3D000", "No database selected"))?;
        if self.unknown_database(&db) {
            return Err(SprigError::standard(
                1049,
                *b"42000",
                format!("Unknown database '{db}'"),
            ));
        }
        Err(super::no_backend())
    }

    /// `ALTER TABLE t ADD c TYPE AS (f(args))` where `f` is a logic
    /// function (see the module docs). `None`: not a computed field, the
    /// statement goes on as ordinary DDL.
    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_lines)]
    pub(super) async fn tenant_computed(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        attrs: &QueryAttrs,
        more: bool,
        format: RowFormat,
        status: StatusFlags,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        let sql = String::from_utf8_lossy(text).into_owned();
        let Some(call) = enforce::parse_computed(&sql) else {
            return Ok(None);
        };
        let current = self.current_logical();
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Ok(None);
        };
        if ts.principal.must_change_password {
            return Ok(None);
        }
        let Some(db) = call
            .function_db
            .clone()
            .or_else(|| call.db.clone())
            .or(current)
        else {
            return Ok(None);
        };
        let catalog = match ts.catalog() {
            Some(c) => Arc::clone(c),
            None => ts.refresh().await?,
        };
        let lctn = ts.lower_case_table_names();
        let Some(row) = catalog.database(&database_key(&db, lctn)).cloned() else {
            return Ok(None);
        };
        let table_db = call.db.clone().unwrap_or_else(|| db.clone());
        let table_obj = catalog
            .database(&database_key(&table_db, lctn))
            .and_then(|d| {
                catalog.object(
                    d.db_id,
                    Namespace::Relation,
                    &object_key(ObjectKind::Table, &call.table, lctn),
                )
            })
            .map(|o| o.object_id.0);
        let svc = Arc::clone(ts.services());
        let tenant = ts.tenant;
        let Ok(mut conn) = svc.records.begin(tenant).await else {
            return Ok(None);
        };
        let store = LogicStore::default();
        let mut module = None;
        for kind in ["function", "procedure"] {
            match store
                .module(&mut *conn, row.db_id.0, kind, &call.function)
                .await
            {
                Ok(Some(m)) => {
                    module = Some(m);
                    break;
                }
                Ok(None) => {}
                // No logic catalog yet: not a logic function.
                Err(_) => return Ok(None),
            }
        }
        let Some(module) = module else {
            return Ok(None);
        };
        let r: Result<String> = async {
            let v = module.active_version.ok_or_else(|| {
                SprigError::new(
                    SprigCode::LogicNotFound,
                    format!("{} has no active version", module.name),
                )
            })?;
            let source = store.source(&mut *conn, module.module_id, v).await?;
            // The version's signature: JavaScript compiles only with its
            // declared parameter types.
            let (sig, _) = store
                .version_signature(&mut *conn, module.module_id, v)
                .await?;
            let expr =
                service::computed_column(&module.name, &module.runtime, &source, &sig, &call)?;
            Ok(enforce::rewrite_computed(&sql, &call, &expr))
        }
        .await;
        // The DDL below takes catalog connections from the same pool.
        drop(conn);
        let rewritten = match r {
            Ok(t) => t,
            Err(e) => return self.answer(Err(e), status, out).await.map(Some),
        };
        tracing::info!(function = %call.function, column = %call.column, "computed field as a generated column");
        let step = Box::pin(self.tenant_text(
            cx,
            &Bytes::from(rewritten.into_bytes()),
            attrs,
            more,
            format,
            out,
        ))
        .await?;
        if !step.errored {
            let b = BindingRow {
                binding_id: 0,
                module_id: module.module_id,
                object_id: table_obj,
                column_name: Some(call.column.clone()),
                timing: if call.stored { "on_write" } else { "on_read" }.to_owned(),
                events: String::new(),
                when_fields: Vec::new(),
                enforcement: Some("generated".to_owned()),
                state: "active".to_owned(),
            };
            let put = async {
                let mut conn = svc.records.begin(tenant).await?;
                store.put_binding(&mut *conn, &b).await?;
                conn.commit().await
            };
            if let Err(e) = put.await {
                tracing::warn!(error = %e, "computed field's binding not recorded");
            }
        }
        Ok(Some(step))
    }
}

/// A validation's `CHECK` failure as 39863. A constraint
/// this gateway hasn't seen yet loads the tenant's `CHECK` messages in the
/// background, so later failures show the validation's own message.
pub(super) fn map_validation(
    ts: &crate::tenant::session::TenantSession,
    e: SprigError,
) -> SprigError {
    let mapped = sprig_logic::triggers::map_check_error(e);
    if mapped.code() == Some(SprigCode::LogicValidationFailed)
        && mapped
            .message
            .starts_with("rejected by a validation (constraint")
    {
        let svc = Arc::clone(ts.services());
        let tenant = ts.tenant;
        tokio::spawn(async move {
            let Ok(mut c) = svc.records.begin(tenant).await else {
                return;
            };
            if let Err(e) = sprig_logic::triggers::load_checks(&mut *c).await {
                tracing::debug!(error = %e, "validation messages not loaded");
            }
        });
    }
    mapped
}

/// Loads the tenant's validation messages once per process (and again
/// after a failure named a constraint this process didn't know).
pub(super) fn warm_validations(ts: &crate::tenant::session::TenantSession) {
    if !sprig_logic::triggers::checks_wanted(ts.tenant.0) {
        return;
    }
    let svc = Arc::clone(ts.services());
    let tenant = ts.tenant;
    tokio::spawn(async move {
        let Ok(mut c) = svc.records.begin(tenant).await else {
            return;
        };
        let _ = sprig_logic::triggers::load_checks(&mut *c).await;
    });
}
