//! Event streams in a tenant session: stream DDL, publishing and the SQL
//! reads, for streams stored on the node's engine.
//!
//! Before the name layer's plan, each statement of a tenant text goes to
//! [`PassSession::engine_streams`]: `CREATE | ALTER | DROP STREAM`, `SHOW
//! STREAMS`, `INSERT INTO <stream>` (inside the session's engine
//! transaction when one is open) and `SELECT ... FROM <stream>`
//! ([`select`]).

pub(crate) mod select;
pub(crate) mod values;

use std::sync::Arc;

use bytes::Bytes;
use sprig_auth::authz::{Action, Target};
use sprig_catalog::TenantCatalog;
use sprig_catalog::ddl::{database_key, object_key};
use sprig_catalog::store::ObjectKind;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::{ColumnDef, StatusFlags};

use super::PassSession;
use super::tenant::Step;
use crate::pipeline::{ExecCtx, ResultSink, RowFormat};

/// The header naming the tenant that published a record: the server
/// writes it (`exec::inherit_msg`'s own constant).
const ORIGIN_HEADER: &str = "x-sprig-origin-tenant";

impl PassSession {
    fn streams_status(&self, more: bool) -> StatusFlags {
        let s = self.status();
        if more {
            s | StatusFlags::MORE_RESULTS_EXISTS
        } else {
            s
        }
    }

    /// The streams step of [`PassSession::tenant_text`]: `None` when the
    /// statement isn't the stream layer's.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn tenant_streams(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        _attrs: &QueryAttrs,
        more: bool,
        format: RowFormat,
        cat: &Arc<TenantCatalog>,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        self.engine_streams(cx, text, more, format, cat, out).await
    }

    /// `COM_STMT_PREPARE` of a publish into a stream of an engine database
    /// (`INSERT INTO <stream> ...`, or `... FOR TENANT | FOR ALL TENANTS |
    /// IN TENANT`): kept as the client's text, run at each execute as the
    /// text form runs it, with the bound values written in as literals
    /// (SE1027). Its values that aren't literals are evaluated then, as for
    /// the text form (SE1024). `None` for any other statement.
    pub(super) fn streams_prepare(
        &mut self,
        sql: &Bytes,
        charset: u16,
    ) -> Option<crate::pipeline::ExecSummary> {
        if !self.prepared_publish(sql) {
            return None;
        }
        let (lex, _) = self.lex_opts();
        let n = sprig_sql::lex::lex(sql, &lex)
            .map(|t| {
                t.iter()
                    .filter(|t| t.kind == sprig_sql::lex::TokenKind::Param)
                    .count()
            })
            .unwrap_or(0);
        // More than a prepared statement can carry: left to the paths
        // after this one, which answer 1390.
        let n = u16::try_from(n).ok()?;
        let mut st = super::stmt::Stmt::deferred(sql.clone(), Vec::new());
        st.params = n;
        st.deferred_params = true;
        st.client = Some(sql.clone());
        let stmt = self.stmts.insert(st);
        metrics::gauge!("sprig_mysql_prepared_statements", "persona" => self.persona.as_str())
            .increment(1.0);
        Some(crate::pipeline::ExecSummary {
            status: None,
            prepared: Some(crate::pipeline::PreparedMeta {
                stmt,
                params: (0..n)
                    .map(|_| crate::pipeline::text_column("?", charset))
                    .collect(),
                columns: Vec::new(),
                warnings: 0,
            }),
            db: None,
        })
    }

    /// Whether `sql` is a publish into a stream of an engine database: an
    /// `INSERT` into one of the tenant's streams, or one with a `FOR
    /// TENANT`, `FOR ALL TENANTS` or `IN TENANT` clause (which only
    /// publishes take).
    fn prepared_publish(&self, sql: &[u8]) -> bool {
        let Some(ts) = self.tenant.as_deref() else {
            return false;
        };
        if ts.types.internal || ts.principal.must_change_password {
            return false;
        }
        let Some(eng) = crate::kafka::engine::streams() else {
            return false;
        };
        let (lex, _) = self.lex_opts();
        let Ok(sprig_streams::grammar::Stmt::Insert(ins)) =
            sprig_streams::grammar::classify(sql, &lex)
        else {
            return false;
        };
        if let Ok(text) = std::str::from_utf8(sql)
            && let Ok(Some(_)) = sprig_inherit::msg::grammar::insert_target(text, &lex)
        {
            return true;
        }
        let Some(db) = ins.target.db.clone().or_else(|| self.current_logical()) else {
            return false;
        };
        // Streams are stored only on the engine's stream log.
        let tenant = ts.tenant.0;
        let full = format!("{db}.{}", ins.target.name);
        match eng.topic(tenant, &full) {
            Ok(Some(_)) => true,
            Ok(None) => eng
                .topics(tenant)
                .is_ok_and(|all| all.iter().any(|t| t.name.eq_ignore_ascii_case(&full))),
            Err(_) => false,
        }
    }

    /// After a successful `ALTER TABLE t SPRIG SET | RESET (...)`: nothing.
    /// Tables' change topics (`stream.change_topic`) wait for the engine's
    /// change log.
    #[allow(clippy::unused_self, clippy::unused_async)]
    pub(super) async fn streams_after_settings(&mut self, _text: &[u8]) -> Result<()> {
        Ok(())
    }
}

/// What the engine streams' statements ask of the session.
struct EngineStreamHost<'s> {
    sess: &'s PassSession,
    cat: &'s TenantCatalog,
    tenant: u64,
}

impl sprig_streams::seg::sql::SqlHost for EngineStreamHost<'_> {
    fn tenant(&self) -> u64 {
        self.tenant
    }

    fn current_db(&self) -> Option<String> {
        self.sess.current_logical()
    }

    fn on_engine(&self, db: &str) -> bool {
        crate::kafka::engine::tenants().has(self.tenant) || self.sess.engine_database_named(db)
    }

    fn allowed(&self, db: &str, stream: &str, need: sprig_streams::seg::kafka::Need) -> bool {
        use sprig_streams::seg::kafka::Need;
        let Some(ts) = self.sess.tenant.as_deref() else {
            return false;
        };
        let grants = crate::tenant::authz::privileges(ts, self.cat);
        if grants.unrestricted() {
            return true;
        }
        let lctn = ts.lower_case_table_names();
        let db_key = database_key(db, lctn);
        let a = match need {
            Need::Read => Action::Select,
            Need::Write => Action::Insert,
            Need::Create => Action::Create,
            Need::Alter => Action::Alter,
            Need::Drop => Action::Drop,
        };
        if !stream.is_empty() {
            let name_key = object_key(ObjectKind::Table, stream, lctn);
            if grants.allows(
                a,
                Target::Named {
                    db_key: &db_key,
                    name_key: &name_key,
                },
            ) {
                return true;
            }
        }
        grants.allows(a, Target::Database { db_key: &db_key })
    }

    fn user(&self) -> (String, String) {
        self.sess
            .tenant
            .as_deref()
            .map_or_else(Default::default, |t| {
                (t.principal.user.clone(), t.principal.client_ip.to_string())
            })
    }

    fn in_transaction(&self) -> bool {
        self.sess.offsets_in_transaction()
    }

    fn engine_transaction(&self) -> bool {
        self.sess.eng.txn.is_open()
    }
}

impl PassSession {
    /// Up to `per` of the newest records of each of the `partitions`
    /// partitions of engine stream `db`.`stream`, read as this session
    /// (1142 without `SELECT` on it), as rows `(partition_no, offset_no,
    /// ts, key, value, headers)`: `TEST SINK`'s sample of a stream sink
    /// (SE1882). Nothing is consumed and no position moves.
    ///
    /// # Errors
    /// 39940 when there is no such stream; the stream log's (not open on
    /// this node) or the read's.
    pub(crate) fn sample_engine_stream(
        &self,
        cat: &TenantCatalog,
        db: &str,
        stream: &str,
        partitions: u32,
        per: usize,
    ) -> Result<Vec<Vec<Option<Vec<u8>>>>> {
        let eng = crate::kafka::engine::streams().ok_or_else(|| {
            SprigError::internal(
                "streams of engine databases are stored on the SprigDB engine, which failed to \
                 start on this node; see the node's log",
            )
        })?;
        let host = EngineStreamHost {
            sess: self,
            cat,
            tenant: cat.tenant.0,
        };
        let (lex, _) = self.lex_opts();
        let q = |s: &str| format!("`{}`", s.replace('`', "``"));
        let mut rows = Vec::new();
        for p in 0..partitions.max(1) {
            let sql = format!(
                "SELECT partition_no, offset_no, ts, `key`, `value`, headers FROM {}.{} \
                 WHERE partition_no = {p} ORDER BY offset_no DESC LIMIT {}",
                q(db),
                q(stream),
                per.max(1)
            );
            let Some((_, r)) =
                select::run(&eng, &host, &sql, lex, sprig_exec::Persona::MariaDb, 45)?
            else {
                return Err(SprigError::new(
                    sprig_common::SprigCode::StreamNotFound,
                    format!("no stream {stream} in database {db}"),
                ));
            };
            rows.extend(r);
        }
        Ok(rows)
    }
}

/// Whether `text` can only be a stream statement (`CREATE | ALTER | DROP
/// STREAM`, `SHOW STREAMS`); an `INSERT`, `DROP DATABASE` or a read may as
/// well be about tables.
fn surely_stream_statement(text: &[u8], lex: sprig_sql::lex::LexOptions) -> bool {
    use sprig_streams::grammar::Stmt;
    matches!(
        sprig_streams::grammar::classify(text, &lex),
        Ok(Stmt::Create(_) | Stmt::Alter(_) | Stmt::Drop { .. } | Stmt::Show { .. })
    )
}

impl PassSession {
    /// The stream statements of engine databases (streams stored on the
    /// node's engine): `None` when the statement isn't one, or the tenant
    /// has no engine database.
    #[allow(clippy::too_many_lines)] // one branch per kind of answer
    async fn engine_streams(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        more: bool,
        format: RowFormat,
        cat: &Arc<TenantCatalog>,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        use sprig_streams::seg::sql::SqlHost as _;
        if self
            .tenant
            .as_deref()
            .is_none_or(|ts| ts.types.internal || ts.principal.must_change_password)
        {
            return Ok(None);
        }
        let tenant = cat.tenant.0;
        let any = crate::kafka::engine::tenants().has(tenant)
            || crate::engine::catalog::of(cat).is_some_and(|e| !e.dbs.is_empty());
        if !any || !sprig_streams::grammar::maybe_stream(text, true) {
            return Ok(None);
        }
        let Ok(sql) = std::str::from_utf8(text) else {
            return Ok(None);
        };
        let (lex, _) = self.lex_opts();
        // Values that aren't literals, evaluated and written in (SE1024);
        // their error is the statement's only when it is a publish.
        let mut values_failed = None;
        let written = if values::has_expressions(sql, lex) {
            let read = self.engine_with_var_reads(cx, sql);
            let session = self.engine_expr_session(cx);
            match values::literalize(read.as_deref().unwrap_or(sql), lex, &session) {
                Ok(Some(t)) => Some(t),
                Ok(None) => read,
                Err(e) => {
                    values_failed = Some(e);
                    None
                }
            }
        } else {
            None
        };
        let sql = written.as_deref().unwrap_or(sql);
        let mut selected: Option<select::Answer> = None;
        let planned = {
            let host = EngineStreamHost {
                sess: self,
                cat,
                tenant,
            };
            let on_any = |q: &str| host.on_engine(q);
            // Cheap first: only open the stream log for a statement that
            // names an engine database (or runs in one).
            let names_engine = host.current_db().is_some_and(|d| on_any(d.as_str()))
                || sprig_streams::grammar::identifiers(text, &lex)
                    .iter()
                    .any(|w| on_any(w.as_str()));
            if !names_engine {
                return Ok(None);
            }
            let Some(eng) = crate::kafka::engine::streams() else {
                // The stream log failed to open: only statements that are
                // surely about streams fail; the rest (tables, documents,
                // anything else on the engine database) go on.
                if !surely_stream_statement(text, lex) {
                    return Ok(None);
                }
                return Ok(Some(
                    self.fail(
                        out,
                        &SprigError::internal(
                            "streams of engine databases are stored on the SprigDB engine, which \
                             failed to start on this node; see the node's log",
                        ),
                    )
                    .await?,
                ));
            };
            match sprig_streams::seg::sql::plan(&eng, sql, &lex, &host) {
                Ok(Some(p)) => Ok(Some((eng, p))),
                // A query may read streams.
                Ok(None) => {
                    let persona = if self.persona == sprig_proto_mysql::Persona::MySql84 {
                        sprig_exec::Persona::MySql
                    } else {
                        sprig_exec::Persona::MariaDb
                    };
                    select::run(&eng, &host, sql, lex, persona, cx.proto.collation).map(|a| {
                        selected = a;
                        None
                    })
                }
                Err(e) => Err(e),
            }
        };
        if let Some((columns, rows)) = selected.take() {
            // A prepared statement's binary rows: the engine's general path
            // reads the streams as tables (`engine::streamtable`).
            if format == RowFormat::Binary {
                return Ok(None);
            }
            let status = self.streams_status(more);
            let rows = sprig_types::Rows { columns, rows };
            super::types::send_rows(out, &rows, format, status).await?;
            return Ok(Some(Step {
                errored: false,
                status: Some(status),
            }));
        }
        let (eng, plan) = match planned {
            Ok(None) => return Ok(None),
            Ok(Some(x)) => x,
            // A publish whose values failed to evaluate: that error.
            Err(e) => {
                let e = values_failed.unwrap_or(e);
                return Ok(Some(self.fail(out, &e).await?));
            }
        };
        let mut plan = plan;
        // The server's own headers can't be forged: a client's
        // `x-sprig-origin-tenant` is this tenant's name (SE1029).
        if let sprig_streams::seg::sql::Plan::Publish { batches, .. } = &mut plan {
            let me = self
                .tenant
                .as_deref()
                .and_then(|t| t.principal.tenant_name.clone())
                .unwrap_or_default();
            for r in batches.iter_mut().flat_map(|(_, b)| b.iter_mut()) {
                if r.headers
                    .iter()
                    .any(|h| h.key.eq_ignore_ascii_case(ORIGIN_HEADER))
                {
                    r.headers
                        .retain(|h| !h.key.eq_ignore_ascii_case(ORIGIN_HEADER));
                    r.headers.push(sprig_proto_kafka::records::Header {
                        key: ORIGIN_HEADER.to_owned(),
                        value: Some(me.as_bytes().to_vec()),
                    });
                }
            }
        }
        let status = self.streams_status(more);
        let step = Step {
            errored: false,
            status: Some(status),
        };
        // A publish inside the session's engine transaction joins it.
        let in_engine_txn = matches!(plan, sprig_streams::seg::sql::Plan::Publish { .. })
            && self.offsets_in_transaction();
        let ran = if in_engine_txn {
            match self.eng.txn.open_tx() {
                Some(tx) => {
                    // Batches of groups led elsewhere go by the outbox (SE982).
                    crate::stream_outbox::publish_in(&eng, tenant, tenant, plan, tx.engine_txn())
                        .await
                }
                None => Err(SprigError::internal(
                    "stream publish: the session's engine transaction ended",
                )),
            }
        } else {
            // Each batch through its partition group's leader (SE981).
            crate::stream_peer::run(&eng, tenant, tenant, plan).await
        };
        match ran {
            Err(e) => Ok(Some(self.fail(out, &e).await?)),
            Ok(sprig_streams::seg::sql::Answer::Continue) => Ok(None),
            Ok(sprig_streams::seg::sql::Answer::Ok(affected)) => {
                let mut ok = OkPacket::new(status);
                ok.affected_rows = affected;
                out.ok(ok).await?;
                Ok(Some(step))
            }
            Ok(sprig_streams::seg::sql::Answer::Rows { columns, rows }) => {
                let cols: Vec<ColumnDef> = columns
                    .iter()
                    .map(|c| crate::pipeline::text_column(c, cx.proto.collation))
                    .collect();
                let rows = sprig_types::Rows {
                    columns: cols,
                    rows: rows
                        .into_iter()
                        .map(|r| r.into_iter().map(|v| v.map(String::into_bytes)).collect())
                        .collect(),
                };
                super::types::send_rows(out, &rows, format, status).await?;
                Ok(Some(step))
            }
        }
    }
}

#[cfg(test)]
mod engine_stream_tests {
    use super::surely_stream_statement;

    #[test]
    fn only_stream_statements_fail_when_the_stream_log_is_down() {
        let lex = sprig_sql::lex::LexOptions::mariadb();
        for s in [
            "CREATE STREAM s PARTITIONS 2",
            "ALTER STREAM db.s PARTITIONS 4",
            "DROP STREAM IF EXISTS s",
            "SHOW STREAMS FROM db",
        ] {
            assert!(surely_stream_statement(s.as_bytes(), lex), "{s}");
        }
        for s in [
            "SELECT * FROM t",
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET a = 1",
            "CREATE TABLE t (a INT)",
            "DROP DATABASE db",
            "DROP TABLE t",
            "BEGIN",
            "CREATE STREAM",
        ] {
            assert!(!surely_stream_statement(s.as_bytes(), lex), "{s}");
        }
    }
}
