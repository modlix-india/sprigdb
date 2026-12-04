//! MariaDB's `COM_STMT_BULK_EXECUTE` on an engine statement (SE1486).
//!
//! The client sends a prepared statement's parameters for many rows in one
//! packet (MariaDB Connector/J's `executeBatch()`, the C connector's array
//! binding). The gateway runs the statement once per row, as one
//! statement: the rows all take effect or none do (an implicit transaction
//! under autocommit, a savepoint inside the client's transaction), and the
//! client gets one OK: the rows' affected counts summed, the first row's
//! generated id. The first refused row's error is the answer.
//!
//! Not served (refused 39960): `STMT_BULK_FLAG_SEND_UNIT_RESULTS` (the
//! gateway doesn't offer `MARIADB_CLIENT_BULK_UNIT_RESULTS`, so a client
//! doesn't ask for it), and the `DEFAULT` and `IGNORE` indicators of a
//! value.

use async_trait::async_trait;
use bytes::Bytes;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::command::{
    BULK_SEND_UNIT_RESULTS, BoundParam, BulkExecute, BulkValue, ExecuteParams, ParamValue,
    QueryAttrs, StmtExecute,
};
use sprig_proto_mysql::packets::OkPacket;
use sprig_proto_mysql::{ColumnDef, StatusFlags, Value};

use super::PassSession;
use crate::engine::not_on_engine;
use crate::pipeline::{
    EndOfRows, ExecCtx, ExecSummary, ResultSink, RowFormat, RowValues, StmtRef, Wire,
};

/// Keeps one row's answer: its OK, or its error.
struct RowAnswer {
    wire: Wire,
    ok: Option<OkPacket>,
    error: Option<SprigError>,
}

#[async_trait]
impl ResultSink for RowAnswer {
    fn wire(&self) -> Wire {
        self.wire
    }
    async fn begin_rows(&mut self, _columns: &[ColumnDef], _format: RowFormat) -> Result<()> {
        Ok(())
    }
    async fn row(&mut self, _values: RowValues<'_>) -> Result<()> {
        Ok(())
    }
    async fn raw_row(&mut self, _payload: Bytes) -> Result<()> {
        Ok(())
    }
    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        // A statement answering rows: an OK as far as the bulk goes.
        let mut ok = OkPacket::new(end.status);
        ok.warnings = end.warnings;
        self.ok = Some(ok);
        Ok(())
    }
    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.ok = Some(ok);
        Ok(())
    }
    async fn error(&mut self, err: &SprigError) -> Result<()> {
        self.error = Some(SprigError {
            kind: err.kind,
            message: err.message.clone(),
            retryable: err.retryable,
            source: None,
        });
        Ok(())
    }
    async fn column_list(&mut self, _columns: &[ColumnDef], _end: EndOfRows) -> Result<()> {
        Ok(())
    }
    async fn local_infile_request(&mut self, _file_name: &[u8]) -> Result<()> {
        Err(not_on_engine("LOAD DATA LOCAL INFILE in a bulk execute"))
    }
    async fn local_infile_read(&mut self) -> Result<Bytes> {
        Err(not_on_engine("LOAD DATA LOCAL INFILE in a bulk execute"))
    }
    async fn flush(&mut self) -> Result<()> {
        Ok(())
    }
    fn finished(&self) -> bool {
        self.ok.is_some() || self.error.is_some()
    }
}

impl PassSession {
    /// `COM_STMT_BULK_EXECUTE` of engine statement `stmt` (see the module
    /// docs). `raw.rows` holds the decoded rows (the dispatcher decodes
    /// them with the statement's parameter types).
    pub(in crate::exec) async fn engine_bulk(
        &mut self,
        cx: &mut ExecCtx<'_>,
        stmt: StmtRef,
        raw: &BulkExecute,
        out: &mut dyn ResultSink,
    ) -> Result<ExecSummary> {
        if raw.flags & BULK_SEND_UNIT_RESULTS != 0 {
            return Err(not_on_engine("unit results of a bulk execute"));
        }
        let Some(rows) = &raw.rows else {
            return Err(SprigError::standard(
                1210,
                *b"HY000",
                "Incorrect arguments to mysqld_stmt_bulk_execute",
            ));
        };
        if rows
            .rows
            .iter()
            .flatten()
            .any(|v| matches!(v, BulkValue::Default | BulkValue::Ignore))
        {
            return Err(not_on_engine("DEFAULT or IGNORE values in a bulk execute"));
        }
        // One statement: a savepoint inside the client's transaction, else
        // a transaction of its own.
        let in_txn = self.status().contains(StatusFlags::IN_TRANS);
        let (open, keep, undo) = if in_txn {
            (
                "SAVEPOINT `_sprig_bulk`",
                "RELEASE SAVEPOINT `_sprig_bulk`",
                "ROLLBACK TO SAVEPOINT `_sprig_bulk`",
            )
        } else {
            ("START TRANSACTION", "COMMIT", "ROLLBACK")
        };
        self.bulk_control(cx, open, out.wire()).await?;
        let mut affected: u64 = 0;
        let mut first_id: u64 = 0;
        let mut warnings: u16 = 0;
        let mut failed: Option<SprigError> = None;
        for row in &rows.rows {
            let params = ExecuteParams {
                new_params_bound: true,
                params: row
                    .iter()
                    .zip(&rows.types)
                    .map(|(v, t)| BoundParam {
                        param_type: *t,
                        name: Bytes::new(),
                        value: ParamValue::Value(match v {
                            BulkValue::Value(x) => x.clone(),
                            _ => Value::Null,
                        }),
                    })
                    .collect(),
            };
            let exec = StmtExecute {
                stmt_id: raw.stmt_id,
                flags: 0,
                iterations: 1,
                raw_params: Bytes::new(),
                params: Some(params.clone()),
            };
            let mut answer = RowAnswer {
                wire: out.wire(),
                ok: None,
                error: None,
            };
            let r = Box::pin(self.execute(cx, stmt, &exec, &params, &mut answer)).await;
            if let Err(e) = r {
                failed = Some(e);
                break;
            }
            if let Some(e) = answer.error {
                failed = Some(e);
                break;
            }
            if let Some(ok) = answer.ok {
                affected = affected.saturating_add(ok.affected_rows);
                if first_id == 0 {
                    first_id = ok.last_insert_id;
                }
                warnings = warnings.saturating_add(ok.warnings);
            }
        }
        if let Some(e) = failed {
            // Nothing of the statement stays; its error is the answer.
            let _ = self.bulk_control(cx, undo, out.wire()).await;
            return Err(e);
        }
        self.bulk_control(cx, keep, out.wire()).await?;
        let mut ok = OkPacket::new(self.status());
        ok.affected_rows = affected;
        ok.last_insert_id = first_id;
        ok.warnings = warnings;
        out.ok(ok).await?;
        Ok(ExecSummary::default())
    }

    /// Runs transaction control `sql` for a bulk execute, as the
    /// gateway's own statement (not the client's).
    async fn bulk_control(&mut self, cx: &mut ExecCtx<'_>, sql: &str, wire: Wire) -> Result<()> {
        let mut answer = RowAnswer {
            wire,
            ok: None,
            error: None,
        };
        let internal = self.tenant.as_deref().is_some_and(|ts| ts.types.internal);
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.types.internal = true;
        }
        let text = Bytes::copy_from_slice(sql.as_bytes());
        let r = Box::pin(self.tenant_text(
            cx,
            &text,
            &QueryAttrs::default(),
            false,
            RowFormat::Text,
            &mut answer,
        ))
        .await;
        if let Some(ts) = self.tenant.as_deref_mut() {
            ts.types.internal = internal;
        }
        r?;
        match answer.error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}
