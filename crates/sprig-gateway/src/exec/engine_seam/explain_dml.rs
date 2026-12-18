//! `EXPLAIN UPDATE`, `EXPLAIN DELETE` and `EXPLAIN INSERT | REPLACE` of
//! engine tables (SE1183), in the plain tabular form.
//!
//! - A single-table `UPDATE` or `DELETE` reads its rows as `SELECT * FROM t
//!   [WHERE ..] [ORDER BY ..] [LIMIT ..]` would: the planner's `EXPLAIN` of
//!   that query, its row for the table labelled `UPDATE` / `DELETE` on the
//!   MySQL port (MySQL's `select_type`); MariaDB labels it `SIMPLE`.
//! - `INSERT ... VALUES` reads no table: one row for the target (`INSERT`,
//!   or MySQL's `REPLACE`), type `ALL`, everything else `NULL`, as both
//!   servers show it.
//! - `INSERT ... SELECT`: the query's `EXPLAIN`, after the target's row on
//!   the MySQL port (MariaDB shows only the query's rows).
//!
//! - The MySQL port's columns are MySQL's twelve (`partitions`,
//!   `filtered`): the query is described as `EXPLAIN EXTENDED`, as that
//!   port's plain `EXPLAIN` is. MariaDB's `EXPLAIN PARTITIONS` of a write
//!   describes the query with `PARTITIONS`.
//!
//! Multi-table forms and the other `EXPLAIN` forms (`FORMAT=JSON`,
//! `ANALYZE`) stay refused.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use sprig_catalog::TenantCatalog;
use sprig_common::ids::DbId;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::ColumnDef;
use sprig_proto_mysql::packets::OkPacket;
use sqlparser::ast::{self, Statement};

use super::super::PassSession;
use super::super::tenant::Step;
use crate::pipeline::{EndOfRows, ExecCtx, ResultSink, RowFormat, RowValues, Wire};

/// What the sink does to the planner's `EXPLAIN` rows.
enum Edit {
    /// The row for `table` gets `select_type` `label`.
    Relabel { table: String, label: &'static str },
    /// Every row is dropped; one row for `table` labelled `label` goes out
    /// instead (`INSERT ... VALUES`).
    Only { table: String, label: &'static str },
    /// A row for `table` labelled `label` goes first, the rows follow.
    First { table: String, label: &'static str },
}

/// A sink that edits an `EXPLAIN` result on its way to `inner`.
struct ExplainEdit<'a> {
    inner: &'a mut dyn ResultSink,
    edit: Edit,
    names: Vec<String>,
}

impl ExplainEdit<'_> {
    fn col(&self, n: &str) -> Option<usize> {
        self.names.iter().position(|c| c.eq_ignore_ascii_case(n))
    }

    /// The target's own row, by column name.
    fn target_row(&self, table: &str, label: &str) -> Vec<Option<Vec<u8>>> {
        self.names
            .iter()
            .map(|n| match n.to_ascii_lowercase().as_str() {
                "id" => Some(b"1".to_vec()),
                "select_type" => Some(label.as_bytes().to_vec()),
                "table" => Some(table.as_bytes().to_vec()),
                "type" => Some(b"ALL".to_vec()),
                _ => None,
            })
            .collect()
    }

    async fn send(&mut self, row: &[Option<Vec<u8>>]) -> Result<()> {
        let vals: Vec<Option<&[u8]>> = row.iter().map(|v| v.as_deref()).collect();
        self.inner.row(RowValues::Text(&vals)).await
    }

    async fn started(&mut self) -> Result<()> {
        let (table, label) = match &self.edit {
            Edit::Only { table, label } | Edit::First { table, label } => (table.clone(), *label),
            Edit::Relabel { .. } => return Ok(()),
        };
        let r = self.target_row(&table, label);
        self.send(&r).await
    }

    /// A text row after the edit; `None` to drop it.
    fn edited(&self, row: Vec<Option<Vec<u8>>>) -> Option<Vec<Option<Vec<u8>>>> {
        match &self.edit {
            Edit::Only { .. } => None,
            Edit::First { .. } => Some(row),
            Edit::Relabel { table, label } => {
                let (Some(t), Some(s)) = (self.col("table"), self.col("select_type")) else {
                    return Some(row);
                };
                let mut row = row;
                let is_target = row
                    .get(t)
                    .and_then(Option::as_deref)
                    .is_some_and(|v| v.eq_ignore_ascii_case(table.as_bytes()));
                let simple = row
                    .get(s)
                    .and_then(Option::as_deref)
                    .is_some_and(|v| v.eq_ignore_ascii_case(b"SIMPLE"));
                if is_target && simple {
                    row[s] = Some(label.as_bytes().to_vec());
                }
                Some(row)
            }
        }
    }
}

#[async_trait]
impl ResultSink for ExplainEdit<'_> {
    fn wire(&self) -> Wire {
        self.inner.wire()
    }

    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        self.names = columns
            .iter()
            .map(|c| String::from_utf8_lossy(&c.name).into_owned())
            .collect();
        self.inner.begin_rows(columns, format).await?;
        self.started().await
    }

    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        match values {
            RowValues::Text(v) => {
                let row: Vec<Option<Vec<u8>>> = v.iter().map(|x| x.map(<[u8]>::to_vec)).collect();
                match self.edited(row) {
                    Some(r) => self.send(&r).await,
                    None => Ok(()),
                }
            }
            b @ RowValues::Binary(_) => self.inner.row(b).await,
        }
    }

    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        let row: Vec<Option<Vec<u8>>> =
            sprig_proto_mysql::resultset::decode_text_row(&payload, self.names.len())
                .map_err(|e| SprigError::internal(format!("EXPLAIN row: {e}")))?
                .into_iter()
                .map(|x| x.map(<[u8]>::to_vec))
                .collect();
        match self.edited(row) {
            Some(r) => self.send(&r).await,
            None => Ok(()),
        }
    }

    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        self.inner.end_rows(end).await
    }

    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.inner.ok(ok).await
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        self.inner.error(err).await
    }

    async fn column_list(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()> {
        self.inner.column_list(columns, end).await
    }

    async fn local_infile_request(&mut self, file_name: &[u8]) -> Result<()> {
        self.inner.local_infile_request(file_name).await
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        self.inner.local_infile_read().await
    }

    async fn flush(&mut self) -> Result<()> {
        self.inner.flush().await
    }

    fn finished(&self) -> bool {
        self.inner.finished()
    }
}

/// The table a single-table statement names: its text (as written, with
/// its database) and the name `EXPLAIN` shows (the alias, else the table).
fn single(t: &ast::TableWithJoins) -> Option<(String, String)> {
    if !t.joins.is_empty() {
        return None;
    }
    let ast::TableFactor::Table { name, alias, .. } = &t.relation else {
        return None;
    };
    let shown = match alias {
        Some(a) => a.name.value.clone(),
        None => name.0.last()?.as_ident()?.value.clone(),
    };
    Some((relation_text(t), shown))
}

fn relation_text(t: &ast::TableWithJoins) -> String {
    t.relation.to_string()
}

/// `WHERE`, `ORDER BY` and `LIMIT` as text.
fn tail(
    selection: Option<&ast::Expr>,
    order_by: &[ast::OrderByExpr],
    limit: Option<&ast::Expr>,
) -> String {
    let mut s = String::new();
    if let Some(w) = selection {
        s.push_str(" WHERE ");
        s.push_str(&w.to_string());
    }
    if !order_by.is_empty() {
        s.push_str(" ORDER BY ");
        s.push_str(
            &order_by
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        );
    }
    if let Some(l) = limit {
        s.push_str(" LIMIT ");
        s.push_str(&l.to_string());
    }
    s
}

impl PassSession {
    /// `EXPLAIN UPDATE | DELETE | INSERT | REPLACE` of engine tables: the
    /// statement's `EXPLAIN` (module docs). `None`: another statement.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)] // one arm per statement
    pub(super) async fn engine_explain_dml(
        &mut self,
        cx: &mut ExecCtx<'_>,
        cat: &Arc<TenantCatalog>,
        current: Option<DbId>,
        sql: &Bytes,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        let head = sql
            .iter()
            .position(|b| !b.is_ascii_whitespace())
            .map_or(&sql[..0], |i| &sql[i..]);
        if head.len() < 8 || !head[..7].eq_ignore_ascii_case(b"EXPLAIN") {
            return Ok(None);
        }
        // `sql` is the engine's text already (`engine_text`).
        let Ok(t) = std::str::from_utf8(sql) else {
            return Ok(None);
        };
        let Ok(mut stmts) =
            sqlparser::parser::Parser::parse_sql(&sprig_plan::dialect::SprigMySql, t)
        else {
            return Ok(None);
        };
        let [
            Statement::Explain {
                statement,
                analyze: false,
                format: None,
                query_plan: false,
                estimate: false,
                options,
                verbose,
                ..
            },
        ] = stmts.as_mut_slice()
        else {
            return Ok(None);
        };
        let mysql = self.persona == sprig_proto_mysql::Persona::MySql84;
        // MariaDB's `EXPLAIN PARTITIONS` of a write: the query's, with the
        // column (the MySQL port has no such form: refused when bound).
        let partitions = sprig_plan::dialect::asks_partitions(options.as_deref());
        if options.is_some() && (mysql || !partitions) {
            return Ok(None);
        }
        // The MySQL port's `EXPLAIN` arrives as `EXPLAIN EXTENDED` (its
        // `filtered`), and its output then carries `partitions` (a split
        // or partitioned table's) where MySQL has it.
        let explain = if partitions {
            "EXPLAIN PARTITIONS"
        } else if mysql && *verbose {
            "EXPLAIN EXTENDED"
        } else {
            "EXPLAIN"
        };
        let (query, edit) = match &**statement {
            Statement::Update(u) => {
                if u.from.is_some() {
                    return Ok(None);
                }
                let Some((rel, shown)) = single(&u.table) else {
                    return Ok(None);
                };
                let order: &[ast::OrderByExpr] = &u.order_by;
                let q = format!(
                    "{explain} SELECT * FROM {rel}{}",
                    tail(u.selection.as_ref(), order, u.limit.as_ref())
                );
                (
                    q,
                    Edit::Relabel {
                        table: shown,
                        label: if mysql { "UPDATE" } else { "SIMPLE" },
                    },
                )
            }
            Statement::Delete(d) => {
                let tables = match &d.from {
                    ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t) => t,
                };
                if !d.tables.is_empty() || d.using.is_some() || tables.len() != 1 {
                    return Ok(None);
                }
                let Some((rel, shown)) = single(&tables[0]) else {
                    return Ok(None);
                };
                let q = format!(
                    "{explain} SELECT * FROM {rel}{}",
                    tail(d.selection.as_ref(), &d.order_by, d.limit.as_ref())
                );
                (
                    q,
                    Edit::Relabel {
                        table: shown,
                        label: if mysql { "DELETE" } else { "SIMPLE" },
                    },
                )
            }
            Statement::Insert(ins) => {
                let ast::TableObject::TableName(name) = &ins.table else {
                    return Ok(None);
                };
                let shown = match &ins.table_alias {
                    Some(a) => a.alias.value.clone(),
                    None => name
                        .0
                        .last()
                        .and_then(ast::ObjectNamePart::as_ident)
                        .map(|i| i.value.clone())
                        .unwrap_or_default(),
                };
                let label = if ins.replace_into && mysql {
                    "REPLACE"
                } else {
                    "INSERT"
                };
                let source = ins.source.as_deref();
                let values = source.is_none_or(|q| matches!(&*q.body, ast::SetExpr::Values(_)));
                if values {
                    // The target's columns aren't read: only the result's
                    // shape is needed from the planner.
                    (
                        format!("{explain} SELECT * FROM {name} LIMIT 0"),
                        Edit::Only {
                            table: shown,
                            label,
                        },
                    )
                } else {
                    let Some(q) = source else { return Ok(None) };
                    let edit = if mysql {
                        Edit::First {
                            table: shown,
                            label,
                        }
                    } else {
                        Edit::Relabel {
                            table: String::new(),
                            label: "SIMPLE",
                        }
                    };
                    (format!("{explain} {q}"), edit)
                }
            }
            _ => return Ok(None),
        };
        let q = Bytes::from(query.into_bytes());
        let mut sink = ExplainEdit {
            inner: out,
            edit,
            names: Vec::new(),
        };
        let r = Box::pin(self.engine_text_in(cx, cat, current, &q, None, more, format, &mut sink))
            .await?;
        if r.is_none() {
            return Err(super::not_on_engine(
                "this EXPLAIN of a write (its tables aren't all the engine's)",
            ));
        }
        Ok(r)
    }
}
