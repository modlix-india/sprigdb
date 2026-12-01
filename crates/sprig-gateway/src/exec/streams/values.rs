//! Values of `INSERT INTO <stream> ... VALUES (...)` that aren't literals
//! (`JSON_OBJECT(...)`, `CONCAT(...)`, `NOW()`, `@v`): LLD 45 step 6,
//! lead-small SE1024.
//!
//! The stream layer reads only literal values (`sprig_streams::grammar::
//! insert_values`). Before a publish is planned, every other value of the
//! statement's `VALUES` rows is evaluated by the engine's expression
//! engine (`sprig_plan` and `sprig_exec`, with the session's variables,
//! `sql_mode`, time zone and user variables, at the statement's clock),
//! all in one table-less `SELECT`, and written back into the text as a
//! literal: `NULL`, or `X'..'` with its text's bytes (what a literal of the
//! same text would publish). The stream layer then plans the text as if
//! the client had written those literals, on every publish path (the
//! session's own stream, `FOR TENANT`, `IN TENANT`, a member's own
//! instance, a broadcast).
//!
//! A value that reads a table (a subquery) is refused with 1235: only
//! expressions without tables are evaluated here.

use std::fmt::Write as _;
use std::ops::Range;
use std::sync::Arc;

use sprig_common::{Result, SprigError};
use sprig_exec::{Ctx, ExprType, Session, SqlError};
use sprig_plan::access::Storage;
use sprig_plan::mem::MemDb;
use sprig_plan::{PlanOptions, Planner};
use sprig_sql::lex::LexOptions;
use sqlparser::parser::Parser;

fn sql_error(e: SqlError) -> SprigError {
    // A value that reads a table: the empty catalog here has none.
    if matches!(e.code, 1146 | 1046) {
        return unsupported();
    }
    let mut state = *b"HY000";
    if e.sqlstate.len() == 5 {
        state.copy_from_slice(e.sqlstate.as_bytes());
    }
    SprigError::standard(e.code, state, e.message)
}

fn unsupported() -> SprigError {
    SprigError::standard(
        1235,
        *b"42000",
        "This version of SprigDB doesn't yet support 'a value that reads a table in INSERT INTO \
         <stream>' on a stream of an engine database",
    )
}

/// The value expressions of `sql`'s `VALUES` rows that aren't literals,
/// by byte range, in the text's order (empty: none, or no `VALUES` rows).
fn expressions(sql: &str, lex: LexOptions) -> Vec<Range<usize>> {
    sprig_streams::grammar::insert_value_spans(sql.as_bytes(), &lex)
        .unwrap_or_default()
        .into_iter()
        .flatten()
        .filter(|(_, literal)| !literal)
        .map(|(r, _)| r)
        .collect()
}

/// Whether `sql` is an `INSERT ... VALUES` with a value that isn't a
/// literal.
pub(crate) fn has_expressions(sql: &str, lex: LexOptions) -> bool {
    !expressions(sql, lex).is_empty()
}

/// `sql` with every value of its `VALUES` rows that isn't a literal
/// evaluated under `session` and written in as a literal; `None` when
/// every value is a literal already (or the statement has no `VALUES`
/// rows).
///
/// # Errors
/// The expressions' (as the planner and the expression engine raise
/// them); 1235 for a value that reads a table.
pub(crate) fn literalize(sql: &str, lex: LexOptions, session: &Session) -> Result<Option<String>> {
    let exprs = expressions(sql, lex);
    if exprs.is_empty() {
        return Ok(None);
    }
    let mut query = String::from("SELECT ");
    for (i, r) in exprs.iter().enumerate() {
        if i > 0 {
            query.push_str(", ");
        }
        query.push_str(&sql[r.clone()]);
    }
    let values = evaluate(&query, session)?;
    if values.len() != exprs.len() {
        return Err(SprigError::internal(
            "stream publish: the values' count changed in evaluation",
        ));
    }
    let mut out = String::with_capacity(sql.len() + 64);
    let mut at = 0usize;
    for (r, v) in exprs.iter().zip(values) {
        out.push_str(&sql[at..r.start]);
        match v {
            None => out.push_str("NULL"),
            Some(b) => {
                out.push_str("X'");
                for x in b {
                    let _ = write!(out, "{x:02X}");
                }
                out.push('\'');
            }
        }
        at = r.end;
    }
    out.push_str(&sql[at..]);
    Ok(Some(out))
}

/// The one row of a table-less `query`, each value as its text's bytes
/// (`None`: `NULL`).
fn evaluate(query: &str, session: &Session) -> Result<Vec<Option<Vec<u8>>>> {
    let stmts = Parser::parse_sql(&sprig_plan::dialect::SprigMySql, query).map_err(|e| {
        SprigError::standard(
            1064,
            *b"42000",
            format!("You have an error in your SQL syntax in a value of INSERT INTO <stream>: {e}"),
        )
    })?;
    let [stmt] = stmts.as_slice() else {
        return Err(SprigError::standard(
            1064,
            *b"42000",
            "You have an error in your SQL syntax in a value of INSERT INTO <stream>",
        ));
    };
    let db = Arc::new(MemDb::new(""));
    let persona = session.persona;
    let ran = (|| -> std::result::Result<Vec<Option<Vec<u8>>>, SqlError> {
        let storage: Arc<dyn Storage> = Arc::clone(&db) as Arc<dyn Storage>;
        let mut planner = Planner::new(db.as_ref(), storage, session);
        planner.options = PlanOptions::for_persona(persona);
        let mut plan = planner.plan(stmt, &[])?;
        let tys: Vec<ExprType> = plan.columns.iter().map(|c| c.ty).collect();
        let mut ctx = Ctx::new(session);
        let Some(row) = plan.source.next(&mut ctx)? else {
            return Ok(vec![None; tys.len()]);
        };
        Ok(row
            .iter()
            .zip(&tys)
            .map(|(v, ty)| sprig_exec::value_text(v, ty, persona).map(|b| b.to_vec()))
            .collect())
    })();
    ran.map_err(sql_error)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn values_that_arent_literals_are_written_in() {
        let lex = LexOptions::mariadb();
        let s = Session::new(sprig_exec::Persona::MariaDb);
        let sql = "INSERT INTO sec.ev FOR TENANT t1 (key, value) VALUES \
                   (7, JSON_OBJECT('type', 'user.added', 'id', 7)), ('k', CONCAT('a', NULL)), \
                   (1 + 1, UPPER('x'))";
        let out = literalize(sql, lex, &s).unwrap().unwrap();
        let hex = |t: &str| {
            let mut h = String::from("X'");
            for b in t.bytes() {
                let _ = write!(h, "{b:02X}");
            }
            h.push('\'');
            h
        };
        assert_eq!(
            out,
            format!(
                "INSERT INTO sec.ev FOR TENANT t1 (key, value) VALUES (7, {}), ('k', CONCAT('a', NULL)), ({}, {})",
                hex(r#"{"type": "user.added", "id": 7}"#),
                hex("2"),
                hex("X")
            )
        );
        // (`CONCAT` of literals is a literal to the stream layer already.)
        // The stream layer reads the result as literals.
        let rows = sprig_streams::grammar::insert_values(out.as_bytes(), &lex).unwrap();
        assert_eq!(
            rows[0][1].as_deref(),
            Some(&br#"{"type": "user.added", "id": 7}"#[..])
        );
        assert_eq!(rows[1][1], None);
        // Literals only: nothing to do.
        assert!(
            literalize("INSERT INTO s VALUES (1, 'a')", lex, &s)
                .unwrap()
                .is_none()
        );
        // An unknown function: its error.
        let e = literalize("INSERT INTO s VALUES (1, NO_SUCH_FN(1))", lex, &s).unwrap_err();
        assert_eq!(e.protocol().mysql_errno, 1305, "{e:?}");
        // A value that reads a table: 1235.
        let e = literalize("INSERT INTO s VALUES (1, (SELECT a FROM t))", lex, &s).unwrap_err();
        assert_eq!(e.protocol().mysql_errno, 1235, "{e:?}");
    }
}
