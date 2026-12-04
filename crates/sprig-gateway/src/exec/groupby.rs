//! 3306: MySQL 8.4's `ONLY_FULL_GROUP_BY` and its two `ORDER BY` rules,
//! applied before a tenant's statement runs.
//!
//! The rule itself is `sprig_sql::compat::groupby`. Its first pass accepts
//! a query whose every expression is grouped by its text. Table
//! definitions (columns, nullability, unique keys) came from MariaDB's
//! `information_schema`; none is read now, so a query that needs them
//! counts its tables as unknown, and the checker accepts it.

use std::sync::Arc;

use sprig_common::SprigError;
use sprig_proto_mysql::Persona;
use sprig_sql::compat::groupby::{self, Check, Meta, Outcome, TableMeta};
use sprig_sql::lex::LexOptions;

use super::PassSession;

/// Table definitions as the checker reads them: every table unknown.
struct Unknown;

impl Meta for Unknown {
    fn table(&self, _db: &str, _table: &str) -> Option<Option<Arc<TableMeta>>> {
        Some(None)
    }
}

impl PassSession {
    /// The 3306 check of one tenant statement (see the module docs):
    /// `Some(error)` when MySQL would refuse it.
    pub(super) fn group_check(&self, text: &[u8], lex: LexOptions) -> Option<SprigError> {
        if self.persona != Persona::MySql84 || !groupby::may_need(text) {
            return None;
        }
        let only_full_group_by = self
            .sv()
            .and_then(|b| b.client_sql_mode.as_deref())
            .is_none_or(|m| {
                sprig_sql::compat::sqlmode::parse_mysql(m)
                    .is_ok_and(sprig_sql::compat::sqlmode::Mode::only_full_group_by)
            });
        let current = self.current_logical();
        self.tenant.as_deref()?;
        let c = Check {
            current_db: current.as_deref(),
            only_full_group_by,
            meta: &Unknown,
        };
        match groupby::check(text, &lex, &c) {
            Outcome::Refuse(r) => {
                metrics::counter!("sprig_translator_rejected_total", "feature" => "only_full_group_by")
                    .increment(1);
                let state: [u8; 5] = r.sqlstate.as_bytes().try_into().unwrap_or(*b"42000");
                Some(SprigError::standard(r.code, state, r.message))
            }
            Outcome::Accept | Outcome::Need(_) => None,
        }
    }

    /// The dialect the 3306 `WITH ROLLUP` rewrite reads a statement with
    /// (`sprig_sql::compat::rollup`): the engine's, which runs what the
    /// rewrite prints (SE1482). Under `PIPES_AS_CONCAT` a `||` is
    /// `CONCAT()`, which the engine's dialect reads only as the engine
    /// text spells it: such a statement keeps `sqlparser`'s MySQL dialect,
    /// which prints `||` back as written.
    pub(super) fn rollup_dialect(&self, text: &[u8]) -> &'static dyn sqlparser::dialect::Dialect {
        if self.engine_modes().pipes_as_concat && text.windows(2).any(|w| w == b"||") {
            &sqlparser::dialect::MySqlDialect {}
        } else {
            &sprig_plan::dialect::SprigMySql
        }
    }
}
