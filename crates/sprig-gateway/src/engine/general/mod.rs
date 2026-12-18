//! General `SELECT`s on engine tables: the statements the single-table
//! binder ([`super::plan`]) doesn't take (joins, grouping, `DISTINCT`,
//! ordering off the key, expressions in the select list, set operations,
//! derived tables, common table expressions, subqueries) are planned by
//! `sprig_plan` and run on `sprig_exec`, over the session's engine
//! transaction.
//!
//! ```text
//! statement text (names mapped, row-level security predicates written in)
//!   ├─ plan::bind takes it            → the single-table path, as before
//!   └─ otherwise, a SELECT            → bind (this module):
//!        names::analyze   every table it names is an engine table of the
//!                         tenant, else 39960; the columns it may read
//!        [the seam]       privileges on those tables and columns, and the
//!                         row-level security coverage of each table
//!        run              storage::TxStorage behind sprig_plan's Storage:
//!                         only the bound tables, only the checked columns
//!        results          column definitions and values per port
//! ```
//!
//! - **What a statement may read is fixed before it is planned.** The
//!   planner gets a catalog that holds only the tables [`bind`] resolved,
//!   and storage that serves only those tables and, of their rows, only the
//!   columns the statement names ([`names`]); every other column reads as
//!   `NULL`. The caller checks privileges on exactly that set, so a column
//!   the session wasn't checked for can't reach a result.
//! - **Row-level security** predicates arrive in the statement's text (the
//!   tenant layer's rewrite puts each protected table's predicate on that
//!   table's rows before any join); the seam refuses a statement that reads
//!   a protected table the rewrite didn't cover.
//! - **One synchronous section.** A plan holds `Rc`s and can't cross an
//!   `await`: it is planned, run to its last row and dropped between two
//!   awaits, with the rows collected. A statement that reads many rows
//!   moves off the runtime's worker (`block_in_place`) after its first
//!   stretch. A write's `SELECT` whose answer its writes can't change
//!   hands its rows to the write a batch at a time instead ([`RowStream`],
//!   SE1230): the plan stays where it is between batches, and each batch
//!   is written with the transaction the plan's storage lends back.
//! - **Reads are consistent reads** at the transaction's read view. A
//!   locking clause, and any `SELECT` inside a SERIALIZABLE transaction,
//!   read the rows as they are now and lock what they read, as the
//!   single-table path does; such a statement runs off the runtime's
//!   worker, since a lock wait blocks its thread.

pub(crate) mod expanded;
pub(crate) mod names;
pub(crate) mod results;
pub(crate) mod storage;
mod vechints;

use std::sync::Arc;
use std::time::Instant;

use sprig_common::{Result, SprigError};
use sprig_engine::keys::collation::{Collation, Flavor};
use sprig_engine::txn::{LockMode, TxnOptions, Wait};
use sprig_exec::{Ctx, Persona, Session, SqlError, SqlMode};
use sprig_plan::{PlanOptions, Planner};
use sqlparser::ast::Statement;

use self::names::TableUse;
use self::storage::{Bound, TxStorage};
use super::assign::Env;
use super::keys::Space;
use super::plan::{Access, BindCtx, Op, Plan};
use super::row::Datum;
use super::session::SessionTxn;
use super::store::Tx;
use super::{Engine, not_on_engine};

/// The most bytes one statement's sorts, hash tables and held derived
/// rows may take.
const MEMORY_LIMIT: usize = 256 << 20;

/// Rows a statement pulls on the runtime's worker before the rest of it
/// moves off the worker.
const INLINE_ROWS: u64 = 4096;

/// How long a statement reads on the runtime's worker before it moves off
/// it, whatever its rows: an aggregate's or a sort's first row reads the
/// whole input (SE1673).
#[cfg(not(test))]
const INLINE_TIME: std::time::Duration = std::time::Duration::from_millis(50);
/// Tests: no time at all, so every statement that reads on a
/// multi-threaded runtime takes the second run off the worker.
#[cfg(test)]
const INLINE_TIME: std::time::Duration = std::time::Duration::ZERO;

/// Statements that ran again off the worker (tests).
#[cfg(test)]
pub(crate) static SHED_RUNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A bound general `SELECT` (or `EXPLAIN SELECT`).
#[derive(Debug)]
pub(crate) struct General {
    /// The statement, with database names in their logical form.
    pub stmt: Statement,
    /// `EXPLAIN SELECT`: the plan is the answer.
    pub explain: bool,
    /// The `EXPLAIN` is answered with MySQL's Note 1003 on the MySQL port
    /// (its traditional and JSON forms; not the tree the MySQL port draws
    /// from a JSON plan, which `sprig_sql::compat::explain` marks).
    pub explain_note: bool,
    /// `ANALYZE` (MariaDB's; the MySQL port's `EXPLAIN ANALYZE` arrives
    /// as `ANALYZE FORMAT=JSON`): the statement runs, and the plan with
    /// what it measured is the answer; `Some(true)` for the JSON form.
    pub analyze: Option<bool>,
    /// Every table the statement reads, with the columns it may read.
    pub tables: Vec<TableUse>,
    /// Where each result column comes from, when the select list says so
    /// (a plain select of table columns); empty otherwise.
    pub origins: Vec<Option<names::Origin>>,
    /// The name of each computed result column as the client wrote it,
    /// where the select list says (parallel to `origins`).
    pub written: Vec<Option<String>>,
    /// `?` placeholders.
    pub params: usize,
    /// The catalog version it was bound at.
    pub catalog_version: u64,
    /// The current database's logical name.
    pub current: Option<String>,
    /// The tenant's `lower_case_table_names` when it was bound: database
    /// names compare in lower case (`true`) or exactly (`false`, so that
    /// `CRM` and `crm` stay two databases).
    pub lower_case: bool,
    /// The locking clause (`FOR UPDATE`, `LOCK IN SHARE MODE`, `FOR
    /// SHARE`): every row read is locked.
    pub lock: Option<crate::engine::plan::RowLock>,
    /// Per table: it is read in the outermost query block's `FROM`.
    pub top: Vec<bool>,
    /// A write's `SELECT` (`multiwrite`): per table, whether its rows are
    /// locked exclusively (a target of the write) or in shared mode;
    /// every table read is locked, subqueries' too.
    pub lock_each: Option<Vec<bool>>,
    /// The views it reads (expanded into `stmt`), and the tables it
    /// names itself: whose rights each table is read with.
    pub views: names::Views,
    /// Per result column computed by a view read alone: (`table`, `org_table`)
    /// as the servers name a merged view's column.
    pub view_named: Vec<Option<(String, String)>>,
    /// The sequences its sequence functions name.
    pub sequences: Vec<names::SeqUse>,
    /// An `EXPLAIN` of a statement the single-table path runs on a range of
    /// its primary key: whether its `WHERE` has a part that goes with the
    /// pages read on shards led elsewhere (SE2240, with push-down on), and
    /// whether it has a `LIMIT` each shard is asked its share of (SE2242).
    /// `EXPLAIN`'s `pushed_down` (SE2465).
    pub explain_fast: Option<(bool, bool)>,
}

impl General {
    /// A single-table plan standing in for the statement where the
    /// prepared-statement record wants one (it is never run): its first
    /// table, nothing selected.
    pub(crate) fn placeholder(&self) -> Option<Plan> {
        let t = self.tables.first()?;
        Some(Plan {
            op: Op::Select { out: Vec::new() },
            table: Arc::clone(&t.def),
            db_name: bytes::Bytes::from(t.db_name.clone()),
            alias: bytes::Bytes::from(t.def.name.clone()),
            org_table: bytes::Bytes::from(t.def.name.clone()),
            access: Access::Full,
            filter: None,
            unkeyed: None,
            reverse: false,
            limit: None,
            offset: 0,
            params: self.params,
            param_types: vec![None; self.params],
            read: vec![false; t.def.columns.len()],
            written: vec![false; t.def.columns.len()],
            catalog_version: self.catalog_version,
            ordered: false,
            lock: None,
            check: None,
            dup_check: None,
            view_check: None,
            fks: None,
        })
    }
}

/// Whether the single-table binder's refusal `e` of `stmt` leaves the
/// statement to the planner: a `SELECT` it answered 39960 for.
pub(crate) fn takes(stmt: &Statement, e: &SprigError) -> bool {
    matches!(stmt, Statement::Query(_)) && e.code() == Some(sprig_common::SprigCode::NotOnEngine)
}

/// Binds `stmt` when it is a `SELECT` (or `EXPLAIN SELECT`) that names
/// engine tables; `None` when it names none, or is another statement.
/// `text`: the text `stmt` was parsed from, when the caller has it (the
/// names of computed columns are cut from it). `locking`: the text carried
/// a locking clause (`FOR UPDATE`, ...).
///
/// # Errors
/// `ER_SPRIG_NOT_ON_ENGINE` for a statement that also names a table of a
/// MariaDB-backed database or a view, a locking read, or a column type the
/// executor can't compute with; 1146.
pub(crate) fn bind(
    cx: &BindCtx<'_>,
    stmt: &Statement,
    text: Option<&str>,
    lock: Option<crate::engine::plan::RowLock>,
) -> Result<Option<General>> {
    bind_in(cx, stmt, text, lock, false)
}

/// [`bind`] for a set operation or table value constructor that reads no
/// table (`VALUES ROW(1), ROW(2)`, `SELECT 1 UNION SELECT 2`): the MySQL
/// port plans it here, so it is typed and described as MySQL does, not by
/// the MariaDB backend.
///
/// # Errors
/// As for [`bind`].
/// [`bind`] for the select of a view being defined: also when it reads no
/// table.
///
/// # Errors
/// As for [`bind`].
pub(crate) fn bind_view(
    cx: &BindCtx<'_>,
    stmt: &Statement,
    text: Option<&str>,
) -> Result<Option<General>> {
    bind_in(cx, stmt, text, None, true)
}

pub(crate) fn bind_tableless(
    cx: &BindCtx<'_>,
    stmt: &Statement,
    text: Option<&str>,
) -> Result<Option<General>> {
    use sqlparser::ast::SetExpr;
    let Statement::Query(q) = stmt else {
        return Ok(None);
    };
    // A set operation or VALUES, alone or as a derived table; or a
    // `JSON_TABLE` (MariaDB, which would run it, types it its way).
    let derived_values = match &*q.body {
        SetExpr::Select(s) => s.from.iter().any(|t| {
            matches!(&t.relation, sqlparser::ast::TableFactor::Derived { subquery, .. }
                if matches!(&*subquery.body, SetExpr::Values(_) | SetExpr::SetOperation { .. }))
                || std::iter::once(&t.relation)
                    .chain(t.joins.iter().map(|j| &j.relation))
                    .any(|f| matches!(f, sqlparser::ast::TableFactor::JsonTable { .. }))
        }),
        _ => false,
    };
    // Or common table expressions alone (`WITH RECURSIVE` number series).
    if !derived_values
        && q.with.is_none()
        && !matches!(&*q.body, SetExpr::Values(_) | SetExpr::SetOperation { .. })
    {
        return Ok(None);
    }
    // Any table at all (`information_schema`'s too) leaves it where it was.
    if names_table(stmt) {
        return Ok(None);
    }
    bind_in(cx, stmt, text, None, true)
}

/// Whether a statement names a table: any name in a `FROM` other than a
/// common table expression the statement defines.
fn names_table(stmt: &Statement) -> bool {
    names_table_where(stmt, false)
}

/// Whether a statement names a table without its database (a one-part
/// name that is no common table expression of the statement, nor `DUAL`):
/// with no current database, both servers answer 1046 for it (SE777).
pub(crate) fn names_unqualified_table(stmt: &Statement) -> bool {
    names_table_where(stmt, true)
}

/// [`names_table`]; `unqualified`: one-part names only.
fn names_table_where(stmt: &Statement, unqualified: bool) -> bool {
    struct Ctes(std::collections::HashSet<String>);
    impl sqlparser::ast::Visitor for Ctes {
        type Break = ();
        fn pre_visit_query(&mut self, q: &sqlparser::ast::Query) -> std::ops::ControlFlow<()> {
            if let Some(w) = &q.with {
                for c in &w.cte_tables {
                    self.0.insert(c.alias.name.value.to_lowercase());
                }
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut ctes = Ctes(std::collections::HashSet::new());
    let _ = sqlparser::ast::Visit::visit(stmt, &mut ctes);
    let mut found = false;
    let _ = sqlparser::ast::visit_relations(stmt, |n: &sqlparser::ast::ObjectName| {
        // A common table expression, or `DUAL` (no table at all).
        let cte = match n.0.as_slice() {
            [sqlparser::ast::ObjectNamePart::Identifier(i)] => {
                ctes.0.contains(&i.value.to_lowercase()) || crate::engine::plan::is_dual(i)
            }
            _ => false,
        };
        if cte || (unqualified && n.0.len() != 1) {
            return std::ops::ControlFlow::Continue(());
        }
        found = true;
        std::ops::ControlFlow::<()>::Break(())
    });
    found
}

/// [`bind`] for any query that names no table at all (not even
/// `information_schema`'s): constants, functions, set operations. For a
/// tenant whose every database is on the engine, where MariaDB has nothing
/// to answer.
///
/// # Errors
/// As for [`bind`].
pub(crate) fn bind_no_tables(
    cx: &BindCtx<'_>,
    stmt: &Statement,
    text: Option<&str>,
) -> Result<Option<General>> {
    // The query, or the query an `EXPLAIN` describes.
    let inner = match stmt {
        Statement::Query(_) => stmt,
        Statement::Explain { statement, .. } if matches!(**statement, Statement::Query(_)) => {
            statement
        }
        _ => return Ok(None),
    };
    if names_table(inner) {
        return Ok(None);
    }
    bind_in(cx, stmt, text, None, true)
}

fn bind_in(
    cx: &BindCtx<'_>,
    stmt: &Statement,
    text: Option<&str>,
    lock: Option<crate::engine::plan::RowLock>,
    tableless: bool,
) -> Result<Option<General>> {
    let mut analyze_json = None;
    let explain = match stmt {
        Statement::Query(_) => false,
        Statement::Explain {
            statement,
            analyze,
            format,
            query_plan,
            estimate,
            options,
            ..
        } if matches!(**statement, Statement::Query(_)) => {
            use sqlparser::ast::{AnalyzeFormat as F, AnalyzeFormatKind as K};
            let planner_form = matches!(
                format,
                None | Some(
                    K::Keyword(F::JSON | F::TRADITIONAL) | K::Assignment(F::JSON | F::TRADITIONAL)
                )
            );
            if *analyze {
                analyze_json = Some(matches!(
                    format,
                    Some(K::Keyword(F::JSON) | K::Assignment(F::JSON))
                ));
            }
            // MariaDB's `EXPLAIN PARTITIONS` is the tabular form with one
            // more column (the MySQL port refused it before here).
            let other_options =
                options.is_some() && !sprig_plan::dialect::asks_partitions(options.as_deref());
            if !planner_form || *query_plan || *estimate || other_options {
                // The tabular and JSON forms are the planner's; the other
                // forms would be answered from MariaDB's empty copy.
                return match names::analyze(cx, stmt, None, false)? {
                    Some(_) => Err(not_on_engine(
                        "EXPLAIN in another form than plain EXPLAIN SELECT, on engine tables",
                    )),
                    None => Ok(None),
                };
            }
            true
        }
        _ => return Ok(None),
    };
    let Some(a) = names::analyze(cx, stmt, text.filter(|_| !explain), tableless)? else {
        return Ok(None);
    };
    // A plain `EXPLAIN` reads no rows: the plan is the query's without
    // its locking clause, as on both servers (SE1485; Django's
    // `explain()` of a `select_for_update()`). `EXPLAIN ANALYZE` runs it.
    let locked = lock.is_some();
    let lock = lock.filter(|_| !explain || analyze_json.is_some());
    if lock.is_some() && explain {
        return Err(not_on_engine("EXPLAIN ANALYZE of a locking read"));
    }
    let top = top_tables(&a.stmt, &a.tables);
    // A locking read sends no filter (SE2240): it locks through the
    // shard's leader instead.
    let explain_fast = if explain && analyze_json.is_none() && !locked {
        fast_pushed(cx, stmt)
    } else {
        None
    };
    Ok(Some(General {
        stmt: a.stmt,
        explain,
        explain_note: explain
            && analyze_json.is_none()
            && text.is_none_or(|t| !t.contains(sprig_sql::compat::explain::TREE_MARK)),
        analyze: analyze_json,
        tables: a.tables,
        origins: a.origins,
        written: a.written,
        params: a.params,
        catalog_version: cx.names.version(),
        current: cx.current.map(|d| cx.names.db_name(d)),
        lower_case: cx.names.lower_case(),
        top,
        lock,
        lock_each: None,
        views: a.views,
        view_named: a.view_named,
        sequences: a.sequences,
        explain_fast,
    }))
}

/// `EXPLAIN`'s `pushed_down` for the one table of a statement the
/// single-table path runs ([`General::explain_fast`]): `condition` while
/// push-down is on (`replication.scan_pushdown`), `limit`.
fn explain_pushed(g: &General) -> Vec<String> {
    let Some((cond, limit)) = g.explain_fast else {
        return Vec::new();
    };
    let mut out = Vec::new();
    if cond && crate::engine::pushdown::on() {
        out.push("condition".to_owned());
    }
    if limit {
        out.push("limit".to_owned());
    }
    out
}

/// For an `EXPLAIN` (`stmt`) of a statement the single-table path runs on
/// a range of its primary key (where its pages read on shards led
/// elsewhere may carry its filter, SE2240, and a `LIMIT` sizes each
/// shard's share, SE2242): whether its `WHERE` has a part to send, and
/// whether it has a `LIMIT`. `None` for any other statement: the planner
/// runs it, and its reads of such shards carry neither (SE2385).
fn fast_pushed(cx: &BindCtx<'_>, stmt: &Statement) -> Option<(bool, bool)> {
    let Statement::Explain { statement, .. } = stmt else {
        return None;
    };
    let p = crate::engine::plan::bind(cx, statement).ok().flatten()?;
    if !p.is_select()
        || p.lock.is_some()
        || !matches!(
            p.access,
            Access::Full | Access::PkRange { .. } | Access::PkPrefix(_)
        )
    {
        return None;
    }
    let cond = p
        .filter
        .as_ref()
        .is_some_and(|f| crate::engine::pushdown::sends(f, &p.table));
    Some((cond, p.limit.is_some()))
}

/// Per table of `tables`: whether the outermost query block of `stmt`
/// reads it in its `FROM` (by one of the names it is read under).
fn top_tables(stmt: &Statement, tables: &[TableUse]) -> Vec<bool> {
    use sqlparser::ast::{SetExpr, TableFactor};
    let mut names: Vec<String> = Vec::new();
    let query = match stmt {
        Statement::Query(q) => Some(q),
        _ => None,
    };
    if let Some(q) = query
        && let SetExpr::Select(s) = &*q.body
    {
        let mut add = |f: &TableFactor| {
            if let TableFactor::Table { name, alias, .. } = f {
                if let Some(a) = alias {
                    names.push(a.name.value.to_lowercase());
                }
                if let Some(sqlparser::ast::ObjectNamePart::Identifier(i)) = name.0.last() {
                    names.push(i.value.to_lowercase());
                }
            }
        };
        for t in &s.from {
            add(&t.relation);
            for j in &t.joins {
                add(&j.relation);
            }
        }
    }
    tables
        .iter()
        .map(|t| t.aliases.iter().any(|a| names.contains(a)))
        .collect()
}

/// How a statement's reads lock.
#[derive(Debug, Clone, Copy)]
struct Lock {
    mode: LockMode,
    wait: Wait,
    /// Every table read is locked (SERIALIZABLE); otherwise only the
    /// tables of the outermost query block, as both servers lock for a
    /// locking clause (a subquery's tables are read without locks).
    all: bool,
}

/// A locking clause's lock.
fn lock_of(l: crate::engine::plan::RowLock, all: bool) -> Lock {
    Lock {
        mode: if l.exclusive {
            LockMode::Exclusive
        } else {
            LockMode::Shared
        },
        wait: l.wait,
        all,
    }
}

/// What the session's variables say to the expression engine, and to the
/// planner (`ONLY_FULL_GROUP_BY`).
#[derive(Debug, Clone)]
pub(crate) struct Seed {
    /// The session, without the statement's clock.
    pub session: Session,
    /// `ONLY_FULL_GROUP_BY`.
    pub only_full_group_by: bool,
    /// `WITH RECURSIVE`'s limit: `cte_max_recursion_depth` (3306),
    /// `max_recursive_iterations` (3307).
    pub max_recursion: u64,
    /// The session is bound by row-level security: the planner checks a
    /// block's conditions in the order written after a per-row subquery
    /// or a semi-join (`PlanOptions::ordered_conditions`, SE1762).
    pub ordered_conditions: bool,
}

impl Seed {
    /// From the session's variables as the backend session state tracks
    /// them (`get`), under the port's defaults for those it doesn't know.
    pub(crate) fn from_vars<'v>(
        mysql: bool,
        env: &Env,
        get: impl Fn(&str) -> Option<&'v str>,
    ) -> Self {
        let persona = if mysql {
            Persona::MySql
        } else {
            Persona::MariaDb
        };
        let mut s = Session::new(persona);
        let mut only_full_group_by = mysql;
        if let Some(m) = get("sql_mode") {
            let has = |f: &str| m.split(',').any(|x| x.trim().eq_ignore_ascii_case(f));
            let traditional = has("TRADITIONAL");
            let mut bits = 0;
            let mut set = |on: bool, bit: u32| {
                if on {
                    bits |= bit;
                }
            };
            set(
                has("STRICT_TRANS_TABLES") || has("STRICT_ALL_TABLES") || traditional,
                SqlMode::STRICT,
            );
            set(
                has("ERROR_FOR_DIVISION_BY_ZERO") || traditional,
                SqlMode::ERROR_FOR_DIVISION_BY_ZERO,
            );
            set(
                has("NO_UNSIGNED_SUBTRACTION"),
                SqlMode::NO_UNSIGNED_SUBTRACTION,
            );
            set(has("NO_ZERO_DATE") || traditional, SqlMode::NO_ZERO_DATE);
            set(
                has("NO_ZERO_IN_DATE") || traditional,
                SqlMode::NO_ZERO_IN_DATE,
            );
            set(has("ALLOW_INVALID_DATES"), SqlMode::ALLOW_INVALID_DATES);
            // MySQL rounds unless the client asked for
            // TIME_TRUNCATE_FRACTIONAL (SE1177); MariaDB with
            // TIME_ROUND_FRACTIONAL.
            set(
                has("TIME_ROUND_FRACTIONAL") || (mysql && !has("TIME_TRUNCATE_FRACTIONAL")),
                SqlMode::TIME_ROUND_FRACTIONAL,
            );
            set(has("NO_BACKSLASH_ESCAPES"), SqlMode::NO_BACKSLASH_ESCAPES);
            s.sql_mode = SqlMode(bits);
            only_full_group_by = has("ONLY_FULL_GROUP_BY");
        }
        if let Some(c) = get("collation_connection") {
            // The backend names MySQL's utf8mb4 default by MariaDB's.
            let named = if mysql && c.eq_ignore_ascii_case("utf8mb4_uca1400_ai_ci") {
                Some(Collation::Utf8mb4Mysql0900AiCi)
            } else {
                let flavor = if c.to_ascii_lowercase().contains("_0900_") {
                    Flavor::MySql
                } else {
                    Flavor::MariaDb
                };
                Collation::resolve(c, flavor)
            };
            if let Some(n) = named {
                s.collation_connection = n;
                let l = c.to_ascii_lowercase();
                s.connection_mb3 = l.starts_with("utf8mb3_") || l.starts_with("utf8_");
            }
        }
        let num = |k: &str| get(k).and_then(|v| v.trim().parse::<u64>().ok());
        if let Some(n) = num("div_precision_increment") {
            s.div_precision_increment = u8::try_from(n.min(30)).unwrap_or(4);
        }
        if let Some(n) = num("group_concat_max_len") {
            s.group_concat_max_len = n;
        }
        if let Some(n) = num("max_allowed_packet") {
            s.max_allowed_packet = n;
        }
        if let Some(n) = num("default_week_format") {
            s.default_week_format = u8::try_from(n.min(7)).unwrap_or(0);
        }
        // AES_ENCRYPT's cipher (ER-923): `SET` checked the name.
        if let Some(m) = get("block_encryption_mode").and_then(sprig_exec::BlockMode::parse) {
            s.block_encryption_mode = m;
        }
        s.time_zone_offset = env.tz.unwrap_or(0);
        // The MySQL port's `SET cte_max_recursion_depth` reaches the
        // session under MariaDB's name for it.
        let max_recursion = (if mysql {
            num("cte_max_recursion_depth").or_else(|| num("max_recursive_iterations"))
        } else {
            num("max_recursive_iterations")
        })
        .unwrap_or(1000);
        Self {
            session: s,
            only_full_group_by,
            max_recursion,
            ordered_conditions: false,
        }
    }

    /// The persona's defaults in UTC (tests).
    #[cfg(test)]
    pub(crate) fn of(mysql: bool) -> Self {
        Self::from_vars(mysql, &Env::STRICT, |_| None)
    }

    /// The session for a statement that starts now.
    fn now(&self) -> Session {
        let mut s = self.session.clone();
        let t = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        s.now_seconds = i64::try_from(t.as_secs()).unwrap_or(i64::MAX);
        s.now_micros = t.subsec_micros();
        s
    }
}

/// Where a write's `SELECT` hands its rows as it finds them, instead of
/// collecting them all first (`multiwrite`, SE1230).
pub(crate) trait RowStream {
    /// Once planned: whether the rows go to [`RowStream::take`] a batch at
    /// a time (`false`: they are collected, as for any `SELECT`).
    /// `columns`: the `SELECT`'s result columns as the planner typed them.
    fn streams(
        &mut self,
        explain: &[sprig_plan::ExplainRow],
        columns: &[sprig_plan::Column],
    ) -> bool;
    /// One batch of rows, written in `tx` (the statement's transaction,
    /// lent back by the plan's storage) before the next row is read.
    ///
    /// # Errors
    /// The write's: the statement stops there.
    fn take(&mut self, tx: &mut Tx, rows: &[Vec<Datum>]) -> Result<()>;
}

/// Where a `SELECT`'s answer goes as the plan finds its rows, once the
/// statement reads past its first stretch (SE1259): the session's client,
/// which reads them as they come, so the statement holds one batch instead
/// of its whole answer (and a long one isn't refused with 39003). Called on
/// the plan's thread, off the runtime's worker; the implementation waits
/// for its client there.
pub(crate) trait AnswerStream {
    /// The answer's columns, before its first row.
    ///
    /// # Errors
    /// The client's: the statement stops there.
    fn begin(&mut self, columns: &[sprig_plan::Column]) -> Result<()>;
    /// The next rows, in order.
    ///
    /// # Errors
    /// The client's: the statement stops there.
    fn rows(&mut self, rows: &[Vec<Datum>]) -> Result<()>;
}

/// An [`AnswerStream`] that remembers whether the answer started going to
/// the client: a statement may restart after an uncertainty conflict only
/// before that (SE1613).
struct Watched<'a> {
    inner: &'a mut (dyn AnswerStream + Send),
    begun: bool,
}

impl AnswerStream for Watched<'_> {
    fn begin(&mut self, columns: &[sprig_plan::Column]) -> Result<()> {
        self.begun = true;
        self.inner.begin(columns)
    }
    fn rows(&mut self, rows: &[Vec<Datum>]) -> Result<()> {
        self.begun = true;
        self.inner.rows(rows)
    }
}

/// After a statement in `tx`: whether to run it again after an uncertainty
/// conflict of a read on another node (SE1613), which it may when none of
/// its rows went out (`sent`). Not restarted, a pending conflict fails the
/// statement with 1213 (its rollback then ends the transaction).
///
/// # Errors
/// The restart's (39110: commits at the new view didn't finish here).
fn again(tx: &mut Tx, sent: bool, r: &mut Result<Rows>) -> Result<bool> {
    if !sent && tx.restart_statement()? {
        return Ok(true);
    }
    if tx.restart_pending() && r.is_ok() {
        *r = Err(sprig_engine::txn::errors::deadlock());
    }
    Ok(false)
}

/// Rows a streamed write's `SELECT` hands over at a time (SE1230): one
/// store batch.
const STREAM_BATCH: usize = 256;

/// What a general `SELECT` gave.
#[derive(Debug)]
#[allow(clippy::struct_field_names)] // `rows.rows`: the rows of the answer
pub(crate) struct Rows {
    /// The result columns as the planner typed them.
    pub columns: Vec<sprig_plan::Column>,
    /// The rows.
    pub rows: Vec<Vec<Datum>>,
    /// How many notes and warnings the statement raised.
    pub warnings: u16,
    /// The first of them (as many as the servers list).
    pub conds: Vec<sprig_exec::Warning>,
    /// Rows read from the store.
    pub examined: u64,
    /// Some table was read whole, without a key (`NO_INDEX_USED`).
    pub no_index: bool,
    /// Some table was read whole, by a key or not: what a write reports
    /// as "no index used".
    pub full_scan: bool,
    /// `SQL_CALC_FOUND_ROWS`: the rows found without the `LIMIT`.
    pub found: Option<u64>,
    /// Rows already sent through an [`AnswerStream`] (then `rows` is
    /// empty): `None` when the answer wasn't streamed.
    pub streamed: Option<u64>,
    /// What the rows hold, charged to the node's memory governor while
    /// they are kept (a statement past [`INLINE_ROWS`] rows; SE1111).
    _held: Option<super::memgov::Charge>,
}

/// What an answer's row holds in memory, roughly: the vector, each value,
/// and the bytes of its strings (for the governor's charge, SE1111).
fn answer_row_bytes(row: &[Datum]) -> u64 {
    let heap: usize = row
        .iter()
        .map(|d| match d {
            Datum::Str(b) | Datum::Bytes(b) | Datum::Json(b) => b.len() + 32,
            _ => 0,
        })
        .sum();
    (48 + std::mem::size_of_val(row) + heap) as u64
}

/// The step in which a long answer's rows are charged.
const ROWS_CHARGE_STEP: u64 = 4 << 20;

/// An executor error as the gateway's.
pub(crate) fn sql_error(e: SqlError) -> SprigError {
    match e.code {
        // What the planner or the expression engine doesn't cover yet: the
        // statement is refused, as every statement outside the engine's
        // reach is. (1305 here is a built-in function it doesn't have;
        // stored functions don't run on the engine.)
        1235 if e.message.starts_with("This version of SprigDB") => not_on_engine(
            e.message
                .strip_prefix("This version of SprigDB doesn't yet support '")
                .and_then(|m| m.strip_suffix('\''))
                .unwrap_or(&e.message),
        ),
        // A MySQL-only function on the MariaDB port: MariaDB's own 1305.
        1305 if e.is_mysql_only_function() => SprigError::standard(1305, *b"42000", e.message),
        1305 => not_on_engine(&format!("a function it doesn't have ({})", e.message)),
        _ => {
            let mut state = *b"HY000";
            if e.sqlstate.len() == 5 {
                state.copy_from_slice(e.sqlstate.as_bytes());
            }
            SprigError::standard(e.code, state, e.message)
        }
    }
}

/// How a statement runs: its parameters, session and limits.
#[derive(Debug)]
pub(crate) struct RunArgs<'a> {
    /// The tenant.
    pub tenant: u64,
    /// The bound parameters.
    pub params: &'a [Datum],
    /// The session's variables.
    pub seed: &'a Seed,
    /// When the session's statement time limit passes, and its error.
    pub deadline: Option<(Instant, fn() -> SprigError)>,
    /// The session, whose `KILL QUERY` ends a lock wait of the statement.
    pub stop: Option<Arc<crate::session::SessionHandle>>,
}

/// Ends the lock wait of the transaction `h` belongs to, from a task of
/// its own, when the session's `KILL QUERY` comes or the statement's time
/// limit passes: a locking read through the planner waits on its thread,
/// where neither can reach it otherwise. Aborted when the statement ends.
fn interrupt_on_stop(
    h: sprig_engine::txn::InterruptHandle,
    stop: Option<Arc<crate::session::SessionHandle>>,
    deadline: Option<Instant>,
) -> tokio::task::JoinHandle<()> {
    use sprig_engine::txn::Interrupt;
    tokio::spawn(async move {
        let killed = async {
            match &stop {
                Some(s) => s.flags().query_killed().await,
                None => std::future::pending().await,
            }
        };
        let timed = async {
            match deadline {
                Some(d) => tokio::time::sleep_until(d.into()).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = killed => h.interrupt(Interrupt::Kill),
            () = timed => h.interrupt(Interrupt::StatementTimeout),
        }
    })
}

impl Engine {
    /// The keyspace of each of `g`'s tables, as `tx` (a session's
    /// transaction) holds them or as they are now.
    async fn general_spaces(
        &self,
        tenant: u64,
        g: &General,
        mut tx: Option<&mut Tx>,
    ) -> Result<Vec<Space>> {
        let mut out = Vec::with_capacity(g.tables.len());
        for t in &g.tables {
            // A MongoDB collection has no table keyspace: storage reads its
            // documents (`storage::coll`).
            if t.coll.is_some() || t.stream.is_some() {
                out.push(storage::unread_space(&t.def));
                continue;
            }
            let held = tx.as_ref().and_then(|x| x.held(&t.def));
            let sp = if let Some(sp) = held {
                sp
            } else {
                // A parent's table read through a share: its own keyspace.
                let sp = self.space(t.tenant.unwrap_or(tenant), &t.def).await?;
                if let Some(x) = tx.as_mut() {
                    x.hold(&t.def, &sp);
                }
                sp
            };
            // A table from before the row record whose string keys were
            // written under the first collation names: its key order isn't
            // its columns' order, which the planner's ranges assume.
            if sp.first_format
                && (t.def.pk_key(true) != t.def.pk_key(false)
                    || (0..t.def.indexes.len())
                        .any(|ix| t.def.index_key(ix, true) != t.def.index_key(ix, false)))
            {
                return Err(not_on_engine(
                    "a join, grouping or expression on a table in the first row format whose \
                     string keys keep their first collations",
                ));
            }
            out.push(sp);
        }
        Ok(out)
    }

    /// Plans and runs `g` on `tx`, in one synchronous section: the
    /// transaction comes back with the result.
    #[allow(clippy::too_many_lines)] // storage, the run, its stretches
    fn general_exec(
        g: &General,
        spaces: Vec<Space>,
        mut tx: Option<Tx>,
        a: &RunArgs<'_>,
        lock: Option<Lock>,
        mut stream: Option<&mut dyn RowStream>,
        mut answer: Option<&mut (dyn AnswerStream + Send)>,
    ) -> (Option<Tx>, Result<Rows>) {
        // A definition a version behind an online rewrite's switch reads
        // the old generation: refused at the statement's view (SE2002).
        if let Some(t) = tx.as_mut() {
            for sp in &spaces {
                if let Some(next) = &sp.layout.next
                    && let Err(e) = next.fence(t)
                {
                    return (tx, Err(e));
                }
            }
        }
        // Without a transaction storage holds no rows: the plan is only
        // described.
        let dry = tx.is_none();
        // `MATCH ... AGAINST` over the tables' full-text indexes.
        let fulltext = if dry {
            None
        } else {
            crate::engine::fulltext::manager().map(|m| {
                let tables = g
                    .tables
                    .iter()
                    .zip(&spaces)
                    .filter(|(t, _)| !t.def.fulltext.is_empty() || !t.def.search.is_empty())
                    .map(|(t, sp)| crate::engine::fulltext::StmtTable {
                        schema: t.plan.schema.clone(),
                        name: t.plan.name.clone(),
                        tenant: t.tenant.unwrap_or(a.tenant),
                        def: Arc::clone(&t.def),
                        sp: sp.clone(),
                    })
                    .collect();
                crate::engine::fulltext::StmtSearch::new(m, tables)
            })
        };
        // `ORDER BY VEC_DISTANCE_*(c, q) LIMIT k` over the tables' vector
        // indexes.
        let vectors = if dry {
            None
        } else {
            crate::engine::vector::manager().and_then(|m| {
                // A table whose index hints leave its vector index out is
                // read in full (exact).
                let hints = vechints::Hints::of(&g.stmt);
                let tables = g
                    .tables
                    .iter()
                    .zip(&spaces)
                    .filter(|(t, _)| !hints.off(t))
                    .map(|(t, sp)| crate::engine::vector::StmtTable {
                        schema: t.plan.schema.clone(),
                        name: t.plan.name.clone(),
                        tenant: t.tenant.unwrap_or(a.tenant),
                        def: Arc::clone(&t.def),
                        sp: sp.clone(),
                    })
                    .collect();
                crate::engine::vector::StmtVectors::new(m, tables)
            })
        };
        let bounds: Vec<Bound> = g
            .tables
            .iter()
            .zip(spaces)
            .enumerate()
            .map(|(i, (t, sp))| {
                let l = match (&g.lock_each, lock) {
                    (Some(each), Some(l)) => {
                        let mode = if each.get(i).copied().unwrap_or(false) {
                            LockMode::Exclusive
                        } else {
                            LockMode::Shared
                        };
                        (l.all || g.top.get(i).copied().unwrap_or(true)).then_some((mode, l.wait))
                    }
                    _ => lock
                        .filter(|l| l.all || g.top.get(i).copied().unwrap_or(true))
                        .map(|l| (l.mode, l.wait)),
                };
                // Without a transaction nothing is read, so nothing is
                // locked; the planner still hears of the lock, so a plan
                // refused under it is refused when only described too.
                Bound::new(t, sp, l.filter(|_| !dry))
                    .locking(l.is_some())
                    .pushed(if i == 0 {
                        explain_pushed(g)
                    } else {
                        Vec::new()
                    })
                    .named_parts(if g.explain {
                        crate::engine::partition::explained(
                            u32::try_from(t.def.object.0).unwrap_or(u32::MAX),
                        )
                    } else {
                        None
                    })
            })
            .collect();
        let interrupt = lock
            .filter(|_| !dry)
            .and_then(|_| tx.as_ref().map(Tx::interrupt_handle));
        let storage = TxStorage::new(tx, bounds, a.deadline);
        let multi_thread = tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
        // A locking read may wait for a lock, blocking its thread: it runs
        // off the runtime's worker from the start.
        let off_worker = lock.is_some() && !dry && multi_thread;
        // Any other read runs its first stretch on the worker for at most
        // INLINE_TIME; one that reads longer runs again off the worker.
        let inline = !off_worker && !dry && multi_thread;
        if inline {
            storage.inline_for(INLINE_TIME);
        }
        let mut noted = false;
        let catalog = names::PlanCatalog::new(g);
        let mut session = a.seed.now();
        if let Some(f) = fulltext {
            session.info.fulltext = Some(f as Arc<dyn sprig_exec::FullText>);
        }
        if let Some(v) = vectors {
            session.info.vectors = Some(v as Arc<dyn sprig_exec::VectorIndexes>);
        }
        // A long answer's rows are charged as they come (SE1111): the
        // statement is refused (39003) when the node has no room for them,
        // instead of the process growing past its limit (an `UPDATE`
        // through joins or subqueries holds every row it found, locked,
        // before it writes the first).
        let mut held: Option<super::memgov::Charge> = None;
        let mut refused: Option<SprigError> = None;
        // The client's error while the answer streamed (SE1259).
        let mut unsent: Option<SprigError> = None;
        let mut run = || -> std::result::Result<Rows, SqlError> {
            let mut planner = Planner::new(&catalog, storage.shared(), &session);
            planner.options = PlanOptions {
                only_full_group_by: a.seed.only_full_group_by,
                memory_limit: Some(MEMORY_LIMIT),
                max_recursion: a.seed.max_recursion,
                ordered_conditions: a.seed.ordered_conditions,
                // `ANALYZE FORMAT=JSON` lists each table's partitions, as
                // `EXPLAIN FORMAT=JSON` does.
                describe: g.analyze == Some(true),
                ..PlanOptions::for_persona(session.persona)
            };
            let started = std::time::Instant::now();
            let stmt = match (&g.analyze, &g.stmt) {
                (Some(_), Statement::Explain { statement, .. }) => &**statement,
                _ => &g.stmt,
            };
            let mut plan = planner.plan(stmt, a.params)?;
            if !g.explain && !dry && !noted {
                noted = true;
                crate::autoindex::usage::note_plan(a.tenant, g, &plan.explain);
            }
            let mut ctx = Ctx::with_params(&session, a.params);
            if g.explain_note
                && session.persona == sprig_exec::Persona::MySql
                && let Some(text) = expanded::expanded(
                    &g.stmt,
                    &g.tables,
                    g.current.as_deref(),
                    g.lower_case,
                    &g.written,
                )
            {
                ctx.note(1003, text);
            }
            let mut rows = Vec::new();
            let mut done = dry;
            // A write's rows, a batch at a time (SE1230): only off the
            // runtime's worker (each batch's writes are awaited on this
            // thread), and only when the plan lets the write stream.
            if let Some(s) = stream.as_mut()
                && off_worker
                && !g.explain
                && g.analyze.is_none()
                && s.streams(&plan.explain, &plan.columns)
            {
                done = true;
                let mut batch = Vec::with_capacity(STREAM_BATCH);
                loop {
                    let next = plan.source.next(&mut ctx)?;
                    let end = next.is_none();
                    batch.extend(next);
                    if !batch.is_empty() && (end || batch.len() >= STREAM_BATCH) {
                        let wrote = storage.with_tx(|tx| s.take(tx, &batch)).unwrap_or_else(|| {
                            Err(SprigError::internal(
                                "engine: a write's rows without a transaction",
                            ))
                        });
                        batch.clear();
                        if let Err(e) = wrote {
                            refused = Some(e);
                            break;
                        }
                    }
                    if end {
                        break;
                    }
                }
            }
            // The first stretch runs where it is; a statement that is
            // still reading after it leaves the runtime's worker to the
            // other sessions.
            while !done && plan.rows_examined() < INLINE_ROWS && (rows.len() as u64) < INLINE_ROWS {
                match plan.source.next(&mut ctx)? {
                    Some(r) => rows.push(r),
                    None => done = true,
                }
            }
            if storage.end_inline() {
                // Run again off the worker (below).
                return Err(SqlError::new(
                    1105,
                    "HY000",
                    "engine: a statement's first stretch moved off the worker",
                ));
            }
            // A long answer goes to the client as the plan finds it, a
            // batch at a time, from the plan's thread (SE1259): only off
            // the runtime's worker, where the stream may wait for its
            // client.
            let mut streamed: Option<u64> = None;
            let streams = !done
                && !g.explain
                && g.analyze.is_none()
                && answer.is_some()
                && tokio::runtime::Handle::try_current().is_ok_and(|h| {
                    h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
                });
            if streams && let Some(ans) = answer.as_mut() {
                let mut send = || -> std::result::Result<(), SqlError> {
                    if let Err(e) = ans.begin(&plan.columns) {
                        unsent = Some(e);
                        return Ok(());
                    }
                    let mut sent = 0u64;
                    let mut batch = std::mem::take(&mut rows);
                    loop {
                        while !done && batch.len() < STREAM_BATCH {
                            match plan.source.next(&mut ctx)? {
                                Some(r) => batch.push(r),
                                None => done = true,
                            }
                        }
                        if !batch.is_empty() {
                            sent += batch.len() as u64;
                            streamed = Some(sent);
                            if let Err(e) = ans.rows(&batch) {
                                unsent = Some(e);
                                return Ok(());
                            }
                            batch.clear();
                        }
                        if done {
                            streamed = Some(sent);
                            return Ok(());
                        }
                    }
                };
                if off_worker {
                    send()?;
                } else {
                    crate::offload::block_in_place(send)?;
                }
            }
            if !done && streamed.is_none() && unsent.is_none() {
                let mut rest = || -> std::result::Result<(), SqlError> {
                    let mut bytes: u64 = rows.iter().map(|r| answer_row_bytes(r)).sum();
                    while let Some(r) = plan.source.next(&mut ctx)? {
                        bytes += answer_row_bytes(&r);
                        rows.push(r);
                        let have = held.as_ref().map_or(0, super::memgov::Charge::bytes);
                        if bytes >= have + ROWS_CHARGE_STEP {
                            let ok = match held.as_mut() {
                                Some(h) => h.grow(ROWS_CHARGE_STEP),
                                None => super::memgov::Charge::with_room(bytes)
                                    .map(|h| held = Some(h))
                                    .is_some(),
                            };
                            if !ok {
                                refused = Some(SprigError::new(
                                    sprig_common::SprigCode::MemoryLimit,
                                    format!(
                                        "the node is short of memory for the {} rows this statement found; it was rolled back; retry it, or read or change fewer rows at a time",
                                        rows.len()
                                    ),
                                ));
                                rows.clear();
                                return Ok(());
                            }
                        }
                    }
                    Ok(())
                };
                if !off_worker
                    && tokio::runtime::Handle::try_current().is_ok_and(|h| {
                        h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
                    })
                {
                    crate::offload::block_in_place(rest)?;
                } else {
                    rest()?;
                }
            }
            // `ANALYZE`: the rows go; the plan with what it measured is
            // the answer.
            if let Some(json) = g.analyze {
                let micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                let steps = sprig_plan::analyzed(&plan.explain, &plan.accesses, micros);
                let (mut src, columns) = sprig_plan::analyze_answer(&steps, micros, &session, json);
                rows.clear();
                while let Some(r) = src.next(&mut ctx)? {
                    rows.push(r);
                }
                plan.columns = columns;
            }
            let no_index = plan
                .explain
                .iter()
                .any(|r| r.access.as_deref() == Some("ALL"));
            Ok(Rows {
                columns: std::mem::take(&mut plan.columns),
                rows,
                warnings: u16::try_from(ctx.warning_count()).unwrap_or(u16::MAX),
                conds: ctx.warnings().to_vec(),
                examined: plan.rows_examined(),
                no_index: no_index && !g.explain,
                full_scan: plan
                    .explain
                    .iter()
                    .any(|r| matches!(r.access.as_deref(), Some("ALL" | "index"))),
                found: plan
                    .found_rows
                    .as_ref()
                    .map(|f| f.load(std::sync::atomic::Ordering::Relaxed)),
                streamed,
                _held: held.take(),
            })
        };
        let r = if off_worker {
            let watch =
                interrupt.map(|h| interrupt_on_stop(h, a.stop.clone(), a.deadline.map(|d| d.0)));
            let r = crate::offload::block_in_place(run);
            if let Some(w) = watch {
                w.abort();
            }
            r
        } else {
            let r = run();
            // The first stretch ran out of its time on the worker (its
            // reads were refused from then on, and nothing of it went
            // out): the statement runs again, off the worker (SE1673).
            if storage.take_shed() {
                #[cfg(test)]
                SHED_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                crate::offload::block_in_place(run)
            } else {
                r
            }
        };
        // The plan and the planner are gone: the storage is this
        // function's alone again.
        let (tx, failed) = storage.finish();
        let r = match (failed, r) {
            // The store's or the time limit's own error, not its stand-in.
            (Some(e), _) => Err(e),
            (None, _) if unsent.is_some() => Err(unsent.take().unwrap_or_else(|| {
                SprigError::internal("engine: a streamed answer lost its error")
            })),
            (None, _) if refused.is_some() => Err(refused.take().unwrap_or_else(|| {
                SprigError::internal("engine: a refused statement lost its error")
            })),
            (None, Ok(ran)) => Ok(ran),
            (None, Err(e)) => Err(sql_error(e)),
        };
        (tx, r)
    }

    /// Runs `g` in its own transaction (`opts`, `env`: the session's), and
    /// waits until what it read is durable.
    ///
    /// # Errors
    /// The statement's, or the engine's.
    pub(crate) async fn general_run(
        &self,
        g: &General,
        a: &RunArgs<'_>,
        opts: TxnOptions,
        env: Env,
    ) -> Result<Rows> {
        self.general_run_answering(g, a, opts, env, None).await
    }

    /// [`Self::general_run`], its answer sent through `answer` once it
    /// reads past its first stretch (SE1259).
    pub(crate) async fn general_run_answering(
        &self,
        g: &General,
        a: &RunArgs<'_>,
        opts: TxnOptions,
        env: Env,
        answer: Option<&mut (dyn AnswerStream + Send)>,
    ) -> Result<Rows> {
        let mut spaces = Some(self.general_spaces(a.tenant, g, None).await?);
        let mut tx = self.begin(opts)?;
        tx.set_env(env);
        // An autocommit statement's reads lock only for its locking clause
        // (a SERIALIZABLE autocommit read is a consistent read).
        let lock = g.lock.map(|l| lock_of(l, false));
        let mut answer = answer.map(|inner| Watched {
            inner,
            begun: false,
        });
        let (tx, r) = loop {
            let sp = match spaces.take() {
                Some(sp) => sp,
                None => self.general_spaces(a.tenant, g, None).await?,
            };
            let ans = answer.as_mut().map(|w| w as &mut (dyn AnswerStream + Send));
            let (back, mut r) = Self::general_exec(g, sp, Some(tx), a, lock, None, ans);
            let Some(mut back) = back else {
                return Err(SprigError::internal(
                    "engine: a statement lost its transaction",
                ));
            };
            let sent = answer.as_ref().is_some_and(|w| w.begun);
            if again(&mut back, sent, &mut r)? {
                tx = back;
                continue;
            }
            break (back, r);
        };
        match r {
            Ok(ran) => {
                tx.finish().await?;
                Ok(ran)
            }
            Err(e) => {
                tx.rollback();
                Err(e)
            }
        }
    }

    /// Runs `g` as one statement of the session's transaction `txn`, and
    /// waits until what it read is durable. On an error the transaction
    /// stays open, as after any failed statement.
    ///
    /// # Errors
    /// As for [`Engine::general_run`]; `ER_SPRIG_NOT_ON_ENGINE` inside a
    /// SERIALIZABLE transaction (its reads lock what they read).
    pub(crate) async fn general_run_in(
        &self,
        g: &General,
        a: &RunArgs<'_>,
        txn: &mut SessionTxn,
    ) -> Result<Rows> {
        self.general_run_in_with(g, a, txn, None, None).await
    }

    /// [`Self::general_run_in`], its answer sent through `answer` once it
    /// reads past its first stretch (SE1259).
    pub(crate) async fn general_answer_in(
        &self,
        g: &General,
        a: &RunArgs<'_>,
        txn: &mut SessionTxn,
        answer: &mut (dyn AnswerStream + Send),
    ) -> Result<Rows> {
        self.general_run_in_with(g, a, txn, None, Some(answer))
            .await
    }

    /// [`Engine::general_run_in`] for a write's `SELECT` (`multiwrite`):
    /// when `stream` takes them ([`RowStream::streams`]), the rows go to
    /// it a batch at a time as they are found, written before the next are
    /// read, and the answer comes back without rows; otherwise they are
    /// collected as for any `SELECT` (SE1230). An error of a write undoes
    /// the whole statement, as one of the `SELECT` does.
    ///
    /// # Errors
    /// As for [`Engine::general_run_in`], and the writes'.
    pub(crate) async fn general_stream_in(
        &self,
        g: &General,
        a: &RunArgs<'_>,
        txn: &mut SessionTxn,
        stream: &mut (dyn RowStream + Send),
    ) -> Result<Rows> {
        self.general_run_in_with(g, a, txn, Some(stream), None)
            .await
    }

    async fn general_run_in_with(
        &self,
        g: &General,
        a: &RunArgs<'_>,
        txn: &mut SessionTxn,
        stream: Option<&mut (dyn RowStream + Send)>,
        answer: Option<&mut (dyn AnswerStream + Send)>,
    ) -> Result<Rows> {
        let Some(tx) = txn.statement() else {
            return Err(SprigError::internal("engine: no open transaction"));
        };
        // Every read of a SERIALIZABLE transaction locks what it reads, in
        // shared mode, unless its locking clause asks for more.
        // A write's `SELECT` locks its subqueries' rows too, except at
        // READ COMMITTED (both servers).
        let all = if g.lock_each.is_some() {
            tx.options().isolation != sprig_engine::txn::Isolation::ReadCommitted
        } else {
            tx.shared_reads()
        };
        let lock = g.lock.map(|l| lock_of(l, all)).or_else(|| {
            tx.shared_reads().then_some(Lock {
                mode: LockMode::Shared,
                wait: Wait::Block,
                all: true,
            })
        });
        let mut spaces = Some(self.general_spaces(a.tenant, g, Some(tx)).await?);
        tx.begin_statement();
        let mut stream = stream;
        let mut answer = answer.map(|inner| Watched {
            inner,
            begun: false,
        });
        let (tx, r) = loop {
            let sp = if let Some(sp) = spaces.take() {
                sp
            } else {
                let Some(tx) = txn.open_tx() else {
                    return Err(SprigError::internal("engine: no open transaction"));
                };
                self.general_spaces(a.tenant, g, Some(tx)).await?
            };
            // The plan's storage owns the transaction while it runs: nothing
            // is awaited between taking it and putting it back.
            let Some(owned) = txn.lend() else {
                return Err(SprigError::internal("engine: no open transaction"));
            };
            let st = stream.as_deref_mut().map(|s| s as &mut dyn RowStream);
            let ans = answer.as_mut().map(|w| w as &mut (dyn AnswerStream + Send));
            let (owned, mut r) = Self::general_exec(g, sp, Some(owned), a, lock, st, ans);
            let Some(owned) = owned else {
                return Err(SprigError::internal(
                    "engine: a statement lost its transaction",
                ));
            };
            let tx = txn.restore(owned);
            // A write's `SELECT` streaming into its writes doesn't restart
            // here (its stream counted rows already); neither does an
            // answer that started going out.
            let sent = stream.is_some() || answer.as_ref().is_some_and(|w| w.begun);
            match again(tx, sent, &mut r) {
                Ok(true) => {}
                Ok(false) => break (tx, r),
                Err(e) => break (tx, Err(e)),
            }
        };
        match r {
            Ok(ran) => tx.gate().await.map(|()| ran),
            Err(e) => {
                tx.rollback_statement();
                Err(e)
            }
        }
    }

    /// Runs `g` as a part of the statement already running in `txn` (an
    /// `ON DUPLICATE KEY UPDATE`'s values for a collection's conflicting
    /// document): no new statement starts, and an error undoes nothing
    /// (the running statement's own error handling does).
    ///
    /// # Errors
    /// The statement's, or the engine's.
    pub(crate) async fn general_run_part(
        &self,
        g: &General,
        a: &RunArgs<'_>,
        txn: &mut SessionTxn,
    ) -> Result<Rows> {
        let Some(tx) = txn.open_tx() else {
            return Err(SprigError::internal("engine: no open transaction"));
        };
        let all = if g.lock_each.is_some() {
            tx.options().isolation != sprig_engine::txn::Isolation::ReadCommitted
        } else {
            tx.shared_reads()
        };
        let lock = g.lock.map(|l| lock_of(l, all)).or_else(|| {
            tx.shared_reads().then_some(Lock {
                mode: LockMode::Shared,
                wait: Wait::Block,
                all: true,
            })
        });
        let spaces = self.general_spaces(a.tenant, g, Some(tx)).await?;
        let Some(owned) = txn.lend() else {
            return Err(SprigError::internal("engine: no open transaction"));
        };
        let (owned, r) = Self::general_exec(g, spaces, Some(owned), a, lock, None, None);
        let Some(owned) = owned else {
            return Err(SprigError::internal(
                "engine: a statement lost its transaction",
            ));
        };
        let tx = txn.restore(owned);
        let ran = r?;
        tx.gate().await.map(|()| ran)
    }

    /// The result columns of `g` without running it (a `PREPARE`): planned
    /// over storage that holds no rows, with every parameter standing as
    /// the number 1.
    ///
    /// # Errors
    /// The errors the servers raise when they prepare the statement.
    /// Automatic indexing's what-if planning: plans the bound `SELECT`
    /// `g` with `params` as the tables are, and also with `hypo` added
    /// (a hypothetical index), in a read-only transaction of its own that
    /// takes no locks and is rolled back. Nothing is executed.
    ///
    /// # Errors
    /// The planner's, or the engine's.
    pub(crate) async fn general_whatif(
        &self,
        tenant: u64,
        g: &General,
        params: &[Datum],
        seed: &Seed,
        hypo: Option<&sprig_plan::whatif::Hypothetical>,
    ) -> Result<(
        sprig_plan::whatif::Estimate,
        Option<sprig_plan::whatif::Estimate>,
    )> {
        use sprig_plan::whatif::{Prepared, estimate};
        let spaces = self.general_spaces(tenant, g, None).await?;
        let tx = self.begin(TxnOptions::default())?;
        let bounds: Vec<Bound> = g
            .tables
            .iter()
            .zip(spaces)
            .map(|(t, sp)| Bound::new(t, sp, None))
            .collect();
        let storage = TxStorage::new(Some(tx), bounds, None);
        let catalog = names::PlanCatalog::new(g);
        let session = seed.now();
        let options = PlanOptions {
            only_full_group_by: seed.only_full_group_by,
            memory_limit: Some(MEMORY_LIMIT),
            max_recursion: seed.max_recursion,
            ordered_conditions: seed.ordered_conditions,
            ..PlanOptions::for_persona(session.persona)
        };
        let base = estimate(
            &catalog,
            storage.shared(),
            &session,
            Some(options.clone()),
            &g.stmt,
            params,
        );
        let with = hypo.map(|h| {
            Prepared::new(&catalog, storage.shared(), h)
                .and_then(|p| p.estimate(&session, Some(options.clone()), &g.stmt, params))
        });
        let (tx, failed) = storage.finish();
        if let Some(tx) = tx {
            tx.rollback();
        }
        if let Some(e) = failed {
            return Err(e);
        }
        let base = base.map_err(sql_error)?;
        let with = match with {
            Some(Ok(e)) => Some(e),
            Some(Err(e)) => return Err(sql_error(e)),
            None => None,
        };
        Ok((base, with))
    }

    pub(crate) fn general_describe(g: &General, seed: &Seed) -> Result<Vec<sprig_plan::Column>> {
        let spaces = g
            .tables
            .iter()
            .map(|t| storage::unread_space(&t.def))
            .collect();
        let params = vec![Datum::Int(1); g.params];
        let a = RunArgs {
            tenant: 0,
            params: &params,
            seed,
            deadline: None,
            stop: None,
        };
        // The locking clause too: a statement refused under it (hybrid
        // search) is refused at PREPARE, not only at each EXECUTE.
        let lock = g.lock.map(|l| lock_of(l, false));
        Self::general_exec(g, spaces, None, &a, lock, None, None)
            .1
            .map(|ran| ran.columns)
    }
}

#[cfg(test)]
mod tests;
