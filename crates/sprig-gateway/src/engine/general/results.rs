//! A general `SELECT`'s result as each port's server reports it: the
//! column definitions and the values of the text and binary protocols.
//!
//! - **A column of a table, selected unchanged** (the statement's
//!   outermost select list names it): its definition and values come from
//!   the table's column through the single-table path's encoders
//!   ([`crate::engine::meta`]), so they are the bytes that path sends. A
//!   column of the inner side of an outer join can be `NULL`: its
//!   `NOT NULL` flag is cleared.
//! - **Anything computed**: the definition comes from the planner's static
//!   type (`ExprType::meta`), the value's text from the expression
//!   engine's printer. No table or database name, as on the servers.

use bytes::Bytes;
use sprig_common::{Result, SprigError};
use sprig_engine::keys::collation::{Charset, Collation};
use sprig_exec::{ExprType, FieldType, Kind, Persona};
use sprig_proto_mysql::resultset::{ColumnFlags, column_type};
use sprig_proto_mysql::{ColumnDef, Value};

use super::General;
use crate::engine::assign::Env;
use crate::engine::meta::{self, Results};
use crate::engine::row::Datum;
use crate::engine::temporal;

/// What one result column is.
#[derive(Debug, Clone)]
pub(crate) enum Shape {
    /// Column `column` of table `table` ([`General::tables`]), unchanged.
    Column {
        /// The table.
        table: usize,
        /// The column.
        column: usize,
    },
    /// A computed value of this type.
    Value(ExprType),
}

/// A result's columns: what each is, and its definition for the session's
/// results character set.
#[derive(Debug, Clone)]
pub(crate) struct Layout {
    /// What each column is.
    pub shapes: Vec<Shape>,
    /// The definitions sent.
    pub defs: Vec<ColumnDef>,
}

fn exec_persona(results: Results) -> Persona {
    if results.mysql {
        Persona::MySql
    } else {
        Persona::MariaDb
    }
}

fn wire_type(f: FieldType) -> u8 {
    match f {
        FieldType::Null => column_type::NULL,
        FieldType::Tiny => column_type::TINY,
        FieldType::Short => column_type::SHORT,
        FieldType::Int24 => column_type::INT24,
        FieldType::Long => column_type::LONG,
        FieldType::LongLong => column_type::LONGLONG,
        FieldType::Year => column_type::YEAR,
        FieldType::Bit => column_type::BIT,
        FieldType::NewDecimal => column_type::NEWDECIMAL,
        FieldType::Float => column_type::FLOAT,
        FieldType::Double => column_type::DOUBLE,
        FieldType::VarString => column_type::VAR_STRING,
        FieldType::String => column_type::STRING,
        FieldType::Blob => column_type::BLOB,
        FieldType::MediumBlob => column_type::MEDIUM_BLOB,
        FieldType::LongBlob => column_type::LONG_BLOB,
        FieldType::Date => column_type::DATE,
        FieldType::Time => column_type::TIME,
        FieldType::DateTime => column_type::DATETIME,
        FieldType::Timestamp => column_type::TIMESTAMP,
        FieldType::Json => column_type::JSON,
        FieldType::Geometry => column_type::GEOMETRY,
    }
}

/// The definition of a computed column named `name`.
pub(crate) fn value_def(name: &str, ty: &ExprType, results: Results) -> ColumnDef {
    let m = ty.meta(exec_persona(results));
    let text = ty.kind == Kind::Str && ty.coll != Collation::Binary;
    let (charset, length) = if text {
        // A character string is reported in the results character set.
        let own_mb = sprig_exec::types::mb_max_len(ty.coll);
        let (id, mb) = match results.cs {
            Some(r) => (r.id, r.mbmax),
            None => (
                meta::id_of(ty.coll.name())
                    .or_else(|| meta::static_id(ty.coll.name()))
                    .unwrap_or(224),
                own_mb,
            ),
        };
        let length = if m.field == FieldType::Json {
            // MySQL's JSON: one fixed length.
            m.len
        } else {
            u32::try_from(u64::from(ty.len) * u64::from(mb)).unwrap_or(u32::MAX)
        };
        (id, length)
    } else {
        (63, m.len)
    };
    let mut flags = ColumnFlags::empty();
    if m.not_null {
        flags |= ColumnFlags::NOT_NULL;
    }
    if m.unsigned {
        flags |= ColumnFlags::UNSIGNED;
    }
    // A JSON value is binary text on both servers (MariaDB's JSON columns
    // are utf8mb4_bin).
    if m.binary || ty.coll.name().ends_with("_bin") || ty.json {
        flags |= ColumnFlags::BINARY;
    }
    // MariaDB names a geometry's subtype in its extended metadata block
    // (`type=point`), for columns and computed values alike.
    let ext_type = match ty.geom {
        Some(t) if !results.mysql && t != sprig_exec::geo::GeoType::Geometry => {
            ColumnDef::ext_metadata(Some(t.column_name(true).as_bytes()), None)
        }
        _ => None,
    };
    // Neither server marks a computed long text or blob with BLOB_FLAG;
    // MySQL's temporary tables do (see `set_result_def`).
    ColumnDef {
        name: Bytes::from(name.to_owned()),
        charset,
        length,
        col_type: wire_type(m.field),
        flags: flags.bits(),
        decimals: m.dec,
        ext_type,
        ..ColumnDef::default()
    }
}

/// Whether `stmt`'s outermost query is a set operation or a table value
/// constructor, and if so whether it removes duplicates somewhere (a
/// `UNION` without `ALL`, any `INTERSECT` or `EXCEPT`).
fn set_operation(stmt: &sqlparser::ast::Statement) -> Option<bool> {
    use sqlparser::ast::{SetExpr, SetOperator, SetQuantifier, Statement};
    fn dedups(e: &SetExpr) -> bool {
        match e {
            SetExpr::SetOperation {
                left,
                op,
                set_quantifier,
                right,
            } => {
                let here = match op {
                    SetOperator::Union => !matches!(
                        set_quantifier,
                        SetQuantifier::All | SetQuantifier::AllByName
                    ),
                    _ => true,
                };
                here || dedups(left) || dedups(right)
            }
            SetExpr::Query(q) => dedups(&q.body),
            _ => false,
        }
    }
    let Statement::Query(q) = stmt else {
        return None;
    };
    match &*q.body {
        b @ SetExpr::SetOperation { .. } => Some(dedups(b)),
        SetExpr::Values(_) => Some(false),
        _ => None,
    }
}

/// Whether the top query of `stmt` computes a window function.
fn has_window(stmt: &sqlparser::ast::Statement) -> bool {
    use sqlparser::ast::{Expr, SelectItem, SetExpr, Statement};
    let Statement::Query(q) = stmt else {
        return false;
    };
    let SetExpr::Select(s) = &*q.body else {
        return false;
    };
    let mut found = false;
    let mut look = |e: &Expr| {
        let _ = sqlparser::ast::visit_expressions(e, |x: &Expr| {
            if matches!(x, Expr::Function(f) if f.over.is_some()) {
                found = true;
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
    };
    for i in &s.projection {
        if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = i {
            look(e);
        }
    }
    if let Some(ob) = &q.order_by
        && let sqlparser::ast::OrderByKind::Expressions(list) = &ob.kind
    {
        for o in list {
            look(&o.expr);
        }
    }
    found
}

/// Whether `stmt` is a set operation the servers gather in a temporary
/// table and then read whole: one that removes duplicates, uses
/// `INTERSECT` or `EXCEPT`, or orders its whole result. Its answer says
/// "no index used" (both servers).
pub(crate) fn set_operation_scans(stmt: &sqlparser::ast::Statement) -> bool {
    use sqlparser::ast::{SetExpr, SetOperator, Statement};
    fn intersects(e: &SetExpr) -> bool {
        match e {
            SetExpr::SetOperation {
                left, op, right, ..
            } => !matches!(op, SetOperator::Union) || intersects(left) || intersects(right),
            SetExpr::Query(q) => intersects(&q.body),
            _ => false,
        }
    }
    let Statement::Query(q) = stmt else {
        return false;
    };
    if !matches!(&*q.body, SetExpr::SetOperation { .. }) {
        return false;
    }
    set_operation(stmt).unwrap_or(false) || intersects(&q.body) || q.order_by.is_some()
}

/// Per result column of `stmt` (`n` of them): when it is a column of a
/// derived table that is a set operation or a table value constructor
/// (`SELECT v.t FROM a JOIN (SELECT ... UNION ...) v`), that table's alias
/// and whether the operation removes duplicates. Such columns are
/// described as the set operation's own, with the derived table's name.
fn derived_set_columns(stmt: &sqlparser::ast::Statement, n: usize) -> Vec<Option<(String, bool)>> {
    use sqlparser::ast::{Expr, SelectItem, SetExpr, Statement, TableFactor};
    let none = vec![None; n];
    let Statement::Query(q) = stmt else {
        return none;
    };
    let SetExpr::Select(s) = &*q.body else {
        return none;
    };
    let mut factors = 0usize;
    let mut derived: Vec<(String, bool)> = Vec::new();
    for twj in &s.from {
        for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
            factors += 1;
            if let TableFactor::Derived {
                subquery,
                alias: Some(alias),
                ..
            } = f
                && let Some(dedup) = set_operation(&Statement::Query(subquery.clone()))
            {
                derived.push((alias.name.value.clone(), dedup));
            }
        }
    }
    if derived.is_empty() {
        return none;
    }
    let only = (factors == 1).then(|| derived[0].clone());
    let all_stars = s.projection.iter().all(|i| {
        matches!(
            i,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
        )
    });
    if all_stars {
        return vec![only; n];
    }
    if s.projection.len() != n
        || s.projection.iter().any(|i| {
            matches!(
                i,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        })
    {
        return none;
    }
    s.projection
        .iter()
        .map(|i| {
            let (SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) = i else {
                return None;
            };
            match e {
                Expr::Identifier(_) => only.clone(),
                Expr::CompoundIdentifier(p) if p.len() == 2 => derived
                    .iter()
                    .find(|(a, _)| a.eq_ignore_ascii_case(&p[0].value))
                    .cloned(),
                _ => None,
            }
        })
        .collect()
}

/// The column names of a `JSON_TABLE`'s `COLUMNS (...)`, nested ones in
/// place.
fn json_table_names(cols: &[sqlparser::ast::JsonTableColumn], out: &mut Vec<String>) {
    use sqlparser::ast::JsonTableColumn;
    for c in cols {
        match c {
            JsonTableColumn::ForOrdinality(n) => out.push(n.value.clone()),
            JsonTableColumn::Named(n) => out.push(n.name.value.clone()),
            JsonTableColumn::Nested(n) => json_table_names(&n.columns, out),
        }
    }
}

/// Per result column of `stmt` (`n` of them): when it is a column of a
/// `JSON_TABLE` item, that item's alias and the column's name. The servers
/// describe such a column as one of a table named `json_table` (MariaDB in
/// database `*any*`). Worked out only where the select list says which
/// item each column is from.
fn json_table_columns(stmt: &sqlparser::ast::Statement, n: usize) -> Vec<Option<(String, String)>> {
    use sqlparser::ast::{
        Expr, ObjectNamePart, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement,
        TableFactor,
    };
    let none = vec![None; n];
    let Statement::Query(q) = stmt else {
        return none;
    };
    let SetExpr::Select(s) = &*q.body else {
        return none;
    };
    // Each FROM item: a JSON_TABLE's alias and columns, or `None`.
    let mut items: Vec<Option<(String, Vec<String>)>> = Vec::new();
    for twj in &s.from {
        for f in std::iter::once(&twj.relation).chain(twj.joins.iter().map(|j| &j.relation)) {
            items.push(match f {
                TableFactor::JsonTable {
                    columns,
                    alias: Some(a),
                    ..
                } => {
                    let mut names = Vec::new();
                    json_table_names(columns, &mut names);
                    Some((a.name.value.clone(), names))
                }
                _ => None,
            });
        }
    }
    if items.iter().all(Option::is_none) {
        return none;
    }
    let only_jt = items.iter().all(Option::is_some);
    let jt = |alias: &str| {
        items
            .iter()
            .flatten()
            .find(|(a, _)| a.eq_ignore_ascii_case(alias))
    };
    let mut out = Vec::with_capacity(n);
    for i in &s.projection {
        match i {
            SelectItem::Wildcard(_) if only_jt => {
                for (a, names) in items.iter().flatten() {
                    out.extend(names.iter().map(|c| Some((a.clone(), c.clone()))));
                }
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(o), _) => {
                let Some(ObjectNamePart::Identifier(id)) = o.0.last() else {
                    return none;
                };
                let Some((a, names)) = jt(&id.value) else {
                    return none;
                };
                out.extend(names.iter().map(|c| Some((a.clone(), c.clone()))));
            }
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                out.push(match e {
                    Expr::CompoundIdentifier(p) if p.len() == 2 => {
                        jt(&p[0].value).and_then(|(a, names)| {
                            names
                                .iter()
                                .find(|c| c.eq_ignore_ascii_case(&p[1].value))
                                .map(|c| (a.clone(), c.clone()))
                        })
                    }
                    Expr::Identifier(id) if only_jt => {
                        items.iter().flatten().find_map(|(a, names)| {
                            names
                                .iter()
                                .find(|c| c.eq_ignore_ascii_case(&id.value))
                                .map(|c| (a.clone(), c.clone()))
                        })
                    }
                    _ => None,
                });
            }
            _ => return none,
        }
    }
    if out.len() == n { out } else { none }
}

/// A set operation's result column as the servers describe it: the
/// column of the temporary table they gather the rows in (its name the
/// column's original name too). A number isn't
/// marked binary; a string has no decimals; MariaDB marks every column a
/// key part when the operation removes duplicates (its table's key).
fn set_result_def(d: &mut ColumnDef, ty: &ExprType, dedup: bool, results: Results) {
    // The temporary table's column is named as the result's.
    d.org_name = d.name.clone();
    if ty.kind == Kind::Str {
        d.decimals = 0;
    } else {
        d.flags &= !ColumnFlags::BINARY.bits();
    }
    if dedup && !results.mysql {
        // PART_KEY_FLAG.
        d.flags |= 1 << 14;
    }
    // MySQL's temporary table holds a long value in a BLOB (or JSON)
    // column, and says so.
    if results.mysql
        && matches!(
            d.col_type,
            column_type::BLOB
                | column_type::MEDIUM_BLOB
                | column_type::LONG_BLOB
                | column_type::JSON
        )
    {
        d.flags |= ColumnFlags::BLOB.bits();
    }
}

/// A `JSON_TABLE` column's definition: the function's rows are a table of
/// the servers' own (named `json_table`; MariaDB's in database `*any*`). A
/// number isn't marked binary, a date or time still is, and MySQL's JSON
/// column is binary text of its full length.
fn json_table_def(d: &mut ColumnDef, ty: &ExprType, alias: &str, column: &str, results: Results) {
    let binary = d.flags & ColumnFlags::BINARY.bits();
    set_result_def(d, ty, false, results);
    if matches!(
        ty.kind,
        Kind::Date | Kind::Time | Kind::DateTime | Kind::Timestamp
    ) {
        d.flags |= binary;
    }
    if results.mysql && d.col_type == column_type::JSON {
        d.charset = 63;
        d.length = u32::MAX;
    }
    // MariaDB's JSON column: a LONGTEXT of binary collation.
    if !results.mysql && ty.json {
        d.col_type = column_type::BLOB;
        d.length = u32::MAX;
        d.flags |= ColumnFlags::BLOB.bits() | ColumnFlags::BINARY.bits();
    }
    d.schema = Bytes::from_static(if results.mysql { b"" } else { b"*any*" });
    d.table = Bytes::from(alias.to_owned());
    d.org_table = Bytes::from_static(b"json_table");
    d.org_name = Bytes::from(column.to_owned());
}

/// The columns of `g`'s result as the planner typed them (`cols`), for
/// the session's results character set.
pub(crate) fn layout(g: &General, cols: &[sprig_plan::Column], results: Results) -> Layout {
    // Columns placed by a `*` over a merging join were worked out from the
    // text: each must carry its column's name in the planner's result, or
    // nothing is placed.
    let placed = !g.explain
        && g.origins.len() == cols.len()
        && g.origins.iter().zip(cols).all(|(o, c)| {
            o.as_ref().is_none_or(|o| {
                !o.merged
                    || g.tables[o.table].def.columns[o.column]
                        .name
                        .eq_ignore_ascii_case(&c.name)
            })
        });
    // MySQL describes a lone `VALUES` as plain values (no temporary table).
    let lone_values = results.mysql
        && matches!(&g.stmt, sqlparser::ast::Statement::Query(q)
            if matches!(&*q.body, sqlparser::ast::SetExpr::Values(_)));
    // MariaDB streams a UNION ALL it doesn't order: its columns are the
    // first branch's, merged, with no temporary table to describe.
    let streamed = !results.mysql && !set_operation_scans(&g.stmt);
    let setop = set_operation(&g.stmt).filter(|_| !lone_values && !streamed);
    let derived = if setop.is_none() {
        derived_set_columns(&g.stmt, cols.len())
    } else {
        vec![None; cols.len()]
    };
    let jt_cols = if setop.is_none() && !has_window(&g.stmt) {
        json_table_columns(&g.stmt, cols.len())
    } else {
        vec![None; cols.len()]
    };
    // Window functions: both servers compute them over a temporary table,
    // whose columns are described (no key flags on table columns; on
    // MySQL, computed columns named as the result's and not binary).
    let windowed = has_window(&g.stmt);
    let mut shapes = Vec::with_capacity(cols.len());
    let mut defs = Vec::with_capacity(cols.len());
    for (i, c) in cols.iter().enumerate() {
        let origin = if placed { g.origins[i].as_ref() } else { None };
        if let Some(o) = origin {
            let t = &g.tables[o.table];
            let col = &t.def.columns[o.column];
            let mut d = meta::column_def(
                &Bytes::from(t.db_name.clone()),
                &Bytes::from(o.alias.clone()),
                &t.def,
                &Bytes::from(
                    o.view
                        .as_ref()
                        .map_or_else(|| t.def.name.clone(), |v| v.0.clone()),
                ),
                o.column,
                &Bytes::from(c.name.clone()),
                &Bytes::from(
                    o.view
                        .as_ref()
                        .map_or_else(|| col.name.clone(), |v| v.1.clone()),
                ),
                results,
            );
            if o.outer {
                d.flags &= !ColumnFlags::NOT_NULL.bits();
            }
            if windowed {
                // PRI_KEY, UNIQUE_KEY, MULTIPLE_KEY, PART_KEY.
                d.flags &= !(0x2 | 0x4 | 0x8 | 0x4000);
                if !results.mysql {
                    d.flags &= !ColumnFlags::NOT_NULL.bits();
                }
            }
            defs.push(d);
            shapes.push(Shape::Column {
                table: o.table,
                column: o.column,
            });
        } else {
            // The item's text as the client wrote it, where known.
            let name = if placed {
                g.written.get(i).and_then(Option::as_deref)
            } else {
                None
            };
            let mut d = value_def(name.unwrap_or(&c.name), &c.ty, results);
            if windowed && setop.is_none() && derived[i].is_none() {
                if results.mysql {
                    set_result_def(&mut d, &c.ty, false, results);
                } else if c.ty.kind == Kind::Str {
                    d.decimals = 39;
                }
            }
            if let Some(dedup) = setop {
                set_result_def(&mut d, &c.ty, dedup, results);
            } else if let Some(Some((table, org))) = g.view_named.get(i).filter(|_| placed) {
                d.table = Bytes::from(table.clone());
                d.org_table = Bytes::from(org.clone());
                d.org_name = d.name.clone();
            } else if let Some((alias, dedup)) = &derived[i] {
                set_result_def(&mut d, &c.ty, *dedup, results);
                d.table = Bytes::from(alias.clone());
            } else if let Some((alias, column)) = jt_cols.get(i).and_then(Option::as_ref) {
                json_table_def(&mut d, &c.ty, alias, column, results);
            }
            defs.push(d);
            shapes.push(Shape::Value(c.ty));
        }
    }
    if g.explain && !results.mysql {
        partitions_type(cols, &mut defs);
    }
    Layout { shapes, defs }
}

/// MariaDB's `EXPLAIN PARTITIONS`: its `partitions` column (after `table`)
/// is a MEDIUMTEXT of 6316032 characters, sent as `MEDIUM_BLOB` whatever its
/// length in the results character set.
fn partitions_type(cols: &[sprig_plan::Column], defs: &mut [ColumnDef]) {
    if cols.get(2).is_some_and(|c| c.name == "table")
        && cols.get(3).is_some_and(|c| c.name == "partitions")
        && let Some(d) = defs.get_mut(3)
    {
        d.col_type = column_type::MEDIUM_BLOB;
    }
}

/// A computed value's text.
fn value_text(v: &Datum, ty: &ExprType, results: Results) -> Option<Bytes> {
    let t = sprig_exec::value_text(v, ty, exec_persona(results))?;
    Some(if ty.kind == Kind::Str {
        // `value_text` gives latin1 and ascii text as UTF-8 already; a
        // multi-byte set is held as UTF-8 (SE1858).
        let from = match ty.coll.charset() {
            Charset::Binary => Charset::Binary,
            c if c.holds_utf8() => c,
            _ => Charset::Utf8mb4,
        };
        meta::to_results(&t, from, results)
    } else {
        t
    })
}

/// The text protocol's bytes of value `v` of a column of shape `shape`;
/// `None` for NULL.
pub(crate) fn text(
    g: &General,
    shape: &Shape,
    v: &Datum,
    env: &Env,
    results: Results,
) -> Option<Bytes> {
    match shape {
        Shape::Column { table, column } => {
            meta::text_in(&g.tables[*table].def.columns[*column], v, env, results)
        }
        Shape::Value(ty) => value_text(v, ty, results),
    }
}

fn mismatch(v: &Datum, col_type: u8) -> SprigError {
    SprigError::internal(format!(
        "engine: a result value ({v:?}) that isn't of its column's type ({col_type})"
    ))
}

fn wire_datetime(d: sprig_engine::row::DateTime) -> Value {
    Value::DateTime(sprig_proto_mysql::resultset::DateTime {
        year: d.date.year,
        month: d.date.month,
        day: d.date.day,
        hour: d.hour,
        minute: d.minute,
        second: d.second,
        micro: d.micros,
    })
}

/// The binary protocol's value of a computed `v` for a column sent as
/// wire type `col_type`.
fn value_binary(
    v: &Datum,
    ty: &ExprType,
    col_type: u8,
    env: &Env,
    results: Results,
) -> Result<Value> {
    if v.is_null() {
        return Ok(Value::Null);
    }
    let text = || value_text(v, ty, results).unwrap_or_default();
    Ok(match col_type {
        column_type::NULL => Value::Null,
        column_type::TINY
        | column_type::SHORT
        | column_type::INT24
        | column_type::LONG
        | column_type::LONGLONG
        | column_type::YEAR => match v {
            Datum::Int(i) => Value::Int(*i),
            Datum::UInt(u) | Datum::Bit(u) | Datum::Set(u) => Value::UInt(*u),
            Datum::Year(y) | Datum::Enum(y) => Value::UInt(u64::from(*y)),
            _ => {
                // A whole number in another form: by its text.
                let t = text();
                let s = std::str::from_utf8(&t).unwrap_or("");
                let whole = s.split('.').next().unwrap_or("");
                if let Ok(i) = whole.parse::<i64>() {
                    Value::Int(i)
                } else if let Ok(u) = whole.parse::<u64>() {
                    Value::UInt(u)
                } else {
                    return Err(mismatch(v, col_type));
                }
            }
        },
        column_type::FLOAT | column_type::DOUBLE => match v {
            Datum::Double(d) => Value::Double(*d),
            Datum::Float(f) => Value::Float(*f),
            #[allow(clippy::cast_precision_loss)]
            Datum::Int(i) => Value::Double(*i as f64),
            #[allow(clippy::cast_precision_loss)]
            Datum::UInt(u) => Value::Double(*u as f64),
            _ => {
                let t = text();
                match std::str::from_utf8(&t)
                    .ok()
                    .and_then(|s| s.parse::<f64>().ok())
                {
                    Some(d) => Value::Double(d),
                    None => return Err(mismatch(v, col_type)),
                }
            }
        },
        column_type::DATE | column_type::DATETIME | column_type::TIMESTAMP => match v {
            Datum::Date(d) => wire_datetime(sprig_engine::row::DateTime::new(*d, 0, 0, 0, 0)),
            Datum::DateTime(d) => wire_datetime(*d),
            Datum::Timestamp(t) => wire_datetime(temporal::from_timestamp(*t, env.tz.unwrap_or(0))),
            _ => return Err(mismatch(v, col_type)),
        },
        column_type::TIME => match v {
            Datum::Time(t) => {
                let abs = t.micros().unsigned_abs();
                let secs = abs / 1_000_000;
                // A TIME is below 839 hours: every part fits its field.
                #[allow(clippy::cast_possible_truncation)]
                let w = sprig_proto_mysql::resultset::Time {
                    negative: t.micros() < 0,
                    days: (secs / 86_400) as u32,
                    hour: (secs / 3600 % 24) as u8,
                    minute: (secs / 60 % 60) as u8,
                    second: (secs % 60) as u8,
                    micro: (abs % 1_000_000) as u32,
                };
                Value::Time(w)
            }
            _ => return Err(mismatch(v, col_type)),
        },
        column_type::BIT => match v {
            Datum::Bit(u) | Datum::UInt(u) => {
                let bytes = u.to_be_bytes();
                let skip = bytes.iter().take_while(|b| **b == 0).count().min(7);
                Value::Bytes(Bytes::copy_from_slice(&bytes[skip..]))
            }
            _ => Value::Bytes(text()),
        },
        // Every length-encoded type: strings, DECIMAL text.
        _ => Value::Bytes(text()),
    })
}

/// The binary protocol's value of `v` for the column of shape `shape`
/// whose definition is `def`.
///
/// # Errors
/// An internal error when a computed value isn't of the type its column
/// was announced with (nothing wrong is sent).
pub(crate) fn binary(
    g: &General,
    shape: &Shape,
    def: &ColumnDef,
    v: &Datum,
    env: &Env,
    results: Results,
) -> Result<Value> {
    match shape {
        Shape::Column { table, column } => Ok(meta::binary(
            &g.tables[*table].def.columns[*column],
            v,
            env,
            results,
        )),
        Shape::Value(ty) => value_binary(v, ty, def.col_type, env, results),
    }
}
