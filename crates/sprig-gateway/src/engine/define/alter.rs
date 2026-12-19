//! `ALTER TABLE`, `CREATE INDEX` and `DROP INDEX` applied to a definition.
//!
//! The servers apply an `ALTER TABLE`'s clauses in phases, not in the
//! order written (observed): every `DROP` first; then column changes in
//! place (`MODIFY`, `CHANGE`, `RENAME COLUMN`, `ALTER COLUMN`); then new
//! columns at the end; then the moves (`FIRST`, `AFTER x`) of new and
//! changed columns in the order written, so an `AFTER` may name a column
//! the same statement adds; then index renames and new keys and
//! constraints in the order written.
//!
//! Functional key parts (the MySQL port's hidden `_sprig_fx_` columns,
//! `sprig_sql::compat::fxindex`): a hidden column, and its `_sprig_fxck_`
//! check, go once no key uses it, right after the drops, as MySQL's
//! hidden column goes with its index; on the MySQL port a column such a
//! hidden column reads can't be renamed (3837), as on MySQL 8.4.
//!
//! On the MySQL port a column that something else in the table uses
//! can't be renamed or dropped, as on MySQL 8.4 (`mysql_dependents`); the
//! MariaDB port renames the column inside those expressions instead.

use super::expr::{self, E};
use super::lex::{T, Tok};
use super::{
    Col, Ctx, Def, Default, Fail, Key, KeyKind, P, Raw, RawCol, add_check, add_column, add_fk,
    add_key, column, element, err, key_body, refuse, settle, table_options,
};

/// One clause, as read.
#[allow(clippy::large_enum_variant)] // a few per statement
enum Clause {
    DropColumn(String, bool),
    DropKey(String, bool),
    DropPrimary,
    DropFk(String, bool),
    DropConstraint(String, bool),
    Change {
        old: String,
        col: RawCol,
        if_exists: bool,
    },
    /// `RENAME COLUMN [IF EXISTS] a TO b`.
    RenameColumn(String, String, bool),
    /// `ALTER COLUMN [IF EXISTS] c ...`: the column and `IF EXISTS`.
    SetDefault(String, Default, bool),
    DropDefault(String, bool),
    SetVisible(String, bool, bool),
    AddColumns(Vec<RawCol>, bool),
    /// `RENAME INDEX [IF EXISTS] a TO b`.
    RenameKey(String, String, bool),
    Add(Raw),
    /// MariaDB's `ADD .. KEY IF NOT EXISTS`: keys and foreign keys whose
    /// name is taken are skipped (Note 1061).
    AddIfNew(Raw),
    /// MariaDB's `ADD CONSTRAINT IF NOT EXISTS name CHECK (..)`.
    AddCheckIfNew(String, E),
    KeyIgnored(String, bool),
    Options(super::Opts),
    Convert(String, Option<String>),
    /// A partitioning change.
    Partition(super::partition::Change),
    Nothing,
}

/// A note the statement raised: (MariaDB's order group, code, message).
pub(super) type Note = (u8, u16, String);

/// Applies the statement in `t` to `def`, with the notes of the clauses
/// it skipped (`IF [NOT] EXISTS`), in MariaDB's order; the MySQL port
/// raises none (its server takes none of these forms; the port's own
/// rewrites write some).
pub(super) fn apply(def: &Def, t: &[Tok], cx: &Ctx) -> Result<(Def, Vec<Note>), Fail> {
    let mut p = P {
        t,
        i: 0,
        mysql: cx.mysql,
    };
    let clauses = if p.is("CREATE") {
        create_index(&mut p, &def.cs.0)?
    } else if p.is("DROP") {
        drop_index(&mut p)?
    } else {
        read_alter(&mut p, &def.cs.0)?
    };
    let mut d = def.clone();
    let mut notes = Vec::new();
    run(&mut d, clauses, cx, &mut notes)?;
    if cx.mysql {
        notes.clear();
    }
    notes.sort_by_key(|n| n.0);
    Ok((d, notes))
}

fn skip_algorithm_lock(p: &mut P<'_>) -> Result<bool, Fail> {
    if p.eat("ALGORITHM") || p.eat("LOCK") {
        p.eat_op("=");
        match p.peek().map(|x| &x.t) {
            Some(T::Word(_)) => {
                p.i += 1;
                Ok(true)
            }
            _ => Err(Fail::Syntax(p.i)),
        }
    } else {
        Ok(false)
    }
}

fn create_index(p: &mut P<'_>, cs: &str) -> Result<Vec<Clause>, Fail> {
    p.want("CREATE")?;
    if p.eat("OR") {
        p.want("REPLACE")?;
    }
    let kind = if p.eat("UNIQUE") {
        KeyKind::Unique
    } else if p.eat("FULLTEXT") {
        KeyKind::Fulltext
    } else if p.eat("SPATIAL") {
        KeyKind::Spatial
    } else if p.eat("VECTOR") {
        KeyKind::Vector
    } else {
        KeyKind::Plain
    };
    p.want("INDEX")?;
    let ine = if_not_exists(p)?;
    let name = p.ident()?;
    let using = if p.eat("USING") || p.eat("TYPE") {
        Some(p.ident()?.to_ascii_uppercase())
    } else {
        None
    };
    p.want("ON")?;
    p.qualified()?;
    let mut k = key_body(p, kind, false)?;
    k.name = name;
    if k.using.is_none() {
        k.using = using;
    }
    while skip_algorithm_lock(p)? {}
    super::end(p)?;
    let _ = cs;
    let raw = Raw {
        keys: vec![k],
        ..Raw::default()
    };
    Ok(vec![if ine {
        Clause::AddIfNew(raw)
    } else {
        Clause::Add(raw)
    }])
}

fn drop_index(p: &mut P<'_>) -> Result<Vec<Clause>, Fail> {
    p.want("DROP")?;
    p.want("INDEX")?;
    let ie = if p.eat("IF") {
        p.want("EXISTS")?;
        true
    } else {
        false
    };
    let name = p.ident()?;
    p.want("ON")?;
    p.qualified()?;
    while skip_algorithm_lock(p)? {}
    super::end(p)?;
    Ok(vec![if name.eq_ignore_ascii_case("PRIMARY") {
        Clause::DropPrimary
    } else {
        Clause::DropKey(name, ie)
    }])
}

fn if_exists(p: &mut P<'_>) -> Result<bool, Fail> {
    if p.eat("IF") {
        p.want("EXISTS")?;
        Ok(true)
    } else {
        Ok(false)
    }
}

fn if_not_exists(p: &mut P<'_>) -> Result<bool, Fail> {
    if p.eat("IF") {
        p.want("NOT")?;
        p.want("EXISTS")?;
        Ok(true)
    } else {
        Ok(false)
    }
}

/// Where MariaDB's `IF NOT EXISTS` stands after the kind of key in an
/// `ADD` (`[CONSTRAINT [n]] PRIMARY KEY | UNIQUE [KEY|INDEX] | FOREIGN KEY |
/// FULLTEXT|SPATIAL [KEY|INDEX] IF NOT EXISTS ..`), on the MariaDB port.
fn key_if_not_exists(p: &P<'_>) -> Option<usize> {
    if p.mysql {
        return None;
    }
    let mut j = 0;
    if p.is_at(j, "CONSTRAINT") {
        j += 1;
        if !["PRIMARY", "UNIQUE", "FOREIGN", "CHECK"]
            .iter()
            .any(|w| p.is_at(j, w))
        {
            j += 1;
        }
    }
    if p.is_at(j, "PRIMARY") || p.is_at(j, "FOREIGN") {
        j += 1;
        if !p.is_at(j, "KEY") {
            return None;
        }
        j += 1;
    } else if p.is_at(j, "UNIQUE") || p.is_at(j, "FULLTEXT") || p.is_at(j, "SPATIAL") {
        j += 1;
        if p.is_at(j, "KEY") || p.is_at(j, "INDEX") {
            j += 1;
        }
    } else {
        return None;
    }
    (p.is_at(j, "IF") && p.is_at(j + 1, "NOT") && p.is_at(j + 2, "EXISTS")).then_some(p.i + j)
}

/// `FIRST` / `AFTER x` after a column definition.
#[allow(clippy::option_option)] // no place, `FIRST`, or `AFTER x`
fn place(p: &mut P<'_>) -> Result<Option<Option<String>>, Fail> {
    if p.eat("FIRST") {
        Ok(Some(None))
    } else if p.eat("AFTER") {
        Ok(Some(Some(p.ident()?)))
    } else {
        Ok(None)
    }
}

#[allow(clippy::too_many_lines)] // one arm per clause
fn read_alter(p: &mut P<'_>, cs: &str) -> Result<Vec<Clause>, Fail> {
    p.want("ALTER")?;
    p.eat("ONLINE");
    p.eat("IGNORE");
    p.want("TABLE")?;
    if_exists(p)?;
    p.qualified()?;
    let mut out = Vec::new();
    if super::end(p).is_ok() {
        return Ok(out);
    }
    loop {
        if let Some(c) = super::partition::read_change(p, cs)? {
            out.push(Clause::Partition(c));
            // `PARTITION BY ...` ends the statement (or comes last).
            if !p.op(",") {
                super::end(p)?;
                return Ok(out);
            }
        } else if skip_algorithm_lock(p)? {
            out.push(Clause::Nothing);
        } else if (p.is("ADD") || p.is("DROP")) && p.is_at(1, "SYSTEM") && p.is_at(2, "VERSIONING")
        {
            // MariaDB's system versioning: the engine keeps no row history
            // (SE1565); MySQL's syntax error at SYSTEM.
            if p.mysql {
                return Err(Fail::Syntax(p.i + 1));
            }
            return Err(Fail::Err(crate::engine::not_on_engine(
                "system-versioned tables (ADD SYSTEM VERSIONING): the engine keeps no row history",
            )));
        } else if p.eat("ADD") {
            if p.eat("COLUMN") {
                let ine = if_not_exists(p)?;
                if p.eat_op("(") {
                    let mut cols = vec![column(p, cs)?];
                    while p.eat_op(",") {
                        cols.push(column(p, cs)?);
                    }
                    p.want_op(")")?;
                    out.push(Clause::AddColumns(cols, ine));
                } else {
                    let mut c = column(p, cs)?;
                    c.place = place(p)?;
                    out.push(Clause::AddColumns(vec![c], ine));
                }
            } else if p.is("CONSTRAINT") && p.is_at(1, "IF") {
                // MariaDB takes `IF NOT EXISTS` after `CONSTRAINT` for a
                // named check only (1064 at any other kind); the MySQL
                // port's functional key parts write it too.
                p.i += 1;
                if_not_exists(p)?;
                let name = p.ident()?;
                p.want("CHECK")?;
                out.push(Clause::AddCheckIfNew(name, p.paren_expr(cs)?));
            } else if p.is("INDEX")
                || p.is("KEY")
                || p.is("UNIQUE")
                || p.is("PRIMARY")
                || p.is("FOREIGN")
                || p.is("CHECK")
                || p.is("CONSTRAINT")
                || p.is("FULLTEXT")
                || p.is("SPATIAL")
                || (p.is("VECTOR") && (p.is_at(1, "INDEX") || p.is_at(1, "KEY")))
            {
                // `ADD INDEX IF NOT EXISTS name`.
                let save = p.i;
                if (p.is("INDEX") || p.is("KEY")) && p.is_at(1, "IF") {
                    p.i += 1;
                    if_not_exists(p)?;
                    let mut raw = Raw::default();
                    raw.keys.push(key_body(p, KeyKind::Plain, true)?);
                    out.push(Clause::AddIfNew(raw));
                } else if let Some(at) = key_if_not_exists(p) {
                    // MariaDB's `IF NOT EXISTS` after the kind of key:
                    // read without it.
                    let mut raw = Raw::default();
                    let mut sub: Vec<Tok> = p.t[p.i..at].to_vec();
                    sub.extend_from_slice(&p.t[at + 3..]);
                    let mut q = P {
                        t: &sub,
                        i: 0,
                        mysql: p.mysql,
                    };
                    let back = |i: usize| if p.i + i >= at { i + 3 } else { i };
                    element(&mut q, &mut raw, cs).map_err(|f| match f {
                        Fail::Syntax(i) => Fail::Syntax(p.i + back(i)),
                        f => f,
                    })?;
                    p.i += back(q.i);
                    out.push(Clause::AddIfNew(raw));
                } else {
                    p.i = save;
                    let mut raw = Raw::default();
                    element(p, &mut raw, cs)?;
                    out.push(Clause::Add(raw));
                }
            } else if p.op("(") {
                p.i += 1;
                let mut cols = Vec::new();
                let mut raw = Raw::default();
                loop {
                    if p.is("INDEX")
                        || p.is("KEY")
                        || p.is("UNIQUE")
                        || p.is("PRIMARY")
                        || p.is("FOREIGN")
                        || p.is("CHECK")
                        || p.is("CONSTRAINT")
                    {
                        element(p, &mut raw, cs)?;
                    } else {
                        cols.push(column(p, cs)?);
                    }
                    if p.eat_op(",") {
                        continue;
                    }
                    p.want_op(")")?;
                    break;
                }
                out.push(Clause::AddColumns(cols, false));
                out.push(Clause::Add(raw));
            } else {
                let ine = if_not_exists(p)?;
                let mut c = column(p, cs)?;
                c.place = place(p)?;
                out.push(Clause::AddColumns(vec![c], ine));
            }
        } else if p.eat("DROP") {
            if p.eat("PRIMARY") {
                p.want("KEY")?;
                out.push(Clause::DropPrimary);
            } else if p.eat("INDEX") || p.eat("KEY") {
                let ie = if_exists(p)?;
                let n = p.ident()?;
                out.push(if n.eq_ignore_ascii_case("PRIMARY") {
                    Clause::DropPrimary
                } else {
                    Clause::DropKey(n, ie)
                });
            } else if p.eat("FOREIGN") {
                p.want("KEY")?;
                let ie = if_exists(p)?;
                out.push(Clause::DropFk(p.ident()?, ie));
            } else if p.eat("CONSTRAINT") {
                let ie = if_exists(p)?;
                out.push(Clause::DropConstraint(p.ident()?, ie));
            } else {
                p.eat("COLUMN");
                let ie = if_exists(p)?;
                out.push(Clause::DropColumn(p.ident()?, ie));
                if p.eat("RESTRICT") || p.eat("CASCADE") {}
            }
        } else if p.eat("MODIFY") {
            p.eat("COLUMN");
            let ie = if_exists(p)?;
            let mut c = column(p, cs)?;
            c.place = place(p)?;
            out.push(Clause::Change {
                old: c.col.name.clone(),
                col: c,
                if_exists: ie,
            });
        } else if p.eat("CHANGE") {
            p.eat("COLUMN");
            let ie = if_exists(p)?;
            let old = p.ident()?;
            let mut c = column(p, cs)?;
            c.place = place(p)?;
            out.push(Clause::Change {
                old,
                col: c,
                if_exists: ie,
            });
        } else if p.eat("RENAME") {
            if p.eat("COLUMN") {
                let ie = !p.mysql && if_exists(p)?;
                let a = p.ident()?;
                p.want("TO")?;
                out.push(Clause::RenameColumn(a, p.ident()?, ie));
            } else if p.eat("INDEX") || p.eat("KEY") {
                let ie = !p.mysql && if_exists(p)?;
                let a = p.ident()?;
                p.want("TO")?;
                out.push(Clause::RenameKey(a, p.ident()?, ie));
            } else {
                return Err(refuse(
                    "ALTER TABLE that renames the table among other changes (rename it in a statement of its own)",
                ));
            }
        } else if p.eat("ALTER") {
            if p.eat("INDEX") || p.eat("KEY") {
                let n = p.ident()?;
                if p.eat("IGNORED") || p.eat("INVISIBLE") {
                    out.push(Clause::KeyIgnored(n, true));
                } else if p.eat("NOT") {
                    p.want("IGNORED")?;
                    out.push(Clause::KeyIgnored(n, false));
                } else {
                    p.want("VISIBLE")?;
                    out.push(Clause::KeyIgnored(n, false));
                }
            } else {
                p.eat("COLUMN");
                let ie = p.eat("IF");
                if p.is("EXISTS") {
                    p.i += 1;
                }
                let n = p.ident()?;
                if p.eat("SET") {
                    if p.eat("DEFAULT") {
                        let d = super::default_value(p, cs)?;
                        out.push(Clause::SetDefault(n, d, ie));
                    } else if p.eat("VISIBLE") {
                        out.push(Clause::SetVisible(n, true, ie));
                    } else {
                        p.want("INVISIBLE")?;
                        out.push(Clause::SetVisible(n, false, ie));
                    }
                } else {
                    p.want("DROP")?;
                    p.want("DEFAULT")?;
                    out.push(Clause::DropDefault(n, ie));
                }
            }
        } else if p.eat("CONVERT") {
            p.want("TO")?;
            if !p.eat("CHARSET") {
                p.want("CHARACTER")?;
                p.want("SET")?;
            }
            let cs = p.ident()?;
            let co = if p.eat("COLLATE") {
                Some(p.ident()?)
            } else {
                None
            };
            out.push(Clause::Convert(cs, co));
        } else if p.eat("FORCE") {
            out.push(Clause::Nothing);
        } else if p.is("ENABLE") || p.is("DISABLE") {
            p.i += 1;
            p.want("KEYS")?;
            out.push(Clause::Nothing);
        } else if p.is("ORDER")
            || p.is("DISCARD")
            || p.is("IMPORT")
            || p.is("PARTITION")
            || p.is("REMOVE")
            || p.is("COALESCE")
            || p.is("REORGANIZE")
            || p.is("EXCHANGE")
            || p.is("ANALYZE")
            || p.is("CHECK") && !p.is_at(1, "(")
            || p.is("OPTIMIZE")
            || p.is("REBUILD")
            || p.is("REPAIR")
            || p.is("TRUNCATE")
            || p.is("WITH")
            || p.is("WITHOUT")
        {
            return Err(refuse("this ALTER TABLE clause"));
        } else {
            let before = p.i;
            let mut o = super::Opts::default();
            table_options(p, &mut o)?;
            if p.i == before {
                return Err(Fail::Syntax(p.i));
            }
            out.push(Clause::Options(o));
            // Options need no commas between them; one may follow.
            if !p.op(",") {
                super::end(p)?;
                return Ok(out);
            }
        }
        if p.eat_op(",") {
            continue;
        }
        super::end(p)?;
        return Ok(out);
    }
}

/// Columns of `e` named `c`.
fn reads(e: &E, c: &str) -> bool {
    let mut v = Vec::new();
    expr::columns(e, &mut v);
    v.iter().any(|x| x.eq_ignore_ascii_case(c))
}

#[allow(clippy::too_many_lines)] // the phases in order
fn run(d: &mut Def, clauses: Vec<Clause>, cx: &Ctx, notes: &mut Vec<Note>) -> Result<(), Fail> {
    // MariaDB's notes for skipped clauses come in this order: columns
    // added, columns changed, columns altered or renamed, drops, index
    // renames, keys added, checks added; each in statement order.
    let unknown = |n: &str, t: &str| (1054, format!("Unknown column '{n}' in '{t}'"));
    let part_changes: Vec<super::partition::Change> = clauses
        .iter()
        .filter_map(|c| match c {
            Clause::Partition(ch) => Some(ch.clone()),
            _ => None,
        })
        .collect();
    if cx.mysql {
        mysql_dependents(d, &clauses)?;
    }
    let read_before = expr_types(d);
    // Phase 1: drops.
    let mut dropped_cols: Vec<String> = Vec::new();
    for c in &clauses {
        match c {
            Clause::DropColumn(n, ie) => match d.col(n) {
                Some(i) => {
                    dropped_cols.push(d.cols[i].name.clone());
                    d.cols.remove(i);
                }
                None if *ie => notes.push((
                    4,
                    1091,
                    format!("Can't DROP COLUMN `{n}`; check that it exists"),
                )),
                None => {
                    return Err(err(
                        1091,
                        "42000",
                        format!("Can't DROP COLUMN `{n}`; check that it exists"),
                    ));
                }
            },
            Clause::DropKey(n, ie) => match d.key(n) {
                Some(i) => {
                    d.keys.remove(i);
                }
                None if *ie => notes.push((
                    4,
                    1091,
                    format!("Can't DROP INDEX `{n}`; check that it exists"),
                )),
                None => {
                    return Err(err(
                        1091,
                        "42000",
                        format!("Can't DROP INDEX `{n}`; check that it exists"),
                    ));
                }
            },
            Clause::DropPrimary => match d.keys.iter().position(|k| k.kind == KeyKind::Primary) {
                Some(i) => {
                    d.keys.remove(i);
                }
                None => {
                    return Err(err(
                        1091,
                        "42000",
                        "Can't DROP INDEX `PRIMARY`; check that it exists",
                    ));
                }
            },
            Clause::DropFk(n, ie) => {
                match d.fks.iter().position(|f| f.name.eq_ignore_ascii_case(n)) {
                    Some(i) => {
                        d.fks.remove(i);
                    }
                    None if *ie => notes.push((
                        4,
                        1091,
                        format!("Can't DROP FOREIGN KEY `{n}`; check that it exists"),
                    )),
                    None => {
                        return Err(err(
                            1091,
                            "42000",
                            format!("Can't DROP FOREIGN KEY `{n}`; check that it exists"),
                        ));
                    }
                }
            }
            Clause::DropConstraint(n, ie) => {
                if let Some(i) = d.checks.iter().position(|c| c.name.eq_ignore_ascii_case(n)) {
                    d.checks.remove(i);
                } else if let Some(i) = d.fks.iter().position(|f| f.name.eq_ignore_ascii_case(n)) {
                    d.fks.remove(i);
                } else if let Some(i) = d
                    .keys
                    .iter()
                    .position(|k| k.kind == KeyKind::Unique && k.name.eq_ignore_ascii_case(n))
                {
                    d.keys.remove(i);
                } else if *ie {
                    notes.push((
                        4,
                        1091,
                        format!("Can't DROP CONSTRAINT `{n}`; check that it exists"),
                    ));
                } else {
                    return Err(err(
                        1091,
                        "42000",
                        format!("Can't DROP CONSTRAINT `{n}`; check that it exists"),
                    ));
                }
            }
            _ => {}
        }
    }
    drop_unkeyed_fx(d);
    if d.cols.is_empty() {
        return Err(err(
            1090,
            "42000",
            "You can't delete all columns with ALTER TABLE; use DROP TABLE instead",
        ));
    }
    for gone in &dropped_cols {
        for c in &d.cols {
            if c.generated.as_ref().is_some_and(|(g, _)| reads(g, gone)) {
                return Err(err(
                    1054,
                    "42S22",
                    format!("Unknown column '{gone}' in 'GENERATED ALWAYS AS'"),
                ));
            }
            if c.check.as_ref().is_some_and(|ch| reads(ch, gone)) {
                return Err(err(
                    1054,
                    "42S22",
                    format!("Unknown column '{gone}' in 'CHECK'"),
                ));
            }
            if matches!(&c.default, Some(Default::Expr(e)) if reads(e, gone)) {
                return Err(err(
                    1054,
                    "42S22",
                    format!("Unknown column '{gone}' in 'DEFAULT'"),
                ));
            }
        }
        if let Some(f) = d
            .fks
            .iter()
            .find(|f| f.cols.iter().any(|c| c.eq_ignore_ascii_case(gone)))
        {
            return Err(err(
                1828,
                "HY000",
                format!(
                    "Cannot drop column '{gone}': needed in a foreign key constraint '{}'",
                    f.name
                ),
            ));
        }
        // A table check on only dropped columns goes with them.
        let mut keep = Vec::new();
        for ch in std::mem::take(&mut d.checks) {
            let mut used = Vec::new();
            expr::columns(&ch.expr, &mut used);
            let all_gone = !used.is_empty()
                && used
                    .iter()
                    .all(|u| dropped_cols.iter().any(|g| g.eq_ignore_ascii_case(u)));
            if all_gone {
                continue;
            }
            if used.iter().any(|u| u.eq_ignore_ascii_case(gone)) {
                return Err(err(
                    1054,
                    "42S22",
                    format!("Unknown column '{gone}' in 'CHECK'"),
                ));
            }
            keep.push(ch);
        }
        d.checks = keep;
        for k in &mut d.keys {
            k.parts.retain(|p| !p.col.eq_ignore_ascii_case(gone));
        }
        d.keys.retain(|k| !k.parts.is_empty());
    }
    // Phase 2: changes in place.
    let mut moves: Vec<(usize, String, Option<String>)> = Vec::new(); // (clause index, column, after)
    let mut new_keys: Vec<Key> = Vec::new();
    for (ci, c) in clauses.iter().enumerate() {
        match c {
            Clause::Change {
                old,
                col,
                if_exists,
            } => {
                let Some(i) = d.col(old) else {
                    if *if_exists {
                        let (c, m) = unknown(old, &d.name);
                        notes.push((2, c, m));
                        continue;
                    }
                    return Err(err(
                        1054,
                        "42S22",
                        format!("Unknown column '{old}' in '{}'", d.name),
                    ));
                };
                let mut rc = col.clone();
                let newname = rc.col.name.clone();
                if !newname.eq_ignore_ascii_case(&d.cols[i].name) && d.col(&newname).is_some() {
                    return Err(err(
                        1060,
                        "42S21",
                        format!("Duplicate column name '{newname}'"),
                    ));
                }
                let oldname = d.cols[i].name.clone();
                // Put the new definition in place: resolve it as a column of
                // its own, then swap it in.
                let mut scratch = Def {
                    cols: Vec::new(),
                    keys: Vec::new(),
                    fks: Vec::new(),
                    checks: Vec::new(),
                    ..d.clone()
                };
                rc.place = None;
                let mut keys = Vec::new();
                let pos = rc.place.clone();
                add_column(&mut scratch, rc, &mut keys, None, cx.mysql)?;
                let _ = pos;
                let newcol = scratch.cols.remove(0);
                rename_everywhere(d, &oldname, &newcol.name);
                d.cols[i] = newcol;
                for k in keys {
                    new_keys.push(k);
                }
                if let Some(pl) = &col.place {
                    moves.push((ci, d.cols[i].name.clone(), pl.clone()));
                }
            }
            Clause::RenameColumn(a, b, ie) => {
                let Some(i) = d.col(a) else {
                    if *ie {
                        let (c, m) = unknown(a, &d.name);
                        notes.push((3, c, m));
                        continue;
                    }
                    return Err(err(
                        1054,
                        "42S22",
                        format!("Unknown column '{a}' in '{}'", d.name),
                    ));
                };
                if !a.eq_ignore_ascii_case(b) && d.col(b).is_some() {
                    return Err(err(1060, "42S21", format!("Duplicate column name '{b}'")));
                }
                let old = d.cols[i].name.clone();
                rename_everywhere(d, &old, b);
                d.cols[i].name.clone_from(b);
            }
            Clause::SetDefault(n, dv, ie) => {
                let Some(i) = d.col(n) else {
                    if *ie {
                        let (c, m) = unknown(n, &d.name);
                        notes.push((3, c, m));
                        continue;
                    }
                    return Err(err(
                        1054,
                        "42S22",
                        format!("Unknown column '{n}' in '{}'", d.name),
                    ));
                };
                if d.cols[i].generated.is_some() {
                    return Err(err(1064, "42000", "generated column default"));
                }
                // MySQL: `SET DEFAULT` gives a BLOB or TEXT column no
                // default but NULL, an expression's neither (SE1481).
                if cx.mysql && d.cols[i].ty.is_lob() && !matches!(dv, Default::Null) {
                    return Err(err(
                        1101,
                        "42000",
                        format!(
                            "BLOB, TEXT, GEOMETRY or JSON column '{}' can't have a default value",
                            d.cols[i].name
                        ),
                    ));
                }
                d.cols[i].default = Some(dv.clone());
            }
            Clause::DropDefault(n, ie) => {
                let Some(i) = d.col(n) else {
                    if *ie {
                        let (c, m) = unknown(n, &d.name);
                        notes.push((3, c, m));
                        continue;
                    }
                    return Err(err(
                        1054,
                        "42S22",
                        format!("Unknown column '{n}' in '{}'", d.name),
                    ));
                };
                d.cols[i].default = None;
            }
            Clause::SetVisible(n, v, ie) => {
                let Some(i) = d.col(n) else {
                    if *ie {
                        let (c, m) = unknown(n, &d.name);
                        notes.push((3, c, m));
                        continue;
                    }
                    return Err(err(
                        1054,
                        "42S22",
                        format!("Unknown column '{n}' in '{}'", d.name),
                    ));
                };
                d.cols[i].invisible = !v;
            }
            _ => {}
        }
    }
    // Phase 3: new columns at the end.
    for (ci, c) in clauses.iter().enumerate() {
        if let Clause::AddColumns(cols, ine) = c {
            for rc in cols {
                if *ine && d.col(&rc.col.name).is_some() {
                    notes.push((1, 1060, format!("Duplicate column name '{}'", rc.col.name)));
                    continue;
                }
                let name = rc.col.name.clone();
                let pl = rc.place.clone();
                add_column(d, rc.clone(), &mut new_keys, None, cx.mysql)?;
                if let Some(pl) = pl {
                    moves.push((ci, name, pl));
                }
            }
        }
    }
    // Phase 4: moves, in the order written.
    moves.sort_by_key(|m| m.0);
    for (_, name, after) in moves {
        let Some(i) = d.col(&name) else { continue };
        let col: Col = d.cols.remove(i);
        let at = match &after {
            None => 0,
            Some(a) => match d.col(a) {
                Some(k) => k + 1,
                None => {
                    return Err(err(
                        1054,
                        "42S22",
                        format!("Unknown column '{a}' in '{}'", d.name),
                    ));
                }
            },
        };
        d.cols.insert(at, col);
    }
    // Phase 5: index renames, keys and constraints, options.
    for k in new_keys {
        add_key(d, k)?;
    }
    for c in clauses {
        match c {
            Clause::RenameKey(a, b, ie) => {
                let Some(i) = d.key(&a) else {
                    if ie {
                        notes.push((
                            5,
                            1176,
                            format!("Key '{a}' doesn't exist in table '{}'", d.name),
                        ));
                        continue;
                    }
                    return Err(err(
                        1176,
                        "42000",
                        format!("Key '{a}' doesn't exist in table '{}'", d.name),
                    ));
                };
                if !a.eq_ignore_ascii_case(&b) && d.key(&b).is_some() {
                    return Err(err(1061, "42000", format!("Duplicate key name '{b}'")));
                }
                d.keys[i].name = b;
            }
            Clause::KeyIgnored(n, ig) => {
                let Some(i) = d.key(&n) else {
                    return Err(err(
                        1176,
                        "42000",
                        format!("Key '{n}' doesn't exist in table '{}'", d.name),
                    ));
                };
                // An online build's key in F1's `delete_only` (SE1661):
                // `IGNORED` moves it to `write_only` (still ignored, now
                // kept by writes); `NOT IGNORED` takes it out as well.
                if super::delete_only(&d.keys[i]) {
                    super::set_delete_only(&mut d.keys[i], false);
                    if ig {
                        continue;
                    }
                }
                // A drop's second step (SE1664): an index in `write_only`
                // (ignored, kept by writes) moves on to `delete_only`.
                if ig
                    && d.keys[i].ignored
                    && crate::engine::ddl::DROP_STATES.try_with(|()| ()).is_ok()
                {
                    super::set_delete_only(&mut d.keys[i], true);
                    continue;
                }
                d.keys[i].ignored = ig;
            }
            Clause::AddIfNew(mut raw) => {
                let taken = |d: &Def, k: &Key| {
                    if k.kind == KeyKind::Primary {
                        d.keys.iter().any(|x| x.kind == KeyKind::Primary)
                    } else {
                        !k.name.is_empty() && d.key(&k.name).is_some()
                    }
                };
                let mut keys = Vec::new();
                for k in std::mem::take(&mut raw.keys) {
                    if taken(d, &k) {
                        notes.push((
                            6,
                            1061,
                            if k.kind == KeyKind::Primary {
                                "Multiple primary key defined".to_owned()
                            } else {
                                format!("Duplicate key name '{}'", k.name)
                            },
                        ));
                    } else {
                        keys.push(k);
                    }
                }
                let mut fks = Vec::new();
                for f in std::mem::take(&mut raw.fks) {
                    let named = !f.name.is_empty()
                        && (d.fks.iter().any(|x| x.name.eq_ignore_ascii_case(&f.name))
                            || d.key(&f.name).is_some());
                    if named {
                        notes.push((6, 1061, format!("Duplicate key name '{}'", f.name)));
                    } else {
                        fks.push(f);
                    }
                }
                raw.keys = keys;
                raw.fks = fks;
                add_raw(d, raw, cx)?;
            }
            Clause::Add(raw) => add_raw(d, raw, cx)?,
            // A check of that name already there stays as it is (MariaDB
            // notes 1826; a functional key part over an expression another
            // index has keeps its column's check).
            Clause::AddCheckIfNew(n, e) => {
                if d.checks.iter().any(|c| c.name.eq_ignore_ascii_case(&n)) {
                    notes.push((7, 1826, format!("Duplicate CHECK constraint name '{n}'")));
                } else {
                    add_check(d, Some(n), e)?;
                }
            }
            Clause::Options(o) => {
                if o.shards.is_some() {
                    return Err(refuse(
                        "SHARDS in ALTER TABLE (it is given at CREATE TABLE; split an existing table with `sprigctl shard split`)",
                    ));
                }
                // SE2562: the table moves into or out of the tenant's
                // reference unit once the definition is published.
                if let Some(r) = o.reference {
                    d.reference = r;
                }
                if let Some(e) = &o.engine
                    && !e.eq_ignore_ascii_case("InnoDB")
                {
                    return Err(err(1286, "42000", format!("Unknown storage engine '{e}'")));
                }
                if o.charset.is_some() || o.collate.is_some() {
                    let spec = super::types::CsSpec {
                        charset: o.charset.clone(),
                        collate: o.collate.clone(),
                        ..super::types::CsSpec::default()
                    };
                    d.cs = super::types::resolve_cs(&spec, (&d.cs.0, &d.cs.1), cx.mysql)?;
                }
                if let Some(a) = o.auto_increment {
                    d.auto_increment = Some(a);
                }
                if o.comment.is_some() {
                    d.comment = o.comment;
                }
                if o.row_format.is_some() {
                    d.row_format = o.row_format;
                }
                if o.key_block_size.is_some() {
                    d.key_block_size = o.key_block_size;
                }
                if o.stats_persistent.is_some() {
                    d.stats_persistent = o.stats_persistent;
                }
            }
            Clause::Convert(cs, co) => {
                let spec = super::types::CsSpec {
                    charset: Some(cs),
                    collate: co,
                    ..super::types::CsSpec::default()
                };
                let to = super::types::resolve_cs(&spec, (&d.cs.0, &d.cs.1), cx.mysql)?;
                for c in &mut d.cols {
                    if c.ty.cs.is_some() && !c.ty.json {
                        c.ty.cs = Some(to.clone());
                    }
                }
                d.cs = to;
            }
            _ => {}
        }
    }
    settle(d, cx)?;
    // Partitioning changes last, against the table as the statement left
    // it; the partitioning is checked again in any case. An expression
    // the statement doesn't state was judged when it was stated (SE2577):
    // only a new type of a column it reads is judged again (SE2578).
    let judge = if expr_types(d) == read_before {
        super::partition::Judge::Kept
    } else {
        super::partition::Judge::Retyped
    };
    for ch in &part_changes {
        super::partition::apply(d, ch, cx.mysql, judge)?;
    }
    if part_changes.is_empty()
        && let Some(s) = &d.partition
    {
        super::partition::check(s, d, cx.mysql, judge)?;
    }
    super::no_vector_partitions(d)?;
    Ok(())
}

/// A column's base type and whether it is unsigned.
type ReadType = (String, bool);

/// The types of the columns a partitioning expression reads, in its order,
/// signedness included (SE2654: `MODIFY s BIGINT UNSIGNED` under a bound
/// of -5 is 1563 on both servers) (`None`: no expression).
fn expr_types(d: &Def) -> Option<Vec<Option<ReadType>>> {
    let s = d.partition.as_ref()?;
    s.expr.as_ref()?;
    Some(
        s.read_columns(d)
            .iter()
            .map(|c| {
                d.col(c)
                    .map(|i| (d.cols[i].ty.base.clone(), d.cols[i].ty.unsigned))
            })
            .collect(),
    )
}

/// Adds a clause's keys, foreign keys and checks.
fn add_raw(d: &mut Def, raw: Raw, cx: &Ctx) -> Result<(), Fail> {
    for mut k in raw.keys {
        // A plain or unique index a user's statement builds
        // online (`engine::ddl::USER_ONLINE`): published
        // ignored, made public once its entries are written. A
        // unique key of a table without a primary key may become
        // the table's key, so it takes the usual path.
        let keyed = d.keys.iter().any(|x| x.kind == KeyKind::Primary);
        let online = (k.kind == KeyKind::Plain || (k.kind == KeyKind::Unique && keyed))
            && !k.ignored
            && crate::engine::ddl::USER_ONLINE.try_with(|_| ()).is_ok();
        if online {
            // Published in `delete_only` first; the build moves
            // it to `write_only` behind the barrier (SE1661).
            k.ignored = true;
            super::set_delete_only(&mut k, true);
        }
        add_key(d, k)?;
        if online && let Some(name) = d.keys.last().map(|k| k.name.clone()) {
            let _ = crate::engine::ddl::USER_ONLINE.try_with(|v| {
                v.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(name);
            });
        }
    }
    for f in raw.fks {
        add_fk(d, f, cx.mysql)?;
    }
    for (n, e) in raw.checks {
        add_check(d, n, e)?;
    }
    Ok(())
}

/// Drops each functional key part's hidden column that no key uses any
/// more, with its hidden check (see the module docs).
fn drop_unkeyed_fx(d: &mut Def) {
    let unkeyed: Vec<String> = d
        .cols
        .iter()
        .filter(|c| {
            c.generated.is_some()
                && sprig_sql::compat::fxindex::is_fx_column(&c.name)
                && !d
                    .keys
                    .iter()
                    .any(|k| k.parts.iter().any(|p| p.col.eq_ignore_ascii_case(&c.name)))
        })
        .map(|c| c.name.clone())
        .collect();
    if unkeyed.is_empty() {
        return;
    }
    let gone = |n: &str| unkeyed.iter().any(|u| u.eq_ignore_ascii_case(n));
    d.cols.retain(|c| !gone(&c.name));
    d.checks.retain(|ch| {
        sprig_sql::compat::fxindex::fx_column_of_check(&ch.name).is_none_or(|c| !gone(&c))
    });
}

/// A column the statement renames or drops, in statement order.
struct Touched {
    /// Its place in the table before the statement.
    i: usize,
    dropped: bool,
    /// Renamed to another name (case aside), or dropped: what a check
    /// minds.
    other_name: bool,
    /// The name as the statement writes it (3959 names it so).
    written: String,
}

/// MySQL 8.4's refusal, on the MySQL port, to rename or drop a column that
/// something the statement leaves in the table uses (observed on
/// mysql:8.4.11):
/// - first the table's checks, by name (lower case): 3959 for the first
///   that uses a column renamed to another name or dropped, naming that
///   column (the first such in the statement). A check of one column goes
///   with that column when it is dropped.
/// - then the columns renamed (`RENAME COLUMN`, even to the same name, or
///   `CHANGE` to another name) or dropped, in table order, each against
///   the other columns in table order: 3108 when a generated column uses
///   it, 3837 when a functional key part's hidden column does (one a key
///   still uses), 3766 when a default expression does.
///
/// A dependent the statement drops or defines again (`CHANGE`, `MODIFY`,
/// `ALTER COLUMN .. DEFAULT`, `DROP CONSTRAINT`, `DROP INDEX`) no longer
/// counts. 3959 names the column as the statement writes it; the others
/// name it as defined.
#[allow(clippy::too_many_lines)] // the clauses read, then the two passes in order
fn mysql_dependents(d: &Def, clauses: &[Clause]) -> Result<(), Fail> {
    use sprig_sql::compat::fxindex::{fx_column_of_check, is_fx_column};
    let mut touched: Vec<Touched> = Vec::new();
    let mut gone_checks: Vec<&str> = Vec::new();
    let mut gone_keys: Vec<&str> = Vec::new();
    let mut gone_primary = false;
    let mut redefined: Vec<usize> = Vec::new();
    let mut new_default: Vec<usize> = Vec::new();
    for c in clauses {
        match c {
            Clause::DropColumn(n, _) => {
                if let Some(i) = d.col(n) {
                    touched.push(Touched {
                        i,
                        dropped: true,
                        other_name: true,
                        written: n.clone(),
                    });
                }
            }
            Clause::RenameColumn(a, b, _) => {
                if let Some(i) = d.col(a) {
                    touched.push(Touched {
                        i,
                        dropped: false,
                        other_name: !b.eq_ignore_ascii_case(&d.cols[i].name),
                        written: a.clone(),
                    });
                }
            }
            Clause::Change { old, col, .. } => {
                if let Some(i) = d.col(old) {
                    redefined.push(i);
                    if !col.col.name.eq_ignore_ascii_case(&d.cols[i].name) {
                        touched.push(Touched {
                            i,
                            dropped: false,
                            other_name: true,
                            written: old.clone(),
                        });
                    }
                }
            }
            Clause::SetDefault(n, _, _) | Clause::DropDefault(n, _) => {
                if let Some(i) = d.col(n) {
                    new_default.push(i);
                }
            }
            Clause::DropConstraint(n, _) => gone_checks.push(n),
            Clause::DropKey(n, _) => gone_keys.push(n),
            Clause::DropPrimary => gone_primary = true,
            _ => {}
        }
    }
    if touched.is_empty() {
        return Ok(());
    }
    let dropped = |j: usize| touched.iter().any(|t| t.dropped && t.i == j);
    // Checks first, by name.
    let mut checks: Vec<&super::Check> = d
        .checks
        .iter()
        .filter(|ch| {
            fx_column_of_check(&ch.name).is_none()
                && !gone_checks.iter().any(|g| g.eq_ignore_ascii_case(&ch.name))
        })
        .collect();
    checks.sort_by_key(|ch| ch.name.to_lowercase());
    for ch in checks {
        let mut used = Vec::new();
        expr::columns(&ch.expr, &mut used);
        let names_col = |i: usize| used.iter().any(|u| u.eq_ignore_ascii_case(&d.cols[i].name));
        let one_column = used.iter().all(|u| u.eq_ignore_ascii_case(&used[0]));
        if let Some(t) = touched
            .iter()
            .find(|t| t.other_name && names_col(t.i) && !(t.dropped && one_column))
        {
            return Err(err(
                3959,
                "HY000",
                format!(
                    "Check constraint '{}' uses column '{}', hence column cannot be dropped or renamed.",
                    ch.name, t.written
                ),
            ));
        }
    }
    // Then generated columns, functional key parts and default
    // expressions, column by column in table order.
    let keyed = |n: &str| {
        d.keys.iter().any(|k| {
            let gone = if k.kind == KeyKind::Primary {
                gone_primary
            } else {
                gone_keys.iter().any(|g| g.eq_ignore_ascii_case(&k.name))
            };
            !gone && k.parts.iter().any(|p| p.col.eq_ignore_ascii_case(n))
        })
    };
    let mut order: Vec<usize> = touched.iter().map(|t| t.i).collect();
    order.sort_unstable();
    order.dedup();
    for i in order {
        let name = &d.cols[i].name;
        for (j, c) in d.cols.iter().enumerate() {
            if j == i || dropped(j) {
                continue;
            }
            let fx = is_fx_column(&c.name);
            if let Some((g, _)) = &c.generated
                && (fx || !redefined.contains(&j))
                && reads(g, name)
            {
                if !fx {
                    return Err(err(
                        3108,
                        "HY000",
                        format!("Column '{name}' has a generated column dependency."),
                    ));
                }
                if keyed(&c.name) {
                    return Err(err(
                        3837,
                        "HY000",
                        format!(
                            "Column '{name}' has a functional index dependency and cannot be dropped or renamed."
                        ),
                    ));
                }
            }
            if !redefined.contains(&j)
                && !new_default.contains(&j)
                && matches!(&c.default, Some(Default::Expr(e)) if reads(e, name))
            {
                return Err(err(
                    3766,
                    "HY000",
                    format!(
                        "Column '{name}' of table '{}' has a default value expression dependency and cannot be dropped or renamed.",
                        d.name
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// A column renamed in the keys, foreign keys and expressions that name
/// it.
fn rename_everywhere(d: &mut Def, old: &str, new: &str) {
    if old == new {
        return;
    }
    for k in &mut d.keys {
        for p in &mut k.parts {
            if p.col.eq_ignore_ascii_case(old) {
                new.clone_into(&mut p.col);
            }
        }
    }
    for f in &mut d.fks {
        for c in &mut f.cols {
            if c.eq_ignore_ascii_case(old) {
                new.clone_into(c);
            }
        }
    }
    for ch in &mut d.checks {
        expr::rename_column(&mut ch.expr, old, new);
    }
    for c in &mut d.cols {
        if let Some((g, _)) = &mut c.generated {
            expr::rename_column(g, old, new);
        }
        if let Some(ch) = &mut c.check {
            expr::rename_column(ch, old, new);
        }
        if let Some(Default::Expr(e)) = &mut c.default {
            expr::rename_column(e, old, new);
        }
    }
}
