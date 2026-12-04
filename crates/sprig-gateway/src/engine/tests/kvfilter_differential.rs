//! The key filter against the SQL path (SE1430): generated policy texts
//! and keys, every check answered both ways and compared. The SQL side runs
//! the guard's own statement shapes (`http::kv::guard`) through the
//! planner and the executor over an in-memory key table holding the same
//! rows (`key_row`); the filter side runs `KeyFilter`'s checks over the
//! same rows. A seed is printed on a difference
//! (`SPRIG_KVFILTER_SEED`, `SPRIG_KVFILTER_CASES` repeat or widen a run).

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::Arc;

use bytes::Bytes;
use sprig_exec::{Ctx, Persona, Session};
use sprig_plan::mem::MemDb;

use crate::engine::general::storage::redis::key_row;
use crate::http::kv::keyfilter::{KeyFilter, RowMap, Step};
use crate::tenant::rls::PolicyTexts;

type Value = sprig_engine::row::Value;

const Q: &str = "`__sprig_kq`";

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: usize) -> usize {
        let n = u64::try_from(n).unwrap_or(1).max(1);
        usize::try_from(self.next() % n).unwrap_or(0)
    }

    fn pick<'a, T>(&mut self, v: &'a [T]) -> &'a T {
        &v[self.below(v.len())]
    }

    fn chance(&mut self, pct: usize) -> bool {
        self.below(100) < pct
    }
}

/// Conditions on `k` alone (`@k` is the key column).
const K_ATOMS: &[&str] = &[
    "@k LIKE 'alice:%'",
    "@k LIKE 'key:%'",
    "@k LIKE '%:_'",
    "@k LIKE 'a|_%' ESCAPE '|'",
    "@k LIKE 'a%b'",
    "@k NOT LIKE 'pub:%'",
    "@k = 'alice:1'",
    "@k = _binary 'bob:1'",
    "@k IN ('a', 'alice:2', 'x')",
    "@k BETWEEN 'a' AND 'b'",
    "@k > 'm'",
    "LEFT(@k, 4) = 'pub:'",
    "SUBSTRING_INDEX(@k, ':', 1) = 'alice'",
    "SUBSTRING_INDEX(@k, ':', 1) = 'alice@%'",
    "@k > 10",
    "@k = 10",
    "@k + 0 < 5",
    "@k = X'00FF'",
    "@k = X'00'",
    "LENGTH(@k) < 5",
    "LENGTH(@k) = 0",
    "CHAR_LENGTH(@k) > 3",
    "HEX(@k) LIKE '00%'",
    "CONCAT(@k, '') = 'x'",
    "UPPER(@k) = 'ALICE:1'",
    "LOWER(@k) = 'alice:1'",
    "CAST(@k AS CHAR) = 'alice:1'",
    "CONVERT(@k USING utf8mb4) LIKE 'al%'",
    "CAST(@k AS CHAR) LIKE 'ALICE%'",
    "@k IS NOT NULL",
    "@k IS NULL",
    "IF(@k LIKE 'x%', NULL, TRUE)",
    "NULLIF(@k, 'a') IS NULL",
    "CASE WHEN @k LIKE 'a%' THEN 1 WHEN @k LIKE 'b%' THEN NULL ELSE 0 END = 1",
    "COALESCE(NULLIF(@k, 'bob:1'), 'z') = 'z'",
    "@k LIKE CONCAT('alice', ':%')",
    "JSON_VALUE('{\"org\":\"acme\"}', '$.org') = SUBSTRING_INDEX(@k, ':', 1)",
    "@k IN ('1', '2', '10')",
    "'a' = 'A'",
    "1 = 0",
    "NULL",
    "@k REGEXP '^[a-z]+:[0-9]$'",
    "INSTR(@k, ':') > 0",
    "REPLACE(@k, ':', '') = 'alice1'",
    "@k = 'ALICE:1'",
    "@k = 'alice:1' COLLATE utf8mb4_bin",
    "@k = 'alice:1' COLLATE utf8mb4_general_ci",
];

/// Conditions on `type` and `expires_at`.
const M_ATOMS: &[&str] = &[
    "@t = 'string'",
    "@t = 'STRING'",
    "@t IN ('hash', 'set')",
    "@t <> 'list'",
    "@t LIKE 's%'",
    "@e IS NULL",
    "@e IS NOT NULL",
    "@e > '2030-01-01'",
    "@e < '2030-01-01 00:00:00.000'",
    "YEAR(@e) = 2099",
    "COALESCE(@t, 'none') = 'none'",
    "CONCAT(@k, @t) LIKE 'alice%string'",
    "@t = 'STRING' COLLATE utf8mb4_general_ci",
    "@t IS NULL",
    "@t = _utf8mb4'string'",
];

/// Conditions reading `v`.
const V_ATOMS: &[&str] = &[
    "JSON_VALUE(@v, '$.owner') = 'alice'",
    "JSON_VALUE(@v, '$.owner') = SUBSTRING_INDEX(@k, ':', 1)",
    "@v LIKE '{%'",
    "LENGTH(@v) > 3",
    "@v = 'x'",
    "@v > 5",
    "@v IS NULL",
    "JSON_EXTRACT(@v, '$.n') > 1",
    "CAST(@v AS CHAR) = '5'",
];

fn col(atom: &str) -> String {
    atom.replace("@k", &format!("{Q}.`k`"))
        .replace("@t", &format!("{Q}.`type`"))
        .replace("@v", &format!("{Q}.`v`"))
        .replace("@e", &format!("{Q}.`expires_at`"))
}

/// A random condition of up to `depth` levels over the classes allowed.
fn expr(r: &mut Rng, depth: usize, classes: usize) -> String {
    if depth == 0 || r.chance(45) {
        let set = match r.below(classes) {
            0 => K_ATOMS,
            1 => M_ATOMS,
            _ => V_ATOMS,
        };
        let a: &&str = r.pick(set);
        return col(a);
    }
    let a = expr(r, depth - 1, classes);
    match r.below(4) {
        0 => format!("({a}) AND ({})", expr(r, depth - 1, classes)),
        1 => format!("({a}) OR ({})", expr(r, depth - 1, classes)),
        2 => format!("NOT ({a})"),
        _ => format!("({a}) XOR ({})", expr(r, depth - 1, classes)),
    }
}

/// A clause as the resolver combines policies: permissive ones OR-ed
/// (none: `FALSE`), restrictive ones AND-ed after.
fn clause(r: &mut Rng, classes: usize) -> String {
    let perm = r.below(4);
    let restr = r.below(3).saturating_sub(1);
    let mut p: Vec<String> = (0..perm)
        .map(|_| format!("({})", expr(r, 2, classes)))
        .collect();
    let mut s = match p.len() {
        0 => "FALSE".to_owned(),
        1 => p.remove(0),
        _ => format!("({})", p.join(" OR ")),
    };
    for _ in 0..restr {
        let _ = write!(s, " AND ({})", expr(r, 2, classes));
    }
    s
}

fn texts(r: &mut Rng, persona: Persona) -> PolicyTexts {
    let classes = 1 + r.below(3);
    let select = clause(r, classes);
    let same_or_new = |r: &mut Rng| {
        if r.chance(50) {
            select.clone()
        } else {
            clause(r, classes)
        }
    };
    let update = same_or_new(r);
    let delete = same_or_new(r);
    let update_check = same_or_new(r);
    let insert_check = same_or_new(r);
    PolicyTexts {
        select,
        update,
        delete,
        update_check,
        insert_check,
        version: 1,
        tree: false,
        session: Session::new(persona),
        no_backslash_escapes: false,
    }
}

/// The keys a case asks about.
fn key_universe() -> Vec<Vec<u8>> {
    let mut v: Vec<Vec<u8>> = [
        &b"alice:1"[..],
        b"alice:2",
        b"ALICE:1",
        b"bob:1",
        b"pub:x",
        b"key:1",
        b"key:22",
        b"a",
        b"ab",
        b"a_b",
        b"a%b",
        b"x",
        b"",
        b"\x00",
        b"\x00\xff",
        b"\xff\xfe",
        b"\xc3\x28",
        b"10",
        b"9",
        b"1e3",
        b"-5",
        b"10abc",
        b"m",
        b"alice@%:1",
        b"acme:1",
    ]
    .iter()
    .map(|k| k.to_vec())
    .collect();
    v.push(vec![b'a'; 1024]);
    v
}

/// The stored rows of a case: some keys exist, with a type, a value and
/// an expiry; an expired key doesn't exist (as `SELECT` and the reads
/// leave it out).
fn rows(r: &mut Rng, keys: &[Vec<u8>]) -> RowMap {
    const KINDS: &[&str] = &["string", "hash", "list", "set", "zset", "stream"];
    const VALUES: &[&[u8]] = &[
        b"{\"owner\":\"alice\",\"n\":2}",
        b"{\"owner\":\"bob\"}",
        b"5",
        b"x",
        b"abc",
        b"",
        b"\xff",
        b"10",
    ];
    let far = 4_102_444_800_000_i64; // 2100-01-01
    let mut out = RowMap::new();
    for k in keys {
        if r.chance(35) {
            continue;
        }
        let kind = *r.pick(KINDS);
        let picked: &&'static [u8] = r.pick(VALUES);
        let value = (kind == "string").then(|| Bytes::from_static(picked));
        let exp = match r.below(4) {
            0 => Some(far - 86_400_000 * 365),
            1 => Some(1_900_000_000_000),
            _ => None,
        };
        out.insert(k.clone(), key_row(k, kind, value, exp));
    }
    out
}

fn mem_db(rows: &RowMap) -> MemDb {
    let def = crate::engine::redistable::key_table_def("__sprig_kq").expect("key table");
    let table = crate::engine::general::names::plan_table(&def, "");
    let mut db = MemDb::new("");
    db.create_table(table);
    for row in rows.values() {
        db.insert("__sprig_kq", row.clone()).expect("insert");
    }
    db
}

fn lit(k: &[u8]) -> String {
    sprig_kv::sql::lit(k)
}

/// The keys an SQL statement returns (its first column), or its error.
fn sql_keys(db: &MemDb, session: &Session, sql: &str) -> Result<HashSet<Vec<u8>>, String> {
    let stmts = sqlparser::parser::Parser::parse_sql(&sprig_plan::dialect::SprigMySql, sql)
        .map_err(|e| format!("parse: {e}"))?;
    let storage: Arc<dyn sprig_plan::access::Storage> = Arc::new(db.clone());
    let mut planner = sprig_plan::Planner::new(db, storage, session);
    planner.options = sprig_plan::PlanOptions::for_persona(session.persona);
    let mut plan = planner.plan(&stmts[0], &[]).map_err(|e| e.message)?;
    let mut ctx = Ctx::with_params(session, &[]);
    let mut out = HashSet::new();
    while let Some(r) = plan.source.next(&mut ctx).map_err(|e| e.message)? {
        match r.first() {
            Some(Value::Bytes(b) | Value::Str(b)) => {
                out.insert(b.to_vec());
            }
            other => return Err(format!("a key of the wrong kind: {other:?}")),
        }
    }
    Ok(out)
}

/// The guard's `select`: `SELECT k ... WHERE k IN (...) AND (cond)`, the
/// rewrite adding `SELECT`'s `USING`.
fn sql_select(
    db: &MemDb,
    s: &Session,
    t: &PolicyTexts,
    keys: &[Vec<u8>],
    cond: Option<&str>,
) -> Result<HashSet<Vec<u8>>, String> {
    let list = keys
        .iter()
        .map(|k| format!("_binary {}", lit(k)))
        .collect::<Vec<_>>()
        .join(", ");
    let extra = cond.map(|c| format!(" AND ({c})")).unwrap_or_default();
    sql_keys(
        db,
        s,
        &format!(
            "SELECT {Q}.`k` FROM `__sprig_kq` AS {Q} WHERE {Q}.`k` IN ({list}){extra} AND ({})",
            t.select
        ),
    )
}

/// The guard's `checked`: the new rows `(k, type, v, NULL)` passing `cond`.
fn sql_checked(
    db: &MemDb,
    s: &Session,
    keys: &[Vec<u8>],
    value: Option<&[u8]>,
    cond: &str,
) -> Result<HashSet<Vec<u8>>, String> {
    let derived = keys
        .iter()
        .map(|k| {
            let (ty, val) = match value {
                Some(v) => ("'string'".to_owned(), lit(v)),
                None => (
                    "CAST(NULL AS CHAR)".to_owned(),
                    "CAST(NULL AS BINARY)".to_owned(),
                ),
            };
            format!(
                "SELECT {} AS `k`, {ty} AS `type`, {val} AS `v`, CAST(NULL AS DATETIME(3)) AS `expires_at`",
                lit(k)
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    sql_keys(
        db,
        s,
        &format!("SELECT {Q}.`k` FROM ({derived}) AS {Q} WHERE {cond}"),
    )
}

/// The guard's `check_write_in` through statements.
fn sql_write(
    db: &MemDb,
    s: &Session,
    t: &PolicyTexts,
    rows: &RowMap,
    keys: &[Vec<u8>],
    value: Option<&[u8]>,
) -> Result<Result<(), &'static str>, String> {
    let (exists, new): (Vec<Vec<u8>>, Vec<Vec<u8>>) =
        keys.iter().cloned().partition(|k| rows.contains_key(k));
    if !exists.is_empty() {
        let ok = sql_select(db, s, t, &exists, Some(&t.update))?;
        if exists.iter().any(|k| !ok.contains(k)) {
            return Ok(Err("a key the session may not change"));
        }
        let ok = sql_checked(db, s, &exists, value, &t.update_check)?;
        if exists.iter().any(|k| !ok.contains(k)) {
            return Ok(Err("the changed key fails WITH CHECK"));
        }
    }
    if !new.is_empty() {
        let ok = sql_checked(db, s, &new, value, &t.insert_check)?;
        if new.iter().any(|k| !ok.contains(k)) {
            return Ok(Err("a new key fails WITH CHECK"));
        }
    }
    Ok(Ok(()))
}

/// The guard's `notify` through statements.
fn sql_notify(db: &MemDb, s: &Session, t: &PolicyTexts, key: &[u8]) -> Result<bool, String> {
    if !sql_checked(db, s, &[key.to_vec()], None, &t.select)?.is_empty() {
        return Ok(true);
    }
    Ok(!sql_select(db, s, t, &[key.to_vec()], None)?.is_empty())
}

/// The filter's answer of a check, given every row.
fn done<T>(
    r: Option<Step<T>>,
    rows: &RowMap,
    again: impl Fn(&RowMap) -> Option<Step<T>>,
) -> Option<T> {
    match r? {
        Step::Done(t) => Some(t),
        Step::Rows => match again(rows)? {
            Step::Done(t) => Some(t),
            Step::Rows => None,
        },
    }
}

#[derive(Default)]
struct Tally {
    cases: usize,
    checks: usize,
    compiled: usize,
    sql_errors: usize,
    eval_errors: usize,
    diffs: Vec<String>,
}

#[allow(clippy::too_many_lines)] // one block per check
fn one_case(seed: u64, persona: Persona, tally: &mut Tally) {
    let mut r = Rng(seed | 1);
    let t = texts(&mut r, persona);
    let universe = key_universe();
    let rows = rows(&mut r, &universe);
    let db = mem_db(&rows);
    let s = &t.session;
    tally.cases += 1;
    let Ok(f) = KeyFilter::compile(&t) else {
        return;
    };
    // The guard's sessions are MariaDB's: a MySQL one never compiles.
    assert!(persona == Persona::MariaDb, "a MySQL session compiled");
    tally.compiled += 1;
    let mut diffs: Vec<String> = Vec::new();
    let mut diff = |what: String| {
        if diffs.len() < 40 {
            diffs.push(format!(
                "seed {seed} {persona:?}: {what}\n  S={}\n  U={}\n  D={}\n  UC={}\n  IC={}",
                t.select, t.update, t.delete, t.update_check, t.insert_check
            ));
        }
    };
    let exists = |k: &Vec<u8>| rows.contains_key(k);
    // Groups of keys, as a command names them.
    let mut groups: Vec<Vec<Vec<u8>>> = universe.iter().map(|k| vec![k.clone()]).collect();
    for _ in 0..4 {
        let n = 2 + r.below(4);
        let mut g: Vec<Vec<u8>> = (0..n).map(|_| r.pick(&universe).clone()).collect();
        g.sort_unstable();
        g.dedup();
        groups.push(g);
    }
    for g in &groups {
        tally.checks += 4;
        // visible
        let fv = done(f.visible_rows(g, None), &rows, |m| {
            f.visible_rows(g, Some(m))
        });
        match (fv, sql_select(&db, s, &t, g, None)) {
            (None, Err(_)) => tally.sql_errors += 1,
            (Some(_), Err(e)) => {
                tally.sql_errors += 1;
                diff(format!("{g:?}: SQL failed ({e}) where the filter answered"));
            }
            (None, Ok(_)) => tally.eval_errors += 1,
            (Some(fv), Ok(sv)) => {
                let fv: HashSet<Vec<u8>> = fv.into_iter().filter(|k| exists(k)).collect();
                if fv != sv {
                    diff(format!("visible {g:?}: filter {fv:?}, SQL {sv:?}"));
                }
            }
        }
        // deletable
        let fd = done(f.deletable_rows(g, None), &rows, |m| {
            f.deletable_rows(g, Some(m))
        });
        match (fd, sql_select(&db, s, &t, g, Some(&t.delete))) {
            (None, Err(_)) => tally.sql_errors += 1,
            (Some(_), Err(e)) => {
                tally.sql_errors += 1;
                diff(format!("{g:?}: SQL failed ({e}) where the filter answered"));
            }
            (None, Ok(_)) => tally.eval_errors += 1,
            (Some(fd), Ok(sd)) => {
                let fd: HashSet<Vec<u8>> = fd.into_iter().filter(|k| exists(k)).collect();
                if fd != sd {
                    diff(format!("deletable {g:?}: filter {fd:?}, SQL {sd:?}"));
                }
            }
        }
        // write, as a Redis command and as Put
        let value: Option<&[u8]> = if r.chance(50) {
            Some(*r.pick(&[&b"{\"owner\":\"alice\"}"[..], b"5", b"x"]))
        } else {
            None
        };
        let fw = done(f.write_rows(g, value, None), &rows, |m| {
            f.write_rows(g, value, Some(m))
        });
        match (fw, sql_write(&db, s, &t, &rows, g, value)) {
            (None, Err(_)) => tally.sql_errors += 1,
            (Some(_), Err(e)) => {
                tally.sql_errors += 1;
                diff(format!("{g:?}: SQL failed ({e}) where the filter answered"));
            }
            (None, Ok(_)) => tally.eval_errors += 1,
            (Some(fw), Ok(sw)) => {
                if fw != sw {
                    diff(format!(
                        "write {g:?} value {value:?}: filter {fw:?}, SQL {sw:?}"
                    ));
                }
            }
        }
        // notify
        let k = &g[0];
        let fnot = done(f.notify_rows(k, None), &rows, |m| f.notify_rows(k, Some(m)));
        match (fnot, sql_notify(&db, s, &t, k)) {
            (None, Err(_)) => tally.sql_errors += 1,
            (Some(_), Err(e)) => {
                tally.sql_errors += 1;
                diff(format!("{g:?}: SQL failed ({e}) where the filter answered"));
            }
            (None, Ok(_)) => tally.eval_errors += 1,
            (Some(a), Ok(b)) => {
                if a != b {
                    diff(format!("notify {k:?}: filter {a}, SQL {b}"));
                }
            }
        }
    }
    tally.diffs.extend(diffs);
}

#[test]
fn key_filter_answers_as_the_sql_path() {
    let cases: u64 = std::env::var("SPRIG_KVFILTER_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(600);
    let base: u64 = std::env::var("SPRIG_KVFILTER_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0x5eed_1430);
    let mut tally = Tally::default();
    for i in 0..cases {
        for persona in [Persona::MariaDb, Persona::MySql] {
            let seed = base.wrapping_add(i.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            one_case(seed, persona, &mut tally);
        }
    }
    eprintln!(
        "key filter differential: {} cases ({} compiled), {} checks, {} SQL errors, {} evaluation errors (SQL path), {} differences",
        tally.cases,
        tally.compiled,
        tally.checks,
        tally.sql_errors,
        tally.eval_errors,
        tally.diffs.len()
    );
    assert!(
        // Half the cases are MySQL sessions, which never compile; of the
        // MariaDB half about two in three do (3000 seeds: 1,956).
        tally.compiled * 4 >= tally.cases,
        "too few policy sets compiled: {} of {}",
        tally.compiled,
        tally.cases
    );
    assert!(
        tally.diffs.is_empty(),
        "the key filter differs from the SQL path:\n{}",
        tally.diffs.join("\n")
    );
}
