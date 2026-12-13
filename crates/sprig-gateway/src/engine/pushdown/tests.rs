//! The filter's encoding and the serving side's evaluation (SE2240): a
//! decoded filter keeps exactly the rows the coordinator's own filter
//! keeps, conjuncts it can't send are left out, and anything it can't read
//! keeps every row.

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss
)]

use std::sync::Arc;

use bytes::Bytes;
use sprig_common::ids::{DbId, ObjectId};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

use super::*;
use crate::engine::expr::{Compiler, NowKind};
use crate::engine::keys::row_key;
use crate::engine::table;

const TENANT: u64 = 7;
const OBJECT: u32 = 12;

fn def() -> Arc<TableDef> {
    table::parse(
        ObjectId(u64::from(OBJECT)),
        3,
        DbId(1),
        "CREATE TABLE `t` (\n  `id` int(11) NOT NULL,\n  \
         `c` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci DEFAULT NULL,\n  \
         `b` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL,\n  \
         `d` decimal(10,2) DEFAULT NULL,\n  \
         `dt` datetime(3) DEFAULT NULL,\n  \
         `e` enum('red','green','blue') DEFAULT NULL,\n  \
         `n` int(11) DEFAULT NULL,\n  \
         `f` double DEFAULT NULL,\n  \
         PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci",
    )
    .unwrap()
}

fn space(def: &TableDef) -> Space {
    Space::plain(TENANT, OBJECT, Vec::new(), false, def)
}

fn s(v: &str) -> Datum {
    Datum::Str(Bytes::copy_from_slice(v.as_bytes()))
}

fn dec(v: &str) -> Datum {
    Datum::Decimal(Decimal::parse(v).unwrap())
}

fn dt(y: u16, m: u8, d: u8, h: u8, ms: u32) -> Datum {
    Datum::DateTime(DateTime::new(Date::new(y, m, d), h, 0, 0, ms * 1000))
}

/// Rows with NULLs, case and accent variants, trailing spaces, decimals
/// around a bound and numbers held as text.
fn rows() -> Vec<Vec<Datum>> {
    let texts = [
        "abc", "ABC", "Ábc", "abc ", "abd", "", "10", "9", "1e1", "x_y", "x%y", "xay",
    ];
    let mut out = Vec::new();
    for i in 0..48i64 {
        let t = texts[(i as usize) % texts.len()];
        let null = |k: i64| i % k == 0;
        out.push(vec![
            Datum::Int(i),
            if null(7) { Datum::Null } else { s(t) },
            if null(5) {
                Datum::Null
            } else {
                s(texts[(i as usize * 5) % texts.len()])
            },
            if null(6) {
                Datum::Null
            } else {
                dec(&format!("{}.{:02}", i / 4, (i * 13) % 100))
            },
            if null(8) {
                Datum::Null
            } else {
                dt(
                    2026,
                    1 + (i % 12) as u8,
                    1 + (i % 28) as u8,
                    (i % 24) as u8,
                    (i * 7 % 1000) as u32,
                )
            },
            if null(9) {
                Datum::Null
            } else {
                Datum::Enum(1 + (i % 3) as u16)
            },
            if null(4) {
                Datum::Null
            } else {
                Datum::Int(i % 10 - 3)
            },
            if null(11) {
                Datum::Null
            } else {
                Datum::Double(i as f64 / 3.0)
            },
        ]);
    }
    out
}

/// `cond` compiled over `def`, as the planner does for a `WHERE`.
fn compile(def: &TableDef, cond: &str) -> (CExpr, usize) {
    let e = Parser::new(&MySqlDialect {})
        .try_with_sql(cond)
        .unwrap()
        .parse_expr()
        .unwrap();
    let mut c = Compiler {
        def,
        quals: vec!["t".into()],
        params: 0,
        read: vec![false; def.columns.len()],
        backslash: true,
        hints: Vec::new(),
    };
    let x = c.compile(&e).unwrap_or_else(|err| panic!("{cond}: {err}"));
    (x, c.params)
}

fn args(params: &[Datum], mysql: bool) -> Args<'_> {
    Args {
        params,
        param_bytes: &[],
        env: Env {
            mysql,
            ..Env::STRICT
        },
        now: OnceLock::new(),
        conds: expr::Conds::default(),
    }
}

/// The coordinator's verdict on `row`: kept (true) or not, or an error.
fn verdict(e: &CExpr, row: &[Datum], a: &Args<'_>) -> Option<bool> {
    expr::eval(e, row, a)
        .ok()
        .map(|d| row::truth(&d) == Some(true))
}

const FILTERS: &[&str] = &[
    // NULLs and three-valued logic.
    "n > 0",
    "n IS NULL",
    "n IS NOT NULL AND n <> 2",
    "NOT (n > 0)",
    "n > 0 OR c = 'abc'",
    "NOT (n > 0 OR n IS NULL)",
    "n <=> NULL",
    "n <=> 3",
    "(n > 0) XOR (id > 20)",
    "n IN (1, NULL, 3)",
    "n NOT IN (1, NULL, 3)",
    "n NOT IN (1, 3)",
    // Collations: case and accent insensitive, PAD SPACE, binary.
    "c = 'abc'",
    "c = 'ABC '",
    "c < 'abd'",
    "b = 'abc'",
    "b = 'ABC'",
    "b = 'abc '",
    "c BETWEEN 'abc' AND 'abd'",
    "c IN ('Abc', 'x_y')",
    // Decimals, temporal values, ENUM.
    "d > 5.5",
    "d = 3.13",
    "d BETWEEN 2 AND 4.5",
    "d * 2 > 11",
    "-d < -3",
    "dt >= '2026-06-01'",
    "dt < '2026-03-05 12:00:00.250'",
    "dt BETWEEN '2026-02-01' AND '2026-08-01 00:00:00'",
    "e = 'green'",
    "e = 2",
    "e IN ('red', 'blue')",
    // Strings read as numbers.
    "c = 10",
    "c > 9",
    "b < 5",
    "f > '3.5'",
    "id = '7'",
    "id + 1 > 40",
    "id - n = 20",
];

#[test]
fn a_decoded_filter_keeps_the_rows_the_coordinator_keeps() {
    let def = def();
    let sp = space(&def);
    let rows = rows();
    let keyed: Vec<(Bytes, Bytes)> = rows
        .iter()
        .map(|r| {
            (
                Bytes::from(row_key(&sp, &def, &r[..1]).unwrap()),
                row::encode(&def, &sp, r).unwrap(),
            )
        })
        .collect();
    for mysql in [false, true] {
        for cond in FILTERS {
            let (e, _) = compile(&def, cond);
            let a = args(&[], mysql);
            let f = encode(&e, &def, &sp, &a).unwrap_or_else(|| panic!("{cond}: not sent"));
            let (object, version, env, params, param_bytes, back) = decode(&f).unwrap();
            assert_eq!((object, version), (OBJECT, def.version));
            assert_eq!(env, a.env);
            let ready = Ready {
                def: Arc::clone(&def),
                sp: space(&def),
                env,
                params,
                param_bytes,
                expr: back,
            };
            let mut page = keyed.clone();
            ready.apply(TENANT, &mut page);
            let want: Vec<Bytes> = keyed
                .iter()
                .zip(&rows)
                .filter(|(_, r)| verdict(&e, r, &a) != Some(false))
                .map(|((k, _), _)| k.clone())
                .collect();
            let got: Vec<Bytes> = page.into_iter().map(|(k, _)| k).collect();
            assert_eq!(got, want, "{cond} (mysql {mysql})");
        }
    }
}

#[test]
fn parameters_go_with_the_filter() {
    let def = def();
    let sp = space(&def);
    let (e, n) = compile(&def, "id > ? AND c = ?");
    assert_eq!(n, 2);
    let p = [Datum::Int(20), s("ABC")];
    let a = args(&p, false);
    let f = encode(&e, &def, &sp, &a).unwrap();
    let (.., params, _, back) = decode(&f).unwrap();
    assert_eq!(params, p.to_vec());
    let b = args(&params, false);
    for r in rows() {
        assert_eq!(verdict(&e, &r, &a), verdict(&back, &r, &b));
    }
    // Too few bound values: nothing is sent.
    assert!(encode(&e, &def, &sp, &args(&p[..1], false)).is_none());
}

#[test]
fn only_the_sendable_conjuncts_are_sent() {
    let def = def();
    let sp = space(&def);
    let (gt, _) = compile(&def, "n > 0");
    let now = CExpr::Now {
        kind: NowKind::DateTime,
        utc: false,
        fsp: 0,
    };
    let a = args(&[], false);
    // `n > 0 AND <the clock>`: only `n > 0` goes.
    let and = CExpr::And(Box::new(gt.clone()), Box::new(now.clone()));
    let f = encode(&and, &def, &sp, &a).unwrap();
    let (.., back) = decode(&f).unwrap();
    for r in rows() {
        assert_eq!(verdict(&back, &r, &a), verdict(&gt, &r, &a));
    }
    // Under OR or NOT a part it can't send keeps the whole filter here.
    let or = CExpr::Or(Box::new(gt.clone()), Box::new(now.clone()));
    assert!(encode(&or, &def, &sp, &a).is_none());
    assert!(encode(&CExpr::Not(Box::new(now)), &def, &sp, &a).is_none());
    // A column past the row is never sent.
    let far = CExpr::IsNull(Box::new(CExpr::Col(def.columns.len() + 1)), true);
    assert!(encode(&far, &def, &sp, &a).is_none());
}

#[test]
fn rows_it_cannot_judge_are_kept() {
    let def = def();
    let sp = space(&def);
    let (e, _) = compile(&def, "n > 100");
    let f = encode(&e, &def, &sp, &args(&[], false)).unwrap();
    let (.., params, param_bytes, back) = decode(&f).unwrap();
    let ready = Ready {
        def: Arc::clone(&def),
        sp: space(&def),
        env: Env::STRICT,
        params,
        param_bytes,
        expr: back,
    };
    let r = &rows()[1];
    let good = (
        Bytes::from(row_key(&sp, &def, &r[..1]).unwrap()),
        row::encode(&def, &sp, r).unwrap(),
    );
    // Another table's key, a key of another tenant, and a value that
    // doesn't decode: all kept. The table's own row is left out.
    let mut other = KeyPrefix::decode(&good.0).unwrap().0;
    other.object += 1;
    let mut k2 = other.to_vec();
    k2.extend_from_slice(&good.0[19..]);
    let mut k3 = good.0.to_vec();
    k3[..8].copy_from_slice(&(TENANT + 1).to_be_bytes());
    let mut page = vec![
        good.clone(),
        (Bytes::from(k2), good.1.clone()),
        (Bytes::from(k3), good.1.clone()),
        (good.0.clone(), Bytes::from_static(b"\xff\xff")),
    ];
    ready.apply(TENANT, &mut page);
    assert_eq!(page.len(), 3);
    assert!(page.iter().all(|p| *p != good));
}

#[test]
fn values_and_collations_read_back_as_written() {
    let vals = vec![
        Datum::Null,
        Datum::Int(i64::MIN),
        Datum::Int(-1),
        Datum::UInt(u64::MAX),
        Datum::Bit(0b1011),
        dec("-123.4500"),
        dec("0.00"),
        dec("99999999999999999999999999999999999999.123"),
        Datum::Float(-1.5),
        Datum::Double(f64::MIN_POSITIVE),
        Datum::Date(Date::new(0, 0, 0)),
        Datum::Time(Time::from_micros(-3_000_000_123).unwrap()),
        dt(2038, 1, 19, 3, 999),
        Datum::Timestamp(Timestamp::new(u32::MAX, 999_999)),
        Datum::Year(2155),
        s("héllo"),
        Datum::Bytes(Bytes::from_static(b"\x00\xff")),
        Datum::Enum(3),
        Datum::Set(u64::MAX),
        Datum::Json(Bytes::from_static(b"{\"a\":1}")),
    ];
    for v in &vals {
        let mut w = W(Vec::new());
        put_datum(&mut w, v);
        let mut r = R(&w.0);
        assert_eq!(get_datum(&mut r).as_ref(), Some(v));
        assert!(r.0.is_empty());
    }
    for c in Collation::all() {
        assert_eq!(collation_of(c.name()), Some(*c), "{}", c.name());
    }
    for e in [
        Env::STRICT,
        Env {
            mysql: true,
            tz: None,
            last_insert_id: 77,
            conn: 9,
            auto_inc: (5, 2),
            no_zero_date: true,
            ..Env::STRICT
        },
        Env {
            tz: Some(-19_800),
            conn_latin1: true,
            strict: false,
            ..Env::STRICT
        },
    ] {
        let mut w = W(Vec::new());
        put_env(&mut w, &e);
        assert_eq!(get_env(&mut R(&w.0)), Some(e));
    }
}

#[test]
fn bytes_it_cannot_read_are_no_filter() {
    let def = def();
    let sp = space(&def);
    let (e, _) = compile(&def, "c = 'abc' AND d > 1");
    let f = encode(&e, &def, &sp, &args(&[], false)).unwrap();
    assert!(decode(&f).is_some());
    // Every cut of it, a later format, and trailing bytes.
    for n in 0..f.len() {
        assert!(decode(&f[..n]).is_none(), "cut at {n}");
    }
    let mut later = f.to_vec();
    later[0] = FORMAT + 1;
    assert!(decode(&later).is_none());
    let mut longer = f.to_vec();
    longer.push(0);
    assert!(decode(&longer).is_none());
    // Nesting past the limit.
    let mut deep = CExpr::IsNull(Box::new(CExpr::Col(0)), true);
    for _ in 0..(MAX_DEPTH + 5) {
        deep = CExpr::Not(Box::new(deep));
    }
    assert!(encode(&deep, &def, &sp, &args(&[], false)).is_none());
}
