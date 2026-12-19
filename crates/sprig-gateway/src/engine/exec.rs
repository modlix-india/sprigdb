//! Running a [`Plan`] against the engine.
//!
//! A statement runs in its own engine transaction (autocommit,
//! [`Engine::run_env`]) or as one statement of the session's transaction
//! ([`Engine::run_in`]): atomic there, so a statement that fails undoes
//! its own writes and leaves the transaction open with its locks.
//! A `SELECT` reads at the transaction's read view without locks (a point
//! select is one `get`). `UPDATE` and `DELETE` find candidate rows the
//! same way, then lock each one and read it again (InnoDB's current
//! read), checking the `WHERE` on the locked version; `INSERT` locks each
//! new key and checks it is absent. The answer goes out once the commit
//! (autocommit) and every pending version read are durable.
//!
//! Values stored follow the servers' assignment rules under the session's
//! `sql_mode` ([`super::assign`]): in strict mode a value that doesn't fit
//! fails the statement, otherwise it is clipped and the warning counted.
//! Error texts are MariaDB's (the 3306 persona's error mapping rewords
//! them as for any backend error).
//!
//! A key is made from a `WHERE` constant only when the constant is a value
//! of the key column's type as the comparison would see it ([`key_const`]):
//! `id = '12'` reads key 12, `id = 1.5` reads nothing, and `name = 12` (a
//! string compared as a number) scans with the whole `WHERE`.

use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use sprig_common::{Result, SprigError};

use sprig_engine::keys::collation::{Charset, Collation};
use sprig_engine::txn::{LockMode, TxnOptions, Wait};

use super::assign::{self, Condition, Env, Level, Store};
use super::expr::{self, Args, CExpr};
use super::keys::{self, Space};
use super::meta;
use super::plan::{Access, Op, Plan, RowLock};
use super::row::{self, Datum};
use super::store::Tx;
use super::table::{ColDefault, ColType, Column, TableDef};
use super::temporal;
use super::{Engine, Pace};

/// What a statement did.
#[derive(Debug, Default)]
pub(crate) struct Outcome {
    /// Selected rows (the output columns' values).
    pub rows: Vec<Vec<Datum>>,
    /// Affected rows (writes).
    pub affected: u64,
    /// The first generated `AUTO_INCREMENT` value, or 0.
    pub last_insert_id: u64,
    /// The id the OK packet reports when none was generated (an `INSERT
    /// ... SELECT` reports its last row's), leaving `LAST_INSERT_ID()` as
    /// it was.
    pub reported_id: u64,
    /// The OK packet's info text.
    pub info: Option<String>,
    /// The scan used no index (`NO_INDEX_USED`).
    pub no_index: bool,
    /// Rows read from the store.
    pub examined: u64,
    /// The notes and warnings the statement raised.
    pub conds: Vec<Condition>,
    /// What the selected rows hold, charged to the node's memory governor
    /// for as long as the outcome is kept (a one-table `SELECT` past 4 MiB
    /// of rows; SE1235). Only dropped: the guard gives the bytes back.
    #[allow(dead_code)] // held for its drop
    pub held: Option<super::memgov::Charge>,
}

impl Outcome {
    /// The warning count an OK or end-of-rows packet carries (notes
    /// included, as the servers count them).
    pub(crate) fn warnings(&self) -> u16 {
        u16::try_from(self.conds.len()).unwrap_or(u16::MAX)
    }
}

/// How many entries a scan reads per store call.
const SCAN_BATCH: usize = 256;

/// A `WHERE` constant as a key value of a column.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum KeyConst {
    /// The column value the constant is equal to, and no other.
    Exact(Datum),
    /// No value of the column is equal to the constant.
    NoRow,
    /// The comparison isn't made in the column's type (a string column
    /// with a number), or the engine doesn't convert the pair: the rows
    /// are compared one by one.
    Scan,
}

/// The value of column `c` that `d` is equal to, as the comparison of the
/// two sees them.
#[allow(clippy::too_many_lines)] // one arm per column type
pub(crate) fn key_const(d: &Datum, c: &Column, env: &Env) -> KeyConst {
    if d.is_null() {
        return KeyConst::NoRow;
    }
    match c.ty {
        ColType::Int { .. } => int_key(d, c.ty),
        ColType::Decimal { precision, scale } => decimal_key(d, precision, scale),
        ColType::Float | ColType::Double => float_key(d, c),
        ColType::Date
        | ColType::DateTime { .. }
        | ColType::Timestamp { .. }
        | ColType::Time { .. }
        | ColType::Year => temporal_key(d, c, env),
        // Byte strings compare byte by byte with strings; with a number
        // they compare as numbers.
        ColType::Binary { bytes } => match d {
            Datum::Str(s) | Datum::Bytes(s) if s.len() == usize::from(bytes) => {
                KeyConst::Exact(Datum::Bytes(s.clone()))
            }
            Datum::Str(_) | Datum::Bytes(_) => KeyConst::NoRow,
            _ => KeyConst::Scan,
        },
        ColType::VarBinary { .. } | ColType::Blob { .. } => match d {
            Datum::Str(s) | Datum::Bytes(s) => KeyConst::Exact(Datum::Bytes(s.clone())),
            _ => KeyConst::Scan,
        },
        ColType::Enum { members } => match d {
            // With a string an ENUM compares as its member's text.
            Datum::Str(s) => {
                let cx = expr::CmpCx {
                    collation: c.collation,
                    mb3: c.mb3,
                    text_right: true,
                    ..expr::CmpCx::default()
                };
                let mut found = None;
                for i in 0..=members {
                    let text = Datum::Str(expr::enum_text(&c.members, i));
                    match expr::compare(&text, d, &cx, env, "=") {
                        Ok(Some(std::cmp::Ordering::Equal)) => {
                            found = Some(i);
                            break;
                        }
                        Ok(_) => {}
                        // Text the column's character set can't hold:
                        // the row-by-row comparison reports it.
                        Err(_) => return KeyConst::Scan,
                    }
                }
                let _ = s;
                found.map_or(KeyConst::NoRow, |i| KeyConst::Exact(Datum::Enum(i)))
            }
            Datum::Int(_) | Datum::UInt(_) => match int_key(d, ColType::smallint(true)) {
                KeyConst::Exact(Datum::UInt(n)) if n <= u64::from(members) => {
                    KeyConst::Exact(Datum::Enum(u16::try_from(n).unwrap_or(0)))
                }
                KeyConst::Scan => KeyConst::Scan,
                _ => KeyConst::NoRow,
            },
            _ => KeyConst::Scan,
        },
        ColType::Set { members } => match d {
            Datum::Int(_) | Datum::UInt(_) => match int_key(d, ColType::bigint(true)) {
                KeyConst::Exact(Datum::UInt(n)) if members >= 64 || n < 1u64 << members => {
                    KeyConst::Exact(Datum::Set(n))
                }
                KeyConst::Scan => KeyConst::Scan,
                _ => KeyConst::NoRow,
            },
            _ => KeyConst::Scan,
        },
        ColType::Bit { bits } => match d {
            Datum::Int(_) | Datum::UInt(_) | Datum::Bytes(_) => {
                match int_key(d, ColType::bigint(true)) {
                    KeyConst::Exact(Datum::UInt(n)) if bits >= 64 || n < 1u64 << bits => {
                        KeyConst::Exact(Datum::Bit(n))
                    }
                    KeyConst::Scan => KeyConst::Scan,
                    _ => KeyConst::NoRow,
                }
            }
            _ => KeyConst::Scan,
        },
        ColType::Char { .. } | ColType::VarChar { .. } | ColType::Text { .. } => match d {
            Datum::Str(s) => {
                let charset = c.collation.map_or(Charset::Utf8mb4, Collation::charset);
                match charset {
                    // A utf8mb3 column holds no character of four bytes:
                    // whether one in the constant matters is the
                    // collation's to say, row by row.
                    Charset::Utf8mb4 if !c.mb3 || !s.iter().any(|b| *b >= 0xF0) => {
                        KeyConst::Exact(Datum::Str(s.clone()))
                    }
                    // The statement's text is UTF-8; these columns hold
                    // another encoding, the same for ASCII.
                    _ if s.is_ascii() => KeyConst::Exact(Datum::Str(s.clone())),
                    Charset::Latin1 => match std::str::from_utf8(s).ok().and_then(|t| {
                        t.chars()
                            .map(assign::latin1_byte)
                            .collect::<Option<Vec<u8>>>()
                    }) {
                        Some(b) => KeyConst::Exact(Datum::Str(Bytes::from(b))),
                        None => KeyConst::Scan,
                    },
                    // (SE1858) Held as UTF-8: the constant as it is, if the
                    // set has every character.
                    cs if cs.holds_utf8() && cs != Charset::Utf8mb4 => match std::str::from_utf8(s)
                    {
                        Ok(t) if t.chars().all(|ch| cs.has_char(ch)) => {
                            KeyConst::Exact(Datum::Str(s.clone()))
                        }
                        _ => KeyConst::Scan,
                    },
                    Charset::Koi8r | Charset::Latin7 => {
                        match std::str::from_utf8(s).ok().and_then(|t| {
                            t.chars()
                                .map(|ch| charset.char_byte(ch))
                                .collect::<Option<Vec<u8>>>()
                        }) {
                            Some(b) => KeyConst::Exact(Datum::Str(Bytes::from(b))),
                            None => KeyConst::Scan,
                        }
                    }
                    _ => KeyConst::Scan,
                }
            }
            // A string column with a number compares as numbers.
            _ => KeyConst::Scan,
        },
        // A UUID or address: the compiler gave the constant as stored bytes.
        ColType::Fbt(f) => match d {
            Datum::Bytes(b) if b.len() == f.bytes() => KeyConst::Exact(d.clone()),
            _ => KeyConst::Scan,
        },
        ColType::Json | ColType::Geometry => KeyConst::Scan,
    }
}

/// A `DECIMAL(precision, scale)` key value: the constant at the column's
/// scale, when it has no more digits than the column.
fn decimal_key(d: &Datum, precision: u8, scale: u8) -> KeyConst {
    let num = match d {
        Datum::Int(_) | Datum::UInt(_) | Datum::Decimal(_) | Datum::Bytes(_) => {
            assign::number_digits(d)
        }
        // With a double or a string the comparison is a double's: one
        // column value at most is equal while the column's digits fit a
        // double exactly.
        Datum::Float(_) | Datum::Double(_) if precision <= 15 => assign::number_digits(d),
        Datum::Str(s) if precision <= 15 => {
            let p = assign::num_prefix(s);
            if p.any {
                Some(p)
            } else {
                assign::number_digits(&Datum::Int(0))
            }
        }
        _ => None,
    };
    let Some(num) = num else {
        return KeyConst::Scan;
    };
    if num.point.unsigned_abs() > 80 {
        return KeyConst::NoRow;
    }
    let (int, frac, dropped) = num.to_scale(scale);
    if dropped || int.len() > usize::from(precision - scale) {
        return KeyConst::NoRow;
    }
    match sprig_engine::row::Decimal::from_parts(num.negative, &int, &frac) {
        Some(x) => KeyConst::Exact(Datum::Decimal(x)),
        None => KeyConst::NoRow,
    }
}

/// A `FLOAT` or `DOUBLE` key value: the comparison is a double's, so the
/// constant as a double, when the column can hold exactly that.
fn float_key(d: &Datum, c: &Column) -> KeyConst {
    if !matches!(
        d,
        Datum::Int(_)
            | Datum::UInt(_)
            | Datum::Decimal(_)
            | Datum::Float(_)
            | Datum::Double(_)
            | Datum::Str(_)
            | Datum::Bytes(_)
    ) {
        return KeyConst::Scan;
    }
    let v = expr::as_f64(d);
    if !v.is_finite() {
        return KeyConst::NoRow;
    }
    if matches!(c.ty, ColType::Double) {
        return KeyConst::Exact(Datum::Double(v));
    }
    // A FLOAT(M,D) column compares as its decimals print: row by row.
    if c.float_md.is_some() {
        return KeyConst::Scan;
    }
    // In range, or not equal to any FLOAT: the cast rounds.
    #[allow(clippy::cast_possible_truncation)]
    let f = v as f32;
    // Exactly equal, or no FLOAT is: that is the comparison's own test.
    #[allow(clippy::float_cmp)]
    let same = f.is_finite() && f64::from(f) == v;
    if same {
        KeyConst::Exact(Datum::Float(f))
    } else {
        KeyConst::NoRow
    }
}

/// A date or time key value: the constant read as the column's type,
/// when the column can hold exactly what it says. Text that is no date,
/// or carries other text, is left to the row-by-row comparison (which
/// knows each port's answer to it).
fn temporal_key(d: &Datum, c: &Column, env: &Env) -> KeyConst {
    use sprig_engine::row::temporal::frac_fits;
    let moment = |d: &Datum| -> Option<temporal::Read> {
        match d {
            Datum::Str(s) => temporal::datetime_from_str(s),
            Datum::Date(x) => Some(temporal::Read {
                dt: sprig_engine::row::DateTime::new(*x, 0, 0, 0, 0),
                has_time: false,
                seventh: 0,
                long_fraction: false,
                garbage: false,
            }),
            Datum::DateTime(x) => Some(temporal::Read {
                dt: *x,
                has_time: true,
                seventh: 0,
                long_fraction: false,
                garbage: false,
            }),
            Datum::Int(_) | Datum::UInt(_) | Datum::Decimal(_) => {
                assign::number_digits(d).and_then(|p| temporal::datetime_from_number(&p))
            }
            _ => None,
        }
    };
    match c.ty {
        ColType::Year => match assign::year_number(d) {
            Some((n, _)) => match temporal::year_from_int(n) {
                Some(y) => KeyConst::Exact(Datum::Year(y)),
                None => KeyConst::NoRow,
            },
            None => KeyConst::Scan,
        },
        ColType::Time { fsp } => {
            let r = match d {
                Datum::Time(t) => return KeyConst::Exact(Datum::Time(*t)),
                Datum::Str(s) => temporal::time_from_str(s),
                Datum::Int(_) | Datum::UInt(_) | Datum::Decimal(_) => {
                    assign::number_digits(d).and_then(|p| temporal::time_from_number(&p))
                }
                _ => return KeyConst::Scan,
            };
            let Some(r) = r.filter(|r| !r.garbage) else {
                return KeyConst::Scan;
            };
            let frac = u32::try_from(r.micros.unsigned_abs() % 1_000_000).unwrap_or(0);
            match sprig_engine::row::Time::from_micros(r.micros) {
                Some(t) if r.seventh == 0 && !r.long_fraction && frac_fits(frac, fsp) => {
                    KeyConst::Exact(Datum::Time(t))
                }
                _ => KeyConst::NoRow,
            }
        }
        ColType::Date | ColType::DateTime { .. } | ColType::Timestamp { .. } => {
            if let (Datum::Timestamp(t), ColType::Timestamp { .. }) = (d, c.ty) {
                return KeyConst::Exact(Datum::Timestamp(*t));
            }
            let Some(r) = moment(d).filter(|r| !r.garbage) else {
                return KeyConst::Scan;
            };
            if r.seventh != 0 || r.long_fraction {
                return KeyConst::NoRow;
            }
            let x = r.dt;
            match c.ty {
                ColType::Date => {
                    if x.hour != 0 || x.minute != 0 || x.second != 0 || x.micros != 0 {
                        KeyConst::NoRow
                    } else {
                        KeyConst::Exact(Datum::Date(x.date))
                    }
                }
                ColType::DateTime { fsp } if frac_fits(x.micros, fsp) => {
                    KeyConst::Exact(Datum::DateTime(x))
                }
                ColType::Timestamp { fsp } if frac_fits(x.micros, fsp) => {
                    let Some(tz) = env.tz else {
                        return KeyConst::Scan;
                    };
                    match temporal::to_timestamp(x, tz, false) {
                        Some(t) => KeyConst::Exact(Datum::Timestamp(t)),
                        None => KeyConst::NoRow,
                    }
                }
                _ => KeyConst::NoRow,
            }
        }
        _ => KeyConst::Scan,
    }
}

fn int_key(d: &Datum, ty: ColType) -> KeyConst {
    let Some((lo, hi)) = assign::int_range(ty) else {
        return KeyConst::Scan;
    };
    let exact = |v: i128| {
        if v < lo || v > hi {
            return KeyConst::NoRow;
        }
        KeyConst::Exact(match ty {
            ColType::Int { unsigned: true, .. } => Datum::UInt(u64::try_from(v).unwrap_or(0)),
            _ => Datum::Int(i64::try_from(v).unwrap_or(0)),
        })
    };
    match d {
        Datum::Int(v) => exact(i128::from(*v)),
        Datum::UInt(v) | Datum::Bit(v) | Datum::Set(v) => exact(i128::from(*v)),
        Datum::Enum(v) | Datum::Year(v) => exact(i128::from(*v)),
        Datum::Bytes(b) => match assign::bytes_number(b) {
            Some(n) => exact(i128::from(n)),
            None => KeyConst::NoRow,
        },
        Datum::Decimal(x) => {
            if x.frac_digits().iter().any(|f| *f != 0) {
                return KeyConst::NoRow;
            }
            exact(assign::decimal_rounded(x))
        }
        Datum::Float(_) | Datum::Double(_) => {
            let f = expr::as_f64(d);
            // Past 2^53 a double is equal to several integers.
            if !f.is_finite() || f.abs() >= 9_007_199_254_740_992.0 {
                return KeyConst::Scan;
            }
            if f.fract() != 0.0 {
                return KeyConst::NoRow;
            }
            // Whole and below 2^53: the cast is exact.
            #[allow(clippy::cast_possible_truncation)]
            let v = f as i128;
            exact(v)
        }
        Datum::Str(s) => {
            let p = assign::num_prefix(s);
            if !p.any {
                // Text without a number compares as 0.
                return exact(0);
            }
            // The two servers compare an integer with a string in
            // different types (exact, or a double): the same answer while
            // the number has few enough digits for both.
            if p.digits.len() > 15 || p.point.unsigned_abs() > 15 {
                return KeyConst::Scan;
            }
            match p.decimal() {
                Some(x) if x.frac_digits().iter().all(|f| *f == 0) => {
                    exact(assign::decimal_rounded(&x))
                }
                Some(_) => KeyConst::NoRow,
                None => KeyConst::Scan,
            }
        }
        _ => KeyConst::Scan,
    }
}

/// 1062 as MariaDB words it, for the values of columns `cols` of `row`.
pub(crate) fn duplicate(def: &TableDef, cols: &[usize], row: &[Datum], key: &str) -> SprigError {
    // The key's parts: a part on a column prefix shows the prefix only.
    let bare = key
        .strip_prefix(def.name.as_str())
        .and_then(|k| k.strip_prefix('.'))
        .unwrap_or(key);
    let parts = if bare == def.pk_name {
        Some(&def.pk_parts[..])
    } else {
        def.indexes
            .iter()
            .find(|x| x.name == bare)
            .map(|x| &x.parts[..])
    };
    // A hidden row number is no column: it is never part of the text.
    let v: Vec<String> = cols
        .iter()
        .enumerate()
        .filter(|&(_, &i)| i < def.columns.len())
        .map(|(n, &i)| {
            meta::text(&def.columns[i], &row[i]).map_or_else(
                || "NULL".into(),
                |t| {
                    let t = String::from_utf8_lossy(&t).into_owned();
                    match parts.and_then(|p| p.get(n)).and_then(|kc| kc.prefix) {
                        Some(len) => t.chars().take(len as usize).collect(),
                        None => t,
                    }
                },
            )
        })
        .collect();
    SprigError::standard(
        1062,
        *b"23000",
        format!("Duplicate entry '{}' for key '{key}'", v.join("-")),
    )
}

/// Row-level security's `WITH CHECK` on a new row version: 39363 unless
/// it holds (a `NULL` result fails, as in MariaDB's write triggers, whose
/// message text this is, so a client sees the same error on either kind
/// of database).
fn check_new_row(plan: &Plan, row: &[Datum], a: &Args<'_>) -> Result<()> {
    if let Some((c, db, view, mysql)) = &plan.view_check
        && row::truth(&expr::eval(c, row, a)?) != Some(true)
    {
        return Err(super::view::check_failed(db, view, *mysql));
    }
    let Some(c) = &plan.check else {
        return Ok(());
    };
    rls_holds(plan, c, row, a)
}

/// 39363 unless row-level security condition `c` holds on `row` (a `NULL`
/// result fails).
fn rls_holds(plan: &Plan, c: &expr::CExpr, row: &[Datum], a: &Args<'_>) -> Result<()> {
    if row::truth(&expr::eval(c, row, a)?) == Some(true) {
        return Ok(());
    }
    Err(SprigError::new(
        sprig_common::SprigCode::RlsCheckFailed,
        format!(
            "ER_SPRIG_RLS_CHECK_FAILED: new row violates row-level security policy for table '{}'",
            String::from_utf8_lossy(&plan.org_table)
        ),
    ))
}

/// Row-level security on the row in the way of an `INSERT ... ON
/// DUPLICATE KEY UPDATE` or a `REPLACE` (SE1760): it must pass the `UPDATE`
/// (or `DELETE`) policies' `USING`, as a row an `UPDATE` or `DELETE`
/// names; else 39363 (with the text of MariaDB's write triggers, which
/// checked it there) and the statement changes nothing.
fn check_dup_row(plan: &Plan, old: &[Datum], a: &Args<'_>) -> Result<()> {
    match plan.dup_check.as_deref() {
        None => Ok(()),
        Some(super::plan::DupCheck::Delete(c) | super::plan::DupCheck::Update(c, _)) => {
            rls_holds(plan, c, old, a)
        }
        Some(super::plan::DupCheck::Unreadable) => Err(super::not_on_engine(
            "an INSERT ... ON DUPLICATE KEY UPDATE or REPLACE meeting a row of a table whose \
             row-level security condition the engine can't evaluate (a subquery, or a function \
             it doesn't have)",
        )),
    }
}

/// The `UPDATE` policies' `WITH CHECK` on the new version an `ON DUPLICATE
/// KEY UPDATE` gives the row in the way (SE1760).
fn check_dup_new(plan: &Plan, new: &[Datum], a: &Args<'_>) -> Result<()> {
    match plan.dup_check.as_deref() {
        Some(super::plan::DupCheck::Update(_, c)) => rls_holds(plan, c, new, a),
        _ => Ok(()),
    }
}

/// A statement gave generated column `c` a value: MySQL refuses (3105);
/// MariaDB refuses in strict mode (1906) and otherwise ignores the value
/// with a warning.
fn generated_given(
    plan: &Plan,
    c: &Column,
    a: &Args<'_>,
    conds: &mut Vec<Condition>,
) -> Result<()> {
    let table = String::from_utf8_lossy(&plan.org_table);
    if a.env.mysql {
        return Err(SprigError::standard(
            3105,
            *b"HY000",
            format!(
                "The value specified for generated column '{}' in table '{table}' is not allowed.",
                c.name
            ),
        ));
    }
    let m = format!(
        "The value specified for generated column '{}' in table '{table}' has been ignored",
        c.name
    );
    if a.env.strict {
        return Err(SprigError::standard(1906, *b"HY000", m));
    }
    conds.push(Condition {
        level: Level::Warning,
        code: 1906,
        message: m,
    });
    Ok(())
}

/// The table's `CHECK` constraints and partitioning on a new row version: the server's
/// error (4025 on MariaDB's port, 3819 on MySQL's) for the first that is
/// false.
fn check_constraints(
    plan: &Plan,
    row: &[Datum],
    old: Option<&[Datum]>,
    a: &Args<'_>,
) -> Result<()> {
    let def = &*plan.table;
    if !def.checks.is_empty()
        && let Some(ch) = def.failed_check(row, a, None)?
    {
        let e = def.check_error(ch, &String::from_utf8_lossy(&plan.db_name), a.env.mysql);
        // A validation's `CHECK` form (`sprig_lc<b>_v<v>`) answers 39863
        // with the validation's message, whoever wrote the row.
        return Err(sprig_logic::triggers::map_check_error(e));
    }
    // A partitioned table: a partition takes the row (1526), one the
    // statement's `PARTITION (...)` names (1748).
    super::partition::check_row(def, row, old, a)
}

/// 1020 as MariaDB 11.8 words it, naming the table the client wrote.
fn name_table(e: SprigError, plan: &Plan) -> SprigError {
    named_1020(e, &String::from_utf8_lossy(&plan.org_table))
}

/// 1020 (a snapshot conflict) as MariaDB 11.8 words it, naming `table`;
/// any other error as it is.
pub(crate) fn named_1020(e: SprigError, table: &str) -> SprigError {
    if matches!(
        e.kind,
        sprig_common::ErrorKind::Standard { errno: 1020, .. }
    ) {
        return SprigError::standard(
            1020,
            *b"HY000",
            format!(
                "Record has changed since last read in table '{table}'; try restarting transaction"
            ),
        );
    }
    e
}

/// The store context of one statement on `plan`'s table.
/// MariaDB's name for the type of the value `e` gives, for the checks a
/// `UUID`, `INET4` or `INET6` column makes of its assignments
/// (`assign::check_source`); `None` when it is a string or unknown here.
fn source_type(def: &TableDef, e: &CExpr) -> Option<String> {
    match e {
        CExpr::Binary(x, _) => source_type(def, x),
        CExpr::Col(j) => assign::type_name(def.columns.get(*j)?.ty),
        CExpr::Lit(d) => Some(
            match d {
                Datum::Int(i) if i32::try_from(*i).is_ok() => "int",
                Datum::Int(_) => "bigint",
                Datum::UInt(u) if i32::try_from(*u).is_ok() => "int",
                Datum::UInt(u) if i64::try_from(*u).is_ok() => "bigint",
                Datum::UInt(_) => "bigint unsigned",
                Datum::Decimal(_) => "decimal",
                Datum::Double(_) | Datum::Float(_) => "double",
                Datum::Date(_) => "date",
                Datum::DateTime(_) => "datetime",
                Datum::Time(_) => "time",
                _ => return None,
            }
            .to_owned(),
        ),
        CExpr::Exec(x) => assign::expr_type_name(x.maria.1.ty()),
        _ => None,
    }
}

/// A `UUID`, `INET4` or `INET6` column read straight into a column of
/// another type: its text (the row holds the stored bytes), which the
/// target converts as MariaDB converts the value (an `INET4` into an
/// `INET6` as its mapped address, into a string as written).
fn typed_read(def: &TableDef, e: &CExpr, target: &Column, v: Datum) -> Datum {
    if let CExpr::Col(j) = e
        && let Some(ColType::Fbt(f)) = def.columns.get(*j).map(|c| c.ty)
        && !matches!(target.ty, ColType::Fbt(g) if g == f)
        && let Datum::Bytes(b) = &v
        && let Some(t) = f.text(b)
    {
        return Datum::Str(Bytes::from(t));
    }
    v
}

fn store_cx<'a>(plan: &'a Plan, env: Env, conds: &'a mut Vec<Condition>) -> Store<'a> {
    Store {
        env,
        db: &plan.db_name,
        table: &plan.table.name,
        row: 1,
        conds,
    }
}

/// The count an `UPDATE`'s and a multi-row `INSERT`'s info text reports
/// as "Warnings": every condition, notes included, as on the servers.
/// A value the hidden column of a functional key part (3306) can't take:
/// MySQL's 3751 (3752 out of range) naming the index, at the row (SE1568).
/// Any other column's error is as it was.
pub(crate) fn fx_error(
    def: &TableDef,
    ci: usize,
    e: SprigError,
    row: usize,
    a: &Args<'_>,
) -> SprigError {
    if !a.env.mysql || !sprig_sql::compat::fxindex::is_fx_column(&def.columns[ci].name) {
        return e;
    }
    let out_of_range = match e.protocol().mysql_errno {
        1264 | 1690 => true,
        1265 | 1292 | 1366 | 1406 => false,
        _ => return e,
    };
    let Some(index) = def.indexes.iter().find(|ix| ix.cols.contains(&ci)) else {
        return e;
    };
    let w = sprig_sql::compat::mysqlddl::functional_index_value(
        &index.name,
        &sprig_sql::compat::mysqlddl::FxValueError {
            column: def.columns[ci].name.clone(),
            row: u64::try_from(row.max(1)).unwrap_or(1),
            out_of_range,
        },
    );
    SprigError::standard(w.code, w.sqlstate, w.message)
}

pub(crate) fn warning_count(conds: &[Condition]) -> usize {
    conds.len()
}

impl Engine {
    /// Runs `plan` with `params` in its own transaction (`opts`, from the
    /// session) under the default rules (strict mode, UTC), and waits
    /// until its effects and what it read are durable.
    ///
    /// # Errors
    /// As for [`Engine::run_env`].
    #[cfg(test)]
    pub(crate) async fn run(
        &self,
        tenant: u64,
        plan: &Plan,
        params: &[Datum],
        found_rows: bool,
        opts: TxnOptions,
    ) -> Result<Outcome> {
        self.run_env(tenant, plan, params, found_rows, opts, Env::STRICT)
            .await
    }

    /// Runs `plan` with `params` in its own transaction (`opts`, from the
    /// session) under the session's rules `env` (its `sql_mode` and time
    /// zone), and waits until its effects and what it read are durable.
    ///
    /// # Errors
    /// The statement's (strict mode, duplicates), a lock error (1205,
    /// 1213), or the engine's.
    pub(crate) async fn run_env(
        &self,
        tenant: u64,
        plan: &Plan,
        params: &[Datum],
        found_rows: bool,
        opts: TxnOptions,
        env: Env,
    ) -> Result<Outcome> {
        let sp = self.space(tenant, &plan.table).await?;
        let mut tx = self.begin(opts)?;
        tx.set_env(env);
        let a = Args {
            params,
            param_bytes: &[],
            env,
            now: std::sync::OnceLock::new(),
            conds: crate::engine::expr::Conds::default(),
        };
        let o = loop {
            let r = self.statement(&sp, &mut tx, plan, &a, found_rows).await;
            // An uncertainty conflict of a read on another node (SE1613):
            // no row went out yet, so the statement runs again with the
            // view moved up.
            if tx.restart_statement()? {
                let _ = a.take_conds();
                continue;
            }
            break r?;
        };
        tx.definition_current(tenant, &plan.table)?;
        tx.finish().await?;
        // The table's statistics, when its writes made them stale.
        super::stats::wrote(tenant, &plan.table);
        Ok(o)
    }

    /// Runs `plan` as one statement of the session's transaction `tx`,
    /// under the rules the transaction was last given ([`Tx::set_env`]),
    /// and waits until what it read is durable. On an error the
    /// statement's writes are undone and the transaction stays open with
    /// its locks, unless the engine rolled the whole transaction back
    /// (1213, 1020, 1206; `tx.is_open()` is then false).
    ///
    /// # Errors
    /// As for [`Engine::run_env`], and 1020.
    pub(crate) async fn run_in(
        &self,
        tenant: u64,
        plan: &Plan,
        params: &[Datum],
        found_rows: bool,
        tx: &mut Tx,
    ) -> Result<Outcome> {
        let sp = if let Some(sp) = tx.held(&plan.table) {
            sp
        } else {
            let sp = self.space(tenant, &plan.table).await?;
            tx.hold(&plan.table, &sp);
            sp
        };
        let a = Args {
            params,
            param_bytes: &[],
            env: tx.env(),
            now: std::sync::OnceLock::new(),
            conds: crate::engine::expr::Conds::default(),
        };
        tx.begin_statement();
        let r = loop {
            let r = self.statement(&sp, tx, plan, &a, found_rows).await;
            // An uncertainty conflict of a read on another node: the answer
            // hasn't gone out, so the statement runs again with the view
            // moved up when it may (SE1613); else the rollback below ends
            // the transaction with 1213.
            match tx.restart_statement() {
                Ok(true) => {
                    let _ = a.take_conds();
                }
                Ok(false) => break r,
                Err(e) => break Err(e),
            }
        };
        let r = match r {
            Ok(o) => tx.gate().await.map(|()| o),
            Err(e) => Err(e),
        };
        match r {
            Ok(o) => Ok(o),
            Err(e) => {
                tx.rollback_statement();
                Err(name_table(e, plan))
            }
        }
    }

    /// Runs `plan` as a part of the statement `tx` is running (a write of
    /// one row of a multi-table write): no statement of its own, so an
    /// error leaves the undoing to the caller. `param_bytes`: how each
    /// parameter reads when a number column stores it as a byte string
    /// ([`Args::param_bytes`], SE1312; empty: as its bytes' number).
    ///
    /// # Errors
    /// As for [`Engine::run_in`].
    pub(crate) async fn run_part_with(
        &self,
        tenant: u64,
        plan: &Plan,
        params: &[Datum],
        param_bytes: &[expr::BytesAs],
        found_rows: bool,
        tx: &mut Tx,
    ) -> Result<Outcome> {
        let sp = if let Some(sp) = tx.held(&plan.table) {
            sp
        } else {
            let sp = self.space(tenant, &plan.table).await?;
            tx.hold(&plan.table, &sp);
            sp
        };
        let a = Args {
            params,
            param_bytes,
            env: tx.env(),
            now: std::sync::OnceLock::new(),
            conds: crate::engine::expr::Conds::default(),
        };
        self.statement(&sp, tx, plan, &a, found_rows)
            .await
            .map_err(|e| name_table(e, plan))
    }

    /// One statement in `tx`, with the conditions its expressions raised
    /// (reading the rows) ahead of those its writes raised.
    async fn statement(
        &self,
        sp: &Space,
        tx: &mut Tx,
        plan: &Plan,
        a: &Args<'_>,
        found_rows: bool,
    ) -> Result<Outcome> {
        // A definition a version behind an online rewrite's switch reads
        // the old generation: refused (SE2002).
        if let Some(g) = &sp.layout.next {
            g.fence(tx)?;
        }
        let mut o = Box::pin(self.statement_rows(sp, tx, plan, a, found_rows)).await?;
        let raised = a.take_conds();
        if !raised.is_empty() {
            let mut all = raised;
            all.append(&mut o.conds);
            o.conds = all;
            // An UPDATE's info counts every condition.
            if let Some(info) = &o.info
                && let Some(at) = info.find("Warnings: ")
            {
                o.info = Some(format!(
                    "{}Warnings: {}",
                    &info[..at],
                    warning_count(&o.conds)
                ));
            }
        }
        Ok(o)
    }

    /// One statement in `tx`.
    #[allow(clippy::too_many_lines)] // one arm per statement kind
    async fn statement_rows(
        &self,
        sp: &Space,
        tx: &mut Tx,
        plan: &Plan,
        a: &Args<'_>,
        found_rows: bool,
    ) -> Result<Outcome> {
        let def = &*plan.table;
        // The embedded-column runner's switch covers its UPDATE only.
        if !matches!(plan.op, Op::Update { .. } | Op::Select { .. }) {
            crate::exec::embed_ddl::write::refuse("this statement")?;
        }
        Ok(match &plan.op {
            Op::Select { out } => {
                let mut o = Outcome::default();
                let mut skip = plan.offset;
                let limit = plan.limit.unwrap_or(u64::MAX);
                let mut produced = 0u64;
                // The answer's rows are charged to the node's memory
                // governor as they come, and stay charged while the answer
                // is sent (SE1235).
                let mut answer = Answer::default();
                // A locking read, and any read of a SERIALIZABLE
                // transaction: each row is locked and read as it is now, a
                // store batch at a time; only the answer's columns of each
                // batch are kept (SE1235).
                let lock = plan.lock.map(Locking::from).or_else(|| {
                    tx.shared_reads().then_some(Locking {
                        mode: LockMode::Shared,
                        wait: Wait::Block,
                    })
                });
                if let Some(lk) = lock {
                    let max = limit.saturating_add(skip);
                    let mut cur = Current::new(sp, plan, a, &mut o, max)?;
                    while let Some(batch) = cur.next(sp, tx, plan, a, &mut o, lk, false).await? {
                        for (_, r) in batch {
                            if skip > 0 {
                                skip -= 1;
                                continue;
                            }
                            answer.push(out.iter().map(|oc| r[oc.col].clone()).collect())?;
                        }
                    }
                } else if limit > 0 {
                    visit(sp, tx, plan, a, &mut o, &mut |_, r| {
                        if skip > 0 {
                            skip -= 1;
                            return Ok(true);
                        }
                        produced += 1;
                        answer.push(out.iter().map(|oc| r[oc.col].clone()).collect())?;
                        Ok(produced < limit)
                    })
                    .await?;
                }
                o.rows = answer.rows;
                o.held = answer.held;
                o
            }
            Op::Insert {
                cols, rows, on_dup, ..
            } => Box::pin(self.insert(sp, tx, plan, a, cols, rows, on_dup, found_rows)).await?,
            Op::Update { sets } => {
                // The embedded-column runner's write sets only its column
                // and hash (crate::exec::embed_ddl::write).
                crate::exec::embed_ddl::write::check_sets(
                    sets.iter().map(|(ci, _)| def.columns[*ci].name.as_str()),
                )?;
                let embed_write = crate::exec::embed_ddl::write::active();
                let mut o = Outcome::default();
                let fks = plan.fks.as_deref().filter(|_| !a.env.no_fk_checks);
                let w = RowWrite {
                    sets,
                    embed_write,
                    fks,
                };
                let max = plan.limit.unwrap_or(u64::MAX);
                let mut cur = Current::new(sp, plan, a, &mut o, max)?;
                let (mut changed, mut n) = (0u64, 0usize);
                let mut conds = Vec::new();
                let mut pace = Pace::default();
                if fks.is_none() && update_streams(plan, sets) {
                    // Each batch of rows is written before the next is read
                    // (SE1110).
                    let mut checked = false;
                    loop {
                        let batch = cur
                            .next(sp, tx, plan, a, &mut o, Locking::WRITE, true)
                            .await?;
                        if !checked {
                            checked = true;
                            check_sources(plan, a, sets, &mut conds)?;
                        }
                        let Some(batch) = batch else { break };
                        for (key, old) in batch {
                            pace.add(1).await;
                            n += 1;
                            if self
                                .update_row(sp, tx, plan, a, &w, n, key, old, &mut conds)
                                .await?
                            {
                                changed += 1;
                            }
                        }
                    }
                } else {
                    // Every row is found and locked before the first is
                    // written (its key may move into the stretch still to
                    // read, or a cascade may reach it): what they hold is
                    // charged to the node's memory governor (SE1111).
                    let (matched, _held) =
                        gather(&mut cur, sp, tx, plan, a, &mut o, Locking::WRITE, true).await?;
                    check_sources(plan, a, sets, &mut conds)?;
                    for (key, old) in matched {
                        pace.add(1).await;
                        n += 1;
                        if self
                            .update_row(sp, tx, plan, a, &w, n, key, old, &mut conds)
                            .await?
                        {
                            changed += 1;
                        }
                    }
                }
                o.affected = if found_rows { n as u64 } else { changed };
                o.info = Some(format!(
                    "Rows matched: {n}  Changed: {changed}  Warnings: {}",
                    warning_count(&conds)
                ));
                o.conds = conds;
                o
            }
            Op::Delete => {
                let mut o = Outcome::default();
                let fks = plan.fks.as_deref().filter(|_| !a.env.no_fk_checks);
                let max = plan.limit.unwrap_or(u64::MAX);
                let mut cur = Current::new(sp, plan, a, &mut o, max)?;
                let mut deleted = 0u64;
                let mut pace = Pace::default();
                if let Some(g) = fks {
                    // A cascade may reach rows still to read: every row is
                    // found and locked first, held under a charge (SE1111).
                    let (matched, _held) =
                        gather(&mut cur, sp, tx, plan, a, &mut o, Locking::WRITE, false).await?;
                    for (key, old) in matched {
                        pace.add(1).await;
                        // A cascade of an earlier row may have taken this
                        // one already (a table that references itself).
                        if g.refers_to_itself(def.object)
                            && !matches!(
                                tx.lock_key(&key, LockMode::Exclusive).await?,
                                Some(Some(_))
                            )
                        {
                            continue;
                        }
                        let mut chain = super::fk::Chain::of(def.object, &key, false);
                        self.fk_children(sp.tenant, tx, g, def.object, &old, None, 0, &mut chain)
                            .await?;
                        delete_row(sp, def, tx, key, &old).await?;
                        deleted += 1;
                    }
                } else {
                    // Each batch of rows is deleted before the next is read
                    // (SE1110).
                    while let Some(batch) = cur
                        .next(sp, tx, plan, a, &mut o, Locking::WRITE, false)
                        .await?
                    {
                        for (key, old) in batch {
                            pace.add(1).await;
                            delete_row(sp, def, tx, key, &old).await?;
                            deleted += 1;
                        }
                    }
                }
                o.affected = deleted;
                o
            }
        })
    }

    /// One row of an `UPDATE`: its new values, checks and write. `ri`: its
    /// number in the statement, from 1 (for warnings). `true`: it changed.
    #[allow(clippy::too_many_arguments)]
    async fn update_row(
        &self,
        sp: &Space,
        tx: &mut Tx,
        plan: &Plan,
        a: &Args<'_>,
        w: &RowWrite<'_>,
        ri: usize,
        key: Bytes,
        old: Vec<Datum>,
        conds: &mut Vec<Condition>,
    ) -> Result<bool> {
        let def = &*plan.table;
        // Left to right, as MariaDB assigns: a later assignment sees the
        // values earlier ones stored.
        let mut new = old.clone();
        let mut cx = store_cx(plan, a.env, conds);
        cx.row = ri;
        for (ci, e) in w.sets {
            if def.columns[*ci].generated.is_some() {
                generated_given(plan, &def.columns[*ci], a, cx.conds)?;
                continue;
            }
            let v = typed_read(def, e, &def.columns[*ci], expr::eval(e, &new, a)?);
            let how = expr::stored_bytes(e, def, a);
            new[*ci] = assign::store_as(&mut cx, &def.columns[*ci], v, how)?;
        }
        // Generated columns follow the columns they read.
        for &ci in &def.generated_cols {
            let c = &def.columns[ci];
            if let Some(g) = &c.generated {
                let row_no = cx.row;
                let v =
                    expr::eval(&g.expr, &new, a).map_err(|e| fx_error(def, ci, e, row_no, a))?;
                new[ci] =
                    assign::store(&mut cx, c, v).map_err(|e| fx_error(def, ci, e, row_no, a))?;
            }
        }
        if new != old && !w.embed_write {
            // `ON UPDATE CURRENT_TIMESTAMP` columns the statement didn't
            // set follow a row that changes (not a vector the runner
            // fills).
            for (ci, c) in def.columns.iter().enumerate() {
                if c.on_update_now && !w.sets.iter().any(|(s, _)| *s == ci) {
                    new[ci] = now_value(c, a)?;
                }
            }
        }
        check_new_row(plan, &new, a)?;
        if new == old {
            return Ok(false);
        }
        check_constraints(plan, &new, Some(old.as_slice()), a)?;
        if let Some(g) = w.fks {
            let mut chain = super::fk::Chain::of(def.object, &key, true);
            self.fk_children(
                sp.tenant,
                tx,
                g,
                def.object,
                &old,
                Some(&new),
                0,
                &mut chain,
            )
            .await?;
            replace_row(sp, def, tx, key, &old, &new).await?;
            self.fk_parents(sp.tenant, tx, g, def.object, &new, Some(&old))
                .await?;
            return Ok(true);
        }
        replace_row(sp, def, tx, key, &old, &new).await?;
        Ok(true)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn insert(
        &self,
        sp: &Space,
        tx: &mut Tx,
        plan: &Plan,
        a: &Args<'_>,
        cols: &[usize],
        rows: &[Vec<Option<expr::CExpr>>],
        on_dup: &super::plan::OnDup,
        found_rows: bool,
    ) -> Result<Outcome> {
        use super::plan::OnDup;
        let def = &*plan.table;
        let mut o = Outcome::default();
        // `INSERT IGNORE`: what strict mode refuses is a warning.
        let mut env = a.env;
        if matches!(on_dup, OnDup::Ignore) {
            env.strict = false;
        }
        let ncols = def.columns.len();
        let mut dups = 0u64;
        let mut conds = Vec::new();
        // MySQL 8.4 deprecates `VALUES(c)` in `ON DUPLICATE KEY UPDATE`.
        if let OnDup::Update(_, uses) = on_dup
            && env.mysql
        {
            for _ in 0..*uses {
                conds.push(Condition {
                    level: Level::Warning,
                    code: 1287,
                    message: "'VALUES function' is deprecated and will be removed in a future \
                              release. Please use an alias (INSERT INTO ... VALUES (...) AS \
                              alias) and replace VALUES(col) in the ON DUPLICATE KEY UPDATE \
                              clause with alias.col instead"
                        .into(),
                });
            }
        }
        {
            let mut cx = store_cx(plan, env, &mut conds);
            for exprs in rows {
                for (pos, e) in exprs.iter().enumerate() {
                    if let Some(e) = e {
                        let c = &def.columns[cols[pos]];
                        assign::check_source(&mut cx, c, source_type(def, e).as_deref())?;
                    }
                }
            }
        }
        let mut pace = Pace::default();
        for (ri, exprs) in rows.iter().enumerate() {
            pace.add(1).await;
            let mut cx = store_cx(plan, env, &mut conds);
            cx.row = ri + 1;
            // What the statement gives each column: a value, or nothing
            // (the column isn't listed, or its value is `DEFAULT`).
            let mut vals: Vec<Option<Datum>> = vec![None; def.columns.len()];
            // How each value reads as a byte string in a number column.
            let mut hows = vec![expr::BytesAs::Number; def.columns.len()];
            for (pos, e) in exprs.iter().enumerate() {
                if let Some(e) = e {
                    vals[cols[pos]] = Some(
                        expr::eval(e, &[], a)
                            .map_err(|err| expr::qualify_function(err, &plan.db_name))?,
                    );
                    hows[cols[pos]] = expr::stored_bytes(e, def, a);
                }
            }
            let mut row = Vec::with_capacity(def.columns.len());
            // Columns whose value is their DEFAULT expression: worked out
            // over the row once the others have theirs.
            let mut computed: Vec<usize> = Vec::new();
            let mut explicit_id: Option<u64> = None;
            // The AUTO_INCREMENT column whose value is generated: once the
            // row's other values are in, so a row refused for one of them
            // uses no id (both servers; SE1488).
            let mut generated_id: Option<usize> = None;
            for (ci, v) in vals.into_iter().enumerate() {
                let c = &def.columns[ci];
                if c.generated.is_some() {
                    if v.is_some() {
                        generated_given(plan, c, a, cx.conds)?;
                    }
                    computed.push(ci);
                    row.push(Datum::Null);
                    continue;
                }
                let generate = c.auto_inc
                    && match &v {
                        None | Some(Datum::Null) => true,
                        Some(Datum::Int(0) | Datum::UInt(0)) => !a.env.no_auto_value_on_zero,
                        Some(_) => false,
                    };
                if generate {
                    generated_id = Some(ci);
                    row.push(Datum::Null);
                    continue;
                }
                let stored = match v {
                    Some(Datum::Null)
                        if !c.nullable
                            && (matches!(on_dup, OnDup::Ignore)
                                || (!a.env.strict && rows.len() > 1)) =>
                    {
                        // NULL in a NOT NULL column: `INSERT IGNORE` (one
                        // row or many), and a multi-row INSERT outside
                        // strict mode, warn (1048) and store the type's own
                        // default, as both servers do (SE772); a one-row
                        // INSERT fails with 1048.
                        cx.conds.push(Condition {
                            level: Level::Warning,
                            code: 1048,
                            message: format!("Column '{}' cannot be null", c.name),
                        });
                        null_default(c, a.env.mysql)
                    }
                    Some(v) => assign::store_as(&mut cx, c, v, hows[ci])?,
                    None => match &c.default {
                        Some(ColDefault::Value(d)) => d.clone(),
                        Some(ColDefault::Now) => now_value(c, a)?,
                        Some(ColDefault::Expr(_)) => {
                            computed.push(ci);
                            Datum::Null
                        }
                        None if c.nullable => Datum::Null,
                        // A `NOT NULL` ENUM's implicit default is its first
                        // member, in strict mode too (both servers; SE1380).
                        None if matches!(c.ty, ColType::Enum { .. }) => c.implicit_default(),
                        None => {
                            let m = format!("Field '{}' doesn't have a default value", c.name);
                            if env.strict {
                                return Err(SprigError::standard(1364, *b"HY000", m));
                            }
                            cx.conds.push(Condition {
                                level: Level::Warning,
                                code: 1364,
                                message: m,
                            });
                            c.implicit_default()
                        }
                    },
                };
                if c.auto_inc {
                    self.seen_autoinc(sp, def, &stored)?;
                    // A value given for the AUTO_INCREMENT column: the OK
                    // packet reports the last one written when none was
                    // generated (SE1283), `LAST_INSERT_ID()` stays.
                    explicit_id = match &stored {
                        Datum::Int(i) => u64::try_from(*i).ok(),
                        Datum::UInt(u) => Some(*u),
                        _ => None,
                    };
                }
                row.push(stored);
            }
            if let Some(ci) = generated_id {
                let c = &def.columns[ci];
                let id = self.next_autoinc(sp, def, a.env.auto_inc)?;
                if o.last_insert_id == 0 {
                    o.last_insert_id = id;
                }
                let d = match c.ty {
                    ColType::Int { unsigned: true, .. } => Datum::UInt(id),
                    _ => Datum::Int(i64::try_from(id).unwrap_or(i64::MAX)),
                };
                row[ci] = assign::store(&mut cx, c, d)?;
            }
            for ci in computed {
                let c = &def.columns[ci];
                let e = match (&c.generated, &c.default) {
                    (Some(g), _) => &g.expr,
                    (None, Some(ColDefault::Expr(d))) => &d.expr,
                    _ => continue,
                };
                let row_no = cx.row;
                let v = expr::eval(e, &row, a).map_err(|e| fx_error(def, ci, e, row_no, a))?;
                row[ci] =
                    assign::store(&mut cx, c, v).map_err(|e| fx_error(def, ci, e, row_no, a))?;
            }
            check_new_row(plan, &row, a)?;
            check_constraints(plan, &row, None, a)?;
            if def.hidden {
                row.push(Datum::UInt(self.next_rowid(sp)?));
            }
            // A key another row has: what the statement says to do.
            if !matches!(on_dup, OnDup::Error) {
                let mut done = false;
                while let Some((ckey, old, kcols, kname)) = conflict(sp, def, tx, &row).await? {
                    match on_dup {
                        OnDup::Ignore => {
                            // MySQL names the key with its table.
                            let kname = if env.mysql {
                                format!("{}.{kname}", def.name)
                            } else {
                                kname
                            };
                            let e = duplicate(def, &kcols, &row, &kname);
                            dups += 1;
                            cx.conds.push(Condition {
                                level: Level::Warning,
                                code: 1062,
                                message: e.message,
                            });
                            done = true;
                        }
                        OnDup::Replace => {
                            check_dup_row(plan, &old, a)?;
                            delete_row(sp, def, tx, ckey, &old).await?;
                            o.affected += 1;
                            dups += 1;
                            continue;
                        }
                        OnDup::Update(sets, _) => {
                            check_dup_row(plan, &old, a)?;
                            let mut both: Vec<Datum> = old[..ncols.min(old.len())].to_vec();
                            both.extend_from_slice(&row[..ncols.min(row.len())]);
                            let mut new = old.clone();
                            // Left to right, as both servers assign: a later
                            // assignment reads the values earlier ones stored.
                            for (ci, e) in sets {
                                if def.columns[*ci].generated.is_some() {
                                    generated_given(plan, &def.columns[*ci], a, cx.conds)?;
                                    continue;
                                }
                                let v = expr::eval(e, &both, a)?;
                                let how = expr::stored_bytes(e, def, a);
                                new[*ci] = assign::store_as(&mut cx, &def.columns[*ci], v, how)?;
                                both[*ci] = new[*ci].clone();
                            }
                            // Generated columns follow the columns they read.
                            for &ci in &def.generated_cols {
                                let c = &def.columns[ci];
                                if let Some(g) = &c.generated {
                                    let v = expr::eval(&g.expr, &new, a)?;
                                    new[ci] = assign::store(&mut cx, c, v)?;
                                }
                            }
                            if new != old {
                                for (ci, c) in def.columns.iter().enumerate() {
                                    if c.on_update_now && !sets.iter().any(|(s, _)| *s == ci) {
                                        new[ci] = now_value(c, a)?;
                                    }
                                }
                            }
                            check_dup_new(plan, &new, a)?;
                            if new == old {
                                if found_rows {
                                    o.affected += 1;
                                }
                            } else {
                                check_constraints(plan, &new, Some(old.as_slice()), a)?;
                                replace_row(sp, def, tx, ckey, &old, &new).await?;
                                o.affected += 2;
                            }
                            dups += 1;
                            done = true;
                            if let Some(id) = explicit_id {
                                o.reported_id = id;
                            }
                        }
                        OnDup::Error => {}
                    }
                    break;
                }
                if done {
                    continue;
                }
            }
            insert_row(sp, def, tx, &row).await?;
            if let Some(g) = plan.fks.as_deref().filter(|_| !a.env.no_fk_checks) {
                self.fk_parents(sp.tenant, tx, g, def.object, &row, None)
                    .await?;
            }
            // `RETURNING`: the row as written (SE1564).
            if let Op::Insert { returning, .. } = &plan.op
                && !returning.is_empty()
            {
                o.rows
                    .push(returning.iter().map(|oc| row[oc.col].clone()).collect());
            }
            o.affected += 1;
            if let Some(id) = explicit_id {
                o.reported_id = id;
            }
        }
        if rows.len() > 1 {
            o.info = Some(format!(
                "Records: {}  Duplicates: {dups}  Warnings: {}",
                rows.len(),
                warning_count(&conds)
            ));
        }
        o.conds = conds;
        Ok(o)
    }
}

/// The statement's time as column `c` stores it (`DEFAULT
/// CURRENT_TIMESTAMP`, `ON UPDATE CURRENT_TIMESTAMP`), cut to the column's
/// precision.
fn now_value(c: &Column, a: &Args<'_>) -> Result<Datum> {
    let (secs, micros) = *a.now.get_or_init(temporal::now);
    match c.ty {
        ColType::DateTime { fsp } => {
            let unit = 10u32.pow(6 - u32::from(fsp.min(6)));
            let t = sprig_engine::row::Timestamp::new(
                u32::try_from(secs).unwrap_or(u32::MAX),
                micros - micros % unit,
            );
            Ok(Datum::DateTime(temporal::from_timestamp(
                t,
                assign::zone(a.env)?,
            )))
        }
        ColType::Timestamp { fsp } => {
            let unit = 10u32.pow(6 - u32::from(fsp.min(6)));
            Ok(Datum::Timestamp(sprig_engine::row::Timestamp::new(
                u32::try_from(secs).unwrap_or(u32::MAX),
                micros - micros % unit,
            )))
        }
        _ => Err(super::not_on_engine(
            "CURRENT_TIMESTAMP as this column's value",
        )),
    }
}

/// The row whose primary or unique key new row `row` would take, locked:
/// its key, its values, and the key's columns and name. `None` when the
/// row's keys are free.
async fn conflict(
    sp: &Space,
    def: &TableDef,
    tx: &mut Tx,
    row: &[Datum],
) -> Result<Option<(Bytes, Vec<Datum>, Vec<usize>, String)>> {
    if !def.hidden {
        let key = keys::row_key_of(sp, def, row)
            .ok_or_else(|| SprigError::internal("engine: a key value of the wrong type"))?;
        let key = Bytes::from(key);
        // The row collided with is checked against the snapshot (1020 on
        // MariaDB's port, SE824); the unique entry below is not, its row is.
        if let Some(Some(raw)) = tx.lock_read(&key, LockMode::Exclusive, Wait::Block).await? {
            let old = row::decode(def, sp, &key, &raw)?;
            return Ok(Some((key, old, def.pk.clone(), def.pk_name.clone())));
        }
    }
    for (ix, x) in def.indexes.iter().enumerate() {
        // A `delete_only` index holds no entry to collide with (SE1661).
        if !x.unique || x.delete_only || x.cols.iter().any(|&c| row[c].is_null()) {
            continue;
        }
        let Some((k, _)) = keys::index_entry(sp, def, ix, row) else {
            continue;
        };
        let k = Bytes::from(k);
        let Some(Some(v)) = tx.lock_key(&k, LockMode::Exclusive).await? else {
            continue;
        };
        let Some(t) = keys::entry_target(sp, def, &k, &v) else {
            continue;
        };
        let mut rk = sp.rows();
        rk.extend_from_slice(t);
        let rk = Bytes::from(rk);
        if let Some(Some(raw)) = tx.lock_read(&rk, LockMode::Exclusive, Wait::Block).await? {
            let old = row::decode(def, sp, &rk, &raw)?;
            return Ok(Some((rk, old, x.cols.clone(), x.name.clone())));
        }
    }
    Ok(None)
}

/// SE2563: a table defined as a reference table takes no write before it
/// is placed in its tenant's reference unit (the definition is published
/// first; its rows then move): the write waits, then 39110.
async fn reference_placed(sp: &Space, def: &TableDef) -> Result<()> {
    if !def.reference {
        return Ok(());
    }
    crate::ops::reference::writable(sp.tenant, sp.object).await
}

async fn insert_row(sp: &Space, def: &TableDef, tx: &mut Tx, row: &[Datum]) -> Result<()> {
    reference_placed(sp, def).await?;
    let key = keys::row_key_of(sp, def, row)
        .ok_or_else(|| SprigError::internal("engine: a key value of the wrong type"))?;
    if !tx
        .insert(Bytes::from(key), row::encode(def, sp, row)?, true)
        .await?
    {
        return Err(duplicate(def, &def.pk, row, &def.pk_name));
    }
    for ix in 0..def.indexes.len() {
        put_index_entry(sp, def, tx, ix, row).await?;
    }
    // The next generation an online rewrite builds (SE1665).
    if let Some(g) = &sp.layout.next {
        // Boxed: a write's future stays the size it was without a rewrite.
        Box::pin(g.written(tx, def, row)).await?;
    }
    Ok(())
}

async fn put_index_entry(
    sp: &Space,
    def: &TableDef,
    tx: &mut Tx,
    ix: usize,
    row: &[Datum],
) -> Result<()> {
    let x = &def.indexes[ix];
    // F1's `delete_only` (SE1661): writes delete the index's entries (as
    // `delete_row` and `replace_row` do for every index) and add none, so
    // a node still at the state before it can't leave an entry behind.
    if x.delete_only {
        return Ok(());
    }
    let Some((k, v)) = keys::index_entry(sp, def, ix, row) else {
        return Err(SprigError::internal(
            "engine: an index value of the wrong type",
        ));
    };
    // A unique entry without NULL parts is keyed by its values alone.
    if x.unique && !x.cols.iter().any(|&c| row[c].is_null()) {
        if !tx.insert(Bytes::from(k), v, false).await? {
            return Err(duplicate(def, &x.cols, row, &x.name));
        }
        return Ok(());
    }
    tx.put_new(Bytes::from(k), v).await
}

/// Deletes row `old` (at `key`) and its index entries.
pub(crate) async fn delete_row(
    sp: &Space,
    def: &TableDef,
    tx: &mut Tx,
    key: Bytes,
    old: &[Datum],
) -> Result<()> {
    reference_placed(sp, def).await?;
    tx.delete(key).await?;
    for ix in 0..def.indexes.len() {
        if let Some((k, _)) = keys::index_entry(sp, def, ix, old) {
            tx.delete(Bytes::from(k)).await?;
        }
    }
    // The next generation an online rewrite builds (SE1665).
    if let Some(g) = &sp.layout.next {
        Box::pin(g.removed(tx, def, old)).await?;
    }
    Ok(())
}

/// Replaces row `old` (at `key`) by `new`, touching only the index
/// entries that change.
pub(crate) async fn replace_row(
    sp: &Space,
    def: &TableDef,
    tx: &mut Tx,
    key: Bytes,
    old: &[Datum],
    new: &[Datum],
) -> Result<()> {
    reference_placed(sp, def).await?;
    // The key's bytes decide: values that differ can still share a key
    // (`'a'` and `'A'` under a case-insensitive collation).
    let nk = keys::row_key_of(sp, def, new)
        .ok_or_else(|| SprigError::internal("engine: a key value of the wrong type"))?;
    let pk_same = nk[..] == key[..];
    let mut changed = Vec::new();
    for ix in 0..def.indexes.len() {
        let before = keys::index_entry(sp, def, ix, old);
        let after = keys::index_entry(sp, def, ix, new);
        if before != after {
            if let Some((k, _)) = before {
                tx.delete(Bytes::from(k)).await?;
            }
            changed.push(ix);
        }
    }
    if pk_same {
        tx.put(key, row::encode(def, sp, new)?).await?;
    } else {
        tx.delete(key).await?;
        if !tx
            .insert(Bytes::from(nk), row::encode(def, sp, new)?, true)
            .await?
        {
            return Err(duplicate(def, &def.pk, new, &def.pk_name));
        }
    }
    for ix in changed {
        put_index_entry(sp, def, tx, ix, new).await?;
    }
    // The next generation an online rewrite builds (SE1665): the old
    // copy goes, the new one comes.
    if let Some(g) = &sp.layout.next {
        Box::pin(g.removed(tx, def, old)).await?;
        Box::pin(g.written(tx, def, new)).await?;
    }
    Ok(())
}

/// How a statement locks the rows it reads.
#[derive(Debug, Clone, Copy)]
struct Locking {
    mode: LockMode,
    wait: Wait,
}

impl Locking {
    /// DML's: exclusive, waiting.
    const WRITE: Self = Self {
        mode: LockMode::Exclusive,
        wait: Wait::Block,
    };
}

impl From<RowLock> for Locking {
    fn from(l: RowLock) -> Self {
        Self {
            mode: if l.exclusive {
                LockMode::Exclusive
            } else {
                LockMode::Shared
            },
            wait: l.wait,
        }
    }
}

/// Where a statement's rows are, once its constants are key values.
enum Found {
    /// No row can match.
    Nothing,
    /// One row key.
    Point(Vec<u8>),
    /// Several row keys, in the order they are read.
    Points(Vec<Vec<u8>>),
    /// The entries `[lo, hi)` of secondary index `ix`.
    Index { ix: usize, lo: Vec<u8>, hi: Vec<u8> },
    /// The rows `[lo, hi)`; `all`: the whole table, read without a key.
    Rows { lo: Vec<u8>, hi: Vec<u8>, all: bool },
}

/// Whether a top-level `AND` term of `filter` is `column = constant`
/// with a constant no value of an integer, `DECIMAL` or `DATE` column is
/// equal to (`tiny = 1.5`, `price = 1.005` for a `DECIMAL(5,2)`, `day =
/// '2024-02-29 13:14:15'`).
fn impossible(def: &TableDef, filter: Option<&CExpr>, a: &Args<'_>) -> Result<bool> {
    let Some(f) = filter else {
        return Ok(false);
    };
    Ok(match f {
        CExpr::And(l, r) => impossible(def, Some(l), a)? || impossible(def, Some(r), a)?,
        CExpr::Cmp(expr::Cmp::Eq, l, r, _) => {
            let (col, c) = match (&**l, &**r) {
                (CExpr::Col(i), c @ (CExpr::Lit(_) | CExpr::Param(_)))
                | (c @ (CExpr::Lit(_) | CExpr::Param(_)), CExpr::Col(i)) => (&def.columns[*i], c),
                _ => return Ok(false),
            };
            if !matches!(
                col.ty,
                ColType::Int { .. } | ColType::Decimal { .. } | ColType::Date
            ) {
                return Ok(false);
            }
            let v = expr::eval(c, &[], a)?;
            !v.is_null() && key_const(&v, col, &a.env) == KeyConst::NoRow
        }
        _ => false,
    })
}

/// Resolves the plan's access path with this execution's constants, and
/// gives the filter that goes with it.
#[allow(clippy::too_many_lines)] // one arm per access path
fn locate<'p>(sp: &Space, plan: &'p Plan, a: &Args<'_>) -> Result<(Found, Option<&'p CExpr>)> {
    let def = &*plan.table;
    let p = sp.rows();
    let whole = |p: Vec<u8>| {
        let hi = keys::prefix_end(&p);
        Found::Rows {
            lo: p,
            hi,
            all: true,
        }
    };
    let part_failed = || SprigError::internal("engine: a key value of the wrong type");
    Ok(match &plan.access {
        Access::Point(vals) => {
            // The key grows in the prefix's own buffer: a point read
            // allocates once here.
            let prefix = p.len();
            let mut k = p;
            for ((e, &ci), kc) in vals.iter().zip(&def.pk).zip(def.pk_key(sp.first_format)) {
                let v = expr::eval(e, &[], a)?;
                // The hidden row number (a write through a join finds a
                // table's rows by it): the value read, as it is.
                let kv = match def.columns.get(ci) {
                    Some(col) => key_const(&v, col, &a.env),
                    None => match v {
                        Datum::UInt(_) => KeyConst::Exact(v.clone()),
                        _ => KeyConst::NoRow,
                    },
                };
                match kv {
                    KeyConst::Exact(d) => {
                        if !keys::put_part(&mut k, &d, kc) {
                            return Err(part_failed());
                        }
                    }
                    KeyConst::NoRow => return Ok((Found::Nothing, None)),
                    KeyConst::Scan => {
                        k.truncate(prefix);
                        return Ok((whole(k), plan.unkeyed.as_ref()));
                    }
                }
            }
            (Found::Point(k), plan.filter.as_ref())
        }
        Access::PkPrefix(vals) => {
            let mut k = p.clone();
            for ((e, &ci), kc) in vals.iter().zip(&def.pk).zip(def.pk_key(sp.first_format)) {
                let v = expr::eval(e, &[], a)?;
                match key_const(&v, &def.columns[ci], &a.env) {
                    KeyConst::Exact(d) => {
                        if !keys::put_part(&mut k, &d, kc) {
                            return Err(part_failed());
                        }
                    }
                    KeyConst::NoRow => return Ok((Found::Nothing, None)),
                    KeyConst::Scan => return Ok((whole(p), plan.filter.as_ref())),
                }
            }
            let hi = keys::prefix_end(&k);
            (
                Found::Rows {
                    lo: k,
                    hi,
                    all: false,
                },
                plan.filter.as_ref(),
            )
        }
        Access::PkIn(list) => {
            let c = &def.columns[def.pk[0]];
            let kc = &def.pk_key(sp.first_format)[0];
            let mut ks = Vec::with_capacity(list.len());
            for e in list {
                let v = expr::eval(e, &[], a)?;
                match key_const(&v, c, &a.env) {
                    KeyConst::Exact(d) => {
                        let mut k = p.clone();
                        if !keys::put_part(&mut k, &d, kc) {
                            return Err(part_failed());
                        }
                        ks.push(k);
                    }
                    // No row has it (NULL, a fraction for an integer).
                    KeyConst::NoRow => {}
                    KeyConst::Scan => return Ok((whole(p), plan.filter.as_ref())),
                }
            }
            ks.sort_unstable();
            ks.dedup();
            if plan.reverse {
                ks.reverse();
            }
            (Found::Points(ks), plan.filter.as_ref())
        }
        Access::IndexEq { ix, val } => {
            let x = &def.indexes[*ix];
            crate::autoindex::usage::note_read(sp.tenant, def.object.0, &x.name);
            let v = expr::eval(val, &[], a)?;
            match key_const(&v, &def.columns[x.cols[0]], &a.env) {
                // A value most rows hold: the table is read instead of the
                // index (the filter holds the equality).
                KeyConst::Exact(d)
                    if super::stats::scan_cheaper(sp.tenant, sp.object, def, x.cols[0], &d) =>
                {
                    (whole(p), plan.filter.as_ref())
                }
                KeyConst::Exact(d) => {
                    let mut lo = sp.index(def, *ix);
                    if !keys::put_index_parts(&mut lo, sp, def, *ix, &[&d]) {
                        return Err(part_failed());
                    }
                    let hi = keys::prefix_end(&lo);
                    (Found::Index { ix: *ix, lo, hi }, plan.filter.as_ref())
                }
                KeyConst::NoRow => (Found::Nothing, None),
                KeyConst::Scan => (whole(p), plan.filter.as_ref()),
            }
        }
        Access::PkRange { lo: l, hi: h } => {
            let c = &def.columns[def.pk[0]];
            let kc = &def.pk_key(sp.first_format)[0];
            // The key of a bound; `None` when the bound can't be a key
            // (the filter alone decides then). A NULL bound matches no row.
            let bound = |e: &CExpr| -> Result<Option<Option<Vec<u8>>>> {
                let v = expr::eval(e, &[], a)?;
                if v.is_null() {
                    return Ok(None);
                }
                Ok(Some(match key_const(&v, c, &a.env) {
                    KeyConst::Exact(d) => {
                        let mut k = p.clone();
                        if !keys::put_part(&mut k, &d, kc) {
                            return Err(part_failed());
                        }
                        Some(k)
                    }
                    KeyConst::NoRow | KeyConst::Scan => None,
                }))
            };
            let lower = match l {
                Some((e, incl)) => match bound(e)? {
                    Some(k) => k.map(|k| (k, *incl)),
                    None => return Ok((Found::Nothing, None)),
                },
                None => None,
            };
            let upper = match h {
                Some((e, incl)) => match bound(e)? {
                    Some(k) => k.map(|k| (k, *incl)),
                    None => return Ok((Found::Nothing, None)),
                },
                None => None,
            };
            // A descending key holds larger values first; a prefix key
            // holds every value that shares the prefix, so its bounds
            // stay inclusive (the filter is exact).
            let (lower, upper) = if kc.desc {
                (upper, lower)
            } else {
                (lower, upper)
            };
            let exact = kc.prefix.is_none();
            let lo = match lower {
                Some((k, incl)) if incl || !exact => k,
                Some((k, _)) => keys::prefix_end(&k),
                None => p.clone(),
            };
            let hi = match upper {
                Some((k, incl)) if incl || !exact => keys::prefix_end(&k),
                Some((k, _)) => k,
                None => keys::prefix_end(&p),
            };
            if lo >= hi {
                (Found::Nothing, None)
            } else {
                (Found::Rows { lo, hi, all: false }, plan.filter.as_ref())
            }
        }
        Access::Full => {
            // MySQL sees that no row can be equal to a constant outside
            // an integer or DECIMAL column's values, and reads nothing
            // (MariaDB scans; the answer is the same, the status isn't).
            if a.env.mysql && impossible(def, plan.filter.as_ref(), a)? {
                (Found::Nothing, None)
            } else {
                (whole(p), plan.filter.as_ref())
            }
        }
    })
}

/// One candidate row of a current read: locked, read again, and its
/// `WHERE` (and, for a row found through an index, the index condition)
/// checked on the locked version. `true`: `row` holds a row to use.
/// A row another transaction holds is waited for, skipped (`SKIP
/// LOCKED`) or an error (`NOWAIT`, `WAIT n`), as `lk` says.
#[allow(clippy::too_many_arguments)]
async fn lock_candidate(
    sp: &Space,
    tx: &mut Tx,
    plan: &Plan,
    filter: Option<&CExpr>,
    a: &Args<'_>,
    lk: Locking,
    key: &Bytes,
    entry: Option<(usize, &[u8])>,
    row: &mut Vec<Datum>,
) -> Result<bool> {
    let def = &*plan.table;
    let Some(now) = tx.lock_read(key, lk.mode, lk.wait).await? else {
        return Ok(false);
    };
    let Some(raw) = now else {
        // Gone since it was found.
        tx.unlock_unmatched(key);
        return Ok(false);
    };
    row::decode_into(def, sp, key, &raw, row)?;
    let mut keep = entry
        .is_none_or(|(ix, ik)| keys::index_entry(sp, def, ix, row).is_some_and(|(k, _)| k == ik));
    if keep && let Some(fl) = filter {
        keep = row::truth(&expr::eval(fl, row, a)?) == Some(true);
    }
    if !keep {
        // READ COMMITTED keeps no lock on a row its `WHERE` refused, except
        // where the servers keep it (both were probed):
        // - a locking `SELECT` by the whole primary key, on both;
        // - a row reached through a secondary index: on MariaDB always, on
        //   MySQL for a locking `SELECT` by a whole unique key.
        let select = matches!(plan.op, Op::Select { .. });
        let kept = match entry {
            None => select && matches!(plan.access, Access::Point(_)),
            Some((ix, _)) => {
                let x = &def.indexes[ix];
                !tx.mysql() || (select && x.unique && x.cols.len() == 1)
            }
        };
        if !kept {
            tx.unlock_unmatched(key);
        }
        return Ok(false);
    }
    Ok(true)
}

/// What an `UPDATE` writes into each row it matched.
struct RowWrite<'p> {
    sets: &'p [(usize, CExpr)],
    /// The embedded-column runner's write (`crate::exec::embed_ddl::write`).
    embed_write: bool,
    /// The foreign keys to keep, unless `foreign_key_checks` is off.
    fks: Option<&'p super::fk::Graph>,
}

/// The `SET` sources' types against their columns, once per statement.
fn check_sources(
    plan: &Plan,
    a: &Args<'_>,
    sets: &[(usize, CExpr)],
    conds: &mut Vec<Condition>,
) -> Result<()> {
    let def = &*plan.table;
    let mut cx = store_cx(plan, a.env, conds);
    for (ci, e) in sets {
        let c = &def.columns[*ci];
        assign::check_source(&mut cx, c, source_type(def, e).as_deref())?;
    }
    Ok(())
}

/// Whether an `UPDATE` may write its rows a batch at a time, as it reads
/// them ([`Current`]): no column it can change is part of the primary key
/// or of the secondary index it reads through, so no row it writes moves
/// into the stretch it has still to read (SE1110). The columns it can
/// change: those it sets, generated columns, and `ON UPDATE
/// CURRENT_TIMESTAMP` ones.
pub(super) fn update_streams(plan: &Plan, sets: &[(usize, CExpr)]) -> bool {
    let def = &*plan.table;
    let index_cols: &[usize] = match &plan.access {
        Access::IndexEq { ix, .. } => &def.indexes[*ix].cols,
        _ => &[],
    };
    let in_key = |ci: usize| def.pk.contains(&ci) || index_cols.contains(&ci);
    !(sets.iter().any(|(ci, _)| in_key(*ci))
        || def.generated_cols.iter().any(|&ci| in_key(ci))
        || def
            .columns
            .iter()
            .enumerate()
            .any(|(ci, c)| c.on_update_now && in_key(ci)))
}

/// What a row found by a current read holds while its statement keeps it:
/// its key, its values and their bytes (an estimate, for the governor).
fn row_bytes(key: &Bytes, row: &[Datum]) -> u64 {
    let heap: usize = row
        .iter()
        .map(|d| match d {
            Datum::Str(b) | Datum::Bytes(b) | Datum::Json(b) => b.len() + 32,
            _ => 0,
        })
        .sum();
    (key.len() + 64 + std::mem::size_of_val(row) + heap) as u64
}

/// Every row of a current read ([`Current`]), for a statement that must
/// lock them all before it writes the first: what they hold is charged to
/// the node's memory governor as they come (the query class: caches give
/// room for it), and the guard gives it back when dropped. Without room,
/// the statement is refused with 39003 (retryable), its locks kept as
/// after any failed statement (SE1111).
#[allow(clippy::too_many_arguments)]
async fn gather(
    cur: &mut Current<'_>,
    sp: &Space,
    tx: &mut Tx,
    plan: &Plan,
    a: &Args<'_>,
    o: &mut Outcome,
    lk: Locking,
    dml: bool,
) -> Result<(Vec<(Bytes, Vec<Datum>)>, Option<super::memgov::Charge>)> {
    let mut out = Vec::new();
    let mut held: Option<super::memgov::Charge> = None;
    let mut bytes = 0u64;
    while let Some(batch) = cur.next(sp, tx, plan, a, o, lk, dml).await? {
        bytes += batch.iter().map(|(k, r)| row_bytes(k, r)).sum::<u64>();
        if bytes >= GATHER_CHARGE_STEP || held.is_some() {
            let more = bytes.saturating_sub(held.as_ref().map_or(0, super::memgov::Charge::bytes));
            if more > 0 {
                let step = more.div_ceil(GATHER_CHARGE_STEP) * GATHER_CHARGE_STEP;
                match held.as_mut() {
                    Some(h) => {
                        if !h.grow(step) {
                            return Err(gather_refused(out.len() + batch.len()));
                        }
                    }
                    None => match super::memgov::Charge::with_room(step) {
                        Some(h) => held = Some(h),
                        None => return Err(gather_refused(out.len() + batch.len())),
                    },
                }
            }
        }
        out.extend(batch);
    }
    Ok((out, held))
}

/// The step in which [`gather`] charges what it holds: a statement over a
/// few thousand rows charges nothing.
const GATHER_CHARGE_STEP: u64 = 4 << 20;

fn gather_refused(rows: usize) -> SprigError {
    SprigError::new(
        sprig_common::SprigCode::MemoryLimit,
        format!(
            "the node is short of memory for the {rows} rows this statement must lock before it \
             writes them: it was rolled back; retry it, or change fewer rows at a time"
        ),
    )
}

/// A one-table `SELECT`'s answer as it is built: the rows (the output
/// columns' values), charged to the node's memory governor once they hold
/// [`GATHER_CHARGE_STEP`], then each time they hold that much more (the
/// query class, as a planner answer's rows; the caches give room for it
/// first), the charge kept with the answer until it is sent
/// ([`Outcome::held`]). Without room the statement is refused with 39003
/// (retryable), rolled back, its locks kept as after any failed statement
/// (SE1235). A locking `SELECT` fills it from a [`Current`]
/// read, a batch at a time, so it never holds more than the answer and one
/// store batch of rows.
#[derive(Default)]
struct Answer {
    rows: Vec<Vec<Datum>>,
    bytes: u64,
    held: Option<super::memgov::Charge>,
}

impl Answer {
    /// Adds `row`, charging what the answer holds.
    fn push(&mut self, row: Vec<Datum>) -> Result<()> {
        self.bytes += answer_row_bytes(&row);
        self.rows.push(row);
        let have = self.held.as_ref().map_or(0, super::memgov::Charge::bytes);
        if self.bytes >= have + GATHER_CHARGE_STEP {
            let ok = match self.held.as_mut() {
                Some(h) => h.grow(self.bytes - have),
                None => super::memgov::Charge::with_room(self.bytes)
                    .map(|h| self.held = Some(h))
                    .is_some(),
            };
            if !ok {
                let rows = self.rows.len();
                self.rows = Vec::new();
                return Err(SprigError::new(
                    sprig_common::SprigCode::MemoryLimit,
                    format!(
                        "the node is short of memory for the {rows} rows this statement found: it \
                         was rolled back; retry it, or read fewer rows at a time"
                    ),
                ));
            }
        }
        Ok(())
    }
}

/// What a row of an answer holds in memory, roughly: the vector, each
/// value and the bytes of its strings (for the governor; as a planner
/// answer's row is counted, SE1111).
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

/// Where a current read ([`Current`]) stands.
enum Cursor {
    Done,
    /// One row key, not read yet.
    Point(Vec<u8>),
    /// Row keys still to read, in order.
    Points(std::vec::IntoIter<Vec<u8>>),
    /// The entries of secondary index `ix` from `from` to `hi`.
    Index {
        ix: usize,
        from: Vec<u8>,
        hi: Vec<u8>,
    },
    /// The rows `[lo, hi)` still to read.
    Rows {
        lo: Vec<u8>,
        hi: Vec<u8>,
    },
}

/// A current read taken a batch at a time: each [`Current::next`] locks and
/// reads the rows of at most one store batch ([`SCAN_BATCH`] entries) and
/// returns those whose `WHERE` holds on their locked version, in key order,
/// with their keys. An `UPDATE` or `DELETE` writes each batch before it
/// reads the next, so a statement over a million rows never holds them all
/// (SE1110); a locking `SELECT` keeps only each batch's answer columns,
/// charged ([`Answer`], SE1235).
///
/// Every row the access path reaches is locked and read as it is now:
/// - a primary key: one locking read (a missing row's place is locked
///   against inserts at REPEATABLE READ);
/// - a primary-key range or the whole table: a locking scan, which at
///   REPEATABLE READ and SERIALIZABLE also keeps other transactions from
///   inserting into the stretch it read;
/// - a secondary index: its entries by a locking scan, then each row.
///
/// [`Current::next`]'s `dml`: an `UPDATE` (its primary-key scan may skip a
/// locked row that doesn't match, at READ COMMITTED where the servers do; a
/// `DELETE` and a locking `SELECT` wait for the row on both servers).
struct Current<'p> {
    cursor: Cursor,
    filter: Option<&'p CExpr>,
    /// Rows still wanted (the `LIMIT`).
    left: u64,
    row: Vec<Datum>,
    pace: Pace,
}

impl<'p> Current<'p> {
    /// Resolves the plan's access path with this execution's constants.
    fn new(sp: &Space, plan: &'p Plan, a: &Args<'_>, o: &mut Outcome, max: u64) -> Result<Self> {
        let def = &*plan.table;
        let (cursor, filter) = if max == 0 {
            (Cursor::Done, None)
        } else {
            let (found, filter) = locate(sp, plan, a)?;
            let cursor = match found {
                Found::Nothing => Cursor::Done,
                Found::Point(k) => Cursor::Point(k),
                Found::Points(ks) => Cursor::Points(ks.into_iter()),
                Found::Index { ix, lo, hi } => {
                    // The index's entries are locked in ascending order
                    // only: a descending answer would come out in the
                    // wrong order.
                    if plan.reverse {
                        return Err(super::not_on_engine(
                            "a locking read in descending key order through a secondary index",
                        ));
                    }
                    Cursor::Index { ix, from: lo, hi }
                }
                Found::Rows { lo, hi, all } => {
                    // MySQL doesn't report a scan in primary-key order for
                    // an `ORDER BY` as one that used no index.
                    if all && !(plan.ordered && a.env.mysql) {
                        o.no_index = true;
                    }
                    Cursor::Rows { lo, hi }
                }
            };
            (cursor, filter)
        };
        Ok(Self {
            cursor,
            filter,
            left: max,
            row: Vec::with_capacity(def.columns.len()),
            pace: Pace::default(),
        })
    }

    /// The next batch of rows (possibly none, with more to come); `None`
    /// once the read is over.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn next(
        &mut self,
        sp: &Space,
        tx: &mut Tx,
        plan: &Plan,
        a: &Args<'_>,
        o: &mut Outcome,
        lk: Locking,
        dml: bool,
    ) -> Result<Option<Vec<(Bytes, Vec<Datum>)>>> {
        let def = &*plan.table;
        if self.left == 0 {
            self.cursor = Cursor::Done;
        }
        let Self {
            cursor,
            filter,
            left,
            row,
            pace,
        } = self;
        let filter = *filter;
        let mut out = Vec::new();
        match std::mem::replace(cursor, Cursor::Done) {
            Cursor::Done => return Ok(None),
            Cursor::Point(k) => {
                o.examined += 1;
                let k = Bytes::from(k);
                if lock_candidate(sp, tx, plan, filter, a, lk, &k, None, row).await? {
                    out.push((k, std::mem::take(row)));
                }
            }
            Cursor::Points(mut ks) => {
                for k in ks.by_ref().take(SCAN_BATCH) {
                    o.examined += 1;
                    let k = Bytes::from(k);
                    if lock_candidate(sp, tx, plan, filter, a, lk, &k, None, row).await? {
                        out.push((k, row.clone()));
                        if out.len() as u64 >= *left {
                            break;
                        }
                    }
                    pace.add(1).await;
                }
                if !ks.as_slice().is_empty() && (out.len() as u64) < *left {
                    *cursor = Cursor::Points(ks);
                }
            }
            Cursor::Index { ix, from, hi } => {
                let rowp = sp.rows();
                let batch = tx
                    .scan_lock_entries(&from, &hi, SCAN_BATCH, lk.mode, lk.wait)
                    .await?;
                let more = batch.len() == SCAN_BATCH;
                for (ik, iv) in &batch {
                    let Some(tail) = keys::entry_target(sp, def, ik, iv) else {
                        return Err(SprigError::internal(
                            "engine: an index entry doesn't decode",
                        ));
                    };
                    let mut rk = rowp.clone();
                    rk.extend_from_slice(tail);
                    let rk = Bytes::from(rk);
                    o.examined += 1;
                    let entry = Some((ix, &ik[..]));
                    if lock_candidate(sp, tx, plan, filter, a, lk, &rk, entry, row).await? {
                        out.push((rk, row.clone()));
                        if out.len() as u64 >= *left {
                            *left = 0;
                            return Ok(Some(out));
                        }
                    }
                }
                pace.add(batch.len()).await;
                match batch.last() {
                    Some((k, _)) if more => {
                        *cursor = Cursor::Index {
                            ix,
                            from: keys::prefix_end(k),
                            hi,
                        };
                    }
                    _ => {}
                }
            }
            Cursor::Rows { mut lo, mut hi } => {
                let rev = plan.reverse;
                let want = usize::try_from(*left).unwrap_or(usize::MAX).min(SCAN_BATCH);
                // The `WHERE`, on each row as the scan holds it; its first
                // error ends the statement.
                let mut failed: Option<SprigError> = None;
                let mut seen = 0u64;
                let batch = {
                    let keep = |key: &[u8], raw: &[u8]| -> bool {
                        seen += 1;
                        if failed.is_some() {
                            return false;
                        }
                        let raw = Bytes::copy_from_slice(raw);
                        let kept = row::decode_into(def, sp, key, &raw, row).and_then(|()| {
                            Ok(match filter {
                                Some(fl) => row::truth(&expr::eval(fl, row, a)?) == Some(true),
                                None => true,
                            })
                        });
                        match kept {
                            Ok(k) => k,
                            Err(e) => {
                                failed = Some(e);
                                false
                            }
                        }
                    };
                    tx.scan_lock_where(&lo, &hi, rev, want, lk.mode, lk.wait, dml, keep)
                        .await?
                };
                o.examined += seen;
                if let Some(e) = failed {
                    return Err(e);
                }
                let more = batch.len() == want;
                for (k, raw) in &batch {
                    out.push((k.clone(), row::decode(def, sp, k, raw)?));
                }
                if out.len() as u64 >= *left {
                    *left = 0;
                    return Ok(Some(out));
                }
                pace.add(usize::try_from(seen).unwrap_or(usize::MAX)).await;
                match batch.last() {
                    Some((k, _)) if more => {
                        if rev {
                            hi = k.to_vec();
                        } else {
                            lo = keys::prefix_end(k);
                        }
                        *cursor = Cursor::Rows { lo, hi };
                    }
                    _ => {}
                }
            }
        }
        *left = left.saturating_sub(out.len() as u64);
        Ok(Some(out))
    }
}

/// Calls `f(key, row)` for each row the plan's access path and filter
/// select (plain reads at the read view), in key order, until `f`
/// answers `false`.
#[allow(clippy::too_many_lines)] // one arm per access path
async fn visit(
    sp: &Space,
    tx: &mut Tx,
    plan: &Plan,
    a: &Args<'_>,
    o: &mut Outcome,
    f: &mut (dyn FnMut(Bytes, &[Datum]) -> Result<bool> + Send),
) -> Result<()> {
    let mut pace = Pace::default();
    let def = &*plan.table;
    let (found, filter) = locate(sp, plan, a)?;
    // Rows that passed the filter (a split range's batches are sized by
    // the rate rows pass, SE2242).
    let kept = AtomicU64::new(0);
    let mut pass = |key: Bytes, raw: &Bytes| -> Result<bool> {
        let row = row::decode(def, sp, &key, raw)?;
        if let Some(fl) = filter
            && row::truth(&expr::eval(fl, &row, a)?) != Some(true)
        {
            return Ok(true);
        }
        kept.fetch_add(1, Ordering::Relaxed);
        f(key, &row)
    };
    match found {
        Found::Nothing => {}
        Found::Point(key) => {
            o.examined += 1;
            if let Some(raw) = tx.get(&key)? {
                pass(Bytes::from(key), &raw)?;
            }
        }
        Found::Points(ks) => {
            for key in ks {
                o.examined += 1;
                if let Some(raw) = tx.get(&key)?
                    && !pass(Bytes::from(key), &raw)?
                {
                    return Ok(());
                }
                pace.add(1).await;
            }
        }
        Found::Index { ix: _, lo, hi } => {
            let rowp = sp.rows();
            let mut from = lo;
            let mut hi = hi;
            // Entries of one value are in primary-key order: `ORDER BY pk
            // DESC` reads them backwards.
            let rev = plan.reverse;
            loop {
                let batch = tx.scan(&from, &hi, rev, SCAN_BATCH)?;
                let full = batch.len() == SCAN_BATCH;
                for (ik, iv) in &batch {
                    let Some(tail) = keys::entry_target(sp, def, ik, iv) else {
                        return Err(SprigError::internal(
                            "engine: an index entry doesn't decode",
                        ));
                    };
                    let mut rk = rowp.clone();
                    rk.extend_from_slice(tail);
                    o.examined += 1;
                    if let Some(raw) = tx.get(&rk)?
                        && !pass(Bytes::from(rk), &raw)?
                    {
                        return Ok(());
                    }
                }
                pace.add(batch.len()).await;
                match batch.last() {
                    Some((k, _)) if full && rev => hi = k.to_vec(),
                    Some((k, _)) if full => from = keys::prefix_end(k),
                    _ => break,
                }
            }
        }
        Found::Rows {
            mut lo,
            mut hi,
            all,
        } => {
            // MySQL doesn't report a scan in primary-key order for an
            // `ORDER BY` as one that used no index.
            if all && !(plan.ordered && a.env.mysql) {
                o.no_index = true;
            }
            let rev = plan.reverse;
            // The filter goes with the pages read on shards led elsewhere
            // (SE2240); every row is filtered here again by `pass`. Boxed:
            // the statement's future stays as small as it was. Without one,
            // such a range's batches are still cut (an empty filter sends
            // none): each shard read elsewhere reads about the rows the
            // batch keeps, not a whole batch of its own (SE2242).
            let remote = tx.reads_remotely(&lo, &hi);
            let pushed = match filter {
                Some(fl) if remote && super::pushdown::on() => {
                    super::pushdown::encode(fl, def, sp, a).map(Box::new)
                }
                _ => None,
            };
            if pushed.is_some() {
                super::pushdown::note_sent();
            }
            let pushed = pushed.or_else(|| remote.then(Box::default));
            // A `SELECT` with a `LIMIT` over such a range needs `need` rows
            // that pass: each part is asked for about its share of them
            // ([`part_want`]), since a batch holds about `parts` times its
            // limit; a page of `LIMIT 1000` over four shards then doesn't
            // read a second whole batch on every leader for its last few
            // rows (SE2242).
            let need = match (&plan.op, plan.limit) {
                (Op::Select { .. }, Some(l)) if pushed.is_some() => {
                    Some(l.saturating_add(plan.offset))
                }
                _ => None,
            };
            let parts = if need.is_some() {
                u64::try_from(tx.placed_parts(&lo, &hi)).unwrap_or(1)
            } else {
                1
            };
            let kept_before = kept.load(Ordering::Relaxed);
            // Rows of this range read: the batches' and those the leaders
            // left out.
            let mut read = 0u64;
            let mut want = 0;
            loop {
                want = match need {
                    Some(n) => {
                        let k = kept.load(Ordering::Relaxed).saturating_sub(kept_before);
                        part_want(n.saturating_sub(k), parts, read, k, want)
                    }
                    None => SCAN_BATCH,
                };
                let batch = match &pushed {
                    Some(f) => {
                        // Rows the leaders read and left out were examined.
                        let (batch, left_out) = tx.scan_pushed(&lo, &hi, rev, want, f)?;
                        o.examined += left_out;
                        read = read.saturating_add(left_out);
                        batch
                    }
                    None => tx.scan(&lo, &hi, rev, want)?,
                };
                read = read.saturating_add(batch.len() as u64);
                // A batch of a range read partly elsewhere may hold more (one
                // cut where a shard reached the batch, SE2240).
                let full = batch.len() >= want;
                for (k, raw) in &batch {
                    o.examined += 1;
                    if !pass(k.clone(), raw)? {
                        return Ok(());
                    }
                }
                pace.add(batch.len()).await;
                match batch.last() {
                    Some((k, _)) if full => {
                        if rev {
                            hi = k.to_vec();
                        } else {
                            lo = keys::prefix_end(k);
                        }
                    }
                    _ => break,
                }
            }
        }
    }
    Ok(())
}

/// The rows each part of a range read partly on shards led elsewhere is
/// asked for in the next batch of a `SELECT` with a `LIMIT` (SE2242):
/// `need` more rows that pass the filter, over the range's `parts` (a batch
/// holds about `parts` times its limit), at the rate rows passed so far:
/// `kept` of the `read` rows of the range's batches, the leaders' left-out
/// ones included. The rate is pooled over the parts: a batch reads about
/// as many rows of each part (every part is read up to one cut), so the
/// rows it keeps follow the pooled rate even when one part passes none.
/// Each part's share has a margin for the rows past the cut, about one
/// standard deviation of where a part's last row falls (`isqrt(share)`),
/// three after the first batch, whose shortfall then costs a third round
/// trip. Until a row has passed, a batch after the first doubles (`last`
/// is the previous batch's). Always 8 to [`SCAN_BATCH`].
fn part_want(need: u64, parts: u64, read: u64, kept: u64, last: usize) -> usize {
    let (rows, margin) = match (read, kept) {
        (0, _) => (need, 1),
        (_, 0) => return last.saturating_mul(2).clamp(8, SCAN_BATCH),
        (r, k) => (need.saturating_mul(r).div_ceil(k), 3),
    };
    let share = usize::try_from(rows.div_ceil(parts.max(1))).unwrap_or(SCAN_BATCH);
    share
        .saturating_add(margin * share.isqrt())
        .saturating_add(2)
        .clamp(8, SCAN_BATCH)
}

/// What a NULL in a NOT NULL column stores where the servers accept it
/// with a warning (1048): the type's own default, except that MySQL leaves
/// an `ENUM` empty (its error value) where MariaDB takes the first member.
fn null_default(c: &Column, mysql: bool) -> Datum {
    if mysql && matches!(c.ty, ColType::Enum { .. }) {
        return Datum::Enum(0);
    }
    c.implicit_default()
}

#[cfg(test)]
mod tests;
