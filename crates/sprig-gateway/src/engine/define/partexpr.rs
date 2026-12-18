//! A partitioning expression (`RANGE`, `LIST`, `[LINEAR] HASH`) as the
//! servers judge it (SE2531; black-box, mysql:8.4 and mariadb:11.8 answer
//! alike except where noted). They read only arithmetic there: a
//! comparison, `IS`, `IN`, `BETWEEN`, `LIKE`, a leading `NOT`, `AND`,
//! `OR`, `XOR`, `||`, `&&` is their syntax error at that word. Then, in
//! this order:
//!
//! ```text
//! 1064  a function that may give another value for the same row (RAND,
//!       NOW, UUID, USER, ...) or a variable: "Constant, random or
//!       timezone-dependent expressions in (sub)partitioning function are
//!       not allowed near '..'", MySQL quoting from the expression's start,
//!       MariaDB from its closing parenthesis
//! 1564  an operator but + - * DIV MOD (%) and unary - +, or a function
//!       not in ALLOWED: "This partition function is not allowed"
//! 1054  a column the table hasn't; 1659 a bare column not an integer
//!       (partition::check)
//! 1486  no column read; a date or time function of anything but a
//!       column of its types (a TIMESTAMP is time-zone dependent),
//!       EXTRACT(WEEK ..), UNIX_TIMESTAMP of anything but a TIMESTAMP
//! 1491  a value that isn't an integer: a decimal or float literal or
//!       column, a string (MariaDB: x'..' too), NULL in arithmetic;
//!       DIV gives an integer, CEILING and FLOOR of a decimal too
//! ```
//!
//! Known differences: a function the server doesn't know is its 1064
//! (here 1564); MySQL's 1564 for `TRUE` (read as `1` here, as MariaDB
//! takes it); `+ INTERVAL ..` is 1564 there, a syntax error here.

use super::expr::E;
use super::lex::T;
use super::{Def, Fail, P, err};

/// The functions a partitioning expression may call.
const ALLOWED: [&str; 23] = [
    "abs",
    "ceiling",
    "floor",
    "mod",
    "datediff",
    "day",
    "dayofmonth",
    "dayofweek",
    "dayofyear",
    "extract",
    "hour",
    "microsecond",
    "minute",
    "month",
    "quarter",
    "second",
    "time_to_sec",
    "to_days",
    "to_seconds",
    "unix_timestamp",
    "weekday",
    "year",
    "yearweek",
];

/// Functions whose value isn't the row's alone (1064), as printed.
const RANDOM: [&str; 18] = [
    "rand",
    "sleep",
    "current_timestamp",
    "sysdate",
    "curdate",
    "curtime",
    "utc_timestamp",
    "utc_date",
    "utc_time",
    "uuid",
    "uuid_short",
    "user",
    "current_user",
    "database",
    "connection_id",
    "last_insert_id",
    "row_count",
    "found_rows",
];

/// Of a date: their argument must be a `DATE` or `DATETIME` column.
const DATE_PARTS: [&str; 11] = [
    "day",
    "dayofmonth",
    "dayofweek",
    "dayofyear",
    "month",
    "quarter",
    "to_days",
    "to_seconds",
    "weekday",
    "year",
    "yearweek",
];

/// Reads `( expr )` of `PARTITION BY RANGE | LIST | HASH` from a
/// statement, as the servers read it.
///
/// # Errors
/// 1064 (syntax, or "Constant, random ...").
pub(crate) fn read(p: &mut P<'_>, cs: &str) -> Result<E, Fail> {
    p.want_op("(")?;
    let at = p.i;
    if p.is("NOT") {
        return Err(Fail::Syntax(at));
    }
    // A variable: the reader's syntax error, the servers' "random".
    let close = closing(p, at);
    if p.t[at..close].iter().any(|t| matches!(t.t, T::Var(_))) {
        return Err(random(p, at, close));
    }
    let e = p.arith_expr(cs)?;
    let close = p.i;
    p.want_op(")")?;
    if reads_random(&e) {
        return Err(random(p, at, close));
    }
    Ok(e)
}

/// The index of the `)` closing the parenthesis opened before `at` (the
/// end when none does).
fn closing(p: &P<'_>, at: usize) -> usize {
    let mut depth = 1usize;
    for (k, t) in p.t.iter().enumerate().skip(at) {
        match &t.t {
            T::Op("(") => depth += 1,
            T::Op(")") => {
                depth -= 1;
                if depth == 0 {
                    return k;
                }
            }
            _ => {}
        }
    }
    p.t.len()
}

fn random(p: &P<'_>, at: usize, close: usize) -> Fail {
    let from = if p.mysql { at } else { close };
    err(
        1064,
        "42000",
        format!(
            "Constant, random or timezone-dependent expressions in (sub)partitioning function \
             are not allowed near '{}' at line 1",
            super::partition::near(p, from)
        ),
    )
}

fn reads_random(e: &E) -> bool {
    match e {
        E::Func(n, a) => {
            RANDOM.contains(&n.as_str())
                || (n == "unix_timestamp" && a.is_empty())
                || a.iter().any(reads_random)
        }
        E::Unary(_, x) | E::Not(x) | E::Bang(x) | E::Cast(x, _) | E::Collate(x, _) => {
            reads_random(x)
        }
        E::Bin2(_, a, b) => reads_random(a) || reads_random(b),
        _ => false,
    }
}

/// 1564: an operator or function the servers don't take there.
///
/// # Errors
/// 1564.
pub(crate) fn allowed(e: &E) -> Result<(), Fail> {
    let ok = match e {
        E::Col(_) | E::Num(_) | E::Str(..) | E::Hex(_) | E::HexNum(_) | E::Bin(_) | E::Null => true,
        E::Unary(o, x) => *o != "~" && allowed(x).is_ok(),
        E::Bin2(o, a, b) => {
            matches!(*o, "+" | "-" | "*" | "DIV" | "MOD")
                && allowed(a).is_ok()
                && allowed(b).is_ok()
        }
        E::Func(n, a) if n == "extract" => {
            a.len() == 2 && matches!(a[0], E::Raw(_)) && allowed(&a[1]).is_ok()
        }
        E::Func(n, a) => ALLOWED.contains(&n.as_str()) && a.iter().all(|x| allowed(x).is_ok()),
        _ => false,
    };
    if ok {
        Ok(())
    } else {
        Err(err(1564, "HY000", "This partition function is not allowed"))
    }
}

/// What a value is, for 1486 and 1491.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ty {
    Int,
    Decimal,
    Real,
    Text,
    Null,
    Date,
    DateTime,
    Time,
    Stamp,
}

fn column(def: &Def, c: &str) -> Ty {
    let Some(i) = def.col(c) else {
        return Ty::Int;
    };
    match def.cols[i].ty.base.as_str() {
        "decimal" | "numeric" => Ty::Decimal,
        "float" | "double" | "real" => Ty::Real,
        "date" => Ty::Date,
        "datetime" => Ty::DateTime,
        "timestamp" => Ty::Stamp,
        "time" => Ty::Time,
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" | "year" | "bit" => Ty::Int,
        _ => Ty::Text,
    }
}

fn constant() -> Fail {
    err(
        1486,
        "HY000",
        "Constant, random or timezone-dependent expressions in (sub)partitioning function are \
         not allowed",
    )
}

/// 1486, then 1491, for expression `e` of `def` (after [`allowed`] and
/// the columns' checks).
///
/// # Errors
/// 1486, 1491.
pub(crate) fn typed(e: &E, def: &Def, mysql: bool) -> Result<(), Fail> {
    let mut cols = Vec::new();
    super::expr::columns(e, &mut cols);
    if cols.is_empty() {
        return Err(constant());
    }
    match ty(e, def, mysql)? {
        Ty::Int | Ty::Date | Ty::DateTime | Ty::Time | Ty::Stamp => Ok(()),
        _ => Err(err(
            1491,
            "HY000",
            "The PARTITION function returns the wrong type",
        )),
    }
}

/// The argument of a date or time function: a column of one of `ok`.
fn date_arg(a: Option<&E>, def: &Def, ok: &[Ty]) -> Result<(), Fail> {
    match a {
        Some(E::Col(c)) if ok.contains(&column(def, c)) => Ok(()),
        _ => Err(constant()),
    }
}

fn ty(e: &E, def: &Def, mysql: bool) -> Result<Ty, Fail> {
    Ok(match e {
        E::Col(c) => column(def, c),
        E::Num(n) if n.contains(['e', 'E']) => Ty::Real,
        E::Num(n) if n.contains('.') => Ty::Decimal,
        E::Num(_) | E::HexNum(_) | E::Bin(_) => Ty::Int,
        E::Hex(_) if mysql => Ty::Int,
        E::Null => Ty::Null,
        E::Unary(_, x) => ty(x, def, mysql)?,
        E::Bin2("DIV", a, b) => {
            ty(a, def, mysql)?;
            ty(b, def, mysql)?;
            Ty::Int
        }
        E::Bin2(_, a, b) => wider(ty(a, def, mysql)?, ty(b, def, mysql)?),
        E::Func(n, a) => match n.as_str() {
            "abs" => a.first().map_or(Ok(Ty::Int), |x| ty(x, def, mysql))?,
            "ceiling" | "floor" => match a.first().map_or(Ok(Ty::Int), |x| ty(x, def, mysql))? {
                Ty::Real | Ty::Text => Ty::Real,
                Ty::Null => Ty::Null,
                _ => Ty::Int,
            },
            "mod" => {
                let mut t = Ty::Int;
                for x in a {
                    t = wider(t, ty(x, def, mysql)?);
                }
                t
            }
            "unix_timestamp" => {
                date_arg(a.first(), def, &[Ty::Stamp])?;
                Ty::Int
            }
            "datediff" => {
                date_arg(a.first(), def, &[Ty::Date, Ty::DateTime])?;
                date_arg(a.get(1), def, &[Ty::Date, Ty::DateTime])?;
                Ty::Int
            }
            "extract" => {
                let unit = match a.first() {
                    Some(E::Raw(u)) => u.as_str(),
                    _ => "",
                };
                if unit == "week" {
                    return Err(constant());
                }
                let ok: &[Ty] = if unit.contains("hour")
                    || unit.contains("minute")
                    || unit.contains("second")
                {
                    &[Ty::Time, Ty::DateTime]
                } else {
                    &[Ty::Date, Ty::DateTime]
                };
                date_arg(a.get(1), def, ok)?;
                Ty::Int
            }
            n if DATE_PARTS.contains(&n) => {
                date_arg(a.first(), def, &[Ty::Date, Ty::DateTime])?;
                Ty::Int
            }
            // HOUR, MINUTE, SECOND, MICROSECOND, TIME_TO_SEC.
            _ => {
                date_arg(a.first(), def, &[Ty::Time, Ty::DateTime])?;
                Ty::Int
            }
        },
        _ => Ty::Text,
    })
}

/// The type of arithmetic on `a` and `b`.
fn wider(a: Ty, b: Ty) -> Ty {
    let rank = |t: Ty| match t {
        Ty::Null => 4,
        Ty::Real | Ty::Text => 3,
        Ty::Decimal => 2,
        _ => 1,
    };
    let (x, y) = (rank(a), rank(b));
    match x.max(y) {
        4 => Ty::Null,
        3 => Ty::Real,
        2 => Ty::Decimal,
        _ => Ty::Int,
    }
}
