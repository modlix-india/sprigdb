//! Vector functions over binary strings of little-endian `f32` values (the
//! layout of MariaDB's `VECTOR(n)`, and what `AI_EMBED` and embedded
//! columns hold): `VEC_DISTANCE_EUCLIDEAN(a, b)`, `VEC_DISTANCE_COSINE(a,
//! b)`, `VEC_DISTANCE(a, b)`, `VEC_FROMTEXT('[1, 2, 3]')` and
//! `VEC_TOTEXT(v)`, as MariaDB 11.8 answers them (observed as a black box):
//!
//! - **Arguments.** A distance's arguments and `VEC_TOTEXT`'s must be
//!   binary strings (or `NULL`, or a parameter, typed when it is bound):
//!   anything else is 4079 at compile time. `VEC_FROMTEXT` reads any
//!   argument as text.
//! - **Distances.** Euclidean: the square root of the sum, in `f64`, of the
//!   squared differences, each difference rounded to `f32`. Cosine: `1 -
//!   dot / sqrt(|a|² |b|²)`, each product rounded to `f32` and the sums in
//!   `f64`. A result that isn't finite (a zero vector, a `NaN` read from a
//!   binary string) is 0. A binary string whose length isn't a multiple of
//!   four, or two vectors of different lengths, give `NULL` and no warning.
//! - **`VEC_DISTANCE(a, b)`** takes the distance of the vector index on its
//!   column argument; the planner rewrites it into one of the two above.
//!   One that reaches the expression engine had no such index: 4206.
//! - **`VEC_FROMTEXT`** reads a JSON array of numbers, as MariaDB's JSON
//!   scanner does (a lone `-` is 0, `1e` is 1, text after the closing `]`
//!   is ignored). What isn't one is `NULL` with a warning: 4037 (the text
//!   ended), 4038 (a JSON syntax error, with its position) or 4204 (not an
//!   array of numbers, with the offset). A value whose square overflows an
//!   `f32` is `NULL` with 1292. A strict-mode write turns the warning into
//!   the statement's error, as for any function.
//! - **`VEC_TOTEXT`** prints each value with six significant digits, in
//!   fixed notation when that takes at most 12 characters and with an
//!   exponent otherwise (`0.0000001`, `25000000000`, `1e15`, `1.17549e-38`);
//!   `NaN`, `Inf` and `-Inf` as such. A length that isn't a multiple of four
//!   is `NULL` with warning 4203.

use std::fmt::Write as _;

use sprig_engine::keys::collation::Collation;
use sprig_engine::row::{ColumnType, LobSize, Value};

use super::string::text;
use crate::error::{Result, SqlError};
use crate::expr::{Env, Expr, Node, string_node};
use crate::session::Ctx;
use crate::types::{Derivation, ExprType, Kind, mb_max_len};

/// The functions this module builds.
pub(crate) const NAMES: &[&str] = &[
    "VEC_DISTANCE",
    "VEC_DISTANCE_COSINE",
    "VEC_DISTANCE_EUCLIDEAN",
    "VEC_FROMTEXT",
    "VEC_TOTEXT",
];

/// The most values a vector has (MariaDB's limit for `VECTOR(n)`).
pub const MAX_DIM: u32 = 16_383;

/// The characters `VEC_TOTEXT` gives per value, its comma included.
const TEXT_PER_VALUE: u32 = 13;

/// The longest text of one value ([`value_text`]).
pub(crate) const VALUE_TEXT_MAX: usize = 12;

/// 4203 as a warning's text.
const INVALID_BINARY: &str = "Invalid binary vector format. Must use IEEE standard float representation in little-endian format. Use VEC_FromText() to generate it.";

/// The values of a binary vector, as stored (any `f32`, `NaN` included);
/// `None` when its length isn't a multiple of four.
#[must_use]
pub fn floats(b: &[u8]) -> Option<Vec<f32>> {
    if b.len() % 4 != 0 {
        return None;
    }
    Some(
        b.chunks_exact(4)
            .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect(),
    )
}

/// Whether `v` is a value a `VECTOR` column may hold: finite, with a
/// finite square in `f32` (MariaDB refuses the rest).
#[must_use]
pub fn valid_value(v: f32) -> bool {
    (v * v).is_finite()
}

/// Whether `b` is a vector of `dims` values a `VECTOR(dims)` column may
/// hold.
#[must_use]
pub fn valid_vector(b: &[u8], dims: u32) -> bool {
    b.len() == dims as usize * 4
        && b.chunks_exact(4)
            .all(|c| valid_value(f32::from_le_bytes([c[0], c[1], c[2], c[3]])))
}

/// The binary vector of `v`.
#[must_use]
pub fn bytes_of(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

/// A distance's result: 0 when it isn't finite.
fn finite_or_zero(d: f64) -> f64 {
    if d.is_finite() { d } else { 0.0 }
}

/// MariaDB's cosine distance; `None` for vectors of different lengths.
#[must_use]
pub fn cosine(a: &[f32], b: &[f32]) -> Option<f64> {
    if a.len() != b.len() {
        return None;
    }
    let (mut dot, mut na, mut nb) = (0f64, 0f64, 0f64);
    for (x, y) in a.iter().zip(b) {
        dot += f64::from(x * y);
        na += f64::from(x * x);
        nb += f64::from(y * y);
    }
    Some(finite_or_zero(1.0 - dot / (na * nb).sqrt()))
}

/// MariaDB's Euclidean distance; `None` for vectors of different lengths.
#[must_use]
pub fn euclidean(a: &[f32], b: &[f32]) -> Option<f64> {
    if a.len() != b.len() {
        return None;
    }
    let s: f64 = a
        .iter()
        .zip(b)
        .map(|(x, y)| {
            let d = f64::from(x - y);
            d * d
        })
        .sum();
    Some(finite_or_zero(s.sqrt()))
}

/// Why a text isn't a vector, as MariaDB's warnings say it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TextError {
    /// 4037: the text ended inside a JSON value.
    End,
    /// 4038: a JSON syntax error at this position (from 1).
    Syntax(usize),
    /// 4204: valid JSON so far, but not an array of numbers, at this
    /// offset.
    Format(usize),
    /// 1292: a value whose square overflows an `f32`.
    Overflow,
}

impl TextError {
    /// The warning's code and message for text `t`.
    #[must_use]
    pub(crate) fn condition(self, t: &[u8]) -> (u16, String) {
        let s = String::from_utf8_lossy(t);
        match self {
            TextError::End => (
                4037,
                "Unexpected end of JSON text in argument 1 to function 'VEC_FromText'".into(),
            ),
            TextError::Syntax(p) => (
                4038,
                format!(
                    "Syntax error in JSON text in argument 1 to function 'VEC_FromText' at position {p}"
                ),
            ),
            TextError::Format(at) => {
                let shown: String = s.chars().take(100).collect();
                (
                    4204,
                    format!(
                        "Invalid vector format at offset: {at} for '{shown}'. Must be a valid JSON array of numbers."
                    ),
                )
            }
            TextError::Overflow => {
                let shown: String = if s.chars().count() > 128 {
                    let mut x: String = s.chars().take(125).collect();
                    x.push_str("...");
                    x
                } else {
                    s.into_owned()
                };
                (1292, format!("Truncated incorrect vector value: '{shown}'"))
            }
        }
    }
}

fn is_ws(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r')
}

fn skip_ws(t: &[u8], mut i: usize) -> usize {
    while i < t.len() && is_ws(t[i]) {
        i += 1;
    }
    i
}

/// Ends a number token.
fn ends_number(c: u8) -> bool {
    is_ws(c) || c == b',' || c == b']'
}

/// A number token at `t[i]` (a `-` or a digit): its value and where it
/// ends. The token is read as JSON's grammar, and its value as the longest
/// number at its start (`-` is 0, `1e` is 1).
fn number(t: &[u8], mut i: usize) -> Result<(f64, usize), TextError> {
    let mut lit = String::new();
    if t[i] == b'-' {
        lit.push('-');
        i += 1;
    }
    match t.get(i) {
        None => return Err(TextError::Syntax(i)),
        Some(b'0') => {
            lit.push('0');
            i += 1;
            if t.get(i).is_some_and(u8::is_ascii_digit) {
                return Err(TextError::Format(i + 1));
            }
        }
        Some(b'1'..=b'9') => {
            while let Some(&c) = t.get(i).filter(|c| c.is_ascii_digit()) {
                lit.push(char::from(c));
                i += 1;
            }
        }
        Some(&c) if ends_number(c) => return Ok((0.0, i)),
        Some(_) => return Err(TextError::Format(i + 1)),
    }
    if t.get(i) == Some(&b'.') {
        i += 1;
        let mut frac = String::new();
        while let Some(&c) = t.get(i).filter(|c| c.is_ascii_digit()) {
            frac.push(char::from(c));
            i += 1;
        }
        if !frac.is_empty() {
            lit.push('.');
            lit.push_str(&frac);
        }
    }
    if matches!(t.get(i), Some(b'e' | b'E')) {
        i += 1;
        let mut exp = String::new();
        if let Some(&c @ (b'+' | b'-')) = t.get(i) {
            exp.push(char::from(c));
            i += 1;
        }
        if i == t.len() {
            return Err(TextError::Syntax(i));
        }
        let digits = exp.len();
        while let Some(&c) = t.get(i).filter(|c| c.is_ascii_digit()) {
            exp.push(char::from(c));
            i += 1;
        }
        if exp.len() > digits {
            lit.push('e');
            lit.push_str(&exp);
        }
    }
    if let Some(&c) = t.get(i)
        && !ends_number(c)
    {
        return Err(TextError::Format(i + 1));
    }
    let v: f64 = if lit == "-" {
        0.0
    } else {
        lit.parse().map_err(|_| TextError::Format(i))?
    };
    if !v.is_finite() {
        return Err(TextError::Format(i));
    }
    Ok((v, i))
}

/// The end of the JSON string at `t[i]` (a `"`), past its closing quote.
fn string_end(t: &[u8], mut i: usize) -> Result<usize, TextError> {
    i += 1;
    while i < t.len() {
        match t[i] {
            b'\\' => i += 2,
            b'"' => return Ok(i + 1),
            _ => i += 1,
        }
    }
    Err(TextError::End)
}

/// The end of the JSON literal (`true`, `false`, `null`) at `t[i]`.
fn literal_end(t: &[u8], i: usize) -> Result<usize, TextError> {
    let word: &[u8] = match t[i] {
        b't' => b"true",
        b'f' => b"false",
        _ => b"null",
    };
    for (k, &w) in word.iter().enumerate() {
        match t.get(i + k) {
            None => return Err(TextError::End),
            Some(&c) if c != w => return Err(TextError::Syntax(i + k)),
            Some(_) => {}
        }
    }
    Ok(i + word.len())
}

/// The values of a vector's text, a JSON array of numbers.
///
/// # Errors
/// Why it isn't one ([`TextError`]).
pub(crate) fn parse_text(t: &[u8]) -> Result<Vec<f32>, TextError> {
    let mut i = skip_ws(t, 0);
    let Some(&c) = t.get(i) else {
        return Err(TextError::End);
    };
    if c != b'[' {
        // A JSON value that is no array, or no JSON at all.
        return Err(match c {
            b'-' | b'0'..=b'9' => match number(t, i) {
                Ok((_, end)) => TextError::Format(end),
                Err(e) => e,
            },
            b'"' => match string_end(t, i) {
                Ok(end) => TextError::Format(end),
                Err(e) => e,
            },
            b't' | b'f' | b'n' => match literal_end(t, i) {
                Ok(end) => TextError::Format(end),
                Err(e) => e,
            },
            b'{' => TextError::Format(i + 1),
            _ => TextError::Syntax(i + 1),
        });
    }
    i = skip_ws(t, i + 1);
    let mut out = Vec::new();
    let mut overflow = false;
    match t.get(i) {
        None => return Err(TextError::Format(i)),
        Some(b']') => return Ok(out),
        Some(_) => {}
    }
    let mut first = true;
    loop {
        let Some(&c) = t.get(i) else {
            return Err(TextError::End);
        };
        match c {
            b'-' | b'0'..=b'9' => {
                let (v, end) = number(t, i)?;
                i = end;
                #[allow(clippy::cast_possible_truncation)] // a vector's values are f32
                let f = v as f32;
                overflow |= !valid_value(f);
                out.push(f);
            }
            b'"' => return Err(TextError::Format(string_end(t, i)?)),
            b't' | b'f' | b'n' => return Err(TextError::Format(literal_end(t, i)?)),
            b'{' | b'[' => return Err(TextError::Format(i + 1)),
            _ if first => return Err(TextError::Format(i + 1)),
            _ => return Err(TextError::Syntax(i + 1)),
        }
        first = false;
        i = skip_ws(t, i);
        match t.get(i) {
            None => return Err(TextError::Format(i)),
            Some(b',') => i = skip_ws(t, i + 1),
            Some(b']') => break,
            Some(_) => return Err(TextError::Format(i + 1)),
        }
    }
    if overflow {
        return Err(TextError::Overflow);
    }
    Ok(out)
}

/// One value as `VEC_TOTEXT` prints it: six significant digits, fixed
/// when that is at most [`VALUE_TEXT_MAX`] characters, else with an
/// exponent (`1e15`, `1.2345e-7`).
#[must_use]
pub fn value_text(x: f32) -> String {
    if x.is_nan() {
        return "NaN".into();
    }
    if x.is_infinite() {
        return if x < 0.0 { "-Inf" } else { "Inf" }.into();
    }
    if x == 0.0 {
        return "0".into();
    }
    let sci = format!("{:.5e}", f64::from(x));
    let (mant, exp) = sci.split_once('e').unwrap_or((sci.as_str(), "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let (neg, mant) = match mant.strip_prefix('-') {
        Some(m) => (true, m),
        None => (false, mant),
    };
    let mut digits: String = mant.chars().filter(char::is_ascii_digit).collect();
    while digits.len() > 1 && digits.ends_with('0') {
        digits.pop();
    }
    let sign = if neg { "-" } else { "" };
    let mut fixed = String::from(sign);
    if exp < 0 {
        fixed.push_str("0.");
        for _ in 0..(-exp - 1) {
            fixed.push('0');
        }
        fixed.push_str(&digits);
    } else {
        let whole = usize::try_from(exp + 1).unwrap_or(1);
        fixed.push_str(&digits[..whole.min(digits.len())]);
        for _ in digits.len()..whole {
            fixed.push('0');
        }
        if digits.len() > whole {
            fixed.push('.');
            fixed.push_str(&digits[whole..]);
        }
    }
    if fixed.len() <= VALUE_TEXT_MAX {
        return fixed;
    }
    let mut out = String::from(sign);
    out.push_str(&digits[..1]);
    if digits.len() > 1 {
        out.push('.');
        out.push_str(&digits[1..]);
    }
    let _ = write!(out, "e{exp}");
    out
}

/// A vector's text: `[v1,v2,...]`, each value as [`value_text`] writes it.
#[must_use]
pub fn to_text(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| value_text(*x)).collect();
    format!("[{}]", parts.join(","))
}

/// MariaDB's name of a bare column's type in 4079 (SE2312, observed on
/// mariadb:11.8): its declared type, whatever its length or character set
/// (a `TEXT` is `blob`, a `TINYTEXT` `tinyblob`, a `VARCHAR(20000)`
/// `varchar`). `None` for the types [`illegal_type`] names from the
/// value's type (binary strings among them, which may stand there).
fn column_type_name(ty: &ColumnType) -> Option<&'static str> {
    Some(match ty {
        ColumnType::Char { .. } => "char",
        ColumnType::VarChar { .. } | ColumnType::Enum { .. } | ColumnType::Set { .. } => "varchar",
        ColumnType::Text { size, .. } => match size {
            LobSize::Tiny => "tinyblob",
            LobSize::Normal => "blob",
            LobSize::Medium => "mediumblob",
            LobSize::Long => "longblob",
        },
        ColumnType::Json => "longblob/json",
        _ => return None,
    })
}

/// MariaDB's name of an argument's type in 4079; `None` when the argument
/// may stand there (a binary string, `NULL`, a parameter). `src` is the
/// argument as written: a bare column is named by its declared type.
fn illegal_type(a: &Node, src: Option<&Expr>) -> Option<String> {
    if let Some(Expr::Column(c)) = src
        && let Some(name) = column_type_name(&c.ty)
    {
        return Some(name.to_owned());
    }
    let t = &a.ty;
    if let Some(f) = t.fbt {
        return Some(f.name().into());
    }
    let int = |base: &str| {
        if t.unsigned {
            format!("{base} unsigned")
        } else {
            base.to_owned()
        }
    };
    Some(match t.kind {
        Kind::Null => return None,
        Kind::Str if t.coll == Collation::Binary => return None,
        // A parameter is typed when it is bound.
        Kind::Str if &*a.text == "?" => return None,
        Kind::Str if a.text.starts_with('@') => "longblob".into(),
        // Any other string by its longest value in bytes (SE2312): a
        // `CONCAT` of a latin1 `VARCHAR(20000)` is a `varchar`, of a
        // latin1 `TEXT` a `blob`, of a utf8mb4 one a `mediumblob`.
        Kind::Str => {
            let mb = if t.mb3 { 3 } else { mb_max_len(t.coll) };
            match u64::from(t.len) * u64::from(mb) {
                n if n < 65_532 => "varchar".into(),
                n if n <= 65_535 => "blob".into(),
                n if n <= 16_777_215 => "mediumblob".into(),
                _ => "longblob".into(),
            }
        }
        Kind::Int => match t.width {
            1 => int("tinyint"),
            2 => int("smallint"),
            3 => int("mediumint"),
            8 => int("bigint"),
            _ if t.len > 11 || t.unsigned => int("bigint"),
            _ => "int".into(),
        },
        Kind::Decimal => "decimal".into(),
        Kind::Double => "double".into(),
        Kind::Float => "float".into(),
        Kind::Date => "date".into(),
        Kind::DateTime => "datetime".into(),
        Kind::Timestamp => "timestamp".into(),
        Kind::Time => "time".into(),
        Kind::Year => "year".into(),
        Kind::Bit => "bit".into(),
    })
}

/// 4079 for an argument of operation `op` that takes binary vectors.
fn check_arg(a: &Node, src: Option<&Expr>, op: &str) -> Result<()> {
    match illegal_type(a, src) {
        None => Ok(()),
        Some(ty) => Err(SqlError::new(
            4079,
            "HY000",
            format!("Illegal parameter data type {ty} for operation '{op}'"),
        )),
    }
}

/// 4206 for a `VEC_DISTANCE` the planner found no vector index for.
#[must_use]
pub(crate) fn no_index() -> SqlError {
    SqlError::new(
        4206,
        "HY000",
        "Cannot determine distance type for VEC_DISTANCE, index is not found",
    )
}

/// The vector of a value a function read: `None` (with no warning) for
/// `NULL` or a length that isn't a multiple of four.
fn vector_of(v: Value) -> Option<Vec<f32>> {
    floats(&text(v)?)
}

/// Compiles the call of one of [`NAMES`].
///
/// # Errors
/// 1582 for a wrong number of arguments; 4079 for an argument of a type
/// the function doesn't take; 4206 for `VEC_DISTANCE`. `src` holds the
/// arguments as written, `args` their compiled nodes.
pub(crate) fn build(name: &str, src: &[Expr], args: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let src: Vec<&Expr> = src
        .iter()
        .filter(|a| !matches!(a, Expr::Keyword(_)))
        .collect();
    let want = if name.starts_with("VEC_DISTANCE") {
        2
    } else {
        1
    };
    if args.len() != want {
        return Err(SqlError::param_count(name));
    }
    match name {
        "VEC_DISTANCE" => Err(no_index()),
        "VEC_DISTANCE_COSINE" | "VEC_DISTANCE_EUCLIDEAN" => {
            for (i, a) in args.iter().enumerate() {
                check_arg(a, src.get(i).copied(), name)?;
            }
            let mut args: Vec<Node> = args.into_iter().map(|a| string_node(a, env)).collect();
            let b = args.pop().ok_or_else(|| SqlError::param_count(name))?;
            let a = args.pop().ok_or_else(|| SqlError::param_count(name))?;
            let cos = name == "VEC_DISTANCE_COSINE";
            let label = if cos {
                "vec_distance_cosine"
            } else {
                "vec_distance_euclidean"
            };
            Ok(Node::new(
                ExprType::double().nullable(),
                label,
                move |ctx, row| {
                    let x = vector_of(a.eval(ctx, row)?);
                    let y = vector_of(b.eval(ctx, row)?);
                    let (Some(x), Some(y)) = (x, y) else {
                        return Ok(Value::Null);
                    };
                    let d = if cos {
                        cosine(&x, &y)
                    } else {
                        euclidean(&x, &y)
                    };
                    Ok(d.map_or(Value::Null, Value::Double))
                },
            ))
        }
        "VEC_FROMTEXT" => {
            let a = args
                .into_iter()
                .next()
                .map(|a| string_node(a, env))
                .ok_or_else(|| SqlError::param_count(name))?;
            // A text of n characters holds at most (n - 1) / 2 values.
            let values = (a.ty.len.saturating_sub(1) / 2).min(MAX_DIM);
            let ty =
                ExprType::string(values * 4, Collation::Binary, Derivation::Coercible).nullable();
            Ok(Node::new(ty, "vec_fromtext", move |ctx, row| {
                let Some(t) = text(a.eval(ctx, row)?) else {
                    return Ok(Value::Null);
                };
                match parse_text(&t) {
                    Ok(v) => Ok(Value::Bytes(bytes_of(&v).into())),
                    Err(e) => {
                        warn(ctx, e.condition(&t));
                        Ok(Value::Null)
                    }
                }
            }))
        }
        _ => {
            let a = args
                .into_iter()
                .next()
                .ok_or_else(|| SqlError::param_count(name))?;
            check_arg(&a, src.first().copied(), "VEC_ToText")?;
            let a = string_node(a, env);
            let len = (a.ty.len / 4)
                .min(MAX_DIM)
                .saturating_mul(TEXT_PER_VALUE)
                .saturating_add(2);
            // No decimals in its result metadata (MariaDB: 0, SE2313).
            let ty = ExprType {
                dec: 0,
                ..ExprType::string(len, env.conn(), Derivation::Coercible).nullable()
            };
            Ok(Node::new(ty, "vec_totext", move |ctx, row| {
                let Some(b) = text(a.eval(ctx, row)?) else {
                    return Ok(Value::Null);
                };
                let Some(v) = floats(&b) else {
                    ctx.warn(4203, INVALID_BINARY);
                    return Ok(Value::Null);
                };
                Ok(Value::Str(to_text(&v).into_bytes().into()))
            }))
        }
    }
}

fn warn(ctx: &mut Ctx<'_>, (code, message): (u16, String)) {
    ctx.warn(code, message);
}

#[cfg(test)]
#[allow(clippy::float_cmp)] // the values MariaDB answered, exactly
mod tests {
    use super::*;

    fn f(x: f64) -> f32 {
        #[allow(clippy::cast_possible_truncation)]
        let v = x as f32;
        v
    }

    #[test]
    fn distances_match_mariadb() {
        // Values MariaDB 11.8 answered.
        let a = [f(0.1), f(0.2), f(0.3)];
        let b = [f(0.4), f(0.5), f(0.7)];
        assert_eq!(euclidean(&a, &b), Some(0.583_095_185_395_685_8));
        assert_eq!(cosine(&a, &b), Some(0.013_986_687_293_147_892));
        assert_eq!(
            euclidean(&[1.0, 2.0, 3.0], &[4.0, 5.0, 6.0]),
            Some(5.196_152_422_706_632)
        );
        assert_eq!(
            cosine(&[1.0, 2.0, 3.0], &[4.0, 5.0, 6.0]),
            Some(0.025_368_153_802_923_787)
        );
        assert_eq!(
            euclidean(&[f(0.1), f(0.2)], &[f(0.4), f(0.5)]),
            Some(0.424_264_085_570_667_9)
        );
        assert_eq!(
            cosine(&[1.0, 2.0, 3.0], &[1.0, 2.0, 4.0]),
            Some(0.008_539_866_016_332_72)
        );
        assert_eq!(cosine(&[1.0, 0.0], &[-1.0, 0.0]), Some(2.0));
        // A zero vector, NaN and infinities: 0.
        assert_eq!(cosine(&[0.0, 0.0], &[1.0, 2.0]), Some(0.0));
        assert_eq!(cosine(&[], &[]), Some(0.0));
        assert_eq!(euclidean(&[f32::NAN, 1.0], &[1.0, 1.0]), Some(0.0));
        assert_eq!(euclidean(&[f32::INFINITY], &[5.0]), Some(0.0));
        assert_eq!(euclidean(&[1.0], &[1.0, 2.0]), None);
        assert_eq!(cosine(&[1.0], &[1.0, 2.0]), None);
    }

    #[test]
    fn a_text_argument_is_named_as_mariadb_names_it() {
        // SE2312: 4079's type names observed on mariadb:11.8. A bare column
        // is named by its declared type (a utf8mb4 `TEXT` is `blob`, which
        // was `mediumblob` here); any other string by its longest value
        // in bytes.
        use sprig_engine::keys::collation::Collation as C;
        let u = C::Utf8mb4GeneralCi;
        let l = C::Latin1SwedishCi;
        let text = |size, collation| ColumnType::Text { size, collation };
        let col = |ty| Expr::column(0, "t", ty, true);
        let concat = |ty| Expr::Func("CONCAT".into(), vec![col(ty)]);
        let session = crate::Session::new(crate::Persona::MariaDb);
        let name = |arg: Expr| {
            let call = Expr::Func(
                "VEC_DISTANCE_EUCLIDEAN".into(),
                vec![arg, Expr::Hex(vec![0; 4])],
            );
            match crate::compile(&call, &session) {
                Ok(_) => "(taken)".to_owned(),
                Err(e) => {
                    assert_eq!(e.code, 4079, "{}", e.message);
                    e.message
                        .trim_start_matches("Illegal parameter data type ")
                        .trim_end_matches(" for operation 'VEC_DISTANCE_EUCLIDEAN'")
                        .to_owned()
                }
            }
        };
        // VEC_ToText's result shows no decimals, as MariaDB's does.
        let to_text = Expr::Func("VEC_TOTEXT".into(), vec![Expr::Hex(vec![0; 4])]);
        let c = crate::compile(&to_text, &session).unwrap();
        assert_eq!(c.meta().dec, 0);
        for (arg, want) in [
            (col(text(LobSize::Normal, u)), "blob"),
            (col(text(LobSize::Normal, l)), "blob"),
            (col(text(LobSize::Tiny, u)), "tinyblob"),
            (col(text(LobSize::Medium, u)), "mediumblob"),
            (col(text(LobSize::Long, l)), "longblob"),
            (
                col(ColumnType::Char {
                    chars: 5,
                    collation: l,
                }),
                "char",
            ),
            (
                col(ColumnType::VarChar {
                    chars: 20_000,
                    collation: l,
                }),
                "varchar",
            ),
            (col(ColumnType::Json), "longblob/json"),
            (col(ColumnType::Enum { members: 2 }), "varchar"),
            (col(ColumnType::Set { members: 2 }), "varchar"),
            (col(ColumnType::VarBinary { bytes: 12 }), "(taken)"),
            (concat(text(LobSize::Normal, u)), "mediumblob"),
            (concat(text(LobSize::Normal, l)), "blob"),
            (concat(text(LobSize::Tiny, u)), "varchar"),
            (concat(text(LobSize::Medium, u)), "longblob"),
            (
                concat(ColumnType::VarChar {
                    chars: 20_000,
                    collation: l,
                }),
                "varchar",
            ),
            (
                concat(ColumnType::VarChar {
                    chars: 16_000,
                    collation: u,
                }),
                "varchar",
            ),
            (Expr::str("[1,2]"), "varchar"),
        ] {
            let shown = format!("{arg:?}");
            assert_eq!(name(arg), want, "{shown}");
        }
    }

    #[test]
    fn binary_vectors_and_the_column_check() {
        let v = [1.5f32, -2.0, 0.25];
        let b = bytes_of(&v);
        assert_eq!(&b[..4], &[0, 0, 0xC0, 0x3F]);
        assert_eq!(floats(&b).unwrap(), v);
        assert_eq!(floats(&b[..5]), None);
        assert!(valid_vector(&b, 3));
        assert!(!valid_vector(&b, 2));
        // 2^64 squares past f32::MAX; 1e19 doesn't.
        assert!(!valid_vector(&[0, 0, 0x80, 0x5F], 1));
        assert!(valid_vector(&f(1e19).to_le_bytes(), 1));
        assert!(!valid_vector(&f32::NAN.to_le_bytes(), 1));
        assert!(!valid_vector(&f32::INFINITY.to_le_bytes(), 1));
    }

    #[test]
    fn text_reads_as_mariadb_reads_it() {
        use TextError::{End, Format, Overflow, Syntax};
        let ok = |s: &str| parse_text(s.as_bytes()).unwrap();
        assert_eq!(ok("[1, 2.5, -3e1]"), [1.0, 2.5, -30.0]);
        assert_eq!(ok(" [ ] "), Vec::<f32>::new());
        assert_eq!(ok("[]"), Vec::<f32>::new());
        assert_eq!(ok("[1]x"), [1.0]);
        assert_eq!(ok("[1] ]"), [1.0]);
        assert_eq!(ok("[5.]"), [5.0]);
        assert_eq!(ok("[-]"), [0.0]);
        assert_eq!(ok("[1e]"), [1.0]);
        assert_eq!(ok("[1e+]"), [1.0]);
        assert_eq!(ok("[1.e2]"), [100.0]);
        assert_eq!(ok("[1,-]"), [1.0, 0.0]);
        assert_eq!(ok("[1e-400]"), [0.0]);
        assert_eq!(ok("[1\t,\n2]"), [1.0, 2.0]);
        assert!(ok("[-0]")[0].is_sign_negative());
        assert!(!ok("[-]")[0].is_sign_negative());
        // (text, error) pairs MariaDB 11.8 answered.
        for (t, e) in [
            ("", End),
            (" ", End),
            ("1", Format(1)),
            ("abc", Syntax(1)),
            ("[", Format(1)),
            ("[1", Format(2)),
            ("[1,", End),
            ("[1,2", Format(4)),
            ("[1,x]", Syntax(4)),
            ("[x]", Format(2)),
            ("[.5]", Format(2)),
            ("[\"1\"]", Format(4)),
            ("[true]", Format(5)),
            ("[null]", Format(5)),
            ("[[1]]", Format(2)),
            ("[{}]", Format(2)),
            ("[1 2]", Format(4)),
            ("[1,]", Syntax(4)),
            ("[,1]", Format(2)),
            ("{}", Format(1)),
            ("\"a\"", Format(3)),
            ("true", Format(4)),
            ("null", Format(4)),
            ("[--1]", Format(3)),
            ("[01]", Format(3)),
            ("[00]", Format(3)),
            ("[1,2,]", Syntax(6)),
            ("[1;2]", Format(3)),
            ("[1E400]", Format(6)),
            ("[-1e39]", Overflow),
            ("[0x1]", Format(3)),
            ("[Infinity]", Format(2)),
            ("[NaN]", Format(2)),
            ("[1,\"a\"]", Format(6)),
            ("[1,[2]]", Format(4)),
            ("[1,true]", Format(7)),
            ("[1,{\"a\":1}]", Format(4)),
            ("[2,,3]", Syntax(4)),
            ("x[1]", Syntax(1)),
            ("[-", Syntax(2)),
            ("[1.5", Format(4)),
            ("[1e", Syntax(3)),
            ("[1,2 ", Format(5)),
            ("[1 ", Format(3)),
            ("[\"a", End),
            ("[t", End),
            ("[tru]", Syntax(4)),
            ("[nul", End),
            ("[-.5]", Format(3)),
            ("[1e1.5]", Format(5)),
            ("[1ee1]", Format(4)),
            ("[1e20]", Overflow),
            ("[1e39, x]", Syntax(8)),
            ("[1e39, 1", Format(8)),
        ] {
            assert_eq!(parse_text(t.as_bytes()), Err(e), "{t:?}");
        }
        // The edge of the overflow check: the largest f32 whose square is
        // finite.
        assert_eq!(ok("[1.84467435e19]"), [f32::from_bits(0x5F7F_FFFF)]);
        assert_eq!(parse_text(b"[1.8446744e19]"), Err(Overflow));
        assert_eq!(
            Format(4).condition(b"[1,2").1,
            "Invalid vector format at offset: 4 for '[1,2'. Must be a valid JSON array of numbers."
        );
        let long = format!("[{}1e39]", "1,".repeat(62));
        let (code, m) = Overflow.condition(long.as_bytes());
        assert_eq!(code, 1292);
        assert_eq!(m.len(), "Truncated incorrect vector value: ''".len() + 128);
        assert!(m.ends_with("...'"));
    }

    #[test]
    fn values_print_as_mariadb_prints_them() {
        // (value text, VEC_TOTEXT) pairs MariaDB 11.8 answered.
        for (x, t) in [
            ("1.17549435e-38", "1.17549e-38"),
            ("1e-7", "0.0000001"),
            ("0.0001", "0.0001"),
            ("123456", "123456"),
            ("1234567", "1234570"),
            ("1e6", "1000000"),
            ("100", "100"),
            ("0", "0"),
            ("-0", "0"),
            ("0.1", "0.1"),
            ("0.3", "0.3"),
            ("3e-7", "0.0000003"),
            ("1.5e-5", "0.000015"),
            ("0.00012345678", "0.000123457"),
            ("123.456789", "123.457"),
            ("1e-45", "1.4013e-45"),
            ("16777217", "16777200"),
            ("0.333333333", "0.333333"),
            ("2.5e10", "25000000000"),
            ("1e15", "1e15"),
            ("9.99999e5", "999999"),
            ("999999.5", "1000000"),
            ("-2.25", "-2.25"),
            ("1.0000001", "1"),
            ("123456789012", "123457000000"),
            ("12345678901", "12345700000"),
            ("0.00000012345", "1.2345e-7"),
            ("0.000001234567", "1.23457e-6"),
            ("-0.000001234567", "-1.23457e-6"),
            ("1e11", "100000000000"),
            ("1e12", "1e12"),
            ("1.5e14", "1.5e14"),
            ("-1.5e14", "-1.5e14"),
            ("1e-8", "0.00000001"),
            ("1.5e-8", "0.000000015"),
            ("1e-10", "0.0000000001"),
            ("1e-14", "1e-14"),
            ("0.5", "0.5"),
            ("1e-5", "0.00001"),
            ("123456.7", "123457"),
            ("99999.95", "100000"),
            ("-1e11", "-1e11"),
            ("-123456789012", "-1.23457e11"),
            ("1.23457e-5", "0.0000123457"),
            ("-1.23457e-5", "-1.23457e-5"),
            ("-0.0000000001", "-1e-10"),
            ("0.00000000012", "1.2e-10"),
            ("1.5e-10", "1.5e-10"),
            ("1.23456e11", "123456000000"),
            ("9.999999e11", "1e12"),
            ("0.1234567", "0.123457"),
            ("-1.17549435e-38", "-1.17549e-38"),
            ("1e-40", "9.99995e-41"),
            ("-1.5e-44", "-1.54143e-44"),
        ] {
            let v = ok_one(x);
            assert_eq!(value_text(v), t, "{x}");
            assert!(value_text(v).len() <= VALUE_TEXT_MAX);
        }
        assert_eq!(value_text(f32::NAN), "NaN");
        assert_eq!(value_text(f32::INFINITY), "Inf");
        assert_eq!(value_text(f32::NEG_INFINITY), "-Inf");
        assert_eq!(to_text(&[1.0, 0.5, -2.25]), "[1,0.5,-2.25]");
    }

    fn ok_one(x: &str) -> f32 {
        parse_text(format!("[{x}]").as_bytes()).unwrap()[0]
    }
}
