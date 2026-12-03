//! Values and the stored row.
//!
//! A value is the engine's typed value (`sprig_engine::row::Value`), one
//! variant per stored type; expressions use the same variants for their
//! constants (`Int`, `UInt`, `Decimal`, `Double`, `Str`, `Bytes`).
//!
//! A row is stored as the engine's row record (`sprig_engine::row::record`:
//! format byte, schema version, null bitmap, fixed columns, variable
//! columns), for every table (the prototype's first row format is no
//! longer read). A row record names the version of the column list it was written
//! under; the table's layout (`super::layout`) reads every version the
//! table's rows may carry.
//!
//! Decoding is zero copy: string values are slices of the stored value.

use bytes::Bytes;
use sprig_common::Result;
use sprig_engine::row::record;

use super::keys::Space;
use super::table::TableDef;

/// One value as the executor holds it.
pub(crate) use sprig_engine::row::Value as Datum;

/// Truth value in MySQL's sense: `None` for NULL.
pub(crate) fn truth(d: &Datum) -> Option<bool> {
    Some(match d {
        Datum::Null => return None,
        Datum::Int(v) => *v != 0,
        Datum::UInt(v) | Datum::Bit(v) | Datum::Set(v) => *v != 0,
        Datum::Enum(v) | Datum::Year(v) => *v != 0,
        Datum::Decimal(v) => !v.is_zero(),
        Datum::Float(v) => *v != 0.0,
        Datum::Double(v) => *v != 0.0,
        Datum::Str(s) | Datum::Bytes(s) | Datum::Json(s) => super::expr::str_to_f64(s).0 != 0.0,
        Datum::Date(v) => v.year != 0 || v.month != 0 || v.day != 0,
        Datum::Time(v) => v.micros() != 0,
        Datum::DateTime(v) => *v != sprig_engine::row::DateTime::default(),
        Datum::Timestamp(v) => !v.is_zero(),
    })
}

/// Encodes `row` (one value per column of `def`, each already in its
/// column's stored form) as the table's rows are laid out (`sp`). A hidden
/// row number after the columns lives in the row's key, not here.
///
/// # Errors
/// A value its column can't hold: a fault of the caller, which converts
/// values first.
pub(crate) fn encode(def: &TableDef, sp: &Space, row: &[Datum]) -> Result<Bytes> {
    let row = row.get(..def.columns.len()).unwrap_or(row);
    let mut cap = 8 + def.columns.len().div_ceil(8);
    for d in row {
        cap += match d {
            Datum::Str(s) | Datum::Bytes(s) | Datum::Json(s) => 2 + s.len(),
            Datum::Null => 0,
            Datum::Decimal(_) => 30,
            _ => 8,
        };
    }
    let mut out = Vec::with_capacity(cap);
    record::encode(&sp.layout.current, row, None, &mut out)?;
    Ok(Bytes::from(out))
}

/// Decodes the stored row at `key` of `def`, whatever version of the column
/// list it was written under. A table keyed by a hidden row number gets
/// that number (from the key) as one more value after the columns.
///
/// # Errors
/// The row doesn't decode.
pub(crate) fn decode(def: &TableDef, sp: &Space, key: &[u8], raw: &Bytes) -> Result<Vec<Datum>> {
    let mut row = sp.layout.decode(raw)?;
    if !def.generated_cols.is_empty() && !sp.layout.older.is_empty() {
        fill_generated(def, sp, raw, &mut row)?;
    }
    if def.hidden {
        row.push(hidden_of(key)?);
    }
    Ok(row)
}

/// The generated columns added to the table (`ALTER TABLE ... ADD ...
/// VIRTUAL`, which copies no row) after the column list the stored row
/// was written under: worked out from the row's other values, in
/// definition order, as a write would have stored them. A value that can't
/// be stored in its column reads as `NULL`.
fn fill_generated(def: &TableDef, sp: &Space, raw: &Bytes, row: &mut [Datum]) -> Result<()> {
    use super::assign::{self, Env, Store};
    let lacking = sp.layout.lacks(raw, &def.generated_cols)?;
    if lacking.is_empty() {
        return Ok(());
    }
    let env = Env {
        strict: false,
        ..Env::STRICT
    };
    let args = super::expr::Args {
        params: &[],
        param_bytes: &[],
        env,
        now: std::sync::OnceLock::new(),
        conds: super::expr::Conds::default(),
    };
    let mut conds = Vec::new();
    for ci in lacking {
        let (Some(c), true) = (def.columns.get(ci), ci < row.len()) else {
            continue;
        };
        let Some(g) = &c.generated else { continue };
        let v = super::expr::eval(&g.expr, row, &args).and_then(|v| {
            let mut cx = Store {
                env,
                db: b"",
                table: &def.name,
                row: 1,
                conds: &mut conds,
            };
            assign::store(&mut cx, c, v)
        });
        row[ci] = v.unwrap_or(Datum::Null);
    }
    Ok(())
}

/// [`decode`] into a reused vector.
pub(crate) fn decode_into(
    def: &TableDef,
    sp: &Space,
    key: &[u8],
    raw: &Bytes,
    out: &mut Vec<Datum>,
) -> Result<()> {
    *out = decode(def, sp, key, raw)?;
    Ok(())
}

/// The hidden row number at the end of a row key.
///
/// # Errors
/// The key is too short.
pub(crate) fn hidden_of(key: &[u8]) -> Result<Datum> {
    key.len()
        .checked_sub(8)
        .and_then(|at| key.get(at..))
        .and_then(|b| <[u8; 8]>::try_from(b).ok())
        .map(|b| Datum::UInt(u64::from_be_bytes(b)))
        .ok_or_else(|| {
            sprig_common::SprigError::internal("engine: a row key without its row number")
        })
}
