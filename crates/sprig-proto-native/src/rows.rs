//! Row format v1: result rows and statement parameters.
//!
//! A batch is row-major. The column types come once, in the result's
//! `ResultHeader` (or a request's `param_types`), so the rows carry no type
//! bytes:
//!
//! ```text
//! batch = rows varint || row*
//! row   = null bitmap (ceil(columns / 8) bytes; bit c set = column c is NULL)
//!         || the value of each non-NULL column, in column order
//! ```
//!
//! | Wire type | Value |
//! |---|---|
//! | `Int8`..`Int64`, `UInt8`..`UInt64` | 1, 2, 4 or 8 bytes, little-endian |
//! | `Float32`, `Float64` | IEEE 754, little-endian |
//! | `Decimal` | 1 byte: bit 7 the sign, bits 0–6 the length n (at most 28); then the unscaled magnitude, n bytes little-endian. The scale is the column's |
//! | `Date` | year u16, month u8, day u8 (zero dates allowed) |
//! | `Time` | negative u8, days u32, hour u8, minute u8, second u8, microseconds u32 |
//! | `DateTime`, `Timestamp` | a `Date`, then hour, minute, second u8, microseconds u32 |
//! | `Year` | u16 |
//! | `String`, `Json` | varint length, UTF-8 bytes (JSON as text) |
//! | `Bytes`, `Bit`, `Geometry` | varint length, bytes (geometry: SRID u32 LE then WKB) |
//! | `Document` | varint length, one BSON document |
//! | `Vector` | varint count, f32 little-endian each |
//!
//! Varints are unsigned LEB128, at most 10 bytes.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::ProtocolError;

/// Largest decimal magnitude in bytes: 10^65 < 2^216, so 27 bytes hold
/// DECIMAL(65); one spare.
pub const MAX_DECIMAL_BYTES: usize = 28;

/// A column's type on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum WireType {
    /// TINYINT.
    Int8 = 1,
    /// SMALLINT.
    Int16 = 2,
    /// INT, MEDIUMINT.
    Int32 = 3,
    /// BIGINT.
    Int64 = 4,
    /// TINYINT UNSIGNED.
    UInt8 = 5,
    /// SMALLINT UNSIGNED.
    UInt16 = 6,
    /// INT UNSIGNED, MEDIUMINT UNSIGNED.
    UInt32 = 7,
    /// BIGINT UNSIGNED.
    UInt64 = 8,
    /// FLOAT.
    Float32 = 9,
    /// DOUBLE.
    Float64 = 10,
    /// DECIMAL, NUMERIC.
    Decimal = 11,
    /// DATE.
    Date = 12,
    /// TIME.
    Time = 13,
    /// DATETIME.
    DateTime = 14,
    /// TIMESTAMP.
    Timestamp = 15,
    /// YEAR.
    Year = 16,
    /// CHAR, VARCHAR, TEXT, ENUM, SET.
    String = 17,
    /// BINARY, VARBINARY, BLOB.
    Bytes = 18,
    /// JSON, as text.
    Json = 19,
    /// BIT.
    Bit = 20,
    /// A document (BSON), from a collection.
    Document = 21,
    /// VECTOR, as f32 values.
    Vector = 22,
    /// Spatial types: SRID and WKB.
    Geometry = 23,
}

impl WireType {
    /// The type for a byte.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadRows`] for a byte this version doesn't define.
    pub fn from_u8(b: u8) -> Result<Self, ProtocolError> {
        Ok(match b {
            1 => Self::Int8,
            2 => Self::Int16,
            3 => Self::Int32,
            4 => Self::Int64,
            5 => Self::UInt8,
            6 => Self::UInt16,
            7 => Self::UInt32,
            8 => Self::UInt64,
            9 => Self::Float32,
            10 => Self::Float64,
            11 => Self::Decimal,
            12 => Self::Date,
            13 => Self::Time,
            14 => Self::DateTime,
            15 => Self::Timestamp,
            16 => Self::Year,
            17 => Self::String,
            18 => Self::Bytes,
            19 => Self::Json,
            20 => Self::Bit,
            21 => Self::Document,
            22 => Self::Vector,
            23 => Self::Geometry,
            b => return Err(ProtocolError::BadRows(format!("unknown wire type {b}"))),
        })
    }

    /// The byte.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// A calendar date. Zero parts are allowed, as MySQL allows `0000-00-00`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Date {
    /// 0..=9999.
    pub year: u16,
    /// 0..=12.
    pub month: u8,
    /// 0..=31.
    pub day: u8,
}

/// A time of day within a date.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct DateTime {
    /// The date.
    pub date: Date,
    /// 0..=23.
    pub hour: u8,
    /// 0..=59.
    pub minute: u8,
    /// 0..=59.
    pub second: u8,
    /// 0..=999,999.
    pub micros: u32,
}

/// A TIME value: a signed duration up to 838:59:59.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Time {
    /// The value is below zero.
    pub negative: bool,
    /// Whole days (TIME's hours above 23 are days times 24 plus `hour`).
    pub days: u32,
    /// 0..=23.
    pub hour: u8,
    /// 0..=59.
    pub minute: u8,
    /// 0..=59.
    pub second: u8,
    /// 0..=999,999.
    pub micros: u32,
}

/// A decimal's unscaled value in sign-and-magnitude form. The scale belongs
/// to the column.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct Decimal {
    /// Below zero. Never set for zero.
    pub negative: bool,
    /// The unscaled magnitude, little-endian, without high zero bytes.
    pub magnitude: Vec<u8>,
}

impl Decimal {
    /// From an unscaled integer.
    #[must_use]
    pub fn from_i128(v: i128) -> Self {
        let mut magnitude = v.unsigned_abs().to_le_bytes().to_vec();
        while magnitude.last() == Some(&0) {
            magnitude.pop();
        }
        Self {
            negative: v < 0,
            magnitude,
        }
    }

    /// The unscaled integer, when it fits.
    #[must_use]
    pub fn to_i128(&self) -> Option<i128> {
        if self.magnitude.len() > 16 {
            return None;
        }
        let mut b = [0u8; 16];
        b[..self.magnitude.len()].copy_from_slice(&self.magnitude);
        let m = i128::try_from(u128::from_le_bytes(b)).ok()?;
        Some(if self.negative { -m } else { m })
    }

    /// Parses decimal text such as `-12.30` at `scale` digits after the
    /// point. Missing fraction digits are zeros; extra ones are an error
    /// (the server rounds before it sends, so a client never needs to).
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadRows`] for text that isn't a decimal, has more
    /// fraction digits than `scale`, or is longer than 65 digits.
    pub fn parse(text: &str, scale: u8) -> Result<Self, ProtocolError> {
        let bad = || ProtocolError::BadRows(format!("bad decimal {text:?} at scale {scale}"));
        let (negative, digits) = match text.as_bytes().first() {
            Some(b'-') => (true, &text[1..]),
            Some(b'+') => (false, &text[1..]),
            _ => (false, text),
        };
        let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
        if int.is_empty() && frac.is_empty() {
            return Err(bad());
        }
        if frac.len() > usize::from(scale) {
            return Err(bad());
        }
        let all = int
            .bytes()
            .chain(frac.bytes())
            .chain(std::iter::repeat_n(b'0', usize::from(scale) - frac.len()));
        // Base-256 little-endian magnitude, multiplied by 10 per digit.
        let mut mag: Vec<u8> = Vec::new();
        let mut count = 0usize;
        for d in all {
            if !d.is_ascii_digit() {
                return Err(bad());
            }
            count += 1;
            if count > 65 {
                return Err(bad());
            }
            let mut carry = u16::from(d - b'0');
            for byte in &mut mag {
                let v = u16::from(*byte) * 10 + carry;
                *byte = v.to_le_bytes()[0];
                carry = v >> 8;
            }
            if carry > 0 {
                mag.push(carry.to_le_bytes()[0]);
            }
        }
        while mag.last() == Some(&0) {
            mag.pop();
        }
        Ok(Self {
            negative: negative && !mag.is_empty(),
            magnitude: mag,
        })
    }

    /// The value as text with `scale` digits after the point.
    #[must_use]
    pub fn to_text(&self, scale: u8) -> String {
        // Repeated division by 10 of the base-256 magnitude.
        let mut mag = self.magnitude.clone();
        let mut digits = Vec::new();
        while mag.iter().any(|b| *b != 0) {
            let mut rem = 0u16;
            for byte in mag.iter_mut().rev() {
                let v = (rem << 8) | u16::from(*byte);
                *byte = (v / 10).to_le_bytes()[0];
                rem = v % 10;
            }
            digits.push(b'0' + rem.to_le_bytes()[0]);
        }
        let scale = usize::from(scale);
        while digits.len() <= scale {
            digits.push(b'0');
        }
        digits.reverse();
        let (int, frac) = digits.split_at(digits.len() - scale);
        let mut s = String::with_capacity(digits.len() + 2);
        if self.negative {
            s.push('-');
        }
        s.push_str(std::str::from_utf8(int).unwrap_or("0"));
        if scale > 0 {
            s.push('.');
            s.push_str(std::str::from_utf8(frac).unwrap_or(""));
        }
        s
    }
}

/// One value of a row.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL NULL, for any column type.
    Null,
    /// The signed integer types.
    Int(i64),
    /// The unsigned integer types.
    UInt(u64),
    /// FLOAT.
    Float32(f32),
    /// DOUBLE.
    Float64(f64),
    /// DECIMAL.
    Decimal(Decimal),
    /// DATE.
    Date(Date),
    /// TIME.
    Time(Time),
    /// DATETIME and TIMESTAMP.
    DateTime(DateTime),
    /// YEAR.
    Year(u16),
    /// String and JSON text.
    Text(String),
    /// Bytes, BIT, geometry, documents.
    Bytes(Bytes),
    /// VECTOR.
    Vector(Vec<f32>),
}

fn mismatch(t: WireType, v: &Value) -> ProtocolError {
    ProtocolError::BadRows(format!("a {v:?} doesn't fit a {t:?} column"))
}

fn put_varint(dst: &mut BytesMut, mut v: u64) {
    while v >= 0x80 {
        dst.put_u8(v.to_le_bytes()[0] | 0x80);
        v >>= 7;
    }
    dst.put_u8(v.to_le_bytes()[0]);
}

fn get_varint(src: &mut &[u8]) -> Result<u64, ProtocolError> {
    let mut v = 0u64;
    for i in 0..10 {
        let Some(&b) = src.first() else {
            return Err(ProtocolError::BadRows("truncated varint".into()));
        };
        src.advance(1);
        let part = u64::from(b & 0x7f);
        if i == 9 && part > 1 {
            return Err(ProtocolError::BadRows("varint over 64 bits".into()));
        }
        v |= part << (7 * i);
        if b & 0x80 == 0 {
            return Ok(v);
        }
    }
    Err(ProtocolError::BadRows("varint over 10 bytes".into()))
}

fn put_len(dst: &mut BytesMut, n: usize) {
    put_varint(dst, u64::try_from(n).unwrap_or(u64::MAX));
}

fn put_date(dst: &mut BytesMut, d: Date) {
    dst.put_u16_le(d.year);
    dst.put_u8(d.month);
    dst.put_u8(d.day);
}

/// Writes rows of a fixed column list into one batch.
#[derive(Debug)]
pub struct RowEncoder {
    types: Vec<WireType>,
    rows: u64,
    body: BytesMut,
}

impl RowEncoder {
    /// An encoder for rows of these column types.
    #[must_use]
    pub fn new(types: Vec<WireType>) -> Self {
        Self {
            types,
            rows: 0,
            body: BytesMut::new(),
        }
    }

    /// Rows written so far.
    #[must_use]
    pub const fn rows(&self) -> u64 {
        self.rows
    }

    /// Bytes written so far, without the row count. A sender ends the batch
    /// when this reaches its limit (1 MiB) or the row count reaches
    /// `native.batch_rows`.
    #[must_use]
    pub fn len(&self) -> usize {
        self.body.len()
    }

    /// No rows yet.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Appends one row.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadRows`] when the row has the wrong number of values,
    /// a value doesn't fit its column's type (an integer out of the column's
    /// range included), or a decimal is over [`MAX_DECIMAL_BYTES`]. The batch
    /// is unchanged then.
    pub fn push(&mut self, row: &[Value]) -> Result<(), ProtocolError> {
        if row.len() != self.types.len() {
            return Err(ProtocolError::BadRows(format!(
                "a row of {} values for {} columns",
                row.len(),
                self.types.len()
            )));
        }
        let start = self.body.len();
        if let Err(e) = self.push_values(row) {
            self.body.truncate(start);
            return Err(e);
        }
        self.rows += 1;
        Ok(())
    }

    fn push_values(&mut self, row: &[Value]) -> Result<(), ProtocolError> {
        let mut bitmap = vec![0u8; self.types.len().div_ceil(8)];
        for (c, v) in row.iter().enumerate() {
            if matches!(v, Value::Null) {
                bitmap[c / 8] |= 1 << (c % 8);
            }
        }
        self.body.put_slice(&bitmap);
        for (&t, v) in self.types.iter().zip(row) {
            if !matches!(v, Value::Null) {
                encode_value(&mut self.body, t, v)?;
            }
        }
        Ok(())
    }

    /// Starts a row written value by value, in column order, straight into
    /// the batch: no [`Value`] per value, and text and bytes are copied once.
    /// The row counts once [`RowWriter::finish`] accepts it; a writer dropped
    /// before that (after an error, say) leaves the batch unchanged.
    pub fn row(&mut self) -> RowWriter<'_> {
        let start = self.body.len();
        self.body.put_bytes(0, self.types.len().div_ceil(8));
        RowWriter {
            enc: self,
            start,
            col: 0,
            done: false,
        }
    }

    /// The batch: the row count, then the rows. The encoder starts again
    /// empty, for the next batch.
    pub fn finish(&mut self) -> Bytes {
        let mut out = BytesMut::with_capacity(self.body.len() + 10);
        put_varint(&mut out, self.rows);
        out.put_slice(&self.body);
        self.body.clear();
        self.rows = 0;
        out.freeze()
    }
}

/// One row of a [`RowEncoder`], written value by value ([`RowEncoder::row`]).
/// Its bytes are the ones [`RowEncoder::push`] writes for the same values.
#[derive(Debug)]
pub struct RowWriter<'a> {
    enc: &'a mut RowEncoder,
    /// Where the row's NULL bitmap starts in the batch.
    start: usize,
    /// The next column.
    col: usize,
    done: bool,
}

impl RowWriter<'_> {
    fn next_type(&self) -> Result<WireType, ProtocolError> {
        self.enc.types.get(self.col).copied().ok_or_else(|| {
            ProtocolError::BadRows(format!(
                "a row of more than {} values for {} columns",
                self.col,
                self.enc.types.len()
            ))
        })
    }

    /// The next column is NULL.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadRows`] when every column has its value already.
    pub fn null(&mut self) -> Result<(), ProtocolError> {
        self.next_type()?;
        let c = self.col;
        self.enc.body[self.start + c / 8] |= 1 << (c % 8);
        self.col += 1;
        Ok(())
    }

    /// The next column's value, checked as [`RowEncoder::push`] checks it.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadRows`] when the value doesn't fit the column's
    /// type, or every column has its value already.
    pub fn value(&mut self, v: &Value) -> Result<(), ProtocolError> {
        if matches!(v, Value::Null) {
            return self.null();
        }
        let t = self.next_type()?;
        encode_value(&mut self.enc.body, t, v)?;
        self.col += 1;
        Ok(())
    }

    /// The next column's text, for a `String` or `Json` column (as
    /// [`Value::Text`], without the `String`).
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadRows`] for a column of another type, or when
    /// every column has its value already.
    pub fn text(&mut self, s: &str) -> Result<(), ProtocolError> {
        let t = self.next_type()?;
        if !matches!(t, WireType::String | WireType::Json) {
            return Err(mismatch(t, &Value::Text(s.to_owned())));
        }
        put_len(&mut self.enc.body, s.len());
        self.enc.body.put_slice(s.as_bytes());
        self.col += 1;
        Ok(())
    }

    /// The next column's bytes, for a `Bytes`, `Bit`, `Geometry` or
    /// `Document` column (as [`Value::Bytes`], without the copy).
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadRows`] for a column of another type, or when
    /// every column has its value already.
    pub fn bytes(&mut self, b: &[u8]) -> Result<(), ProtocolError> {
        let t = self.next_type()?;
        if !matches!(
            t,
            WireType::Bytes | WireType::Bit | WireType::Geometry | WireType::Document
        ) {
            return Err(mismatch(t, &Value::Bytes(Bytes::copy_from_slice(b))));
        }
        put_len(&mut self.enc.body, b.len());
        self.enc.body.put_slice(b);
        self.col += 1;
        Ok(())
    }

    /// Ends the row: it counts in the batch.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::BadRows`] when a column has no value; the batch is
    /// unchanged then.
    pub fn finish(mut self) -> Result<(), ProtocolError> {
        if self.col != self.enc.types.len() {
            return Err(ProtocolError::BadRows(format!(
                "a row of {} values for {} columns",
                self.col,
                self.enc.types.len()
            )));
        }
        self.done = true;
        self.enc.rows += 1;
        Ok(())
    }
}

impl Drop for RowWriter<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.enc.body.truncate(self.start);
        }
    }
}

#[allow(clippy::too_many_lines)] // one arm per wire type reads best together
fn encode_value(dst: &mut BytesMut, t: WireType, v: &Value) -> Result<(), ProtocolError> {
    let range = || ProtocolError::BadRows(format!("{v:?} is out of a {t:?} column's range"));
    match (t, v) {
        (WireType::Int8, Value::Int(i)) => dst.put_i8(i8::try_from(*i).map_err(|_| range())?),
        (WireType::Int16, Value::Int(i)) => {
            dst.put_i16_le(i16::try_from(*i).map_err(|_| range())?);
        }
        (WireType::Int32, Value::Int(i)) => {
            dst.put_i32_le(i32::try_from(*i).map_err(|_| range())?);
        }
        (WireType::Int64, Value::Int(i)) => dst.put_i64_le(*i),
        (WireType::UInt8, Value::UInt(u)) => dst.put_u8(u8::try_from(*u).map_err(|_| range())?),
        (WireType::UInt16, Value::UInt(u)) => {
            dst.put_u16_le(u16::try_from(*u).map_err(|_| range())?);
        }
        (WireType::UInt32, Value::UInt(u)) => {
            dst.put_u32_le(u32::try_from(*u).map_err(|_| range())?);
        }
        (WireType::UInt64, Value::UInt(u)) => dst.put_u64_le(*u),
        (WireType::Float32, Value::Float32(f)) => dst.put_f32_le(*f),
        (WireType::Float64, Value::Float64(f)) => dst.put_f64_le(*f),
        (WireType::Decimal, Value::Decimal(d)) => {
            let n = d.magnitude.len();
            if n > MAX_DECIMAL_BYTES || d.magnitude.last() == Some(&0) {
                return Err(range());
            }
            let n = u8::try_from(n).map_err(|_| range())?;
            let sign = if d.negative && n > 0 { 0x80 } else { 0 };
            dst.put_u8(sign | n);
            dst.put_slice(&d.magnitude);
        }
        (WireType::Date, Value::Date(d)) => put_date(dst, *d),
        (WireType::Time, Value::Time(x)) => {
            dst.put_u8(u8::from(x.negative));
            dst.put_u32_le(x.days);
            dst.put_u8(x.hour);
            dst.put_u8(x.minute);
            dst.put_u8(x.second);
            dst.put_u32_le(x.micros);
        }
        (WireType::DateTime | WireType::Timestamp, Value::DateTime(x)) => {
            put_date(dst, x.date);
            dst.put_u8(x.hour);
            dst.put_u8(x.minute);
            dst.put_u8(x.second);
            dst.put_u32_le(x.micros);
        }
        (WireType::Year, Value::Year(y)) => dst.put_u16_le(*y),
        (WireType::String | WireType::Json, Value::Text(s)) => {
            put_len(dst, s.len());
            dst.put_slice(s.as_bytes());
        }
        (
            WireType::Bytes | WireType::Bit | WireType::Geometry | WireType::Document,
            Value::Bytes(b),
        ) => {
            put_len(dst, b.len());
            dst.put_slice(b);
        }
        (WireType::Vector, Value::Vector(xs)) => {
            put_len(dst, xs.len());
            for x in xs {
                dst.put_f32_le(*x);
            }
        }
        _ => return Err(mismatch(t, v)),
    }
    Ok(())
}

/// Reads the rows of one batch.
///
/// # Errors
///
/// [`ProtocolError::BadRows`] when the bytes are truncated, have bytes left
/// over, set NULL bits past the last column, hold text that isn't UTF-8, or
/// declare more rows or longer values than the batch holds.
pub fn decode_batch(types: &[WireType], batch: &[u8]) -> Result<Vec<Vec<Value>>, ProtocolError> {
    let mut src = batch;
    let count = get_varint(&mut src)?;
    // Rows of no columns take no bytes, so their count is unbounded: allow
    // the one empty row a statement without parameters sends.
    if types.is_empty() && count > 1 {
        return Err(ProtocolError::BadRows(format!(
            "{count} rows of no columns"
        )));
    }
    // Every row takes at least its bitmap byte (or nothing for zero columns,
    // which then can't hold values): never trust the count for allocation.
    let min_row = types.len().div_ceil(8).max(1);
    let cap = usize::try_from(count)
        .unwrap_or(usize::MAX)
        .min(src.len() / min_row);
    let mut rows = Vec::with_capacity(cap);
    for _ in 0..count {
        rows.push(decode_row(types, &mut src)?);
    }
    if !src.is_empty() {
        return Err(ProtocolError::BadRows(format!(
            "{} bytes after the last row",
            src.len()
        )));
    }
    Ok(rows)
}

fn decode_row(types: &[WireType], src: &mut &[u8]) -> Result<Vec<Value>, ProtocolError> {
    let nbytes = types.len().div_ceil(8);
    let bitmap = take(src, nbytes)?;
    let spare = types.len() % 8;
    if spare != 0 && bitmap[nbytes - 1] >> spare != 0 {
        return Err(ProtocolError::BadRows(
            "NULL bit past the last column".into(),
        ));
    }
    let mut row = Vec::with_capacity(types.len());
    for (c, &t) in types.iter().enumerate() {
        if bitmap[c / 8] & (1 << (c % 8)) != 0 {
            row.push(Value::Null);
        } else {
            row.push(decode_value(t, src)?);
        }
    }
    Ok(row)
}

fn take<'a>(src: &mut &'a [u8], n: usize) -> Result<&'a [u8], ProtocolError> {
    if src.len() < n {
        return Err(ProtocolError::BadRows(format!(
            "truncated: {n} bytes wanted, {} left",
            src.len()
        )));
    }
    let (head, rest) = src.split_at(n);
    *src = rest;
    Ok(head)
}

fn take_array<const N: usize>(src: &mut &[u8]) -> Result<[u8; N], ProtocolError> {
    let b = take(src, N)?;
    let mut a = [0u8; N];
    a.copy_from_slice(b);
    Ok(a)
}

fn take_len<'a>(src: &mut &'a [u8]) -> Result<&'a [u8], ProtocolError> {
    let n = get_varint(src)?;
    let n =
        usize::try_from(n).map_err(|_| ProtocolError::BadRows(format!("length {n} too large")))?;
    take(src, n)
}

fn get_date(src: &mut &[u8]) -> Result<Date, ProtocolError> {
    let b: [u8; 4] = take_array(src)?;
    Ok(Date {
        year: u16::from_le_bytes([b[0], b[1]]),
        month: b[2],
        day: b[3],
    })
}

fn decode_value(t: WireType, src: &mut &[u8]) -> Result<Value, ProtocolError> {
    Ok(match t {
        WireType::Int8 => Value::Int(i64::from(i8::from_le_bytes(take_array(src)?))),
        WireType::Int16 => Value::Int(i64::from(i16::from_le_bytes(take_array(src)?))),
        WireType::Int32 => Value::Int(i64::from(i32::from_le_bytes(take_array(src)?))),
        WireType::Int64 => Value::Int(i64::from_le_bytes(take_array(src)?)),
        WireType::UInt8 => Value::UInt(u64::from(u8::from_le_bytes(take_array(src)?))),
        WireType::UInt16 => Value::UInt(u64::from(u16::from_le_bytes(take_array(src)?))),
        WireType::UInt32 => Value::UInt(u64::from(u32::from_le_bytes(take_array(src)?))),
        WireType::UInt64 => Value::UInt(u64::from_le_bytes(take_array(src)?)),
        WireType::Float32 => Value::Float32(f32::from_le_bytes(take_array(src)?)),
        WireType::Float64 => Value::Float64(f64::from_le_bytes(take_array(src)?)),
        WireType::Decimal => {
            let [head] = take_array::<1>(src)?;
            let n = usize::from(head & 0x7f);
            if n > MAX_DECIMAL_BYTES {
                return Err(ProtocolError::BadRows(format!("decimal of {n} bytes")));
            }
            let magnitude = take(src, n)?.to_vec();
            if magnitude.last() == Some(&0) {
                return Err(ProtocolError::BadRows(
                    "decimal with a high zero byte".into(),
                ));
            }
            Value::Decimal(Decimal {
                negative: head & 0x80 != 0 && n > 0,
                magnitude,
            })
        }
        WireType::Date => Value::Date(get_date(src)?),
        WireType::Time => {
            let b: [u8; 12] = take_array(src)?;
            Value::Time(Time {
                negative: b[0] != 0,
                days: u32::from_le_bytes([b[1], b[2], b[3], b[4]]),
                hour: b[5],
                minute: b[6],
                second: b[7],
                micros: u32::from_le_bytes([b[8], b[9], b[10], b[11]]),
            })
        }
        WireType::DateTime | WireType::Timestamp => {
            let date = get_date(src)?;
            let b: [u8; 7] = take_array(src)?;
            Value::DateTime(DateTime {
                date,
                hour: b[0],
                minute: b[1],
                second: b[2],
                micros: u32::from_le_bytes([b[3], b[4], b[5], b[6]]),
            })
        }
        WireType::Year => Value::Year(u16::from_le_bytes(take_array(src)?)),
        WireType::String | WireType::Json => {
            let b = take_len(src)?;
            let s = std::str::from_utf8(b)
                .map_err(|e| ProtocolError::BadRows(format!("text isn't UTF-8: {e}")))?;
            Value::Text(s.to_owned())
        }
        WireType::Bytes | WireType::Bit | WireType::Geometry | WireType::Document => {
            Value::Bytes(Bytes::copy_from_slice(take_len(src)?))
        }
        WireType::Vector => {
            let n = get_varint(src)?;
            let bytes = usize::try_from(n)
                .ok()
                .and_then(|n| n.checked_mul(4))
                .ok_or_else(|| ProtocolError::BadRows(format!("vector of {n} values")))?;
            let b = take(src, bytes)?;
            Value::Vector(
                b.chunks_exact(4)
                    .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                    .collect(),
            )
        }
    })
}

#[cfg(test)]
mod tests;
