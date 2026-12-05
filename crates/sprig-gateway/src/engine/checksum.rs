//! `CHECKSUM TABLE` of an engine table (SE1182): the number both servers
//! print for the same rows, worked out black-box from their answers.
//!
//! Each row's checksum is the CRC-32 (IEEE) of the row as the servers lay it
//! out in memory, and the table's is the sum of its rows' modulo 2^32 (so
//! the order of the rows doesn't matter; an empty table is 0):
//!
//! - **A header of null flags.** A table with a variable-length column
//!   (`VARCHAR`, `VARBINARY`, `TEXT`, `BLOB`, `JSON`) has one bit per
//!   nullable column; any other table has one more bit, first, always
//!   set. Bit *k* of byte *k / 8* is set when that column is `NULL`; the
//!   bits past the last are set. No bits, no header.
//! - **Each column, in order:** integers little-endian in their width;
//!   `FLOAT` / `DOUBLE` little-endian IEEE; `DECIMAL` in its packed binary
//!   form; `DATE` 3 bytes little-endian (`day + 32 * month + 512 * year`);
//!   `DATETIME`, `TIMESTAMP` and `TIME` in their packed big-endian forms
//!   with the fraction after; `YEAR` one byte (`year - 1900`); `BIT`
//!   big-endian in `(bits + 7) / 8` bytes; `ENUM` and `SET` little-endian in
//!   their widths; `CHAR(n)` padded with spaces to `n` times the character
//!   set's longest character; `BINARY(n)` as stored; variable-length
//!   values as their bytes (no length).
//! - **`NULL`:** MariaDB leaves the column out; MySQL writes the type's
//!   zero value (spaces for `CHAR`, nothing for variable-length types).
//!   MySQL also reads the header's last byte as all set when the flags fill
//!   it exactly.
//!
//! `JSON` is checksummed as the text the engine keeps (MySQL's own
//! normalized text and MariaDB's text as written can differ from it).

use sprig_engine::row::{ColumnType as T, Value as V};

use super::table::TableDef;

/// The CRC-32 (IEEE 802.3, reflected) lookup table.
const CRC_TABLE: [u32; 256] = {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        #[allow(clippy::cast_possible_truncation)] // i < 256
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                0xEDB8_8320 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
};

/// CRC-32 of `b`.
#[must_use]
pub(crate) fn crc32(b: &[u8]) -> u32 {
    let mut c = !0u32;
    for &x in b {
        c = CRC_TABLE[((c ^ u32::from(x)) & 0xff) as usize] ^ (c >> 8);
    }
    !c
}

/// The columns a checksum reads: the table's own, without the engine's
/// hidden ones.
fn columns(def: &TableDef) -> impl Iterator<Item = (usize, &super::table::Column)> {
    def.columns
        .iter()
        .enumerate()
        .filter(|(_, c)| !sprig_common::names::is_internal_column(&c.name))
}

const fn variable(t: T) -> bool {
    matches!(
        t,
        T::VarChar { .. } | T::VarBinary { .. } | T::Text { .. } | T::Blob { .. } | T::Json
    )
}

/// The bytes of a fraction of `fsp` digits from `micros`.
fn frac(out: &mut Vec<u8>, fsp: u8, micros: u32) {
    match fsp {
        1 | 2 => out.push(u8::try_from(micros / 10_000).unwrap_or(0)),
        3 | 4 => out.extend_from_slice(&u16::try_from(micros / 100).unwrap_or(0).to_be_bytes()),
        5 | 6 => out.extend_from_slice(&micros.to_be_bytes()[1..]),
        _ => {}
    }
}

/// `DECIMAL(p, s)`'s packed binary form: groups of nine digits in four
/// bytes, the leftover digits in the fewest bytes, the first bit flipped,
/// every byte inverted for a negative value.
fn decimal(out: &mut Vec<u8>, precision: u8, scale: u8, int: &[u8], fr: &[u8], negative: bool) {
    const LEFT: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
    let intg = usize::from(precision.saturating_sub(scale));
    let scale = usize::from(scale);
    let start = out.len();
    // Integer digits, right-aligned to `intg`.
    let mut digits: Vec<u8> = vec![0; intg.saturating_sub(int.len())];
    digits.extend_from_slice(&int[int.len().saturating_sub(intg)..]);
    let lead = intg % 9;
    let group = |out: &mut Vec<u8>, d: &[u8], bytes: usize| {
        let v = d.iter().fold(0u32, |a, &x| a * 10 + u32::from(x));
        out.extend_from_slice(&v.to_be_bytes()[4 - bytes..]);
    };
    if lead > 0 {
        group(out, &digits[..lead], LEFT[lead]);
    }
    for c in digits[lead..].chunks(9) {
        group(out, c, 4);
    }
    // Fraction digits, left-aligned to `scale`.
    let mut f: Vec<u8> = fr.iter().copied().take(scale).collect();
    f.resize(scale, 0);
    let full = scale / 9;
    for c in f[..full * 9].chunks(9) {
        group(out, c, 4);
    }
    let rest = scale % 9;
    if rest > 0 {
        group(out, &f[full * 9..], LEFT[rest]);
    }
    if let Some(b) = out.get_mut(start) {
        *b ^= 0x80;
    }
    if negative {
        for b in &mut out[start..] {
            *b = !*b;
        }
    }
}

/// The longest character of a `CHAR` column's set, in bytes.
fn char_width(c: &super::table::Column) -> usize {
    use sprig_engine::keys::collation::Charset;
    match c
        .collation
        .map(sprig_engine::keys::collation::Collation::charset)
    {
        Some(Charset::Utf8mb4) if c.mb3 => 3,
        Some(cs) => cs.mbmaxlen() as usize,
        None => 1,
    }
}

/// One column's bytes; `None` for `NULL` (`mysql`: its zero value
/// instead).
#[allow(clippy::too_many_lines)] // one arm per column type
fn column(out: &mut Vec<u8>, c: &super::table::Column, v: &V) {
    match (&c.ty, v) {
        (T::Int { bytes, .. }, V::Int(i)) => {
            out.extend_from_slice(&i.to_le_bytes()[..usize::from(*bytes)]);
        }
        (T::Int { bytes, .. }, V::UInt(u)) => {
            out.extend_from_slice(&u.to_le_bytes()[..usize::from(*bytes)]);
        }
        (T::Bit { bits }, V::Bit(b)) => {
            let n = usize::from(*bits).div_ceil(8);
            out.extend_from_slice(&b.to_be_bytes()[8 - n..]);
        }
        (T::Decimal { precision, scale }, V::Decimal(d)) => decimal(
            out,
            *precision,
            *scale,
            d.int_digits(),
            d.frac_digits(),
            d.is_negative(),
        ),
        (T::Float, V::Float(f)) => out.extend_from_slice(&f.to_le_bytes()),
        (T::Double, V::Double(f)) => out.extend_from_slice(&f.to_le_bytes()),
        (T::Date, V::Date(d)) => {
            let v = u32::from(d.day) + 32 * u32::from(d.month) + 512 * u32::from(d.year);
            out.extend_from_slice(&v.to_le_bytes()[..3]);
        }
        (T::DateTime { fsp }, V::DateTime(d)) => {
            let ym = u64::from(d.date.year) * 13 + u64::from(d.date.month);
            let ymd = (ym << 5) | u64::from(d.date.day);
            let hms = (u64::from(d.hour) << 12) | (u64::from(d.minute) << 6) | u64::from(d.second);
            let v = ((ymd << 17) | hms) + 0x80_0000_0000;
            out.extend_from_slice(&v.to_be_bytes()[3..]);
            frac(out, *fsp, d.micros);
        }
        (T::Timestamp { fsp }, V::Timestamp(t)) => {
            out.extend_from_slice(&t.seconds.to_be_bytes());
            frac(out, *fsp, t.micros);
        }
        (T::Time { fsp }, V::Time(t)) => {
            let m = t.micros();
            let neg = m < 0;
            let a = m.unsigned_abs();
            let secs = a / 1_000_000;
            let micros = u32::try_from(a % 1_000_000).unwrap_or(0);
            let hms = ((secs / 3600) << 12) | (((secs / 60) % 60) << 6) | (secs % 60);
            // The packed value: (hms << 24) + fraction, signed, offset.
            let units: i64 = match fsp {
                1 | 2 => i64::from(micros / 10_000),
                3 | 4 => i64::from(micros / 100),
                5 | 6 => i64::from(micros),
                _ => 0,
            };
            let (fbytes, scale): (usize, i64) = match fsp {
                1 | 2 => (1, 1 << 8),
                3 | 4 => (2, 1 << 16),
                5 | 6 => (3, 1 << 24),
                _ => (0, 1),
            };
            let mut p = i64::try_from(hms).unwrap_or(0) * scale + units;
            if neg {
                p = -p;
            }
            let width = 3 + fbytes;
            let offset = 1i64 << (8 * width - 1);
            let v = u64::try_from(p + offset).unwrap_or(0);
            out.extend_from_slice(&v.to_be_bytes()[8 - width..]);
        }
        (T::Year, V::Year(y)) => out.push(if *y == 0 {
            0
        } else {
            u8::try_from(y.saturating_sub(1900)).unwrap_or(0)
        }),
        (T::Enum { members }, V::Enum(e)) => {
            if *members < 256 {
                out.push(u8::try_from(*e).unwrap_or(0));
            } else {
                out.extend_from_slice(&e.to_le_bytes());
            }
        }
        (T::Set { members }, V::Set(s)) => {
            let n = match usize::from(*members).div_ceil(8) {
                n @ 1..=4 => n,
                _ => 8,
            };
            out.extend_from_slice(&s.to_le_bytes()[..n]);
        }
        (T::Char { chars, .. }, V::Str(s)) => {
            // (SE1858) The set's own bytes, padded with its own space.
            let cs = c
                .collation
                .map_or(sprig_engine::keys::collation::Charset::Binary, |x| {
                    x.charset()
                });
            let own = cs.octets(s);
            out.extend_from_slice(&own);
            let full = usize::from(*chars) * char_width(c);
            let mut space = Vec::with_capacity(2);
            cs.put_char(' ', &mut space);
            let mut have = own.len();
            while have + space.len() <= full && !space.is_empty() {
                out.extend_from_slice(&space);
                have += space.len();
            }
        }
        (_, V::Str(b)) => {
            let cs = c
                .collation
                .map_or(sprig_engine::keys::collation::Charset::Binary, |x| {
                    x.charset()
                });
            out.extend_from_slice(&cs.octets(b));
        }
        (_, V::Bytes(b) | V::Json(b)) => out.extend_from_slice(b),
        _ => {}
    }
}

/// The zero value MySQL writes for a `NULL` column of type `t`.
fn zero(t: T) -> V {
    use sprig_engine::row::{Date, DateTime, Decimal, Time, Timestamp};
    match t {
        T::Int {
            unsigned: false, ..
        } => V::Int(0),
        T::Int { .. } => V::UInt(0),
        T::Bit { .. } => V::Bit(0),
        T::Decimal { .. } => V::Decimal(Decimal::zero()),
        T::Float => V::Float(0.0),
        T::Double => V::Double(0.0),
        T::Date => V::Date(Date::new(0, 0, 0)),
        T::DateTime { .. } => V::DateTime(DateTime {
            date: Date::new(0, 0, 0),
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0,
        }),
        T::Timestamp { .. } => V::Timestamp(Timestamp::new(0, 0)),
        T::Time { .. } => Time::from_micros(0).map_or(V::Null, V::Time),
        T::Year => V::Year(0),
        T::Enum { .. } => V::Enum(0),
        T::Set { .. } => V::Set(0),
        T::Char { .. } => V::Str(bytes::Bytes::new()),
        T::Binary { bytes } => V::Bytes(bytes::Bytes::from(vec![0u8; usize::from(bytes)])),
        _ => V::Null,
    }
}

/// One row's checksum.
#[must_use]
pub(crate) fn row(def: &TableDef, row: &[V], mysql: bool) -> u32 {
    let cols: Vec<_> = columns(def).collect();
    let fixed = !cols.iter().any(|(_, c)| variable(c.ty));
    let nullable: Vec<usize> = cols
        .iter()
        .filter(|(_, c)| c.nullable)
        .map(|(i, _)| *i)
        .collect();
    let bits = nullable.len() + usize::from(fixed);
    let mut out = vec![0xffu8; bits.div_ceil(8)];
    let reserved = usize::from(fixed);
    for (k, i) in nullable.iter().enumerate() {
        let b = k + reserved;
        if !row.get(*i).is_none_or(V::is_null) {
            out[b / 8] &= !(1 << (b % 8));
        }
    }
    // MySQL: when the flags fill their last byte exactly, that byte reads as
    // all set (observed: 7 nullable columns of a fixed-length table, 8 or 16
    // of a variable-length one; MariaDB doesn't).
    if mysql
        && bits > 0
        && bits.is_multiple_of(8)
        && let Some(last) = out.last_mut()
    {
        *last = 0xff;
    }
    for (i, c) in &cols {
        match row.get(*i) {
            Some(v) if !v.is_null() => column(&mut out, c, v),
            _ if mysql => column(&mut out, c, &zero(c.ty)),
            _ => {}
        }
    }
    crc32(&out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_is_ieee() {
        assert_eq!(crc32(b""), 0);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    /// Decimal forms seen on both servers: 1.50 and -1.50 as DECIMAL(10,2).
    #[test]
    fn decimal_packs_as_the_servers_do() {
        let mut v = Vec::new();
        decimal(&mut v, 10, 2, &[1], &[5, 0], false);
        assert_eq!(v, [0x80, 0, 0, 1, 0x32]);
        let mut v = Vec::new();
        decimal(&mut v, 10, 2, &[1], &[5, 0], true);
        assert_eq!(v, [0x7f, 0xff, 0xff, 0xfe, 0xcd]);
        // The header byte and the value: CHECKSUM TABLE of one such row.
        let mut r = vec![0xff];
        r.extend_from_slice(&[0x80, 0, 0, 1, 0x32]);
        assert_eq!(crc32(&r), 892_131_900);
        let mut r = vec![0xff];
        r.extend_from_slice(&[0x7f, 0xff, 0xff, 0xfe, 0xcd]);
        assert_eq!(crc32(&r), 569_589_075);
    }

    /// Rows whose checksums both servers printed (mysql:8.4.13,
    /// mariadb:11.8.10): an INT NOT NULL of 1 and of 2, and their sum.
    #[test]
    fn integer_rows_and_their_sum() {
        let r1 = crc32(&[0xff, 1, 0, 0, 0]);
        let r2 = crc32(&[0xff, 2, 0, 0, 0]);
        assert_eq!(r1, 3_036_305_396);
        assert_eq!(r1.wrapping_add(r2), 1_531_596_814);
    }
}
