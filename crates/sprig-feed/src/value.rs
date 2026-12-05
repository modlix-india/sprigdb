//! Column values of change events.
//!
//! These are the value shapes the change feed's events carry (moved here
//! from the MariaDB binlog reader, `sprig-binlog`, which P3 removed with
//! its decoding). Choices kept from then: `ENUM` and `SET` are numbers;
//! `TIMESTAMP` is epoch seconds (UTC); `DECIMAL` is a string. Strings stay
//! bytes; [`Value::as_str`] gives a `&str` when they are UTF-8.

use std::fmt;

/// One column value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL `NULL`.
    Null,
    /// A signed integer, or an integer whose signedness the source didn't
    /// say.
    Int(i64),
    /// An unsigned integer.
    UInt(u64),
    /// `FLOAT`.
    Float(f32),
    /// `DOUBLE`.
    Double(f64),
    /// `DECIMAL`, as MariaDB prints it: `-12.340`.
    Decimal(String),
    /// `BIT(n)`, right-aligned.
    Bit(u64),
    /// `YEAR`; 0 is `0000`.
    Year(u16),
    /// `DATE`.
    Date(Date),
    /// `TIME`.
    Time(Time),
    /// `DATETIME`.
    DateTime(DateTime),
    /// `TIMESTAMP`, as seconds since the epoch in UTC.
    Timestamp(Timestamp),
    /// `ENUM`, as the 1-based member index (0 is the empty error value).
    Enum(u16),
    /// `SET`, as a bitmap of members (bit 0 is the first member).
    Set(u64),
    /// A character string, in the column's collation (`CHAR`, `VARCHAR`,
    /// `TEXT`, MariaDB `JSON`). Columns logged without collation also land here.
    String(Vec<u8>),
    /// A binary string (`BINARY`, `VARBINARY`, `BLOB`, MariaDB `UUID`,
    /// `INET4`, `INET6`, `VECTOR`).
    Bytes(Vec<u8>),
    /// A spatial value: 4-byte little-endian SRID, then WKB.
    Geometry(Vec<u8>),
}

impl Value {
    /// The bytes of a string, binary or geometry value.
    #[must_use]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::String(b) | Value::Bytes(b) | Value::Geometry(b) => Some(b),
            _ => None,
        }
    }

    /// A string value as `&str`, when its bytes are UTF-8.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(b) | Value::Bytes(b) => std::str::from_utf8(b).ok(),
            _ => None,
        }
    }

    /// Whether this is SQL `NULL`.
    #[must_use]
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
}

/// A `DATE`. Zero parts are allowed (`0000-00-00`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date {
    /// Year, 0 to 9999.
    pub year: u16,
    /// Month, 0 to 12.
    pub month: u8,
    /// Day, 0 to 31.
    pub day: u8,
}

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04}-{:02}-{:02}", self.year, self.month, self.day)
    }
}

/// A `TIME`: a signed duration up to 838:59:59.999999.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Time {
    /// Below zero.
    pub negative: bool,
    /// Hours, 0 to 838.
    pub hours: u16,
    /// Minutes.
    pub minutes: u8,
    /// Seconds.
    pub seconds: u8,
    /// Microseconds.
    pub micros: u32,
    /// Fractional digits of the column, for display.
    pub fsp: u8,
}

impl fmt::Display for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.negative {
            f.write_str("-")?;
        }
        write!(
            f,
            "{:02}:{:02}:{:02}",
            self.hours, self.minutes, self.seconds
        )?;
        write_frac(f, self.micros, self.fsp)
    }
}

/// A `DATETIME`. Zero parts are allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DateTime {
    /// The date part.
    pub date: Date,
    /// Hour.
    pub hour: u8,
    /// Minute.
    pub minute: u8,
    /// Second.
    pub second: u8,
    /// Microseconds.
    pub micros: u32,
    /// Fractional digits of the column, for display.
    pub fsp: u8,
}

impl fmt::Display for DateTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {:02}:{:02}:{:02}",
            self.date, self.hour, self.minute, self.second
        )?;
        write_frac(f, self.micros, self.fsp)
    }
}

/// A `TIMESTAMP`: seconds since 1970-01-01 UTC. Zero is MariaDB's zero
/// timestamp, `0000-00-00 00:00:00`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp {
    /// Seconds since the epoch.
    pub secs: u32,
    /// Microseconds.
    pub micros: u32,
    /// Fractional digits of the column, for display.
    pub fsp: u8,
}

impl Timestamp {
    /// The UTC date and time, as MariaDB shows it under `time_zone = '+00:00'`.
    #[must_use]
    pub fn to_utc(&self) -> DateTime {
        if self.secs == 0 && self.micros == 0 {
            return DateTime {
                date: Date {
                    year: 0,
                    month: 0,
                    day: 0,
                },
                hour: 0,
                minute: 0,
                second: 0,
                micros: 0,
                fsp: self.fsp,
            };
        }
        let days = i64::from(self.secs / 86_400);
        let rem = self.secs % 86_400;
        let (year, month, day) = civil_from_days(days);
        DateTime {
            date: Date { year, month, day },
            hour: narrow(rem / 3600),
            minute: narrow(rem / 60 % 60),
            second: narrow(rem % 60),
            micros: self.micros,
            fsp: self.fsp,
        }
    }
}

impl fmt::Display for Timestamp {
    /// UTC, in MariaDB's text form.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.to_utc().fmt(f)
    }
}

fn write_frac(f: &mut fmt::Formatter<'_>, micros: u32, fsp: u8) -> fmt::Result {
    if fsp == 0 {
        return Ok(());
    }
    let digits = format!("{micros:06}");
    write!(f, ".{}", &digits[..usize::from(fsp.min(6))])
}

fn narrow<T: TryInto<u8>>(v: T) -> u8 {
    v.try_into().unwrap_or(u8::MAX)
}

/// Days since 1970-01-01 to (year, month, day), proleptic Gregorian
/// (Howard Hinnant's algorithm).
fn civil_from_days(z: i64) -> (u16, u8, u8) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (
        u16::try_from(y).unwrap_or(0),
        u8::try_from(m).unwrap_or(0),
        u8::try_from(d).unwrap_or(0),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temporal_values_print_as_sql_does() {
        let ts = Timestamp {
            secs: 1_709_164_800,
            micros: 0,
            fsp: 0,
        };
        assert_eq!(ts.to_string(), "2024-02-29 00:00:00");
        assert_eq!(
            Timestamp {
                secs: 1,
                micros: 500_000,
                fsp: 3
            }
            .to_string(),
            "1970-01-01 00:00:01.500"
        );
        assert_eq!(
            Timestamp {
                secs: 0,
                micros: 0,
                fsp: 0
            }
            .to_string(),
            "0000-00-00 00:00:00"
        );
        let d = Date {
            year: 2024,
            month: 2,
            day: 29,
        };
        assert_eq!(d.to_string(), "2024-02-29");
    }
}
