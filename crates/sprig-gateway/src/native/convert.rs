//! Between the executor's MySQL-shaped results and the native protocol's
//! messages and row format v1.
//!
//! ```text
//! MySQL column type (+ UNSIGNED, charset)      wire type
//! TINYINT .. BIGINT                            Int8 .. Int64 (UInt8 .. UInt64 unsigned)
//! FLOAT, DOUBLE                                Float32, Float64
//! DECIMAL                                      Decimal at the column's scale
//!                                              (String when the scale isn't fixed, > 30)
//! DATE, TIME, DATETIME, TIMESTAMP, YEAR        Date, Time, DateTime, Timestamp, Year
//! CHAR .. LONGTEXT, ENUM, SET                  String (Bytes in the binary charset)
//! JSON, BIT, GEOMETRY, VECTOR                  Json, Bit, Geometry, Vector
//! ```
//!
//! Text rows (the executor's relay of `COM_QUERY` results) are parsed by
//! the column's wire type; binary rows (prepared statements) map value for
//! value. A value that doesn't fit its column's type fails the request.

use bytes::Bytes;
use sprig_common::{SprigCode, SprigError};
use sprig_proto_mysql::command::{BoundParam, ParamValue};
use sprig_proto_mysql::resultset::{ColumnFlags, PARAM_UNSIGNED, column_type as ct};
use sprig_proto_mysql::{ColumnDef, ErrPacket, Persona};
use sprig_proto_native::messages::{self, ColumnType};
use sprig_proto_native::rows::{Date, DateTime, Decimal, Time, Value, WireType, decode_batch};

/// The binary charset (collation 63).
const BINARY_CHARSET: u16 = 63;

/// The largest fixed DECIMAL scale; MySQL marks a scale it can't fix with
/// 31 or more.
const MAX_DECIMAL_SCALE: u8 = 30;

/// How a result column travels: its wire type and its scale (DECIMAL
/// digits after the point; fractional-second digits for temporal types).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ColumnWire {
    pub(super) wire: WireType,
    pub(super) scale: u8,
}

/// The wire type and scale of a column the executor describes.
pub(super) fn column_wire(c: &ColumnDef) -> ColumnWire {
    let flags = ColumnFlags::from_bits_truncate(c.flags);
    let unsigned = flags.contains(ColumnFlags::UNSIGNED);
    let binary = c.charset == BINARY_CHARSET;
    let pick = |s: WireType, u: WireType| if unsigned { u } else { s };
    let wire = match c.col_type {
        ct::TINY => pick(WireType::Int8, WireType::UInt8),
        ct::SHORT => pick(WireType::Int16, WireType::UInt16),
        ct::LONG | ct::INT24 => pick(WireType::Int32, WireType::UInt32),
        ct::LONGLONG => pick(WireType::Int64, WireType::UInt64),
        ct::FLOAT => WireType::Float32,
        ct::DOUBLE => WireType::Float64,
        ct::DECIMAL | ct::NEWDECIMAL if c.decimals <= MAX_DECIMAL_SCALE => WireType::Decimal,
        // A scale MySQL can't fix travels as text; a NULL column (every
        // value NULL, marked binary) as text too.
        ct::DECIMAL | ct::NEWDECIMAL | ct::NULL => WireType::String,
        ct::DATE | ct::NEWDATE => WireType::Date,
        ct::TIME | ct::TIME2 => WireType::Time,
        ct::DATETIME | ct::DATETIME2 => WireType::DateTime,
        ct::TIMESTAMP | ct::TIMESTAMP2 => WireType::Timestamp,
        ct::YEAR => WireType::Year,
        ct::JSON => WireType::Json,
        ct::BIT => WireType::Bit,
        ct::GEOMETRY => WireType::Geometry,
        ct::VECTOR => WireType::Vector,
        _ if binary => WireType::Bytes,
        _ => WireType::String,
    };
    let scale = match wire {
        WireType::Decimal
        | WireType::Time
        | WireType::DateTime
        | WireType::Timestamp
        | WireType::Float32
        | WireType::Float64 => c.decimals.min(MAX_DECIMAL_SCALE),
        _ => 0,
    };
    ColumnWire { wire, scale }
}

/// The `Column` message of a column the executor describes.
pub(super) fn column(c: &ColumnDef) -> messages::Column {
    let s = |b: &Bytes| String::from_utf8_lossy(b).into_owned();
    let w = column_wire(c);
    let flags = ColumnFlags::from_bits_truncate(c.flags);
    messages::Column {
        name: s(&c.name),
        original_name: s(&c.org_name),
        table: s(&c.org_table),
        database: s(&c.schema),
        r#type: ColumnType::from_wire(w.wire).into(),
        sql_type: sprig_api::results::type_name(u32::from(c.col_type)).to_ascii_lowercase(),
        scale: u32::from(w.scale),
        collation: String::new(),
        nullable: !flags.contains(ColumnFlags::NOT_NULL),
        primary_key: flags.contains(ColumnFlags::PRI_KEY),
        auto_increment: flags.contains(ColumnFlags::AUTO_INCREMENT),
    }
}

fn bad(what: &str, t: WireType, v: &[u8]) -> String {
    let shown: String = String::from_utf8_lossy(v).chars().take(40).collect();
    format!("{what}: {shown:?} doesn't read as {t:?}")
}

fn num<T: std::str::FromStr>(t: WireType, v: &[u8]) -> Result<T, String> {
    std::str::from_utf8(v)
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(|| bad("a number", t, v))
}

/// `YYYY-MM-DD`.
fn date(s: &str) -> Option<Date> {
    let mut p = s.splitn(3, '-');
    let year = p.next()?.parse().ok()?;
    let month = p.next()?.parse().ok()?;
    let day = p.next()?.parse().ok()?;
    Some(Date { year, month, day })
}

/// `SS[.ffffff]`: the seconds and the microseconds.
fn seconds(s: &str) -> Option<(u8, u32)> {
    let (sec, frac) = s.split_once('.').unwrap_or((s, ""));
    if frac.len() > 6 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut micros = 0u32;
    for i in 0..6 {
        let d = frac.as_bytes().get(i).map_or(0, |b| u32::from(b - b'0'));
        micros = micros * 10 + d;
    }
    Some((sec.parse().ok()?, micros))
}

/// `YYYY-MM-DD[ HH:MM:SS[.ffffff]]`.
fn date_time(s: &str) -> Option<DateTime> {
    let (d, t) = s.split_once([' ', 'T']).unwrap_or((s, "00:00:00"));
    let mut p = t.splitn(3, ':');
    let hour = p.next()?.parse().ok()?;
    let minute = p.next()?.parse().ok()?;
    let (second, micros) = seconds(p.next()?)?;
    Some(DateTime {
        date: date(d)?,
        hour,
        minute,
        second,
        micros,
    })
}

/// `[-]H+:MM:SS[.ffffff]`, hours up to 838 and beyond 24.
fn time(s: &str) -> Option<Time> {
    let (negative, s) = s.strip_prefix('-').map_or((false, s), |r| (true, r));
    let mut p = s.splitn(3, ':');
    let hours: u32 = p.next()?.parse().ok()?;
    let minute = p.next()?.parse().ok()?;
    let (second, micros) = seconds(p.next()?)?;
    Some(Time {
        negative,
        days: hours / 24,
        hour: u8::try_from(hours % 24).ok()?,
        minute,
        second,
        micros,
    })
}

fn text(v: &[u8]) -> String {
    match std::str::from_utf8(v) {
        Ok(s) => s.to_owned(),
        Err(_) => String::from_utf8_lossy(v).into_owned(),
    }
}

fn vector(t: WireType, v: &[u8]) -> Result<Value, String> {
    if !v.len().is_multiple_of(4) {
        return Err(bad("a vector", t, v));
    }
    Ok(Value::Vector(
        v.chunks_exact(4)
            .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect(),
    ))
}

/// One text-protocol value (`None`: NULL) as a value of column `c`.
///
/// # Errors
/// The text doesn't read as the column's type.
pub(super) fn from_text(c: ColumnWire, v: Option<&[u8]>) -> Result<Value, String> {
    let Some(v) = v else {
        return Ok(Value::Null);
    };
    let t = c.wire;
    let s = || std::str::from_utf8(v).map_err(|_| bad("text", t, v));
    Ok(match t {
        WireType::Int8 | WireType::Int16 | WireType::Int32 | WireType::Int64 => {
            Value::Int(num(t, v)?)
        }
        WireType::UInt8 | WireType::UInt16 | WireType::UInt32 | WireType::UInt64 => {
            Value::UInt(num(t, v)?)
        }
        WireType::Float32 => Value::Float32(num(t, v)?),
        WireType::Float64 => Value::Float64(num(t, v)?),
        WireType::Year => Value::Year(num(t, v)?),
        WireType::Decimal => {
            Value::Decimal(Decimal::parse(s()?.trim(), c.scale).map_err(|e| e.to_string())?)
        }
        WireType::Date => Value::Date(date(s()?).ok_or_else(|| bad("a date", t, v))?),
        WireType::DateTime | WireType::Timestamp => {
            Value::DateTime(date_time(s()?).ok_or_else(|| bad("a date and time", t, v))?)
        }
        WireType::Time => Value::Time(time(s()?).ok_or_else(|| bad("a time", t, v))?),
        WireType::String | WireType::Json => Value::Text(text(v)),
        WireType::Bytes | WireType::Bit | WireType::Geometry | WireType::Document => {
            Value::Bytes(Bytes::copy_from_slice(v))
        }
        WireType::Vector => vector(t, v)?,
    })
}

fn date_of(d: &sprig_proto_mysql::resultset::DateTime) -> Date {
    Date {
        year: d.year,
        month: d.month,
        day: d.day,
    }
}

/// One binary-protocol value as a value of column `c`.
///
/// # Errors
/// The value doesn't fit the column's type.
pub(super) fn from_binary(c: ColumnWire, v: &sprig_proto_mysql::Value) -> Result<Value, String> {
    use sprig_proto_mysql::Value as M;
    let t = c.wire;
    let misfit = || format!("a {v:?} doesn't fit a {t:?} column");
    Ok(match (t, v) {
        (_, M::Null) => Value::Null,
        (_, M::Bytes(b)) => from_text(c, Some(b))?,
        (WireType::Int8 | WireType::Int16 | WireType::Int32 | WireType::Int64, M::Int(i)) => {
            Value::Int(*i)
        }
        (WireType::Int8 | WireType::Int16 | WireType::Int32 | WireType::Int64, M::UInt(u)) => {
            Value::Int(i64::try_from(*u).map_err(|_| misfit())?)
        }
        (WireType::UInt8 | WireType::UInt16 | WireType::UInt32 | WireType::UInt64, M::UInt(u)) => {
            Value::UInt(*u)
        }
        (WireType::UInt8 | WireType::UInt16 | WireType::UInt32 | WireType::UInt64, M::Int(i)) => {
            Value::UInt(u64::try_from(*i).map_err(|_| misfit())?)
        }
        (WireType::Year, M::Int(i)) => Value::Year(u16::try_from(*i).map_err(|_| misfit())?),
        (WireType::Year, M::UInt(u)) => Value::Year(u16::try_from(*u).map_err(|_| misfit())?),
        (WireType::Float32, M::Float(f)) => Value::Float32(*f),
        #[allow(clippy::cast_possible_truncation)] // a DOUBLE sent for a FLOAT column
        (WireType::Float32, M::Double(f)) => Value::Float32(*f as f32),
        (WireType::Float64, M::Double(f)) => Value::Float64(*f),
        (WireType::Float64, M::Float(f)) => Value::Float64(f64::from(*f)),
        (WireType::Date, M::DateTime(d)) => Value::Date(date_of(d)),
        (WireType::DateTime | WireType::Timestamp, M::DateTime(d)) => Value::DateTime(DateTime {
            date: date_of(d),
            hour: d.hour,
            minute: d.minute,
            second: d.second,
            micros: d.micro,
        }),
        (WireType::Time, M::Time(x)) => Value::Time(Time {
            negative: x.negative,
            days: x.days,
            hour: x.hour,
            minute: x.minute,
            second: x.second,
            micros: x.micro,
        }),
        _ => return Err(misfit()),
    })
}

fn param(param_type: u16, value: sprig_proto_mysql::Value) -> BoundParam {
    BoundParam {
        param_type,
        name: Bytes::new(),
        value: ParamValue::Value(value),
    }
}

fn mysql_date(d: Date) -> sprig_proto_mysql::resultset::DateTime {
    sprig_proto_mysql::resultset::DateTime {
        year: d.year,
        month: d.month,
        day: d.day,
        ..Default::default()
    }
}

/// A request's parameters (`SqlRequest.param_types`, `param_scales`,
/// `params`) as `COM_STMT_EXECUTE` parameters.
///
/// # Errors
/// 39150 when the types are unknown, the bytes aren't one row of them, or
/// a value doesn't fit its type.
pub(super) fn bind_params(
    types: &[i32],
    scales: &[u32],
    bytes: &[u8],
) -> Result<Vec<BoundParam>, SprigError> {
    use sprig_proto_mysql::Value as M;
    let bad = |m: String| SprigError::new(SprigCode::NativeProtocol, m);
    if types.is_empty() && bytes.is_empty() {
        return Ok(Vec::new());
    }
    let wires = messages::wire_types(types).map_err(|e| bad(e.to_string()))?;
    let mut rows = decode_batch(&wires, bytes).map_err(|e| bad(e.to_string()))?;
    if rows.len() != 1 {
        return Err(bad(format!(
            "parameters must be one row of row format v1, not {}",
            rows.len()
        )));
    }
    let row = rows.pop().unwrap_or_default();
    let mut out = Vec::with_capacity(row.len());
    for (i, (t, v)) in wires.iter().zip(row).enumerate() {
        let scale = scales
            .get(i)
            .map_or(0, |s| u8::try_from(*s).unwrap_or(u8::MAX));
        let p = match (*t, v) {
            (_, Value::Null) => param(u16::from(ct::NULL), M::Null),
            (_, Value::Int(i)) => param(u16::from(ct::LONGLONG), M::Int(i)),
            (_, Value::UInt(u)) => param(u16::from(ct::LONGLONG) | PARAM_UNSIGNED, M::UInt(u)),
            (_, Value::Float32(f)) => param(u16::from(ct::FLOAT), M::Float(f)),
            (_, Value::Float64(f)) => param(u16::from(ct::DOUBLE), M::Double(f)),
            (_, Value::Decimal(d)) => {
                if scale > MAX_DECIMAL_SCALE {
                    return Err(bad(format!("parameter {i}: scale {scale} is over 30")));
                }
                param(
                    u16::from(ct::NEWDECIMAL),
                    M::Bytes(Bytes::from(d.to_text(scale))),
                )
            }
            (_, Value::Date(d)) => param(u16::from(ct::DATE), M::DateTime(mysql_date(d))),
            (t, Value::DateTime(d)) => param(
                u16::from(if t == WireType::Timestamp {
                    ct::TIMESTAMP
                } else {
                    ct::DATETIME
                }),
                M::DateTime(sprig_proto_mysql::resultset::DateTime {
                    hour: d.hour,
                    minute: d.minute,
                    second: d.second,
                    micro: d.micros,
                    ..mysql_date(d.date)
                }),
            ),
            (_, Value::Time(x)) => param(
                u16::from(ct::TIME),
                M::Time(sprig_proto_mysql::resultset::Time {
                    negative: x.negative,
                    days: x.days,
                    hour: x.hour,
                    minute: x.minute,
                    second: x.second,
                    micro: x.micros,
                }),
            ),
            (_, Value::Year(y)) => param(u16::from(ct::SHORT), M::Int(i64::from(y))),
            (_, Value::Text(s)) => param(u16::from(ct::VAR_STRING), M::Bytes(Bytes::from(s))),
            (_, Value::Bytes(b)) => param(u16::from(ct::BLOB), M::Bytes(b)),
            (_, Value::Vector(v)) => {
                let bytes: Vec<u8> = v.iter().flat_map(|f| f.to_le_bytes()).collect();
                param(u16::from(ct::BLOB), M::Bytes(Bytes::from(bytes)))
            }
        };
        out.push(p);
    }
    Ok(out)
}

/// The `Error` message for `e`: the number, SQLSTATE and text a MySQL 8.4
/// client would see on 3306, the `ER_SPRIG_*` name for SprigDB's codes,
/// and whether a retry may succeed.
pub(super) fn error_message(e: &SprigError) -> messages::Error {
    let mapped = sprig_sql::compat::errmap::for_persona(Persona::MySql84, e);
    let p = ErrPacket::from_error(Persona::MySql84, mapped.as_ref().unwrap_or(e));
    let sprig = (39_000..=39_999)
        .contains(&p.code)
        .then(|| SprigCode::from_number(p.code))
        .flatten();
    let retryable =
        e.retryable || sprig.is_some_and(SprigCode::retryable) || matches!(p.code, 1205 | 1213);
    let retry_after_ms = if retryable {
        retry_after_ms(p.code, &p.message)
    } else {
        0
    };
    messages::Error {
        code: u32::from(p.code),
        name: sprig.map(|c| c.name().to_owned()).unwrap_or_default(),
        sqlstate: String::from_utf8_lossy(&p.sqlstate).into_owned(),
        message: p.message,
        retryable,
        retry_after_ms,
        leader: String::new(),
    }
}

/// How long a client should wait before it retries after a retryable
/// error `code` (0: at once). 39531 names its own delay in its message.
fn retry_after_ms(code: u16, message: &str) -> u32 {
    match code {
        // Admission in steps after an outage: the delay the permit chose.
        39531 => message
            .split("retry in ")
            .nth(1)
            .and_then(|r| r.split(' ').next())
            .and_then(|n| n.parse().ok())
            .unwrap_or(1000),
        // The admission queue, and memory budgets: short waits.
        39002 => 100,
        39003 => 250,
        // Limits and fences that clear in seconds.
        39001 | 39530 | 38702 => 1000,
        // No node took the login: an election is likely running.
        39788 => 500,
        _ => 0,
    }
}

/// Fills `msg.leader` for the errors that name the unit's leader (39110,
/// 39502): `host:port` of the native listener of the node leading
/// `tenant`'s unit, when this node knows it.
pub(super) async fn hint_leader(msg: &mut messages::Error, tenant: Option<u64>) {
    if !matches!(msg.code, 39110 | 39502) {
        return;
    }
    if let Some(t) = tenant {
        msg.leader = leader_addr(t).await;
    }
}

/// `host:port` of the native listener of the node leading `tenant`'s
/// unit, from the node registry; empty when unknown (one node, an
/// election running, or the registry slow to answer).
async fn leader_addr(tenant: u64) -> String {
    let crate::node_engine::UnitLeader::Node(n) = crate::node_engine::tenant_leader(tenant) else {
        return String::new();
    };
    let Some(host) = crate::forward::host() else {
        return String::new();
    };
    let Ok(Ok(recs)) =
        tokio::time::timeout(std::time::Duration::from_secs(1), host.peers.gateways()).await
    else {
        return String::new();
    };
    recs.iter()
        .find(|r| r.raft_node == Some(n))
        .and_then(|r| Some(format!("{}:{}", r.addr, r.listeners.get("native")?)))
        .unwrap_or_default()
}
