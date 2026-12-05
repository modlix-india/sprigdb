//! `--protocol native`: SprigDB's own protocol on port 54726, through
//! `sprig-driver`. One connection with one session; SDSQL for every model.
//!
//! - **Login:** SCRAM-SHA-256 with the profile's user (`tenant.user`) and
//!   password; the password never crosses the wire.
//! - **TLS:** from the first byte with ALPN `sprig/1`, verified against
//!   the platform's roots and the profile's `ca_file` (`native_tls = false`
//!   for a listener with TLS off).
//! - **Cancel:** the protocol's `Cancel` frame on the same connection; the
//!   statement answers `cancelled` and the session keeps its state.
//! - **Results:** columns with their SQL types, rows as text (bytes as
//!   base64, documents as relaxed Extended JSON), then affected rows, the
//!   last insert id and warnings.

use std::sync::Arc;

use base64::Engine as _;
use sprig_driver::{
    Column as DColumn, Config, Connection, Login, ResultSet, Session, Tls, Value, WireType,
};

use super::NativeTarget;
use crate::error::{Result, ShellCode, ShellError};
use crate::model::{Cell, Column, EndInfo, ResultEvent, Sink};

/// A connection to the native listener.
pub struct SprigBackend {
    target: NativeTarget,
    conn: Option<Connection>,
    session: Option<Arc<Session>>,
    in_txn: bool,
}

fn driver_error(e: sprig_driver::Error) -> ShellError {
    match e {
        sprig_driver::Error::Server(s)
        | sprig_driver::Error::SessionEnded(s)
        | sprig_driver::Error::Closed(Some(s)) => ShellError::server(s.code, s.name, s.message),
        other => ShellError::shell(ShellCode::Unreachable, other.to_string()),
    }
}

/// A DECIMAL's text: its unscaled magnitude in base 10, with `scale`
/// digits after the point.
fn decimal_text(d: &sprig_driver::Decimal, scale: u32) -> String {
    let mut be: Vec<u8> = d.magnitude.iter().rev().copied().collect();
    let mut digits = Vec::new();
    while be.iter().any(|b| *b != 0) {
        let mut rem = 0u32;
        for b in &mut be {
            let cur = (rem << 8) | u32::from(*b);
            *b = u8::try_from(cur / 10).unwrap_or(0);
            rem = cur % 10;
        }
        digits.push(char::from(b'0' + u8::try_from(rem).unwrap_or(0)));
    }
    let scale = usize::try_from(scale).unwrap_or(0);
    while digits.len() <= scale {
        digits.push('0');
    }
    let mut s: String = digits.iter().rev().collect();
    if scale > 0 {
        s.insert(s.len() - scale, '.');
    }
    if d.negative {
        s.insert(0, '-');
    }
    s
}

/// The fraction of a temporal value with `scale` digits (none at 0).
fn fraction(micros: u32, scale: u32) -> String {
    if scale == 0 {
        return String::new();
    }
    let all = format!("{micros:06}");
    let n = usize::try_from(scale.min(6)).unwrap_or(6);
    format!(".{}", &all[..n])
}

fn date_text(d: sprig_driver::Date) -> String {
    format!("{:04}-{:02}-{:02}", d.year, d.month, d.day)
}

/// A value as the shell shows it.
fn cell(v: &Value, c: &DColumn) -> Cell {
    Some(match v {
        Value::Null => return None,
        Value::Int(i) => i.to_string(),
        Value::UInt(u) => u.to_string(),
        Value::Float32(f) => f.to_string(),
        Value::Float64(f) => f.to_string(),
        Value::Decimal(d) => decimal_text(d, c.scale),
        Value::Date(d) => date_text(*d),
        Value::DateTime(t) => format!(
            "{} {:02}:{:02}:{:02}{}",
            date_text(t.date),
            t.hour,
            t.minute,
            t.second,
            fraction(t.micros, c.scale)
        ),
        Value::Time(t) => format!(
            "{}{:02}:{:02}:{:02}{}",
            if t.negative { "-" } else { "" },
            t.days * 24 + u32::from(t.hour),
            t.minute,
            t.second,
            fraction(t.micros, c.scale)
        ),
        Value::Year(y) => format!("{y:04}"),
        Value::Text(s) => s.clone(),
        Value::Bytes(b) if c.wire == WireType::Document => {
            match bson::Document::from_reader(&mut b.as_ref()) {
                Ok(d) => bson::Bson::Document(d).into_relaxed_extjson().to_string(),
                Err(_) => base64::engine::general_purpose::STANDARD.encode(b),
            }
        }
        Value::Bytes(b) if binary(c) => base64::engine::general_purpose::STANDARD.encode(b),
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        Value::Vector(v) => format!(
            "[{}]",
            v.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",")
        ),
    })
}

/// Cells of this column are base64.
fn binary(c: &DColumn) -> bool {
    matches!(c.wire, WireType::Bytes | WireType::Bit | WireType::Geometry)
}

fn column(c: &DColumn) -> Column {
    Column {
        name: c.name.clone(),
        type_name: c.sql_type.to_ascii_uppercase(),
        binary: binary(c),
    }
}

/// Writes one result set's events.
fn emit(r: &ResultSet, sink: &mut dyn Sink) -> std::io::Result<()> {
    if !r.columns.is_empty() {
        sink.event(ResultEvent::Header(r.columns.iter().map(column).collect()))?;
        for chunk in r.rows.chunks(500) {
            let rows = chunk
                .iter()
                .map(|row| {
                    row.iter()
                        .zip(&r.columns)
                        .map(|(v, c)| cell(v, c))
                        .collect()
                })
                .collect();
            sink.event(ResultEvent::Rows(rows))?;
        }
    }
    sink.event(ResultEvent::End(EndInfo {
        affected: r.affected_rows,
        last_insert_id: r.last_insert_id,
        warnings: r.warnings,
        info: if r.cancelled {
            "cancelled".to_owned()
        } else {
            String::new()
        },
        truncated: r.truncated,
    }))
}

impl SprigBackend {
    fn config(t: &NativeTarget) -> Config {
        let mut cfg = Config::new(
            &t.addr,
            Login::Password {
                user: t.user.clone(),
                password: t.password.clone(),
            },
        );
        cfg.tls = if t.tls {
            Tls::Required {
                server_name: None,
                ca_file: t.ca_file.clone().map(Into::into),
                client_cert: None,
            }
        } else {
            Tls::Off
        };
        cfg.application = Some("sprig".to_owned());
        cfg
    }

    /// Connects and opens the session.
    ///
    /// # Errors
    /// 39987, or the server's login error.
    pub async fn connect(target: NativeTarget) -> Result<Self> {
        let mut b = Self {
            target,
            conn: None,
            session: None,
            in_txn: false,
        };
        b.reconnect().await?;
        Ok(b)
    }

    pub(super) async fn reconnect(&mut self) -> Result<()> {
        self.session = None;
        self.conn = None;
        self.in_txn = false;
        let conn = Connection::connect(&Self::config(&self.target))
            .await
            .map_err(driver_error)?;
        let session = conn
            .session(self.target.database.as_deref())
            .await
            .map_err(driver_error)?;
        self.session = Some(Arc::new(session));
        self.conn = Some(conn);
        Ok(())
    }

    /// Whether the connection can take a statement now.
    fn usable(&self) -> bool {
        self.session.is_some() && self.conn.as_ref().is_some_and(|c| !c.is_closed())
    }

    pub(super) async fn run(&mut self, stmt: &str, sink: &mut dyn Sink) -> Result<()> {
        if !self.usable() {
            self.reconnect().await?;
        }
        let session = self
            .session
            .clone()
            .ok_or_else(|| ShellError::shell(ShellCode::Unreachable, "not connected"))?;
        let sets = match session.query_all(stmt).await {
            Ok(sets) => sets,
            Err(e) => {
                // A session that ended, or a connection that closed (a
                // drain, the tenant moved), reconnects on the next statement.
                if matches!(
                    e,
                    sprig_driver::Error::SessionEnded(_) | sprig_driver::Error::Closed(_)
                ) {
                    self.session = None;
                    self.conn = None;
                    self.in_txn = false;
                }
                return Err(driver_error(e));
            }
        };
        let io = |e: std::io::Error| ShellError::shell(ShellCode::Cancelled, e.to_string());
        for r in &sets {
            emit(r, sink).map_err(io)?;
        }
        if let Some(last) = sets.last() {
            self.in_txn = last.in_transaction;
        }
        Ok(())
    }

    /// After a cancelled statement: the session answered it and keeps its
    /// state, so only a closed connection is opened again.
    pub(super) async fn reset(&mut self) -> Result<()> {
        if self.usable() {
            return Ok(());
        }
        self.reconnect().await
    }

    /// `host:port`.
    #[must_use]
    pub fn addr(&self) -> &str {
        &self.target.addr
    }

    /// Whether a transaction is open.
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        self.in_txn
    }

    /// The session, for cancelling its statement from another task.
    #[must_use]
    pub fn session(&self) -> Option<Arc<Session>> {
        self.session.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(wire: WireType, scale: u32) -> DColumn {
        DColumn {
            name: "c".into(),
            original_name: String::new(),
            table: String::new(),
            database: String::new(),
            sql_type: "x".into(),
            wire,
            scale,
            collation: String::new(),
            nullable: true,
            primary_key: false,
            auto_increment: false,
        }
    }

    #[test]
    fn decimals_read_with_their_scale() {
        let d = |v: i128| sprig_driver::Decimal::from_i128(v);
        assert_eq!(decimal_text(&d(12345), 2), "123.45");
        assert_eq!(decimal_text(&d(-5), 3), "-0.005");
        assert_eq!(decimal_text(&d(0), 0), "0");
        assert_eq!(decimal_text(&d(7), 0), "7");
        assert_eq!(
            decimal_text(&d(i128::MAX), 10),
            "17014118346046923173168730371.5884105727"
        );
    }

    #[test]
    fn values_read_as_the_wire_shows_them() {
        let dt = sprig_driver::DateTime {
            date: sprig_driver::Date {
                year: 2026,
                month: 12,
                day: 5,
            },
            hour: 9,
            minute: 7,
            second: 3,
            micros: 120_000,
        };
        assert_eq!(
            cell(&Value::DateTime(dt), &col(WireType::DateTime, 3)).unwrap(),
            "2026-12-05 09:07:03.120"
        );
        assert_eq!(
            cell(&Value::DateTime(dt), &col(WireType::DateTime, 0)).unwrap(),
            "2026-12-05 09:07:03"
        );
        let t = sprig_driver::Time {
            negative: true,
            days: 1,
            hour: 2,
            minute: 3,
            second: 4,
            micros: 0,
        };
        assert_eq!(
            cell(&Value::Time(t), &col(WireType::Time, 0)).unwrap(),
            "-26:03:04"
        );
        assert_eq!(cell(&Value::Null, &col(WireType::Int64, 0)), None);
        assert_eq!(
            cell(
                &Value::Bytes(bytes_of(b"\x00\xff")),
                &col(WireType::Bytes, 0)
            )
            .unwrap(),
            "AP8="
        );
        assert_eq!(
            cell(&Value::Vector(vec![1.0, 0.5]), &col(WireType::Vector, 0)).unwrap(),
            "[1,0.5]"
        );
    }

    fn bytes_of(b: &'static [u8]) -> bytes::Bytes {
        bytes::Bytes::from_static(b)
    }
}
