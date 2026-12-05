//! Change events' values as JSON: what a change record's `before`,
//! `after` and key carry (`image_json`).
//!
//! `DECIMAL` values are JSON numbers (trailing zeros are lost: `49.90` is
//! `49.9`), or their text when a double can't hold them exactly
//! (`"12345678901234567890.1234567891"`); binary strings and spatial
//! values are base64; temporal values are their SQL text.
//!
//! (`record_of`, which made a change-topic record of a MariaDB binlog feed
//! event, went in P3 slice 18 with that feed.)

use serde_json::{Map, Value as J, json};
use sprig_feed::{Image, Value};

/// A change event's value as JSON.
#[must_use]
pub fn json_of(v: &Value) -> J {
    match v {
        Value::Null => J::Null,
        Value::Int(i) => json!(i),
        Value::UInt(u) => json!(u),
        Value::Float(f) => json!(f),
        Value::Double(d) => json!(d),
        Value::Decimal(s) => decimal(s),
        Value::Bit(b) | Value::Set(b) => json!(b),
        Value::Year(y) => json!(y),
        Value::Enum(e) => json!(e),
        Value::Date(d) => J::String(d.to_string()),
        Value::Time(t) => J::String(t.to_string()),
        Value::DateTime(d) => J::String(d.to_string()),
        Value::Timestamp(t) => J::String(t.to_string()),
        Value::String(b) => J::String(String::from_utf8_lossy(b).into_owned()),
        Value::Bytes(b) | Value::Geometry(b) => J::String(base64(b)),
    }
}

/// A `DECIMAL` as a JSON number when a double holds it exactly, else as
/// its text: a rounded number would decide differently from the table in
/// a reader's row-level security policy (`amount <= 12345678901234567000`
/// passing a row whose amount is `12345678901234567890.12`), and would
/// tell the reader a value the row doesn't have.
fn decimal(s: &str) -> J {
    s.parse::<f64>()
        .ok()
        .filter(|f| f.is_finite() && same_decimal(s, &format!("{f}")))
        .and_then(serde_json::Number::from_f64)
        .map_or_else(|| J::String(s.to_owned()), J::Number)
}

/// Whether two plain decimal texts (no exponent) are the same number.
fn same_decimal(a: &str, b: &str) -> bool {
    fn norm(s: &str) -> Option<(bool, &str, &str)> {
        let (neg, s) = s.strip_prefix('-').map_or((false, s), |r| (true, r));
        let (int, frac) = s.split_once('.').unwrap_or((s, ""));
        if !int.bytes().chain(frac.bytes()).all(|c| c.is_ascii_digit()) {
            return None;
        }
        let int = int.trim_start_matches('0');
        let frac = frac.trim_end_matches('0');
        Some((neg && !(int.is_empty() && frac.is_empty()), int, frac))
    }
    matches!((norm(a), norm(b)), (Some(x), Some(y)) if x == y)
}

/// Standard base64 with padding.
#[must_use]
pub fn base64(b: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for c in b.chunks(3) {
        let n = (u32::from(c[0]) << 16)
            | (u32::from(*c.get(1).unwrap_or(&0)) << 8)
            | u32::from(*c.get(2).unwrap_or(&0));
        out.push(char::from(T[(n >> 18) as usize & 63]));
        out.push(char::from(T[(n >> 12) as usize & 63]));
        out.push(if c.len() > 1 {
            char::from(T[(n >> 6) as usize & 63])
        } else {
            '='
        });
        out.push(if c.len() > 2 {
            char::from(T[n as usize & 63])
        } else {
            '='
        });
    }
    out
}

/// An image as a JSON object.
#[must_use]
pub fn image_json(img: &Image) -> J {
    let mut m = Map::new();
    for (k, v) in &img.0 {
        m.insert(k.clone(), json_of(v));
    }
    J::Object(m)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_stay_exact() {
        let d = |s: &str| json_of(&Value::Decimal(s.to_owned()));
        assert_eq!(d("49.90"), json!(49.9));
        assert_eq!(d("-12.340"), json!(-12.34));
        assert_eq!(d("0.000"), json!(0.0));
        assert_eq!(d("-0.00"), json!(0.0));
        assert_eq!(
            d("12345678901234567890.1234567891"),
            json!("12345678901234567890.1234567891")
        );
        assert_eq!(d("9007199254740993"), json!("9007199254740993"));
        assert_eq!(
            d("0.1000000000000000055511151231257827"),
            json!("0.1000000000000000055511151231257827")
        );
    }

    #[test]
    fn base64_matches_rfc4648() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foobar"), "Zm9vYmFy");
    }
}
