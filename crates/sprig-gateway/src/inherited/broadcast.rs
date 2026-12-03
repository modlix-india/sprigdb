//! Broadcasts' shared parts: who a broadcast reaches ([`members`]), its
//! form ([`Form`]) and the header naming it ([`with_header`]). The log, its
//! fan-out and retries are the engine's (`exec::inherited_bcast`); the
//! MariaDB broadcast log (`__sprig_ib_<def>` tables, their fan-out and
//! retry lists) is gone with the backend.

#![allow(clippy::many_single_char_names)]

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigError};
use sprig_inherit::msg::Definition;
use sprig_meta::{ListOpts, Record};

use super::DirEntry;
use crate::tenant::TenantServices;

/// A broadcast's form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Form {
    /// `WITH INSTANCE`: only members whose instance exists.
    #[serde(default)]
    pub with_instance: bool,
    /// `UNDER t`: only that subtree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub under: Option<u64>,
}

/// Milliseconds since the epoch of an RFC 3339 UTC time
/// (`2026-11-08T12:13:58Z`, fractions allowed); `None` when it doesn't
/// parse.
#[must_use]
pub fn rfc3339_ms(s: &str) -> Option<u64> {
    let b = s.as_bytes();
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' {
        return None;
    }
    let n = |r: std::ops::Range<usize>| s.get(r)?.parse::<i64>().ok();
    let (y, mo, d) = (n(0..4)?, n(5..7)?, n(8..10)?);
    let (h, mi, sec) = (n(11..13)?, n(14..16)?, n(17..19)?);
    let mut ms = 0i64;
    if b.get(19) == Some(&b'.') {
        let frac: String = s[20..].chars().take_while(char::is_ascii_digit).collect();
        let f3: String = frac.chars().chain("000".chars()).take(3).collect();
        ms = f3.parse().ok()?;
    }
    // Days from the civil date (Howard Hinnant's algorithm).
    let y2 = if mo <= 2 { y - 1 } else { y };
    let era = if y2 >= 0 { y2 } else { y2 - 399 } / 400;
    let yoe = y2 - era * 400;
    let mp = (mo + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    u64::try_from(((days * 24 + h) * 60 + mi) * 60_000 + sec * 1000 + ms).ok()
}

/// Every tenant of the directory (active ones), by id.
async fn directory(svc: &TenantServices) -> Result<BTreeMap<u64, DirEntry>> {
    let prefix = svc.global.tier().key("tenants/")?;
    let page = svc
        .global
        .list(
            &prefix,
            ListOpts {
                limit: 10_000_000,
                ..ListOpts::default()
            },
        )
        .await?;
    Ok(page
        .kvs
        .iter()
        .filter_map(|kv| Record::<DirEntry>::decode(&kv.value).ok().map(|r| r.body))
        .filter(|e| e.state == "active" && e.tenant_id != 0)
        .map(|e| (e.tenant_id, e))
        .collect())
}

/// The members a broadcast of `def` by `publisher` at `committed_ms` with
/// `form` reaches (before the `WITH INSTANCE` filter), in id order.
///
/// # Errors
/// The directory's.
pub async fn members(
    svc: &TenantServices,
    def: &Definition,
    publisher: TenantId,
    form: Form,
    committed_ms: u64,
) -> Result<Vec<TenantId>> {
    let dir = directory(svc).await?;
    let mut out = Vec::new();
    for (id, e) in &dir {
        let path = e.path_ids();
        let Some((_, anc)) = path.split_last() else {
            continue;
        };
        let anc: Vec<TenantId> = anc.iter().map(|x| TenantId(*x)).collect();
        let t = TenantId(*id);
        if !def.scope.reaches(def.declarer, t, &anc) {
            continue;
        }
        if t != publisher && !anc.contains(&publisher) {
            continue;
        }
        if let Some(u) = form.under
            && !path.contains(&u)
        {
            continue;
        }
        // Second precision in the directory: a tenant created in the
        // commit's second counts.
        if rfc3339_ms(&e.created_at).is_some_and(|c| c / 1000 > committed_ms / 1000) {
            continue;
        }
        out.push(t);
    }
    Ok(out)
}

/// `m` with one more 0-9-1 header (or 1.0 application property).
pub(crate) fn with_header(
    m: &sprig_proto_amqp::message::Message,
    k: &str,
    v: &str,
) -> Result<sprig_proto_amqp::message::Message> {
    use sprig_proto_amqp::message::MsgFormat;
    use sprig_proto_amqp::v091::codec::FieldValue;
    use sprig_proto_amqp::v091::props::BasicProperties;
    let mut out = m.clone();
    match m.format {
        MsgFormat::Amqp091 => {
            let mut p = BasicProperties::decode(&m.props)
                .map_err(|e| SprigError::internal(e.to_string()))?;
            let mut h = p.headers.take().unwrap_or_default();
            h.insert(k.to_owned(), FieldValue::str(v));
            p.headers = Some(h);
            out.props = p.to_bytes();
        }
        MsgFormat::Amqp10 => {
            use sprig_proto_amqp::v10::message::{
                Sections, application_properties_section, encode_sections,
            };
            use sprig_proto_amqp::v10::types::Value as V10;
            let s = Sections::parse(&m.body).map_err(|e| SprigError::internal(e.0))?;
            let mut app = s.application_properties.clone();
            app.retain(|(x, _)| x != k);
            app.push((k.to_owned(), V10::String(v.to_owned())));
            let mut b =
                encode_sections(&[s.properties.to_value(), application_properties_section(app)])
                    .to_vec();
            b.extend_from_slice(&s.body_raw);
            out.body = b.into();
        }
    }
    Ok(out)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_times() {
        assert_eq!(rfc3339_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(rfc3339_ms("2026-11-08T12:13:58Z"), Some(1_794_140_038_000));
        assert_eq!(
            rfc3339_ms("2026-11-08T12:13:58.25Z"),
            Some(1_794_140_038_250)
        );
        assert_eq!(rfc3339_ms("2000-03-01T00:00:00Z"), Some(951_868_800_000));
        assert_eq!(rfc3339_ms("garbage"), None);
    }
}
