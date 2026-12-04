//! The `KeyValue` API's verbs on a namespace's object (LLD 33's `KvStore`,
//! build step 1): `Get`, `Put`, `Delete` and `Scan` as one engine batch
//! each, through the same metadata path as the Redis commands (so a key's
//! elements, scan-index entry and expiry entry stay consistent), and the
//! copy of a key from the SQL-era tables ([`EngineDb::kv_load`]).
//!
//! **Versions (SE951).** The API's version of a key is a random 63-bit
//! number stamped into its metadata entry ([`crate::layout::stamped`]).
//! Every batch on a namespace stamps each key it wrote, the Redis
//! commands of `Exec` included ([`stamp_touched`]), so a version never
//! survives a change of the key, and a deleted and re-created key gets a
//! new one. An entry with no stamp (written by the sweeper's field
//! expiry) has a version taken from its bytes.

use std::time::Duration;

use bytes::Bytes;
use sprig_common::{SprigCode, SprigError};
use sprig_proto_redis::Frame;

use super::{BATCH_RETRIES, EngineDb};
use crate::exec::{self, Cx};
use crate::layout::{Body, Meta};
use crate::store::{Batch, StoreError, Ticket, Unit};

/// Longest key the API takes (as the SQL-era tables).
pub(crate) const MAX_KEY_BYTES: usize = 1024;

/// A key as `Get` and `Scan` give it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvEntry {
    /// The key.
    pub key: Bytes,
    /// Its type, as Redis's `TYPE` names it.
    pub kind: &'static str,
    /// A string's value (empty for other types).
    pub value: Bytes,
    /// The API's version.
    pub version: u64,
    /// When it expires, ms since the epoch.
    pub expires_at_ms: Option<i64>,
}

/// A live key as [`EngineDb::key_rows`] reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRow {
    /// Its type, as Redis's `TYPE` names it.
    pub kind: &'static str,
    /// A string's value, when asked for; else `None`.
    pub value: Option<Bytes>,
    /// When it expires, ms since the epoch.
    pub expires_at_ms: Option<i64>,
}

/// A write's precondition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KvPre {
    /// None.
    None,
    /// The key's version must be this.
    Version(u64),
    /// The key must be absent.
    Absent,
    /// The key must exist.
    Exists,
}

/// A fresh version: random, 63 bits, never 0.
#[must_use]
pub fn fresh_version() -> u64 {
    sprig_kv::api::version()
}

/// The version of a stored metadata entry: its stamp, or one taken from
/// its bytes.
#[must_use]
pub fn version_of(raw: &[u8]) -> u64 {
    crate::layout::version_of(raw)
        .unwrap_or_else(|| (sprig_kv::layout::routing_hash_of(raw) & (u64::MAX >> 1)).max(1))
}

/// Stamps a fresh version on each of `touched` (metadata entries) that
/// still exists in batch `b`.
///
/// # Errors
/// The engine's.
pub(crate) fn stamp_touched<B: Batch>(b: &mut B, touched: &[Bytes]) -> Result<(), StoreError> {
    for k in touched {
        if let Some(v) = b.get(k)? {
            b.put(k.clone(), crate::layout::stamped(&v, fresh_version()))?;
        }
    }
    Ok(())
}

/// An engine failure as the API reports it: one that may pass when sent
/// again is retryable (39110 when another node now leads the unit).
#[must_use]
pub fn store_error(e: &StoreError, moved: bool) -> SprigError {
    if e.retryable {
        let code = if moved {
            SprigCode::ShardMoved
        } else {
            SprigCode::ShardBusy
        };
        SprigError::new(code, format!("storage engine: {}", e.message))
    } else {
        SprigError::internal(format!("storage engine: {}", e.message))
    }
}

fn wrong_type() -> SprigError {
    SprigError::new(
        SprigCode::KvWrongType,
        "WRONGTYPE Operation against a key holding the wrong kind of value",
    )
}

fn mismatch(cur: u64, want: u64) -> SprigError {
    SprigError::new(
        SprigCode::KvVersionMismatch,
        format!("the key's version is {cur}, not {want}"),
    )
}

/// 39723 unless `k` is 1 to 1024 bytes.
///
/// # Errors
/// 39723.
pub fn check_key(k: &[u8]) -> Result<(), SprigError> {
    if k.is_empty() || k.len() > MAX_KEY_BYTES {
        return Err(SprigError::new(
            SprigCode::KvInvalidKey,
            "a key is 1 to 1024 bytes",
        ));
    }
    Ok(())
}

/// A failed attempt: the engine's (sent again when retryable) or the
/// verb's own answer.
enum Fail {
    Store(StoreError),
    Answer(SprigError),
}

impl From<StoreError> for Fail {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}

fn malformed() -> StoreError {
    StoreError::fatal("malformed key metadata entry")
}

impl<U: Unit> EngineDb<U> {
    fn cx<'a, B: Batch>(&'a self, b: &'a mut B, now: i64, uids: &'a mut Vec<u64>) -> Cx<'a, B> {
        Cx {
            b,
            space: self.space,
            now,
            all: &self.all,
            uids,
            resp3: false,
            touched: Vec::new(),
            events: Vec::new(),
        }
    }

    /// A string's whole value (a chunked one put together).
    fn string_value<B: Batch>(
        cx: &mut Cx<'_, B>,
        key: &[u8],
        m: &Meta,
    ) -> Result<Bytes, StoreError> {
        match &m.body {
            Body::Str(s) => Ok(s.clone()),
            _ => match exec::run(
                cx,
                "get",
                &[Bytes::from_static(b"get"), Bytes::copy_from_slice(key)],
            )? {
                Frame::Bulk(b) => Ok(b),
                _ => Ok(Bytes::new()),
            },
        }
    }

    /// Runs `attempt` until it passes or fails for good: an attempt the
    /// engine refused as retryable runs again, as a Redis batch does.
    async fn kv_retry<T, F, Fut>(&self, key: &[u8], attempt: F) -> Result<T, SprigError>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<T, Fail>>,
    {
        let meta = self.space.meta(key);
        let mut n = 0;
        loop {
            match attempt().await {
                Ok(v) => return Ok(v),
                Err(Fail::Answer(e)) => return Err(e),
                Err(Fail::Store(e)) => {
                    let moved = self.unit.led_elsewhere(&meta);
                    if e.retryable && n < BATCH_RETRIES && !moved {
                        n += 1;
                        tokio::time::sleep(Duration::from_millis(1 << n)).await;
                        continue;
                    }
                    return Err(store_error(&e, moved));
                }
            }
        }
    }

    /// `KeyValue.Get`: the live string `key`, or `None`.
    ///
    /// # Errors
    /// 39723, 39730 for another type, the engine's.
    pub async fn kv_get(&self, key: &[u8]) -> Result<Option<KvEntry>, SprigError> {
        check_key(key)?;
        self.kv_retry(key, || async {
            let mut b = self.unit.begin(Vec::new()).await?;
            let now = self.unit.now_ms();
            let Some(raw) = b.get(&self.space.meta(key))? else {
                b.commit()?.durable().await?;
                return Ok(None);
            };
            let m = Meta::decode(&raw).ok_or_else(malformed)?;
            if m.expired(now) {
                b.commit()?.durable().await?;
                return Ok(None);
            }
            if m.kind() != crate::layout::Type::String {
                return Err(Fail::Answer(wrong_type()));
            }
            let mut uids = Vec::new();
            let value = Self::string_value(&mut self.cx(&mut b, now, &mut uids), key, &m)?;
            b.commit()?.durable().await?;
            Ok(Some(KvEntry {
                key: Bytes::copy_from_slice(key),
                kind: "string",
                value,
                version: version_of(&raw),
                expires_at_ms: m.exp,
            }))
        })
        .await
    }

    /// `KeyValue.Put`: writes string `key` (Redis `SET`'s rules: any type
    /// is replaced) when `pre` holds; expires after `ttl_ms` if given. The
    /// new version.
    ///
    /// # Errors
    /// 39721 (with the current version), 39722, 39723, 39730 for another
    /// type under a precondition, the engine's.
    pub async fn kv_put(
        &self,
        key: &[u8],
        value: &[u8],
        pre: KvPre,
        ttl_ms: Option<i64>,
    ) -> Result<u64, SprigError> {
        check_key(key)?;
        self.kv_retry(key, || async {
            let mk = self.space.meta(key);
            let mut b = self.unit.begin(vec![mk.clone()]).await?;
            let now = self.unit.now_ms();
            let raw = b.get(&mk)?;
            let old = raw
                .as_ref()
                .map(|v| Meta::decode(v).ok_or_else(malformed))
                .transpose()?;
            let live = old.as_ref().filter(|m| !m.expired(now));
            let cur = match (&raw, live) {
                (Some(r), Some(_)) => version_of(r),
                _ => 0,
            };
            match pre {
                KvPre::Absent if live.is_some() => {
                    return Err(Fail::Answer(SprigError::new(
                        SprigCode::KvKeyExists,
                        "the key exists",
                    )));
                }
                KvPre::Exists if live.is_none() => {
                    return Err(Fail::Answer(SprigError::new(
                        SprigCode::KvVersionMismatch,
                        "the key doesn't exist; current version 0",
                    )));
                }
                KvPre::Version(v) if v != cur => return Err(Fail::Answer(mismatch(cur, v))),
                _ => {}
            }
            if pre != KvPre::None && live.is_some_and(|m| m.kind() != crate::layout::Type::String) {
                return Err(Fail::Answer(wrong_type()));
            }
            let new = Meta {
                exp: ttl_ms.map(|t| now.saturating_add(t)),
                body: Body::Str(Bytes::copy_from_slice(value)),
            };
            let ver = fresh_version();
            let mut uids = Vec::new();
            let mut cx = self.cx(&mut b, now, &mut uids);
            cx.write(key, old.as_ref(), Some(&new))?;
            let touched = std::mem::take(&mut cx.touched);
            b.put(mk, crate::layout::stamped(&new.encode(), ver))?;
            let writing = self.versions.writing(&touched, false);
            let ticket = b.commit()?;
            drop(writing);
            self.waiters.wake(&touched);
            ticket.durable().await?;
            Ok(ver)
        })
        .await
    }

    /// `KeyValue.Delete`: removes `key` of any type when `if_version`
    /// (if given) is its version; `false` when it was absent.
    ///
    /// # Errors
    /// 39721, 39723, the engine's.
    pub async fn kv_delete(&self, key: &[u8], if_version: Option<u64>) -> Result<bool, SprigError> {
        check_key(key)?;
        self.kv_retry(key, || async {
            let mk = self.space.meta(key);
            let mut b = self.unit.begin(vec![mk.clone()]).await?;
            let now = self.unit.now_ms();
            let raw = b.get(&mk)?;
            let old = raw
                .as_ref()
                .map(|v| Meta::decode(v).ok_or_else(malformed))
                .transpose()?;
            let live = old.filter(|m| !m.expired(now));
            let cur = match (&raw, &live) {
                (Some(r), Some(_)) => version_of(r),
                _ => 0,
            };
            if let Some(v) = if_version
                && v != cur
            {
                return Err(Fail::Answer(mismatch(cur, v)));
            }
            let Some(m) = live else {
                return Ok(false);
            };
            let mut uids = Vec::new();
            let mut cx = self.cx(&mut b, now, &mut uids);
            cx.write(key, Some(&m), None)?;
            let touched = std::mem::take(&mut cx.touched);
            let writing = self.versions.writing(&touched, false);
            let ticket = b.commit()?;
            drop(writing);
            self.waiters.wake(&touched);
            ticket.durable().await?;
            Ok(true)
        })
        .await
    }

    /// `KeyValue.Scan`: up to `limit` (1 to 1000) live keys of any type that
    /// start with `prefix`, after `after` (empty: from the first), in key
    /// order; and the next page's `after`, when there is more.
    ///
    /// # Errors
    /// The engine's.
    pub async fn kv_scan(
        &self,
        prefix: &[u8],
        after: &[u8],
        limit: usize,
    ) -> Result<(Vec<KvEntry>, Option<Bytes>), SprigError> {
        let limit = limit.clamp(1, 1000);
        self.kv_retry(prefix, || async {
            let (lo, hi) = self.space.meta_prefix_range(prefix);
            let mut from = if after.is_empty() {
                lo
            } else {
                lo.max(crate::layout::after(&self.space.meta(after)))
            };
            let mut b = self.unit.begin(Vec::new()).await?;
            let now = self.unit.now_ms();
            let mut out = Vec::new();
            let mut uids = Vec::new();
            'pages: while from < hi {
                let page = b.scan(&from, &hi, 256)?;
                let Some((last, _)) = page.last() else {
                    break;
                };
                from = crate::layout::after(last);
                for (k, raw) in page {
                    let Some(key) = self.space.meta_user_key(&k) else {
                        continue;
                    };
                    let m = Meta::decode(&raw).ok_or_else(malformed)?;
                    if m.expired(now) {
                        continue;
                    }
                    if out.len() == limit {
                        // One more live key: there is a next page.
                        out.push(KvEntry {
                            key: Bytes::new(),
                            kind: "",
                            value: Bytes::new(),
                            version: 0,
                            expires_at_ms: None,
                        });
                        break 'pages;
                    }
                    let kind = m.kind();
                    let value = if kind == crate::layout::Type::String {
                        Self::string_value(&mut self.cx(&mut b, now, &mut uids), &key, &m)?
                    } else {
                        Bytes::new()
                    };
                    out.push(KvEntry {
                        key: Bytes::from(key),
                        kind: kind.name(),
                        value,
                        version: version_of(&raw),
                        expires_at_ms: m.exp,
                    });
                }
            }
            b.commit()?.durable().await?;
            let more = out.len() > limit;
            out.truncate(limit);
            let next = if more {
                out.last().map(|e| e.key.clone())
            } else {
                None
            };
            Ok((out, next))
        })
        .await
    }

    /// Copies one key into the namespace (moving a namespace from its
    /// SQL-era tables, SE952): runs `cmds` (Redis commands naming only
    /// `key`, every one expected to succeed) as one batch, then stamps the
    /// key with `version` (a fresh one if 0). A big collection comes in
    /// several calls, the first starting with `DEL`.
    ///
    /// # Errors
    /// A command's error reply; the engine's.
    pub async fn kv_load(
        &self,
        key: &[u8],
        cmds: &[Vec<Bytes>],
        version: u64,
    ) -> Result<(), SprigError> {
        self.kv_load_many(&[(Bytes::copy_from_slice(key), cmds.to_vec(), version)])
            .await
    }

    /// [`EngineDb::kv_load`] of several keys (distinct) in one batch.
    ///
    /// # Errors
    /// A command's error reply; the engine's.
    pub async fn kv_load_many(
        &self,
        items: &[(Bytes, Vec<Vec<Bytes>>, u64)],
    ) -> Result<(), SprigError> {
        let Some(first) = items.first() else {
            return Ok(());
        };
        for (k, _, _) in items {
            check_key(k)?;
        }
        let names: Vec<Vec<String>> = items
            .iter()
            .map(|(_, cmds, _)| {
                cmds.iter()
                    .map(|c| {
                        c.first()
                            .map(|n| String::from_utf8_lossy(n).to_ascii_lowercase())
                            .unwrap_or_default()
                    })
                    .collect()
            })
            .collect();
        let need: usize = names.iter().flatten().map(|n| exec::uids_needed(n)).sum();
        let mut metas: Vec<Bytes> = items.iter().map(|(k, _, _)| self.space.meta(k)).collect();
        metas.sort_unstable();
        metas.dedup();
        self.kv_retry(&first.0, || async {
            let (mut uids, epoch) = self.uids.reserve(need).await?;
            let r = async {
                let mut b = self.unit.begin(metas.clone()).await?;
                let now = self.unit.now_ms();
                let mut touched = Vec::new();
                for ((key, cmds, version), names) in items.iter().zip(&names) {
                    let mut cx = self.cx(&mut b, now, &mut uids);
                    for (c, n) in cmds.iter().zip(names) {
                        if let Frame::Error(e) = exec::run(&mut cx, n, c)? {
                            return Err(Fail::Answer(SprigError::internal(format!(
                                "a key not copied into its namespace object ({n}): {}",
                                String::from_utf8_lossy(&e)
                            ))));
                        }
                    }
                    touched.append(&mut cx.touched);
                    let mk = self.space.meta(key);
                    if let Some(v) = b.get(&mk)? {
                        let ver = if *version == 0 {
                            fresh_version()
                        } else {
                            *version
                        };
                        b.put(mk, crate::layout::stamped(&v, ver))?;
                    }
                }
                touched.sort_unstable();
                touched.dedup();
                let writing = self.versions.writing(&touched, false);
                let ticket = b.commit()?;
                drop(writing);
                ticket.durable().await?;
                Ok(())
            }
            .await;
            self.uids.give_back(uids, epoch);
            r
        })
        .await
    }

    /// The live keys of `keys` as row-level security's key filter reads
    /// them (the row `SELECT * FROM <ns>` gives, SE1430), at the newest
    /// committed state, in one engine batch: `None` for a key that doesn't
    /// exist or has expired. A string's value only with `values`.
    ///
    /// # Errors
    /// The engine's.
    pub async fn key_rows(
        &self,
        keys: &[Vec<u8>],
        values: bool,
    ) -> Result<Vec<Option<KeyRow>>, SprigError> {
        let first = keys.first().map_or(&[][..], Vec::as_slice);
        self.kv_retry(first, || async {
            let mut b = self.unit.begin(Vec::new()).await?;
            let now = self.unit.now_ms();
            let mut out = Vec::with_capacity(keys.len());
            let mut uids = Vec::new();
            for key in keys {
                let Some(raw) = b.get(&self.space.meta(key))? else {
                    out.push(None);
                    continue;
                };
                let m = Meta::decode(&raw).ok_or_else(malformed)?;
                if m.expired(now) {
                    out.push(None);
                    continue;
                }
                let kind = m.kind();
                let value = if values && kind == crate::layout::Type::String {
                    Some(Self::string_value(
                        &mut self.cx(&mut b, now, &mut uids),
                        key,
                        &m,
                    )?)
                } else {
                    None
                };
                out.push(Some(KeyRow {
                    kind: kind.name(),
                    value,
                    expires_at_ms: m.exp,
                }));
            }
            b.commit()?.durable().await?;
            Ok(out)
        })
        .await
    }

    /// Whether this database is a `KeyValue` API namespace (its writes
    /// stamp versions; `FT.*` isn't run on it).
    #[must_use]
    pub fn is_namespace(&self) -> bool {
        crate::kvdir::is_namespace(self.space.object)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::db::{Uids, Versions, Waiters};
    use crate::layout::Space;
    use crate::mem::MemUnit;

    fn ns_db(u: &Arc<MemUnit>, object: u32) -> Arc<EngineDb<MemUnit>> {
        let space = Space { tenant: 4, object };
        EngineDb::new(
            Arc::clone(u),
            space,
            Arc::from(vec![space]),
            Uids::new(Arc::clone(u), 4),
            Versions::new(),
            Arc::new(Waiters::default()),
        )
    }

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn cmd(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| b(p)).collect()
    }

    async fn run(d: &EngineDb<MemUnit>, parts: &[&str]) -> Frame {
        let c = cmd(parts);
        d.run_batch(&[&c[..]]).await.remove(0)
    }

    #[tokio::test]
    async fn put_get_delete_with_preconditions_and_versions() {
        let u = Arc::new(MemUnit::new());
        let d = ns_db(&u, crate::kvdir::NAMESPACE_BASE);
        assert!(d.is_namespace());
        assert_eq!(d.kv_get(b"k").await.unwrap(), None);
        let v1 = d.kv_put(b"k", b"one", KvPre::Absent, None).await.unwrap();
        let e = d.kv_get(b"k").await.unwrap().unwrap();
        assert_eq!(
            (e.kind, e.value.as_ref(), e.version),
            ("string", &b"one"[..], v1)
        );
        let err = d.kv_put(b"k", b"x", KvPre::Absent, None).await.unwrap_err();
        assert_eq!(err.code(), Some(SprigCode::KvKeyExists));
        let err = d
            .kv_put(b"k", b"x", KvPre::Version(v1 + 1), None)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Some(SprigCode::KvVersionMismatch));
        assert!(err.message.contains(&v1.to_string()), "{}", err.message);
        let v2 = d
            .kv_put(b"k", b"two", KvPre::Version(v1), None)
            .await
            .unwrap();
        assert_ne!(v1, v2);
        let err = d
            .kv_put(b"nope", b"x", KvPre::Exists, None)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Some(SprigCode::KvVersionMismatch));
        // Redis commands see the API's keys and change the version.
        assert_eq!(run(&d, &["GET", "k"]).await, Frame::Bulk(b("two")));
        assert_eq!(run(&d, &["APPEND", "k", "!"]).await, Frame::Integer(4));
        let e = d.kv_get(b"k").await.unwrap().unwrap();
        assert_eq!(e.value.as_ref(), b"two!");
        assert_ne!(e.version, v2);
        let err = d.kv_delete(b"k", Some(v2)).await.unwrap_err();
        assert_eq!(err.code(), Some(SprigCode::KvVersionMismatch));
        assert!(d.kv_delete(b"k", Some(e.version)).await.unwrap());
        assert!(!d.kv_delete(b"k", None).await.unwrap());
        // Delete and re-create: another version.
        let v3 = d.kv_put(b"k", b"two!", KvPre::None, None).await.unwrap();
        assert_ne!(v3, e.version);
        // Wrong type.
        assert_eq!(run(&d, &["HSET", "h", "f", "v"]).await, Frame::Integer(1));
        assert_eq!(
            d.kv_get(b"h").await.unwrap_err().code(),
            Some(SprigCode::KvWrongType)
        );
        let hv = d.kv_scan(b"h", b"", 10).await.unwrap().0[0].version;
        assert_eq!(
            d.kv_put(b"h", b"s", KvPre::Version(hv), None)
                .await
                .unwrap_err()
                .code(),
            Some(SprigCode::KvWrongType)
        );
        // No precondition: SET's rules, the hash is replaced.
        d.kv_put(b"h", b"s", KvPre::None, None).await.unwrap();
        assert_eq!(run(&d, &["TYPE", "h"]).await, Frame::Simple(b("string")));
        assert_eq!(
            d.kv_get(b"").await.unwrap_err().code(),
            Some(SprigCode::KvInvalidKey)
        );
    }

    #[tokio::test]
    async fn expiry_hides_keys_and_scan_pages_in_key_order() {
        let u = Arc::new(MemUnit::new());
        u.set_clock(Some(1_000_000));
        let d = ns_db(&u, crate::kvdir::NAMESPACE_BASE + 3);
        for k in ["a/1", "a/2", "a/3", "b/1", "a/\u{0}x"] {
            d.kv_put(k.as_bytes(), b"v", KvPre::None, None)
                .await
                .unwrap();
        }
        d.kv_put(b"a/t", b"v", KvPre::None, Some(5_000))
            .await
            .unwrap();
        assert_eq!(
            run(&d, &["RPUSH", "a/list", "x", "y"]).await,
            Frame::Integer(2)
        );
        let (all, next) = d.kv_scan(b"a/", b"", 100).await.unwrap();
        let keys: Vec<&[u8]> = all.iter().map(|e| e.key.as_ref()).collect();
        assert_eq!(
            keys,
            vec![&b"a/\x00x"[..], b"a/1", b"a/2", b"a/3", b"a/list", b"a/t"]
        );
        assert_eq!(next, None);
        let list = &all[4];
        assert_eq!((list.kind, list.value.len()), ("list", 0));
        assert_eq!(all[5].expires_at_ms, Some(1_005_000));
        // Pages.
        let (p1, n1) = d.kv_scan(b"a/", b"", 2).await.unwrap();
        assert_eq!(p1.len(), 2);
        let n1 = n1.unwrap();
        assert_eq!(n1.as_ref(), b"a/1");
        let (p2, n2) = d.kv_scan(b"a/", &n1, 2).await.unwrap();
        assert_eq!(p2[0].key.as_ref(), b"a/2");
        assert!(n2.is_some());
        // Past its expiry: gone for Get and Scan, absent for Put.
        u.set_clock(Some(1_006_000));
        assert_eq!(d.kv_get(b"a/t").await.unwrap(), None);
        assert_eq!(d.kv_scan(b"a/t", b"", 10).await.unwrap().0, vec![]);
        d.kv_put(b"a/t", b"new", KvPre::Absent, None).await.unwrap();
        assert_eq!(d.kv_get(b"a/t").await.unwrap().unwrap().expires_at_ms, None);
        assert_eq!(d.kv_scan(b"", b"", 1000).await.unwrap().0.len(), 7);
    }

    #[tokio::test]
    async fn loading_keeps_the_old_version_and_every_element() {
        let u = Arc::new(MemUnit::new());
        let d = ns_db(&u, crate::kvdir::NAMESPACE_BASE + 5);
        let mut hset = cmd(&["HSET", "h"]);
        for i in 0..300 {
            hset.push(b(&format!("f{i}")));
            hset.push(b(&format!("v{i}")));
        }
        d.kv_load(b"h", &[cmd(&["DEL", "h"]), hset], 99)
            .await
            .unwrap();
        d.kv_load(b"h", &[cmd(&["HSET", "h", "last", "x"])], 99)
            .await
            .unwrap();
        assert_eq!(run(&d, &["HLEN", "h"]).await, Frame::Integer(301));
        let e = &d.kv_scan(b"h", b"", 1).await.unwrap().0[0];
        assert_eq!((e.kind, e.version), ("hash", 99));
        d.kv_load(
            b"s",
            &[
                cmd(&["SET", "s", "v"]),
                cmd(&["PEXPIREAT", "s", "99999999999999"]),
            ],
            7,
        )
        .await
        .unwrap();
        let e = d.kv_get(b"s").await.unwrap().unwrap();
        assert_eq!((e.version, e.expires_at_ms), (7, Some(99_999_999_999_999)));
        d.kv_load_many(&[
            (b("m1"), vec![cmd(&["SET", "m1", "a"])], 11),
            (
                b("m2"),
                vec![
                    cmd(&["SET", "m2", "b"]),
                    cmd(&["PEXPIREAT", "m2", "99999999999999"]),
                ],
                12,
            ),
        ])
        .await
        .unwrap();
        assert_eq!(d.kv_get(b"m1").await.unwrap().unwrap().version, 11);
        assert_eq!(d.kv_get(b"m2").await.unwrap().unwrap().version, 12);
        let err = d
            .kv_load(b"s", &[cmd(&["HSET", "s", "f", "v"])], 7)
            .await
            .unwrap_err();
        assert!(err.message.contains("WRONGTYPE"), "{}", err.message);
    }

    #[tokio::test]
    async fn exec_batches_stamp_what_they_write() {
        let u = Arc::new(MemUnit::new());
        let d = ns_db(&u, crate::kvdir::NAMESPACE_BASE + 6);
        assert_eq!(run(&d, &["SET", "a", "1"]).await, Frame::Simple(b("OK")));
        let v1 = d.kv_get(b"a").await.unwrap().unwrap().version;
        assert_eq!(run(&d, &["INCR", "a"]).await, Frame::Integer(2));
        let v2 = d.kv_get(b"a").await.unwrap().unwrap().version;
        assert_ne!(v1, v2);
        // A read changes nothing.
        assert_eq!(run(&d, &["GET", "a"]).await, Frame::Bulk(b("2")));
        assert_eq!(d.kv_get(b"a").await.unwrap().unwrap().version, v2);
    }
}
