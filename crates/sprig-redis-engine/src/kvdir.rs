//! The `KeyValue` API's namespaces as engine objects (LLD 33 build step 1,
//! SE950): each namespace's keys live in an object of its own, on the Redis
//! layout, and a directory in the tenant's own part of the keyspace says
//! which object a namespace has.
//!
//! ```text
//! directory  tenant | 0 | DIR_OBJECT | 'K' | 0 | db u64 | str(name) -> Record
//! counter    tenant | 0 | DIR_OBJECT | 'C' | 0                     -> next n u32
//! namespace  object NAMESPACE_BASE + n (n < NAMESPACE_COUNT), its keys as a
//!            Redis database's ([`crate::layout`])
//! ```
//!
//! - **Objects.** `n` comes from the counter and is never handed out again,
//!   so a namespace's object can't hold an older one's keys. The objects
//!   lie inside the engine's Redis object range (`0x5244_0000` up), which
//!   the change log leaves out, as it does Redis databases.
//! - **Keyed by the catalog's database id**, not its name: a dropped and
//!   re-created database starts with no namespaces.
//! - **Phases.** A namespace made on the engine is `Active` at once. One
//!   moved from the SQL-era tables goes `Copying` (a claim: a token and a
//!   heartbeat), then `Copied` (every key is in the object; the old tables
//!   may still exist), then `Active`. A claim with no heartbeat for
//!   [`STALE_MS`] is taken over with a fresh object: the first claimer, if
//!   it still runs, writes only into its own object, which nobody reads
//!   (SE952). The objects given up so are listed in the record.

use bytes::{BufMut, Bytes, BytesMut};

use crate::layout::{get_str, put_str};
use crate::store::{Batch, StoreError, StoreResult, Ticket, Unit};

/// The first namespace object.
pub const NAMESPACE_BASE: u32 = 0x5244_8000;
/// How many namespace objects a tenant can have over its life.
pub const NAMESPACE_COUNT: u32 = 0x7FFF;
/// The directory's object (the last of the Redis range's namespace part).
pub const DIR_OBJECT: u32 = NAMESPACE_BASE + NAMESPACE_COUNT;
/// A copy claim with no heartbeat for this long may be taken over.
pub const STALE_MS: i64 = 30_000;

const KIND_DIR: u8 = b'K';
const KIND_COUNTER: u8 = b'C';
const FORMAT: u8 = 1;

/// Whether `object` is a namespace's.
#[must_use]
pub const fn is_namespace(object: u32) -> bool {
    object >= NAMESPACE_BASE && object < DIR_OBJECT
}

/// Where a namespace is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Its keys are being copied from the SQL-era tables by the holder of
    /// `token`, last seen alive at `at_ms`.
    Copying {
        /// The claim.
        token: u64,
        /// The holder's last heartbeat, ms since the epoch.
        at_ms: i64,
    },
    /// Every key is in the object; the old tables may still exist.
    Copied,
    /// In use.
    Active,
}

/// A namespace's directory record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Its object.
    pub object: u32,
    /// Its phase.
    pub phase: Phase,
    /// Objects of copies given up (stale claims), whose keys nobody reads.
    pub abandoned: Vec<u32>,
}

impl Record {
    fn encode(&self) -> Bytes {
        let mut b = BytesMut::with_capacity(32 + 4 * self.abandoned.len());
        b.put_u8(FORMAT);
        b.put_u32(self.object);
        match self.phase {
            Phase::Copying { token, at_ms } => {
                b.put_u8(0);
                b.put_u64(token);
                b.put_i64(at_ms);
            }
            Phase::Copied => b.put_u8(1),
            Phase::Active => b.put_u8(2),
        }
        b.put_u16(u16::try_from(self.abandoned.len()).unwrap_or(u16::MAX));
        for o in self.abandoned.iter().take(usize::from(u16::MAX)) {
            b.put_u32(*o);
        }
        b.freeze()
    }

    fn decode(v: &[u8]) -> Option<Self> {
        let mut at = 0usize;
        let mut take = |n: usize| -> Option<&[u8]> {
            let s = v.get(at..at + n)?;
            at += n;
            Some(s)
        };
        if take(1)?[0] != FORMAT {
            return None;
        }
        let object = u32::from_be_bytes(take(4)?.try_into().ok()?);
        let phase = match take(1)?[0] {
            0 => Phase::Copying {
                token: u64::from_be_bytes(take(8)?.try_into().ok()?),
                at_ms: i64::from_be_bytes(take(8)?.try_into().ok()?),
            },
            1 => Phase::Copied,
            2 => Phase::Active,
            _ => return None,
        };
        let n = u16::from_be_bytes(take(2)?.try_into().ok()?);
        let mut abandoned = Vec::with_capacity(usize::from(n));
        for _ in 0..n {
            abandoned.push(u32::from_be_bytes(take(4)?.try_into().ok()?));
        }
        Some(Self {
            object,
            phase,
            abandoned,
        })
    }
}

fn prefix(tenant: u64, kind: u8) -> BytesMut {
    let mut b = BytesMut::with_capacity(48);
    b.put_u64(tenant);
    b.put_u32(0);
    b.put_u32(DIR_OBJECT);
    b.put_u8(kind);
    b.put_u16(0);
    b
}

/// The directory entry of namespace `name` of database `db`.
#[must_use]
pub fn entry_key(tenant: u64, db: u64, name: &str) -> Bytes {
    let mut b = prefix(tenant, KIND_DIR);
    b.put_u64(db);
    put_str(&mut b, name.as_bytes());
    b.freeze()
}

/// `(database id, name)` of directory entry `key` of `tenant`.
#[must_use]
pub fn parse_entry_key(tenant: u64, key: &[u8]) -> Option<(u64, String)> {
    let p = prefix(tenant, KIND_DIR);
    let rest = key.strip_prefix(&p[..])?;
    let db = u64::from_be_bytes(rest.get(..8)?.try_into().ok()?);
    let (name, tail) = get_str(&rest[8..])?;
    if !tail.is_empty() {
        return None;
    }
    Some((db, String::from_utf8(name).ok()?))
}

fn counter_key(tenant: u64) -> Bytes {
    prefix(tenant, KIND_COUNTER).freeze()
}

fn corrupt() -> StoreError {
    StoreError::fatal("malformed key-value namespace directory entry")
}

/// The object of an active namespace, from its directory entry `v`
/// (`None`: malformed, or not active yet).
#[must_use]
pub fn active_object(v: &[u8]) -> Option<u32> {
    Record::decode(v)
        .filter(|r| r.phase == Phase::Active)
        .map(|r| r.object)
}

/// What [`claim`] found or did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claimed {
    /// The namespace is active in this object.
    Active(u32),
    /// Its keys are in this object; the old tables may still need
    /// dropping, then [`activate`].
    Copied(u32),
    /// Another caller is copying it now: try again later.
    Busy,
    /// The caller copies it into `object`; `token` proves the claim.
    Mine {
        /// The object to copy into (empty: a fresh one).
        object: u32,
        /// The claim's token.
        token: u64,
    },
}

async fn commit<B: Batch>(b: B) -> StoreResult<()> {
    b.commit()?.durable().await
}

/// A fresh object from `tenant`'s counter, inside batch `b` (which holds
/// the counter).
fn next_object<B: Batch>(b: &mut B, tenant: u64) -> StoreResult<u32> {
    let ck = counter_key(tenant);
    let n = match b.get(&ck)? {
        None => 0,
        Some(v) => u32::from_be_bytes(v.as_ref().try_into().map_err(|_| corrupt())?),
    };
    if n >= NAMESPACE_COUNT {
        return Err(StoreError::fatal(format!(
            "this tenant has used all {NAMESPACE_COUNT} key-value namespace objects"
        )));
    }
    b.put(ck, Bytes::copy_from_slice(&(n + 1).to_be_bytes()))?;
    Ok(NAMESPACE_BASE + n)
}

fn held(tenant: u64, db: u64, name: &str) -> (Bytes, Vec<Bytes>) {
    let k = entry_key(tenant, db, name);
    let mut keys = vec![k.clone(), counter_key(tenant)];
    keys.sort_unstable();
    (k, keys)
}

/// Namespace `name` of database `db`, as recorded (`None`: none).
///
/// # Errors
/// The engine's.
pub async fn get<U: Unit>(
    unit: &U,
    tenant: u64,
    db: u64,
    name: &str,
) -> StoreResult<Option<Record>> {
    let mut b = unit.begin(Vec::new()).await?;
    let v = b.get(&entry_key(tenant, db, name))?;
    // What it read is durable before anyone acts on it.
    commit(b).await?;
    v.map(|v| Record::decode(&v).ok_or_else(corrupt))
        .transpose()
}

/// Namespace `name` of database `db`'s object, made `Active` in a fresh
/// object when it has no record. A record in another phase is returned
/// as it is (the caller moves it on).
///
/// # Errors
/// The engine's; every object used.
pub async fn create<U: Unit>(unit: &U, tenant: u64, db: u64, name: &str) -> StoreResult<Record> {
    let (k, keys) = held(tenant, db, name);
    let mut b = unit.begin(keys).await?;
    if let Some(v) = b.get(&k)? {
        drop(b);
        return Record::decode(&v).ok_or_else(corrupt);
    }
    let r = Record {
        object: next_object(&mut b, tenant)?,
        phase: Phase::Active,
        abandoned: Vec::new(),
    };
    b.put(k, r.encode())?;
    commit(b).await?;
    Ok(r)
}

/// Claims namespace `name` of database `db` for a copy from its SQL-era
/// tables, at `now_ms`, with `token` (random, not 0). A record that is
/// active or copied is returned as such; a fresh claim of another caller
/// is [`Claimed::Busy`]; a stale one is taken over with a fresh object.
///
/// # Errors
/// The engine's; every object used.
pub async fn claim<U: Unit>(
    unit: &U,
    tenant: u64,
    db: u64,
    name: &str,
    now_ms: i64,
    token: u64,
) -> StoreResult<Claimed> {
    let (k, keys) = held(tenant, db, name);
    let mut b = unit.begin(keys).await?;
    let old = b
        .get(&k)?
        .map(|v| Record::decode(&v).ok_or_else(corrupt))
        .transpose()?;
    let mut abandoned = Vec::new();
    match old {
        Some(Record {
            object,
            phase: Phase::Active,
            ..
        }) => return Ok(Claimed::Active(object)),
        Some(Record {
            object,
            phase: Phase::Copied,
            ..
        }) => return Ok(Claimed::Copied(object)),
        Some(Record {
            phase: Phase::Copying { at_ms, .. },
            ..
        }) if now_ms.saturating_sub(at_ms) < STALE_MS => return Ok(Claimed::Busy),
        Some(r) => {
            abandoned = r.abandoned;
            abandoned.push(r.object);
        }
        None => {}
    }
    let object = next_object(&mut b, tenant)?;
    let r = Record {
        object,
        phase: Phase::Copying {
            token,
            at_ms: now_ms,
        },
        abandoned,
    };
    b.put(k, r.encode())?;
    commit(b).await?;
    Ok(Claimed::Mine { object, token })
}

/// Moves a claim on: `Some(at_ms)` renews it (a heartbeat), `None` marks
/// the copy done (`Copied`). `false` when the claim isn't `token`'s any
/// more (it was taken over): the caller stops.
///
/// # Errors
/// The engine's.
pub async fn advance<U: Unit>(
    unit: &U,
    tenant: u64,
    db: u64,
    name: &str,
    token: u64,
    heartbeat: Option<i64>,
) -> StoreResult<bool> {
    let k = entry_key(tenant, db, name);
    let mut b = unit.begin(vec![k.clone()]).await?;
    let Some(mut r) = b
        .get(&k)?
        .map(|v| Record::decode(&v).ok_or_else(corrupt))
        .transpose()?
    else {
        return Ok(false);
    };
    if !matches!(r.phase, Phase::Copying { token: t, .. } if t == token) {
        return Ok(false);
    }
    r.phase = match heartbeat {
        Some(at_ms) => Phase::Copying { token, at_ms },
        None => Phase::Copied,
    };
    b.put(k, r.encode())?;
    commit(b).await?;
    Ok(true)
}

/// Makes a copied namespace active (its old tables are gone). `false`
/// when the record isn't copied (or is already active).
///
/// # Errors
/// The engine's.
pub async fn activate<U: Unit>(unit: &U, tenant: u64, db: u64, name: &str) -> StoreResult<bool> {
    let k = entry_key(tenant, db, name);
    let mut b = unit.begin(vec![k.clone()]).await?;
    let Some(mut r) = b
        .get(&k)?
        .map(|v| Record::decode(&v).ok_or_else(corrupt))
        .transpose()?
    else {
        return Ok(false);
    };
    if r.phase != Phase::Copied {
        return Ok(false);
    }
    r.phase = Phase::Active;
    b.put(k, r.encode())?;
    commit(b).await?;
    Ok(true)
}

/// Entries deleted per engine batch while a namespace is purged.
const PURGE_PAGE: usize = 1000;

/// The namespaces of `tenant` as recorded, `(database id, name, record)`,
/// of database `db` only when given, in key order.
///
/// # Errors
/// The engine's; a malformed entry.
pub async fn list<U: Unit>(
    unit: &U,
    tenant: u64,
    db: Option<u64>,
) -> StoreResult<Vec<(u64, String, Record)>> {
    let mut start = prefix(tenant, KIND_DIR);
    if let Some(d) = db {
        start.put_u64(d);
    }
    let end = crate::layout::after(&start);
    let mut from = start.to_vec();
    let mut out = Vec::new();
    let mut b = unit.begin(Vec::new()).await?;
    loop {
        let got = b.scan(&from, &end, 512)?;
        let Some((last, _)) = got.last() else {
            break;
        };
        from = crate::layout::after(last);
        let n = got.len();
        for (k, v) in got {
            let (d, name) = parse_entry_key(tenant, &k).ok_or_else(corrupt)?;
            out.push((d, name, Record::decode(&v).ok_or_else(corrupt)?));
        }
        if n < 512 {
            break;
        }
    }
    commit(b).await?;
    Ok(out)
}

/// The first and the after-last key of namespace object `object` of
/// `tenant`: every entry it holds.
#[must_use]
pub fn object_range(tenant: u64, object: u32) -> (Vec<u8>, Vec<u8>) {
    let at = |o: u32| {
        let mut b = BytesMut::with_capacity(16);
        b.put_u64(tenant);
        b.put_u32(0);
        b.put_u32(o);
        b.to_vec()
    };
    (at(object), at(object + 1))
}

/// Deletes every entry of namespace object `object` of `tenant`, a page
/// of [`PURGE_PAGE`] per engine batch; how many it deleted.
///
/// # Errors
/// The engine's; `object` isn't a namespace's.
pub async fn purge_object<U: Unit>(unit: &U, tenant: u64, object: u32) -> StoreResult<u64> {
    if !is_namespace(object) {
        return Err(StoreError::fatal("not a key-value namespace object"));
    }
    let (start, end) = object_range(tenant, object);
    let mut deleted = 0u64;
    loop {
        let mut b = unit.begin(Vec::new()).await?;
        let got = b.scan_latest(&start, &end, PURGE_PAGE)?;
        let n = got.len();
        for (k, _) in got {
            b.delete(k)?;
        }
        commit(b).await?;
        deleted += n as u64;
        if n < PURGE_PAGE {
            return Ok(deleted);
        }
    }
}

/// Removes namespace `name` of database `db` (a dropped database's): the
/// keys of its object and of the copies it gave up, then its directory
/// entry, which goes last so that a purge cut short is found and finished
/// by the next one. The objects purged (`[]`: it had no record).
///
/// # Errors
/// The engine's.
pub async fn purge<U: Unit>(unit: &U, tenant: u64, db: u64, name: &str) -> StoreResult<Vec<u32>> {
    let Some(r) = get(unit, tenant, db, name).await? else {
        return Ok(Vec::new());
    };
    let mut objects = r.abandoned.clone();
    objects.push(r.object);
    for o in &objects {
        purge_object(unit, tenant, *o).await?;
    }
    let k = entry_key(tenant, db, name);
    let mut b = unit.begin(vec![k.clone()]).await?;
    // Only the record purged: one made again meanwhile (it can't be:
    // the database id is gone) stays.
    if b.get(&k)?.and_then(|v| Record::decode(&v)) == Some(r) {
        b.delete(k)?;
        commit(b).await?;
    }
    Ok(objects)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mem::MemUnit;

    #[tokio::test]
    async fn a_dropped_databases_namespaces_are_purged_and_others_stay() {
        use crate::store::Batch as _;
        let u = MemUnit::new();
        let a = create(&u, 1, 10, "a").await.unwrap();
        let b = create(&u, 1, 10, "b").await.unwrap();
        let other = create(&u, 1, 11, "a").await.unwrap();
        let t2 = create(&u, 2, 10, "a").await.unwrap();
        // Some keys in each object (more than a page in `a`).
        let mut batch = u.begin(Vec::new()).await.unwrap();
        for (t, o, n) in [
            (1, a.object, PURGE_PAGE + 7),
            (1, b.object, 3),
            (1, other.object, 2),
            (2, t2.object, 2),
        ] {
            let (lo, _) = object_range(t, o);
            for i in 0..n {
                let mut k = lo.clone();
                k.extend_from_slice(format!("M{i:06}").as_bytes());
                batch.put(Bytes::from(k), Bytes::from_static(b"x")).unwrap();
            }
        }
        commit(batch).await.unwrap();
        let count = |t: u64, o: u32| {
            let u = &u;
            async move {
                let (lo, hi) = object_range(t, o);
                let mut b = u.begin(Vec::new()).await.unwrap();
                let n = b.scan(&lo, &hi, 1_000_000).unwrap().len();
                drop(b);
                n
            }
        };
        let listed = list(&u, 1, Some(10)).await.unwrap();
        assert_eq!(
            listed
                .iter()
                .map(|(_, n, _)| n.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert_eq!(list(&u, 1, None).await.unwrap().len(), 3);
        for (_, name, _) in &listed {
            purge(&u, 1, 10, name).await.unwrap();
        }
        assert_eq!(count(1, a.object).await, 0);
        assert_eq!(count(1, b.object).await, 0);
        assert_eq!(count(1, other.object).await, 2);
        assert_eq!(count(2, t2.object).await, 2);
        assert!(list(&u, 1, Some(10)).await.unwrap().is_empty());
        assert_eq!(get(&u, 1, 11, "a").await.unwrap(), Some(other));
        // Purging what has no record does nothing.
        assert!(purge(&u, 1, 10, "a").await.unwrap().is_empty());
        // A new namespace never reuses a purged object.
        assert_ne!(create(&u, 1, 10, "a").await.unwrap().object, a.object);
    }

    #[test]
    fn records_round_trip() {
        for r in [
            Record {
                object: NAMESPACE_BASE,
                phase: Phase::Active,
                abandoned: vec![],
            },
            Record {
                object: NAMESPACE_BASE + 9,
                phase: Phase::Copying {
                    token: 77,
                    at_ms: 1_700_000_000_000,
                },
                abandoned: vec![NAMESPACE_BASE + 1, NAMESPACE_BASE + 4],
            },
            Record {
                object: DIR_OBJECT - 1,
                phase: Phase::Copied,
                abandoned: vec![],
            },
        ] {
            assert_eq!(Record::decode(&r.encode()), Some(r));
        }
        assert_eq!(Record::decode(b"\x09"), None);
        let k = entry_key(5, 12, "carts");
        assert_eq!(parse_entry_key(5, &k), Some((12, "carts".to_owned())));
        assert_eq!(parse_entry_key(6, &k), None);
        assert!(is_namespace(NAMESPACE_BASE) && !is_namespace(DIR_OBJECT));
        assert!(
            sprig_engine::keys::REDIS_OBJECTS.contains(&NAMESPACE_BASE)
                && sprig_engine::keys::REDIS_OBJECTS.contains(&DIR_OBJECT)
        );
    }

    #[tokio::test]
    async fn objects_are_never_handed_out_twice() {
        let u = MemUnit::new();
        let a = create(&u, 1, 10, "a").await.unwrap();
        let again = create(&u, 1, 10, "a").await.unwrap();
        assert_eq!(a, again);
        let b = create(&u, 1, 10, "b").await.unwrap();
        // Another database id (a re-created database): a new namespace.
        let a2 = create(&u, 1, 11, "a").await.unwrap();
        // Another tenant has its own counter.
        let other = create(&u, 2, 10, "a").await.unwrap();
        assert_eq!(a.object, NAMESPACE_BASE);
        assert_eq!(b.object, NAMESPACE_BASE + 1);
        assert_eq!(a2.object, NAMESPACE_BASE + 2);
        assert_eq!(other.object, NAMESPACE_BASE);
        assert_eq!(get(&u, 1, 10, "zz").await.unwrap(), None);
        assert_eq!(get(&u, 1, 10, "b").await.unwrap(), Some(b));
    }

    #[tokio::test]
    async fn a_copy_claim_is_exclusive_and_a_stale_one_moves_to_a_fresh_object() {
        let u = MemUnit::new();
        let t0 = 1_000_000;
        let Claimed::Mine { object: o1, token } = claim(&u, 1, 3, "ns", t0, 11).await.unwrap()
        else {
            panic!("not claimed");
        };
        assert_eq!(
            claim(&u, 1, 3, "ns", t0 + 1000, 22).await.unwrap(),
            Claimed::Busy
        );
        // A heartbeat keeps it.
        assert!(
            advance(&u, 1, 3, "ns", token, Some(t0 + 20_000))
                .await
                .unwrap()
        );
        assert_eq!(
            claim(&u, 1, 3, "ns", t0 + 40_000, 22).await.unwrap(),
            Claimed::Busy
        );
        // No heartbeat for STALE_MS: another caller takes it, in a new object.
        let Claimed::Mine {
            object: o2,
            token: t2,
        } = claim(&u, 1, 3, "ns", t0 + 20_000 + STALE_MS, 22)
            .await
            .unwrap()
        else {
            panic!("not taken over");
        };
        assert_ne!(o1, o2);
        // The first claimer can't move it on any more.
        assert!(!advance(&u, 1, 3, "ns", token, None).await.unwrap());
        assert!(!activate(&u, 1, 3, "ns").await.unwrap());
        assert!(advance(&u, 1, 3, "ns", t2, None).await.unwrap());
        assert_eq!(
            claim(&u, 1, 3, "ns", t0 + 90_000, 33).await.unwrap(),
            Claimed::Copied(o2)
        );
        assert!(activate(&u, 1, 3, "ns").await.unwrap());
        let r = get(&u, 1, 3, "ns").await.unwrap().unwrap();
        assert_eq!(r.object, o2);
        assert_eq!(r.phase, Phase::Active);
        assert_eq!(r.abandoned, vec![o1]);
        assert_eq!(
            claim(&u, 1, 3, "ns", t0 + 99_000, 44).await.unwrap(),
            Claimed::Active(o2)
        );
        assert_eq!(create(&u, 1, 3, "ns").await.unwrap().object, o2);
    }
}
