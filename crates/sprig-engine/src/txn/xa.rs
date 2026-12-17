//! XA on one unit: `XA PREPARE`, `XA COMMIT`, `XA ROLLBACK`, `XA RECOVER`.
//!
//! **Prepare** makes the transaction's outcome independent of its session
//! and of a crash. Its buffered writes (the intents) and the keys it holds
//! exclusively (the lock list) go into the log as one record, stored under
//! a reserved key of the unit; the client is answered once that entry is
//! durable. The transaction then leaves its session and waits in the unit's
//! list of prepared transactions, where any session can finish it by its
//! XID. At prepare it gives up its shared record locks and its gap locks,
//! so a prepared transaction never blocks an insert or a reader's shared
//! lock; it keeps its exclusive record locks. (At SERIALIZABLE it keeps
//! everything, as `InnoDB` does.)
//!
//! **Commit** writes the versions at a fresh commit timestamp and deletes
//! the prepare record in the same log entry, so after a crash the
//! transaction is either still prepared or committed, never both and never
//! neither. **Rollback** deletes the record and releases the locks.
//!
//! **Branches across units** (SE2290). The record lives in the unit of the
//! branch's first write; each other unit the branch wrote or locked gets a
//! share record (`xs:`): its writes and locks there, and the record's unit.
//! The records are written by one commit across units, so a branch is
//! prepared on all its units or on none. Whichever node leads a unit holds
//! the locks of every share recorded in it, so a writer on a unit's next
//! leader waits for the branch as it would on the node that prepared it.
//! `XA COMMIT` (and `XA ROLLBACK`) deletes each share record in the entry
//! that applies (or drops) that unit's share: the protocol across units
//! applies a share only while its prepare record is there, so a share is
//! applied once per unit, and a retry after the commit point finds no
//! branch (1397). Both run on the record unit's leader and ask for the
//! other units' leaderships, also with sessions on any node (SE2291).
//!
//! **Recovery.** Before the unit's first transaction after a restart, the
//! prepare records in the store are read back: each becomes a prepared
//! transaction again, holding its exclusive locks, listed by `XA RECOVER`.
//!
//! **Splits and merges** (SE2193, SE2195). A prepared branch's writes are
//! placed under the shard maps of its prepare, and its exclusive locks are
//! on those keys. A cutover that moved them would leave the branch with
//! writes its `XA COMMIT` can't apply (the span is retired) and locks that
//! no longer keep writers of those rows out. So the prepare is refused
//! once a cutover moved its rows (39424), and a cutover of a span that a
//! prepared branch wrote or exclusively locked waits for its `XA COMMIT` or
//! `XA ROLLBACK` ([`TxnShared::xa_holding`]); the job's runner gives the
//! job up after `shards::XA_CUTOVER_WAIT`.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use bytes::Bytes;
use sprig_common::{Result, SprigError};

use super::durable::DurableTicket;
use super::shared::PreparedTxn;
use super::transaction::{AbortReason, CommitTicket, Extra, Phase};
use super::{CommitPath, Isolation, Persona, Txn, TxnShared};
use crate::keys::{self, KeyRange};
use crate::log::Payload;
use crate::store::{Cf, IterOpts};

/// `ER_XAER_NOTA`: no prepared transaction has this XID.
pub const ER_XAER_NOTA: u16 = 1397;
/// `ER_XAER_DUPID`: a prepared transaction already has this XID.
pub const ER_XAER_DUPID: u16 = 1440;

/// The longest XID the engine stores, in bytes (a format id, and a global
/// and a branch part of up to 64 bytes each, however the caller packs them).
pub const MAX_XID_LEN: usize = 255;

/// 1397: unknown XID.
#[must_use]
pub fn xaer_nota() -> SprigError {
    SprigError::standard(ER_XAER_NOTA, *b"XAE04", "XAER_NOTA: Unknown XID")
}

/// 1440: the XID is taken.
#[must_use]
pub fn xaer_dupid() -> SprigError {
    SprigError::standard(
        ER_XAER_DUPID,
        *b"XAE08",
        "XAER_DUPID: The XID already exists",
    )
}

/// The field name of prepare records among a unit's bookkeeping keys.
pub(crate) const FIELD: &[u8] = b"xa:";
/// The field name of share records (a branch's part in another unit).
pub(crate) const SHARE_FIELD: &[u8] = b"xs:";
const RECORD_FORMAT: u8 = 1;

/// The XID of `unit`'s prepare record key `key`, if it is one.
fn record_xid(unit: u64, key: &[u8]) -> Option<&[u8]> {
    key.strip_prefix(keys::unit_meta_key(unit, FIELD).as_slice())
}

/// The reserved key of `xid`'s share record in `unit`.
pub(crate) fn share_key(unit: u64, xid: &[u8]) -> Vec<u8> {
    let mut field = Vec::with_capacity(SHARE_FIELD.len() + xid.len());
    field.extend_from_slice(SHARE_FIELD);
    field.extend_from_slice(xid);
    keys::unit_meta_key(unit, &field)
}

/// [`crate::txn::renumber_cross`] for XA records: an `xa:` record's and
/// an `xs:` share record's keys through `key`, a share's record unit
/// through `unit`. The field (the XID) stays. `None`: not an XA record, or
/// it doesn't decode.
pub(crate) fn renumber_xa(
    field: &[u8],
    value: Option<&[u8]>,
    key: &dyn Fn(&[u8]) -> Vec<u8>,
    unit: &dyn Fn(u64) -> u64,
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    let share = if field.starts_with(FIELD) {
        false
    } else if field.starts_with(SHARE_FIELD) {
        true
    } else {
        return None;
    };
    let Some(raw) = value else {
        return Some((field.to_vec(), None));
    };
    let (home, (writes, locks)) = if share {
        decode_share(raw).ok()?
    } else {
        (0, decode(raw).ok()?)
    };
    let writes: Vec<(Bytes, Option<Bytes>)> = writes
        .into_iter()
        .map(|(k, v)| (Bytes::from(key(&k)), v))
        .collect();
    let locks: Vec<Bytes> = locks.iter().map(|k| Bytes::from(key(k))).collect();
    let v = if share {
        encode_share(unit(home), &writes, &locks)
    } else {
        encode(&writes, &locks)
    };
    Some((field.to_vec(), Some(v)))
}

/// The XID of `key`, if it is a share record's key in `unit`.
pub(crate) fn share_xid(unit: u64, key: &[u8]) -> Option<&[u8]> {
    key.strip_prefix(keys::unit_meta_key(unit, SHARE_FIELD).as_slice())
}

/// A share record: the record's unit, then the share as a prepare record.
fn encode_share(home: u64, writes: &[(Bytes, Option<Bytes>)], locks: &[Bytes]) -> Vec<u8> {
    let mut out = home.to_be_bytes().to_vec();
    out.extend_from_slice(&encode(writes, locks));
    out
}

fn decode_share(raw: &[u8]) -> Result<(u64, Record)> {
    let (head, rest) = raw.split_at_checked(8).ok_or_else(Reader::bad)?;
    let home = u64::from_be_bytes(head.try_into().map_err(|_| Reader::bad())?);
    Ok((home, decode(rest)?))
}

/// One unit's part of a branch: its writes and its other locked keys.
type Part = (Vec<(Bytes, Option<Bytes>)>, Vec<Bytes>);

/// The branch's writes and locks by unit, `home` left out.
fn other_parts(
    path: &dyn CommitPath,
    home: u64,
    writes: &[(Bytes, Option<Bytes>)],
    locks: &[Bytes],
) -> std::collections::BTreeMap<u64, Part> {
    let mut parts: std::collections::BTreeMap<u64, Part> = std::collections::BTreeMap::new();
    for (k, v) in writes {
        let u = path.unit_of(k);
        if u != home {
            parts.entry(u).or_default().0.push((k.clone(), v.clone()));
        }
    }
    for k in locks {
        let u = path.unit_of(k);
        if u != home {
            parts.entry(u).or_default().1.push(k.clone());
        }
    }
    parts
}

/// An XID as text for logs.
pub(super) fn xid_text(xid: &[u8]) -> String {
    xid.iter().fold(String::from("0x"), |mut s, b| {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// Logs a refused `XA COMMIT` or `XA ROLLBACK` (its first tries, then
/// every 25th): the branch stays prepared.
fn log_refused(
    shared: &TxnShared,
    what: &str,
    xid: &[u8],
    p: Option<&PreparedTxn>,
    e: &SprigError,
) {
    let n = shared.xa_refused_try(xid);
    if n <= 3 || n.is_multiple_of(25) {
        tracing::info!(
            xid = %xid_text(xid),
            home = p.map(|p| p.home),
            shares = ?p.map(|p| p.shares.clone()),
            attempt = n,
            error = %e,
            "{what} refused; the branch stays prepared"
        );
    }
}

/// The reserved key of `xid`'s prepare record.
fn record_key(unit: u64, xid: &[u8]) -> Vec<u8> {
    let mut field = Vec::with_capacity(FIELD.len() + xid.len());
    field.extend_from_slice(FIELD);
    field.extend_from_slice(xid);
    keys::unit_meta_key(unit, &field)
}

fn put_len(out: &mut Vec<u8>, n: usize) {
    out.extend_from_slice(&u32::try_from(n).unwrap_or(u32::MAX).to_be_bytes());
}

/// A prepare record: the intents, then the other exclusively locked keys.
///
/// ```text
/// record := 0x01 | u32 writes | write* | u32 locks | (u32 len | key)*
/// write  := u32 len | key | 0x00 (put) u32 len value | 0x01 (delete)
/// ```
fn encode(writes: &[(Bytes, Option<Bytes>)], locks: &[Bytes]) -> Vec<u8> {
    let mut out = vec![RECORD_FORMAT];
    put_len(&mut out, writes.len());
    for (k, v) in writes {
        put_len(&mut out, k.len());
        out.extend_from_slice(k);
        match v {
            Some(v) => {
                out.push(0);
                put_len(&mut out, v.len());
                out.extend_from_slice(v);
            }
            None => out.push(1),
        }
    }
    put_len(&mut out, locks.len());
    for k in locks {
        put_len(&mut out, k.len());
        out.extend_from_slice(k);
    }
    out
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn bad() -> SprigError {
        SprigError::internal("malformed XA prepare record")
    }

    fn byte(&mut self) -> Result<u8> {
        let (&b, rest) = self.0.split_first().ok_or_else(Self::bad)?;
        self.0 = rest;
        Ok(b)
    }

    fn len(&mut self) -> Result<usize> {
        let (head, rest) = self.0.split_at_checked(4).ok_or_else(Self::bad)?;
        self.0 = rest;
        let mut b = [0; 4];
        b.copy_from_slice(head);
        Ok(u32::from_be_bytes(b) as usize)
    }

    fn bytes(&mut self) -> Result<Bytes> {
        let n = self.len()?;
        let (head, rest) = self.0.split_at_checked(n).ok_or_else(Self::bad)?;
        self.0 = rest;
        Ok(Bytes::copy_from_slice(head))
    }
}

type Record = (Vec<(Bytes, Option<Bytes>)>, Vec<Bytes>);

fn decode(raw: &[u8]) -> Result<Record> {
    let mut r = Reader(raw);
    if r.byte()? != RECORD_FORMAT {
        return Err(Reader::bad());
    }
    let n = r.len()?;
    let mut writes = Vec::with_capacity(n.min(1 << 16));
    for _ in 0..n {
        let k = r.bytes()?;
        let v = match r.byte()? {
            0 => Some(r.bytes()?),
            1 => None,
            _ => return Err(Reader::bad()),
        };
        writes.push((k, v));
    }
    let n = r.len()?;
    let mut locks = Vec::with_capacity(n.min(1 << 16));
    for _ in 0..n {
        locks.push(r.bytes()?);
    }
    Ok((writes, locks))
}

impl Txn {
    /// `XA PREPARE`: makes the transaction's writes and exclusive locks
    /// durable under `xid` and hands the transaction to the unit, where
    /// [`Txn::xa_commit`] or [`Txn::xa_rollback`] finishes it from any
    /// session, also after a restart. Answer the client once the ticket is
    /// durable. Afterwards this handle is finished (`state().is_open` is
    /// false) and can be dropped; the locks stay with the unit.
    ///
    /// The transaction's shared record locks and gap locks are released
    /// (not at SERIALIZABLE); its exclusive record locks stay.
    ///
    /// # Errors
    /// 1440 if `xid` is already prepared (the transaction stays open and
    /// unchanged); the transaction is not active; `xid` is too long; or the
    /// log refused the record (the transaction is then rolled back, 1213).
    #[allow(clippy::too_many_lines)]
    pub fn xa_prepare(&mut self, xid: &[u8]) -> Result<DurableTicket> {
        self.ensure_active()?;
        self.check_uncertain()?;
        if xid.len() > MAX_XID_LEN {
            return Err(SprigError::internal("XID too long"));
        }
        if self.has_plain_writes() {
            return Err(SprigError::standard(
                1235,
                *b"42000",
                "This version of SprigDB doesn't yet support XA PREPARE of a transaction that \
                 published or acknowledged queue messages",
            ));
        }
        if self.has_remote_parts() {
            return Err(SprigError::standard(
                1235,
                *b"42000",
                "This version of SprigDB doesn't yet support XA PREPARE of a transaction that \
                 locked rows of a shard led by another node",
            ));
        }
        let path = self.path.clone();
        let shared = path.shared();
        let writes = self.writes.writes();
        let mut locks = shared.locks.exclusive_keys(self.id);
        locks.retain(|k| writes.binary_search_by(|(w, _)| w.cmp(k)).is_err());
        // No cutover of a span the branch wrote or locked may land between
        // the check of its maps below and its listing as prepared, where a
        // cutover looks for it (SE2195): its sources' cutovers are held
        // until then. A cutover on its way: wait for it, then the check
        // refuses.
        let keys = || {
            writes
                .iter()
                .map(|(k, _)| k.as_ref())
                .chain(locks.iter().map(AsRef::as_ref))
        };
        path.wait_split_fences(&mut keys());
        let _spans_held = match path.hold_spans(&mut keys()) {
            Ok(h) => h,
            Err(e) => return Err(self.abort(AbortReason::MapChanged, e)),
        };
        // Writes placed under a shard map a cutover replaced would be
        // refused at XA COMMIT and leave the branch prepared: 39424 now,
        // while the client can still retry (SE2193).
        if !self.maps_held() {
            return Err(self.abort(AbortReason::MapChanged, super::errors::map_changed()));
        }
        let epochs = self.led_epochs(&*path, &mut keys())?;
        shared.recover_once(&*path);
        if shared.xa_known(xid) {
            return Err(xaer_dupid());
        }
        let record = encode(&writes, &locks);
        // The record lives in the unit of the transaction's first write.
        let home = writes
            .first()
            .map_or_else(|| path.notes_unit(), |(k, _)| path.unit_of(k));
        let key = record_key(home, xid);
        let parts = other_parts(&*path, home, &writes, &locks);
        let durability = self.opts.durability;
        let prepared = PreparedTxn {
            id: self.id,
            writes,
            ticket: DurableTicket::Ready,
            durability,
            home,
            shares: parts.keys().copied().collect(),
            finishing: false,
            claim: 0,
        };
        let queued = if parts.is_empty() {
            let mut p = Payload::with_capacity(key.len() + record.len() + 16);
            p.put(Cf::Data, &key, &record);
            // Under the leadership checked above (SE2359).
            let led = epochs.iter().find(|(u, _)| *u == home).map(|(_, e)| *e);
            shared.xa_register(xid, prepared, || match led {
                Some(e) => path.propose_led(home, e, p.into_bytes(), durability),
                None => propose_one(&*path, home, p.into_bytes(), durability),
            })
        } else {
            // Across units (SE2290): the record and a share record in
            // each other unit, all or none, by one commit across units
            // (its own lock owner: the branch keeps its locks). The XID is
            // taken meanwhile; the list's latch isn't held across the
            // commit's waits.
            let mut notes = vec![Extra::Put(Cf::Data, key.clone(), record)];
            for (u, (w, l)) in &parts {
                notes.push(Extra::Put(
                    Cf::Data,
                    share_key(*u, xid),
                    encode_share(home, w, l),
                ));
            }
            shared.xa_reserve(xid, prepared).and_then(|()| {
                shared.hold_shares_led_here(&*path, xid, home, &parts);
                let carrier = shared.fresh_txn_id();
                let done = shared
                    .commit_writes_noted(&*path, carrier, Vec::new(), durability, None, &notes)
                    .map(|(_, t)| t);
                let r = shared.xa_reserved(xid, done);
                if r.is_err() {
                    shared.release_xa_shares(xid);
                }
                r
            })
        };
        let ticket = match queued {
            Ok(t) => t,
            // Another session prepared the same XID in between.
            Err(e) if super::errors::errno(&e) == Some(ER_XAER_DUPID) => return Err(e),
            Err(e) => return Err(self.abort(AbortReason::LeaderChange, e)),
        };
        // MariaDB gives up the shared and gap locks at prepare, except at
        // SERIALIZABLE. MySQL 8.4 keeps every lock until the branch is
        // finished (both were probed).
        if self.opts.persona == Persona::MariaDb && self.opts.isolation != Isolation::Serializable {
            shared.locks.release_shared_and_gaps(self.id);
        }
        // The session's handle ends here; the locks stay with the unit.
        self.detach();
        let dep = std::mem::take(&mut self.dep);
        self.finish(Phase::Done);
        Ok(ticket.max(dep))
    }

    /// SE2359: a branch is prepared only by the leader of every unit it
    /// wrote or locked, and only if no leadership change doomed its locks
    /// (taken on a follower, or under an earlier leadership), as a COMMIT
    /// is refused. Before, XA PREPARE checked neither: a transaction that
    /// locked and read a row on a follower prepared once that node led the
    /// unit, beside a branch the old leader had prepared over the same
    /// row, and both committed. The epochs are read before the doom check:
    /// `lead_at` dooms before it sets the epoch, so a doom of the take an
    /// epoch shows is seen. Returns each replicated unit's epoch.
    fn led_epochs(
        &mut self,
        path: &dyn CommitPath,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> Result<Vec<(u64, u64)>> {
        let mut epochs: Vec<(u64, u64)> = Vec::new();
        for k in keys {
            let u = path.unit_of(k);
            if !path.unit_has_leader(u) || epochs.iter().any(|(x, _)| *x == u) {
                continue;
            }
            let e = path.leader_epoch_of(u);
            if e == 0 {
                return Err(self.abort(AbortReason::LeaderChange, super::errors::leader_lost()));
            }
            epochs.push((u, e));
        }
        self.check_doomed()?;
        Ok(epochs)
    }

    /// Whether a prepared transaction has `xid` (`XA START` refuses a
    /// taken XID with 1440).
    #[must_use]
    pub fn xa_exists(path: &Arc<dyn CommitPath>, xid: &[u8]) -> bool {
        let shared = path.shared();
        shared.recover_once(&**path);
        shared.xa_known(xid)
    }

    /// `XA COMMIT` of a prepared transaction, from any session. Answer the
    /// client once the ticket is durable.
    ///
    /// # Errors
    /// 1397 if no prepared transaction has `xid`; or the log refused the
    /// commit (the transaction stays prepared).
    pub fn xa_commit(path: &Arc<dyn CommitPath>, xid: &[u8]) -> Result<CommitTicket> {
        let shared = path.shared();
        shared.recover_once(&**path);
        let Some(p) = shared.xa_claim(xid) else {
            let e = unknown_xid(&**path, xid);
            log_refused(shared, "XA COMMIT", xid, None, &e);
            return Err(e);
        };
        let key = record_key(p.home, xid);
        // Each share record goes in the entry that applies its unit's
        // share (SE2290).
        let notes: Vec<Extra> = p
            .shares
            .iter()
            .map(|u| Extra::Delete(Cf::Data, share_key(*u, xid)))
            .collect();
        shared.xa_finishing(xid, &p, false);
        let done = shared.commit_writes_noted(
            &**path,
            p.id,
            p.writes.clone(),
            p.durability,
            Some(&key),
            &notes,
        );
        // A commit across units whose coordinator stopped part way has an
        // outcome only its resolver learns: the XID stays claimed (neither
        // commit nor rollback can run on it) until that resolver finishes
        // it (SE2358).
        shared.xa_end_claim(xid, &p, false, done.is_ok());
        let (cts, ticket) = match done {
            Ok(d) => d,
            Err(e) => {
                log_refused(shared, "XA COMMIT", xid, Some(&p), &e);
                return Err(e);
            }
        };
        // The shares' own lock owners go with each share's entry, once it
        // is applied (SE2331), not here: here only the commit point is
        // queued.
        shared.xa_forget_tries(xid);
        if !p.shares.is_empty() {
            tracing::info!(
                xid = %xid_text(xid),
                home = p.home,
                shares = ?p.shares,
                cts = cts.0,
                "XA COMMIT of a branch across units: its commit point is queued; each share applies once, with its share record's deletion"
            );
        }
        Ok(CommitTicket::new(Some(cts), cts, ticket.max(p.ticket)))
    }

    /// `XA ROLLBACK` of a prepared transaction, from any session. The locks
    /// are released at once; answer the client once the ticket is durable.
    ///
    /// # Errors
    /// 1397 if no prepared transaction has `xid`; or the log refused the
    /// entry (the transaction stays prepared).
    pub fn xa_rollback(path: &Arc<dyn CommitPath>, xid: &[u8]) -> Result<DurableTicket> {
        let shared = path.shared();
        shared.recover_once(&**path);
        let Some(p) = shared.xa_claim(xid) else {
            let e = unknown_xid(&**path, xid);
            log_refused(shared, "XA ROLLBACK", xid, None, &e);
            return Err(e);
        };
        let key = record_key(p.home, xid);
        if !p.shares.is_empty() {
            // Across units (SE2290): the record and every share record go
            // in one commit across units, all or none; it releases the
            // branch's locks.
            let notes: Vec<Extra> = p
                .shares
                .iter()
                .map(|u| Extra::Delete(Cf::Data, share_key(*u, xid)))
                .collect();
            shared.xa_finishing(xid, &p, true);
            let done = shared.commit_writes_noted(
                &**path,
                p.id,
                Vec::new(),
                p.durability,
                Some(&key),
                &notes,
            );
            shared.xa_end_claim(xid, &p, true, done.is_ok());
            let ticket = match done {
                Ok((_, t)) => t,
                Err(e) => {
                    log_refused(shared, "XA ROLLBACK", xid, Some(&p), &e);
                    return Err(e);
                }
            };
            shared.release_xa_shares(xid);
            shared.note_rollback();
            return Ok(ticket.max(p.ticket));
        }
        let mut payload = Payload::with_capacity(key.len() + 8);
        payload.delete(Cf::Data, &key);
        let queued = propose_one(&**path, p.home, payload.into_bytes(), p.durability);
        shared.xa_finished(xid, queued.is_ok());
        let ticket = match queued {
            Ok(t) => t,
            Err(e) => {
                log_refused(shared, "XA ROLLBACK", xid, Some(&p), &e);
                return Err(e);
            }
        };
        shared.locks.release_all(p.id);
        shared.release_xa_shares(xid);
        shared.note_rollback();
        Ok(ticket.max(p.ticket))
    }

    /// `XA RECOVER`: the XIDs of the unit's prepared transactions, sorted.
    #[must_use]
    pub fn xa_recover(path: &Arc<dyn CommitPath>) -> Vec<Vec<u8>> {
        let shared = path.shared();
        shared.recover_once(&**path);
        shared.xa_list()
    }
}

impl Txn {
    /// `XA RECOVER` for `tenant` (SE2332): every prepared branch whose
    /// record is in one of the tenant's units this node holds a copy of,
    /// led here or not. The branches listed here, then each unit's records
    /// once this node's copy has caught up with the unit's leader (a
    /// follower read). Sorted, each once.
    ///
    /// # Errors
    /// Retryable while a unit has no leader to catch up with (a leadership
    /// is moving), or while a branch's record is still being written by a
    /// commit across units: then a branch could be missing from the list,
    /// and a transaction manager must never take a missing branch for a
    /// finished one. Before, `XA RECOVER` listed only the branches whose
    /// record's unit this node led: on every node a branch could be
    /// missing while that unit's leadership moved.
    pub fn xa_recover_of(path: &Arc<dyn CommitPath>, tenant: u64) -> Result<Vec<Vec<u8>>> {
        let shared = path.shared();
        shared.recover_once(&**path);
        let mut xids = shared.xa_list_of(tenant);
        for u in path.held_units() {
            if crate::shards::unit_tenant(crate::log::UnitId(u)) != tenant
                || !path.unit_has_leader(u)
            {
                continue;
            }
            path.follower_read(u)?;
            if let Some(x) = super::shared::cross::xa_records_in_prepares(&**path, u)?
                .into_iter()
                .next()
            {
                return Err(SprigError::new(
                    sprig_common::SprigCode::ShardMoved,
                    format!(
                        "the prepared XA transaction {} is still being recorded in unit {u}; retry",
                        xid_text(&x)
                    ),
                ));
            }
            let prefix = keys::unit_meta_key(u, FIELD);
            let mut it = path
                .store()
                .iter(Cf::Data, IterOpts::range(&KeyRange::prefix(&prefix)));
            it.seek_to_first();
            while it.valid() {
                xids.push(it.key()[prefix.len()..].to_vec());
                it.next();
            }
            it.status().and_then(crate::store::Read::expect_ready)?;
        }
        xids.sort_unstable();
        xids.dedup();
        Ok(xids)
    }
}

/// Proposes `payload` to `unit` alone.
fn propose_one(
    path: &dyn CommitPath,
    unit: u64,
    payload: Vec<u8>,
    durability: Option<crate::log::Durability>,
) -> Result<DurableTicket> {
    path.propose_many(vec![(unit, payload)], durability)?
        .pop()
        .ok_or_else(|| SprigError::internal("the log returned no ticket"))
}

/// Calls `f` with each XA prepare record in `path`'s store (every unit's
/// bookkeeping: `<prefix> | unit u64 | field`): its unit, XID and raw
/// record, until `f` answers false.
/// `XA COMMIT` or `XA ROLLBACK` of an XID this node doesn't list: 1397
/// when no copy of a prepare record with it is in this node's store (or a
/// finish of it is under way here).
/// A branch is listed only by the node leading the unit of its record
/// (SE2198), and only once that node took the unit: after a restart, or on
/// another node than that unit's leader, a prepared branch is "not led
/// here" (39110, retry), never "unknown". Before, a client whose commit's
/// answer was lost at a restart got 1397, took the branch for committed,
/// and left it prepared.
fn unknown_xid(path: &dyn CommitPath, xid: &[u8]) -> SprigError {
    // Claimed by a finish under way here: that one decides (as before).
    if path.shared().xa_claimed(xid) {
        return xaer_nota();
    }
    let mut home = None;
    each_record(path, |u, x, _| {
        if x == xid {
            home = Some(u);
        }
        home.is_none()
    });
    if home.is_none() {
        // Still being recorded by a commit across units (SE2332).
        for u in path.held_units() {
            if super::shared::cross::xa_records_in_prepares(path, u)
                .is_ok_and(|x| x.iter().any(|x| x == xid))
            {
                home = Some(u);
                break;
            }
        }
    }
    match home {
        Some(u) => SprigError::new(
            sprig_common::SprigCode::ShardMoved,
            format!(
                "the prepared XA transaction is in unit {u}, which this node doesn't lead now; retry"
            ),
        ),
        None => xaer_nota(),
    }
}

fn each_record(path: &dyn CommitPath, f: impl FnMut(u64, &[u8], &[u8]) -> bool) {
    each_field(path, FIELD, f);
}

/// [`each_record`] for the records under `field` (`xa:` or `xs:`).
fn each_field(path: &dyn CommitPath, field: &[u8], mut f: impl FnMut(u64, &[u8], &[u8]) -> bool) {
    let all = keys::unit_meta_key(0, b"");
    let prefix = &all[..all.len() - 8];
    let mut it = path
        .store()
        .iter(Cf::Data, IterOpts::range(&KeyRange::prefix(prefix)));
    it.seek_to_first();
    while it.valid() {
        let rest = &it.key()[prefix.len()..];
        if rest.len() >= 8
            && let Some(xid) = rest[8..].strip_prefix(field)
        {
            let home = u64::from_be_bytes(rest[..8].try_into().unwrap_or([0; 8]));
            if !f(home, xid, it.value()) {
                return;
            }
        }
        it.next();
    }
}

impl TxnShared {
    /// The XID of a prepared XA branch that wrote or exclusively locked a
    /// key `in_span` accepts (physical keys), if any (SE2195): the branches
    /// listed here (prepared on this node, or read back when it took their
    /// unit; after a restart, once read back), then every prepare record in
    /// this node's store (a branch whose unit another node leads). A
    /// split's or merge's cutover of that span waits for it.
    pub(crate) fn xa_holding(
        &self,
        path: &dyn CommitPath,
        in_span: &dyn Fn(&[u8]) -> bool,
    ) -> Option<Vec<u8>> {
        self.recover_once(path);
        for (xid, id, wrote) in self.xa_wrote(in_span) {
            if wrote || self.locks.exclusive_keys(id).iter().any(|k| in_span(k)) {
                return Some(xid);
            }
        }
        let mut found = None;
        each_record(path, |_, xid, raw| {
            if let Ok((writes, locks)) = decode(raw)
                && (writes.iter().any(|(k, _)| in_span(k)) || locks.iter().any(|k| in_span(k)))
            {
                found = Some(xid.to_vec());
                return false;
            }
            true
        });
        found
    }

    /// Reads the prepare records back from the store after a restart: each
    /// becomes a prepared transaction again, holding its exclusive locks.
    pub(crate) fn load_prepared(&self, path: &dyn CommitPath) {
        self.load_prepared_of(path, None);
    }

    /// [`TxnShared::load_prepared`] for one unit's records only (`None`:
    /// every unit's), after that unit's snapshot was ingested.
    pub(crate) fn load_prepared_of(&self, path: &dyn CommitPath, only: Option<u64>) {
        self.load_xa_of(path, only, false);
        self.load_xa_shares_of(path, only, false);
        // Commits across units a crash left unfinished.
        self.load_cross(path, only);
    }

    /// The shares of prepared XA branches recorded in `only` (or in every
    /// unit) that this node leads: their writes and locks there are held
    /// here, under the branch's own lock owner when it is listed here
    /// (SE2290). Their record's unit may be led by another node.
    pub(crate) fn load_xa_shares_of(&self, path: &dyn CommitPath, only: Option<u64>, taking: bool) {
        let mut found = Vec::new();
        // `taking`: `only` is the unit this node is taking (not counted as
        // led yet).
        each_field(path, SHARE_FIELD, |unit, xid, raw| {
            if only.is_none_or(|u| u == unit)
                && (taking || path.leader_epoch_of(unit) != 0)
                && !self.xa_share_done(unit, xid, false)
            {
                found.push((unit, xid.to_vec(), decode_share(raw)));
            }
            true
        });
        let mut met = Vec::new();
        for (unit, xid, share) in found {
            let (home, (writes, locks)) = match share {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(xid = %xid_text(&xid), unit, error = %e, "a prepared XA branch's share record can't be read; its rows aren't held");
                    continue;
                }
            };
            self.hold_share(unit, &xid, home, &writes, &locks, &mut met);
        }
        self.check_restored("an XA share read back", met);
    }

    /// SE2371: at XA PREPARE, the shares in units led here are held under
    /// their own owners at once, beside the session's locks, before the
    /// commit across units that records them (whose part in a unit may be
    /// resolved late, or by another node). A step-down of the record's
    /// unit then releases the branch's owner without releasing them.
    pub(crate) fn hold_shares_led_here(
        &self,
        path: &dyn CommitPath,
        xid: &[u8],
        home: u64,
        parts: &std::collections::BTreeMap<u64, Part>,
    ) {
        let mut met = Vec::new();
        for (u, (w, l)) in parts {
            if path.leader_epoch_of(*u) != 0 {
                self.hold_share(*u, xid, home, w, l, &mut met);
            }
        }
        self.check_restored("an XA share held at prepare", met);
    }

    /// Holds a prepared branch's share in `unit` (its `writes` and other
    /// `locks` there) under the share's lock owner here (SE2290).
    fn hold_share(
        &self,
        unit: u64,
        xid: &[u8],
        home: u64,
        writes: &[(Bytes, Option<Bytes>)],
        locks: &[Bytes],
        met: &mut Vec<(crate::locks::TxnId, Bytes)>,
    ) {
        let id = self.xa_share_owner(unit, xid);
        let weight = Arc::new(AtomicUsize::new(writes.len()));
        for k in writes.iter().map(|(k, _)| k).chain(locks) {
            self.restore_row(id, &weight, k, met);
        }
        if !self.xa_known(xid) {
            tracing::info!(
                xid = %xid_text(xid),
                unit,
                home,
                rows = writes.len() + locks.len(),
                "XA: this node leads a unit a prepared branch has a share in; it holds the share's rows"
            );
        }
    }

    /// Lists a prepared branch whose record is in `home` (not listed
    /// yet), holding its rows under a fresh lock owner.
    fn list_branch(
        &self,
        path: &dyn CommitPath,
        home: u64,
        xid: &[u8],
        writes: Vec<(Bytes, Option<Bytes>)>,
        locks: &[Bytes],
        met: &mut Vec<(crate::locks::TxnId, Bytes)>,
    ) {
        let id = self.fresh_txn_id();
        let weight = Arc::new(AtomicUsize::new(writes.len()));
        for k in writes.iter().map(|(k, _)| k).chain(locks) {
            self.restore_row(id, &weight, k, met);
        }
        self.xa_restore(
            xid,
            PreparedTxn {
                id,
                shares: other_parts(path, home, &writes, locks)
                    .keys()
                    .copied()
                    .collect(),
                writes,
                ticket: DurableTicket::Ready,
                durability: None,
                home,
                finishing: false,
                claim: 0,
            },
        );
    }

    /// SE2331: the XA records a commit across units puts in `unit` with
    /// one unit's part (`extras`): the rows each one holds there (a
    /// share's, or a branch's whose record it is). A node that takes the
    /// unit while that part waits to be finished holds them under the
    /// commit's own owner, as it holds the part's writes.
    pub(crate) fn xa_part_rows(unit: u64, extras: &[Extra]) -> Vec<Bytes> {
        let mut out = Vec::new();
        for e in extras {
            let Extra::Put(Cf::Data, k, v) = e else {
                continue;
            };
            if share_xid(unit, k).is_some() {
                if let Ok((_, (w, l))) = decode_share(v) {
                    out.extend(w.into_iter().map(|(k, _)| k).chain(l));
                }
            } else if record_xid(unit, k).is_some()
                && let Ok((w, l)) = decode(v)
            {
                out.extend(w.into_iter().map(|(k, _)| k).chain(l));
            }
        }
        out
    }

    /// Whether `extras` (a part of a commit across units for `unit`) puts
    /// an XA prepare record (`xa:`): until that part is finished, the
    /// branch is prepared but not yet listed anywhere (SE2332).
    pub(crate) fn xa_part_records(unit: u64, extras: &[Extra]) -> Vec<Vec<u8>> {
        extras
            .iter()
            .filter_map(|e| match e {
                Extra::Put(Cf::Data, k, _) => record_xid(unit, k).map(<[u8]>::to_vec),
                _ => None,
            })
            .collect()
    }

    /// SE2331: a part of a commit across units that puts XA records in
    /// `unit` was queued here (this node leads `unit`): the rows they hold
    /// pass to their own owners now, before the commit's owner lets go of
    /// them: a share's to its share owner, a branch's record to its
    /// listing (unless it is listed already, as on the node that prepared
    /// it).
    ///
    /// Returns the other holders it met, less `own` (the commit's own
    /// owners, which hold these rows until now): the caller checks them
    /// ([`TxnShared::check_restored`]) once it holds no lock of the table
    /// of commits across units. The drivers call this with that table
    /// locked, and the check reads it (SE2334: checked here, it deadlocked
    /// the resolver).
    #[must_use]
    pub(crate) fn hold_xa_part(
        &self,
        path: &dyn CommitPath,
        unit: u64,
        extras: &[Extra],
        own: &[crate::locks::TxnId],
    ) -> Vec<(crate::locks::TxnId, Bytes)> {
        let mut met = Vec::new();
        for e in extras {
            let Extra::Put(Cf::Data, k, v) = e else {
                continue;
            };
            if let Some(xid) = share_xid(unit, k) {
                self.xa_share_done(unit, xid, true);
                match decode_share(v) {
                    Ok((home, (w, l))) => self.hold_share(unit, xid, home, &w, &l, &mut met),
                    Err(e) => {
                        tracing::error!(xid = %xid_text(xid), unit, error = %e, "a prepared XA branch's share record can't be read; its rows aren't held");
                    }
                }
            } else if let Some(xid) = record_xid(unit, k) {
                if self.xa_known(xid) {
                    continue;
                }
                match decode(v) {
                    Ok((w, l)) => self.list_branch(path, unit, xid, w, &l, &mut met),
                    Err(e) => {
                        tracing::error!(xid = %xid_text(xid), error = %e, "a prepared XA branch's record can't be read; it isn't listed");
                    }
                }
            }
        }
        met.retain(|(t, _)| !own.contains(t));
        met
    }

    /// The prepared XA transactions recorded in `only`'s bookkeeping (or
    /// every unit's), listed with their locks.
    pub(crate) fn load_xa_of(&self, path: &dyn CommitPath, only: Option<u64>, taking: bool) {
        let mut found = Vec::new();
        // A replicated unit's prepared transactions belong to its leader: a
        // node lists them when it takes the unit.
        each_record(path, |home, xid, raw| {
            // `taking`: `only` is the unit this node is taking (not counted
            // as led yet).
            if only.is_none_or(|u| u == home) && (taking || path.leader_epoch_of(home) != 0) {
                found.push((home, xid.to_vec(), decode(raw)));
            }
            true
        });
        let mut met = Vec::new();
        for (home, xid, record) in found {
            let (writes, locks) = match record {
                Ok(r) => r,
                Err(e) => {
                    tracing::error!(xid = ?xid, error = %e, "skipping a prepared transaction: its record can't be read");
                    continue;
                }
            };
            self.list_branch(path, home, &xid, writes, &locks, &mut met);
        }
        self.check_restored("an XA branch read back", met);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    /// SE2290: a restore under other ids renumbers an XA record's keys and
    /// a share record's keys and record unit.
    #[test]
    fn xa_records_are_renumbered_for_a_restore() {
        let w = vec![(b("t1-a"), Some(b("1"))), (b("t1-b"), None)];
        let l = vec![b("t1-c")];
        let key = |k: &[u8]| {
            let mut v = b"t2".to_vec();
            v.extend_from_slice(&k[2..]);
            v
        };
        let unit = |u: u64| u + 100;
        let (f, v) = renumber_xa(b"xa:x1", Some(&encode(&w, &l)), &key, &unit).unwrap();
        assert_eq!(f, b"xa:x1");
        let (w2, l2) = decode(&v.unwrap()).unwrap();
        assert_eq!(w2[0].0, b("t2-a"));
        assert_eq!(w2[1], (b("t2-b"), None));
        assert_eq!(l2, vec![b("t2-c")]);
        let (_, v) = renumber_xa(b"xs:x1", Some(&encode_share(7, &w, &l)), &key, &unit).unwrap();
        let (home, (w3, _)) = decode_share(&v.unwrap()).unwrap();
        assert_eq!(home, 107);
        assert_eq!(w3[0].0, b("t2-a"));
        assert!(renumber_xa(b"tp:zz", Some(b"x"), &key, &unit).is_none());
    }

    #[test]
    fn a_prepare_record_round_trips() {
        let writes = vec![
            (b("a"), Some(b("1"))),
            (b("b"), None),
            (b("c"), Some(Bytes::new())),
        ];
        let locks = vec![b("x"), b("y")];
        let raw = encode(&writes, &locks);
        assert_eq!(decode(&raw).unwrap(), (writes, locks));
        assert_eq!(decode(&encode(&[], &[])).unwrap(), (vec![], vec![]));
    }

    #[test]
    fn a_damaged_record_is_refused() {
        let raw = encode(&[(b("a"), Some(b("1")))], &[b("x")]);
        for cut in 0..raw.len() {
            assert!(decode(&raw[..cut]).is_err(), "cut at {cut}");
        }
        let mut wrong = raw.clone();
        wrong[0] = 9;
        assert!(decode(&wrong).is_err());
    }

    #[test]
    fn prepare_records_sort_under_one_prefix_per_unit() {
        let k = record_key(3, b"xid-1");
        assert!(k.starts_with(&keys::unit_meta_key(3, FIELD)));
        assert!(!k.starts_with(&keys::unit_meta_key(4, FIELD)));
        assert!(k.starts_with(&keys::META_TENANT.to_be_bytes()));
    }
}
