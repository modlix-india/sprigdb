//! Row-level security per key on a `KeyValue` namespace stored on the
//! engine (P8 slice 3). Policies go on the namespace's key table (`CREATE
//! POLICY ... ON db.<ns>`, its catalog object: `engine::kvcat`); when they
//! bind the caller, every verb asks the caller's own SQL session about the
//! keys it touches, so the planner's policy rewrite decides, exactly as
//! for `SELECT ... FROM db.<ns>`.
//!
//! ```text
//! a key is visible   it exists and SELECT FROM db.<ns> WHERE k IN (..)
//!                    returns it (the SELECT policies' USING)
//! Get, Scan          hidden keys read as absent (a Scan page skips them)
//! Delete, DEL,       a key deletes only when visible and the DELETE
//!   UNLINK, GETDEL   policies' USING passes; otherwise it reads as absent
//! Put, other writes  every key named: refused (39363) when it exists
//!                    hidden, fails UPDATE's USING, or its new row fails
//!                    UPDATE's (it exists) or INSERT's (it doesn't) WITH
//!                    CHECK; the new row is (k, type, v, expires_at), with
//!                    Put's type and value, else NULLs
//! Exec reads         hidden keys are passed to the command as a key that
//!                    never exists: nil, empty, 0
//! KEYS, SCAN         the reply's hidden keys left out
//! DBSIZE             SELECT COUNT(*) FROM db.<ns>
//! scripts, SORT BY/GET, RANDOMKEY, FLUSHDB, FLUSHALL, pub/sub, and any
//!   command whose keys the guard can't tell: refused (39366)
//! ```
//!
//! A write command needs write access to every key it names, sources of
//! `*STORE` commands included. The checks and the command are separate
//! steps: a concurrent change of a key between them (by a session the
//! policy lets write it) is not re-checked.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use sprig_auth::authz::rls::{RlsState, cmd};
use sprig_catalog::TenantCatalog;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_kv::SqlRunner as _;
use sprig_kv::layout::Namespace;
use sprig_kv::sql::{cell_i64, ident, lit};
use sprig_proto_redis::Frame;
use sprig_sql::rls::Cmd;

use super::super::sql::{Caller, SqlEngine};
use crate::engine::kvcat;
use crate::redis::SqlSession;

/// The qualifier of the namespace's columns in the guard's statements.
const Q: &str = "`__sprig_kq`";

/// Keys per statement.
const CHUNK: usize = 500;

/// Scan pages read at most to fill one filtered page.
const SCAN_PAGES: usize = 20;

/// The key a hidden key is passed to a command as: never present, since a
/// client naming it is refused under a policy.
pub(super) const HIDDEN: &[u8] = b"\x00sprig:rls:hidden\x00";

fn unsupported(what: &str) -> SprigError {
    sprig_sql::rls::unsupported(what)
}

fn refused(ns: &Namespace, why: &str) -> SprigError {
    SprigError::new(
        SprigCode::RlsCheckFailed,
        format!(
            "new row violates row-level security policy for table `{}`.`{}` ({why})",
            ns.database, ns.table
        ),
    )
}

fn sql_err(e: &sprig_kv::SqlError) -> SprigError {
    SprigError::standard(e.errno.unwrap_or(1105), *b"HY000", &e.message)
}

/// What a command does with keys, as the guard sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Shape {
    /// No key.
    Keyless,
    /// `KEYS`: the reply's keys filtered.
    ListKeys,
    /// `SCAN`: the reply's keys filtered.
    ScanKeys,
    /// `DBSIZE`: counted through SQL.
    DbSize,
    /// The keys at these argument positions.
    Keys {
        /// Positions.
        at: Vec<usize>,
        /// The command may write.
        write: bool,
        /// It only deletes (and reads) them.
        delete: bool,
    },
    /// Refused under a policy.
    Refused(&'static str),
}

fn upper(b: &[u8]) -> String {
    String::from_utf8_lossy(b).to_ascii_uppercase()
}

/// `numkeys key...` at `args[at]`: the keys' positions.
fn numkeys(args: &[Bytes], at: usize) -> Option<Vec<usize>> {
    let n: usize = std::str::from_utf8(args.get(at)?).ok()?.parse().ok()?;
    let end = at + 1 + n;
    (end <= args.len()).then(|| (at + 1..end).collect())
}

/// What command `args` (name first) does with keys.
#[must_use]
pub(super) fn shape(args: &[Bytes]) -> Shape {
    let Some(first) = args.first() else {
        return Shape::Keyless;
    };
    let name = String::from_utf8_lossy(first).to_ascii_lowercase();
    let Some(spec) = sprig_redis::engine::lookup(&name) else {
        return Shape::Refused("an unknown command");
    };
    let write = spec.has('w');
    let keys = |at: Vec<usize>| Shape::Keys {
        at,
        write,
        delete: matches!(name.as_str(), "del" | "unlink" | "getdel"),
    };
    let movable = |at: Option<Vec<usize>>| at.map_or(Shape::Refused("a malformed command"), keys);
    match name.as_str() {
        "ping" | "echo" | "time" | "select" | "command" | "lastsave" => Shape::Keyless,
        "keys" => Shape::ListKeys,
        "scan" => Shape::ScanKeys,
        "dbsize" => Shape::DbSize,
        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro" | "script"
        | "function" => Shape::Refused("a script"),
        "randomkey" | "flushdb" | "flushall" | "swapdb" | "move" | "migrate" => {
            Shape::Refused("this command")
        }
        "sintercard" | "zunion" | "zinter" | "zdiff" | "zintercard" | "lmpop" | "zmpop" => {
            movable(numkeys(args, 1))
        }
        "blmpop" | "bzmpop" => movable(numkeys(args, 2)),
        "zunionstore" | "zinterstore" | "zdiffstore" => movable(numkeys(args, 2).map(|mut v| {
            v.insert(0, 1);
            v
        })),
        "sort" | "sort_ro" | "georadius" | "georadiusbymember" => {
            let mut at = vec![1];
            let mut i = 2;
            while i < args.len() {
                match upper(&args[i]).as_str() {
                    "BY" | "GET" if name.starts_with("sort") => {
                        return Shape::Refused("SORT with BY or GET");
                    }
                    "STORE" | "STOREDIST" if i + 1 < args.len() => {
                        at.push(i + 1);
                        i += 1;
                    }
                    _ => {}
                }
                i += 1;
            }
            (args.len() > 1).then_some(at).map_or(Shape::Keyless, keys)
        }
        "xread" | "xreadgroup" => {
            let at: Vec<usize> = args
                .iter()
                .position(|a| a.eq_ignore_ascii_case(b"STREAMS"))
                .map(|s| {
                    let rest = args.len() - s - 1;
                    (s + 1..s + 1 + rest / 2).collect()
                })
                .unwrap_or_default();
            if at.is_empty() {
                Shape::Refused("a malformed command")
            } else {
                keys(at)
            }
        }
        "xgroup" | "xinfo" => {
            if args.len() > 2 {
                keys(vec![2])
            } else {
                Shape::Keyless
            }
        }
        _ if spec.first > 0 => keys(spec.key_indexes(args.len())),
        _ => Shape::Refused("this command"),
    }
}

/// What the guard does with a command's reply.
#[derive(Debug)]
pub(super) enum After {
    /// Nothing.
    Nothing,
    /// `KEYS`: hidden keys left out.
    Keys,
    /// `SCAN`: hidden keys left out of the page.
    Scan,
    /// Answered without running the command.
    Answer(Frame),
}

/// The guard of one call (see the module docs).
pub(super) struct Guard {
    sql: SqlSession,
    ns: Namespace,
    table: String,
}

type NsDb =
    Arc<sprig_redis_engine::EngineDb<sprig_redis_engine::Walled<sprig_redis_engine::EngineUnit>>>;

impl Guard {
    /// The guard of namespace `ns` (object `object`) for `caller`, when
    /// row-level security policies on it bind the caller.
    ///
    /// # Errors
    /// The policy's (39364); 39366 when the executor can't tell.
    pub(super) async fn of(
        engine: &Arc<SqlEngine>,
        caller: &Caller,
        cat: &TenantCatalog,
        ns: &Namespace,
        object: u32,
    ) -> Result<Option<Self>> {
        let Some(id) = kvcat::object_id(object, 0) else {
            return Ok(None);
        };
        // No catalog object (made before 2b, untouched since): no policy
        // can name it yet.
        if !kvcat::has_objects(cat, object) {
            return Ok(None);
        }
        if !RlsState::of(cat)
            .and_then(|s| s.security(id))
            .is_some_and(|s| s.enabled)
        {
            return Ok(None);
        }
        let mut sql = SqlSession::open(
            &engine.sessions,
            &engine.executor,
            &caller.principal,
            caller.listener,
            caller.generation,
            caller.peer,
            caller.tls.clone(),
        )?;
        match sql
            .row_policy_predicate(&ns.database, &ns.table, Q, &[Cmd::Select], None)
            .await
        {
            None => Err(unsupported(
                "a key-value call whose row-level security this gateway can't tell",
            )),
            Some(Err(e)) => Err(e),
            Some(Ok(None)) => Ok(None),
            Some(Ok(Some(_))) => Ok(Some(Self {
                sql,
                table: format!("{}.{}", ident(&ns.database), ident(&ns.table)),
                ns: ns.clone(),
            })),
        }
    }

    async fn rows(&mut self, text: &str) -> Result<Vec<sprig_kv::sql::Row>> {
        self.sql.query(text).await.map_err(|e| sql_err(&e))
    }

    /// The condition `using` (or `WITH CHECK` of `check`) on the
    /// namespace's rows, its columns qualified with [`Q`]; `TRUE` when no
    /// policy binds the session now.
    async fn predicate(&mut self, using: &[Cmd], check: Option<u8>) -> Result<String> {
        match self
            .sql
            .row_policy_predicate(&self.ns.database, &self.ns.table, Q, using, check)
            .await
        {
            Some(Ok(Some(p))) => Ok(p),
            Some(Ok(None)) => Ok("TRUE".to_owned()),
            Some(Err(e)) => Err(e),
            None => Err(unsupported(
                "a key-value call whose row-level security this gateway can't tell",
            )),
        }
    }

    /// The keys of `keys` the statement `SELECT k FROM db.<ns> AS q WHERE
    /// q.k IN (...) AND (cond)` returns, the session's `SELECT` policies
    /// applied by the rewrite.
    async fn select(&mut self, keys: &[Vec<u8>], cond: Option<&str>) -> Result<HashSet<Vec<u8>>> {
        let mut out = HashSet::new();
        let mut uniq: Vec<&Vec<u8>> = keys.iter().collect();
        uniq.sort_unstable();
        uniq.dedup();
        for chunk in uniq.chunks(CHUNK) {
            let list = chunk.iter().map(|k| lit(k)).collect::<Vec<_>>().join(", ");
            let extra = cond.map(|c| format!(" AND ({c})")).unwrap_or_default();
            let text = format!(
                "SELECT {Q}.`k` FROM {} AS {Q} WHERE {Q}.`k` IN ({list}){extra}",
                self.table
            );
            for r in self.rows(&text).await? {
                if let Some(k) = r.into_iter().next().flatten() {
                    out.insert(k);
                }
            }
        }
        Ok(out)
    }

    /// The keys of `keys` that exist and the session may see.
    ///
    /// # Errors
    /// The statement's.
    pub(super) async fn visible(&mut self, keys: &[Vec<u8>]) -> Result<HashSet<Vec<u8>>> {
        self.select(keys, None).await
    }

    /// The keys of `keys` the session may delete: visible, and the
    /// `DELETE` policies' `USING` passes; others read as absent.
    ///
    /// # Errors
    /// The statement's; the policy's.
    pub(super) async fn deletable(&mut self, keys: &[Vec<u8>]) -> Result<HashSet<Vec<u8>>> {
        let p = self.predicate(&[Cmd::Delete], None).await?;
        self.select(keys, Some(&p)).await
    }

    /// The keys of `rows` whose new rows `(k, type, v)` pass the `WITH
    /// CHECK` condition of command `bit`.
    async fn checked(
        &mut self,
        rows: &[(Vec<u8>, Option<&[u8]>)],
        bit: u8,
    ) -> Result<HashSet<Vec<u8>>> {
        let p = self.predicate(&[], Some(bit)).await?;
        let mut out = HashSet::new();
        for chunk in rows.chunks(CHUNK) {
            let derived = chunk
                .iter()
                .map(|(k, v)| {
                    let (ty, val) = match v {
                        Some(v) => ("'string'".to_owned(), lit(v)),
                        None => ("CAST(NULL AS CHAR)".to_owned(), "CAST(NULL AS BINARY)".to_owned()),
                    };
                    format!(
                        "SELECT {} AS `k`, {ty} AS `type`, {val} AS `v`, CAST(NULL AS DATETIME(3)) AS `expires_at`",
                        lit(k)
                    )
                })
                .collect::<Vec<_>>()
                .join(" UNION ALL ");
            let text = format!("SELECT {Q}.`k` FROM ({derived}) AS {Q} WHERE {p}");
            for r in self.rows(&text).await? {
                if let Some(k) = r.into_iter().next().flatten() {
                    out.insert(k);
                }
            }
        }
        Ok(out)
    }

    /// Checks a write of every key of `keys` (`value`: `Put`'s new string):
    /// 39363 unless the session may write each (see the module docs).
    ///
    /// # Errors
    /// 39363; the statements'; the engine's.
    pub(super) async fn check_write(
        &mut self,
        db: &NsDb,
        keys: &[Vec<u8>],
        value: Option<&[u8]>,
    ) -> Result<()> {
        let mut uniq: Vec<Vec<u8>> = keys.to_vec();
        uniq.sort_unstable();
        uniq.dedup();
        if uniq.iter().any(|k| k.as_slice() == HIDDEN) {
            return Err(refused(&self.ns, "a reserved key"));
        }
        let mut exists = Vec::new();
        let mut new = Vec::new();
        for k in uniq {
            // `kv_get` reads strings; another type answers WRONGTYPE, so
            // the key exists.
            match db.kv_get(&k).await {
                Ok(Some(_)) => exists.push(k),
                Ok(None) => new.push(k),
                Err(e) if e.code() == Some(SprigCode::KvWrongType) => exists.push(k),
                Err(e) => return Err(e),
            }
        }
        if !exists.is_empty() {
            let p = self.predicate(&[Cmd::Update], None).await?;
            let ok = self.select(&exists, Some(&p)).await?;
            if exists.iter().any(|k| !ok.contains(k)) {
                return Err(refused(&self.ns, "a key the session may not change"));
            }
            let rows: Vec<(Vec<u8>, Option<&[u8]>)> =
                exists.iter().map(|k| (k.clone(), value)).collect();
            let ok = self.checked(&rows, cmd::UPDATE).await?;
            if exists.iter().any(|k| !ok.contains(k)) {
                return Err(refused(&self.ns, "the changed key fails WITH CHECK"));
            }
        }
        if !new.is_empty() {
            let rows: Vec<(Vec<u8>, Option<&[u8]>)> =
                new.iter().map(|k| (k.clone(), value)).collect();
            let ok = self.checked(&rows, cmd::INSERT).await?;
            if new.iter().any(|k| !ok.contains(k)) {
                return Err(refused(&self.ns, "a new key fails WITH CHECK"));
            }
        }
        Ok(())
    }

    /// The command `args` as it runs for the session, and what to do with
    /// its reply (see the module docs).
    ///
    /// # Errors
    /// 39363, 39366; the statements'.
    pub(super) async fn exec(
        &mut self,
        db: &NsDb,
        mut args: Vec<Bytes>,
    ) -> Result<(Vec<Bytes>, After)> {
        if args.iter().skip(1).any(|a| a.as_ref() == HIDDEN) {
            return Err(refused(&self.ns, "a reserved key"));
        }
        match shape(&args) {
            Shape::Keyless => Ok((args, After::Nothing)),
            Shape::ListKeys => Ok((args, After::Keys)),
            Shape::ScanKeys => Ok((args, After::Scan)),
            Shape::DbSize => {
                let text = format!("SELECT COUNT(*) FROM {}", self.table);
                let n = self
                    .rows(&text)
                    .await?
                    .first()
                    .map_or(0, |r| cell_i64(r.first().and_then(Option::as_ref)));
                Ok((args, After::Answer(Frame::Integer(n))))
            }
            Shape::Refused(why) => Err(unsupported(&format!(
                "{why} on a key-value namespace with row-level security"
            ))),
            Shape::Keys { at, write, delete } => {
                let keys: Vec<Vec<u8>> = at
                    .iter()
                    .filter_map(|i| args.get(*i))
                    .map(|k| k.to_vec())
                    .collect();
                if write && !delete {
                    self.check_write(db, &keys, None).await?;
                    return Ok((args, After::Nothing));
                }
                let ok = if delete {
                    self.deletable(&keys).await?
                } else {
                    self.visible(&keys).await?
                };
                for i in at {
                    if args.get(i).is_some_and(|k| !ok.contains(&k[..])) {
                        args[i] = Bytes::from_static(HIDDEN);
                    }
                }
                Ok((args, After::Nothing))
            }
        }
    }

    /// `frames` (a command's reply) with what `after` asks done.
    ///
    /// # Errors
    /// The statements'.
    pub(super) async fn after(
        &mut self,
        after: After,
        mut frames: Vec<Frame>,
    ) -> Result<Vec<Frame>> {
        let list = match (&after, frames.first_mut()) {
            (After::Keys, Some(Frame::Array(v) | Frame::Set(v))) => Some(v),
            (After::Scan, Some(Frame::Array(v))) if v.len() == 2 => match &mut v[1] {
                Frame::Array(k) | Frame::Set(k) => Some(k),
                _ => None,
            },
            _ => None,
        };
        let Some(list) = list else {
            return Ok(match after {
                After::Answer(f) => vec![f],
                _ => frames,
            });
        };
        let keys: Vec<Vec<u8>> = list
            .iter()
            .filter_map(|f| match f {
                Frame::Bulk(b) | Frame::Simple(b) => Some(b.to_vec()),
                _ => None,
            })
            .collect();
        let taken = std::mem::take(list);
        let vis = self.visible(&keys).await?;
        let kept = taken
            .into_iter()
            .filter(|f| match f {
                Frame::Bulk(b) | Frame::Simple(b) => vis.contains(&b[..]),
                _ => false,
            })
            .collect();
        if let Some(l) = match (&after, frames.first_mut()) {
            (After::Keys, Some(Frame::Array(v) | Frame::Set(v))) => Some(v),
            (After::Scan, Some(Frame::Array(v))) if v.len() == 2 => match &mut v[1] {
                Frame::Array(k) | Frame::Set(k) => Some(k),
                _ => None,
            },
            _ => None,
        } {
            *l = kept;
        }
        Ok(frames)
    }

    /// A `Scan` page with the hidden keys left out: pages are read until
    /// `limit` visible entries or the end ([`SCAN_PAGES`] at most); the
    /// entries and the next page token.
    ///
    /// # Errors
    /// The engine's; the statements'.
    pub(super) async fn scan(
        &mut self,
        db: &NsDb,
        prefix: &[u8],
        mut token: Vec<u8>,
        limit: usize,
    ) -> Result<(Vec<sprig_redis_engine::KvEntry>, Option<Vec<u8>>)> {
        let mut out = Vec::new();
        for _ in 0..SCAN_PAGES {
            let (entries, next) = db.kv_scan(prefix, &token, limit - out.len()).await?;
            let keys: Vec<Vec<u8>> = entries.iter().map(|e| e.key.to_vec()).collect();
            let vis = self.visible(&keys).await?;
            out.extend(entries.into_iter().filter(|e| vis.contains(&e.key[..])));
            match next {
                Some(n) if out.len() < limit => token = n.to_vec(),
                other => return Ok((out, other.map(|n| n.to_vec()))),
            }
        }
        Ok((out, Some(token)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(v: &[&str]) -> Vec<Bytes> {
        v.iter().map(|s| Bytes::from(s.to_string())).collect()
    }

    fn at(s: Shape) -> (Vec<usize>, bool, bool) {
        match s {
            Shape::Keys { at, write, delete } => (at, write, delete),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn shapes_name_every_key() {
        assert_eq!(at(shape(&a(&["GET", "k"]))), (vec![1], false, false));
        assert_eq!(
            at(shape(&a(&["mget", "a", "b"]))),
            (vec![1, 2], false, false)
        );
        assert_eq!(
            at(shape(&a(&["MSET", "a", "1", "b", "2"]))),
            (vec![1, 3], true, false)
        );
        assert_eq!(at(shape(&a(&["DEL", "a", "b"]))), (vec![1, 2], true, true));
        assert_eq!(at(shape(&a(&["getdel", "a"]))), (vec![1], true, true));
        assert_eq!(
            at(shape(&a(&[
                "ZUNIONSTORE",
                "d",
                "2",
                "a",
                "b",
                "WEIGHTS",
                "1",
                "2"
            ]))),
            (vec![1, 3, 4], true, false)
        );
        assert_eq!(at(shape(&a(&["ZUNION", "2", "a", "b"]))).0, vec![2, 3]);
        assert_eq!(
            at(shape(&a(&["BLMPOP", "0", "2", "a", "b", "LEFT"]))).0,
            vec![3, 4]
        );
        assert_eq!(
            at(shape(&a(&["SORT", "a", "STORE", "d"]))),
            (vec![1, 3], true, false)
        );
        assert_eq!(
            shape(&a(&["SORT", "a", "BY", "w_*"])),
            Shape::Refused("SORT with BY or GET")
        );
        assert_eq!(
            at(shape(&a(&[
                "XREAD", "COUNT", "2", "STREAMS", "s1", "s2", "0", "0"
            ])))
            .0,
            vec![4, 5]
        );
        assert_eq!(at(shape(&a(&["BLPOP", "a", "b", "0"]))).0, vec![1, 2]);
        assert_eq!(
            at(shape(&a(&["BITOP", "AND", "d", "a", "b"]))).0,
            vec![2, 3, 4]
        );
        assert_eq!(at(shape(&a(&["OBJECT", "ENCODING", "a"]))).0, vec![2]);
        assert_eq!(
            at(shape(&a(&["COPY", "a", "b"]))),
            (vec![1, 2], true, false)
        );
        assert_eq!(shape(&a(&["KEYS", "*"])), Shape::ListKeys);
        assert_eq!(shape(&a(&["SCAN", "0"])), Shape::ScanKeys);
        assert_eq!(shape(&a(&["DBSIZE"])), Shape::DbSize);
        assert_eq!(shape(&a(&["PING"])), Shape::Keyless);
        for refused in [
            &["EVAL", "return 1", "0"][..],
            &["RANDOMKEY"],
            &["FLUSHDB"],
            &["MEMORY", "USAGE", "a"],
            &["NOSUCH", "a"],
            &["ZUNION", "9", "a"],
            &["PUBLISH", "c", "m"],
        ] {
            assert!(
                matches!(shape(&a(refused)), Shape::Refused(_)),
                "{refused:?}: {:?}",
                shape(&a(refused))
            );
        }
    }
}
