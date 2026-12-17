//! The node's data keys (encryption at rest: SE2025, SE2220, SE2223): the
//! node-local Admin API routes under [`ROUTE`] serve `sprigctl node keys`.
//! They answer 39998 (`ER_SPRIG_CONFIG_INVALID`) on a node whose engine
//! directory isn't encrypted.
//!
//! Routes (POST, JSON bodies, the Admin API's authorization):
//! - `:list {}`: every data key (`id` in hex, `purpose` `node` or
//!   `tenant`, the `tenant` id, `newest`: it seals new files of its
//!   purpose), the KEK's id, and the last sweep's counts;
//! - `:rotate {tenant?}`: a new key for the tenant (or, without one, for
//!   the node's shared files); new files are sealed with it, older files
//!   keep theirs until they are rewritten;
//! - `:rewrap {kek_file}`: wraps every key again with the KEK in
//!   `kek_file` (no data is rewritten); point `SPRIGDB_KEK_FILE` at that
//!   file before the node's next start, which refuses the old KEK;
//! - `:sweep {forget_unused?}`: counts the files and bytes each key seals
//!   under the engine directory, and lists the older keys no file names
//!   (with `forget_unused`, destroys them). It refreshes
//!   `sprig_encryption_files{key_version}`, which a daily sweep also
//!   refreshes ([`start`]).

use std::collections::BTreeSet;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::Duration;

use serde_json::{Value, json};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::Engine;
use sprig_engine::crypt::sweep::SweepReport;
use sprig_engine::crypt::{Keyring, LocalKek, Purpose};

/// The node-local Admin API routes' prefix.
pub(crate) const ROUTE: &str = "/admin/v1/engine/keys";

/// How often the background sweep refreshes the metric: a walk of the
/// whole engine directory isn't free.
const SWEEP_EVERY: Duration = Duration::from_secs(24 * 3600);

/// The last sweep's answer, and the key versions its metric named.
#[derive(Default)]
struct Last {
    report: Option<Value>,
    labels: BTreeSet<String>,
}

static LAST: OnceLock<Mutex<Last>> = OnceLock::new();

fn last() -> std::sync::MutexGuard<'static, Last> {
    LAST.get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

fn bad(m: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::AdminRequestInvalid, m)
}

fn keyring(engine: &Engine) -> Result<&std::sync::Arc<Keyring>> {
    engine.keyring().ok_or_else(|| {
        SprigError::new(
            SprigCode::ConfigInvalid,
            "this node's engine directory isn't encrypted: it has no data keys",
        )
    })
}

fn purpose_json(p: Purpose) -> (&'static str, Option<u64>) {
    match p {
        Purpose::Node => ("node", None),
        Purpose::Tenant(t) => ("tenant", Some(t)),
        Purpose::Temp => ("temp", None),
    }
}

/// Every key, oldest first, with whether it is the newest of its purpose.
fn keys_json(k: &Keyring) -> Vec<Value> {
    let keys = k.keys();
    keys.iter()
        .enumerate()
        .map(|(i, (id, p))| {
            let newest = !keys[i + 1..].iter().any(|(_, q)| q == p);
            let (purpose, tenant) = purpose_json(*p);
            json!({
                "id": format!("{id:016x}"),
                "purpose": purpose,
                "tenant": tenant,
                "newest": newest,
            })
        })
        .collect()
}

/// A sweep's counts as the routes answer them, and the metric set from it.
fn report_json(r: &SweepReport, unused: &[u64]) -> Value {
    let keys: Vec<Value> = r
        .keys
        .iter()
        .map(|(id, s)| json!({"id": format!("{id:016x}"), "files": s.files, "bytes": s.bytes}))
        .collect();
    let damaged: Vec<String> = r.damaged.iter().map(|p| p.display().to_string()).collect();
    json!({
        "at_ms": sprig_backup::now_ms(),
        "keys": keys,
        "plain": {"files": r.plain.files, "bytes": r.plain.bytes},
        "damaged": damaged,
        "unused": unused.iter().map(|id| format!("{id:016x}")).collect::<Vec<_>>(),
    })
}

/// Sets `sprig_encryption_files{key_version}` (and the plaintext count)
/// from a sweep; a key version an earlier sweep named that this one
/// doesn't is set to 0.
fn publish(r: &SweepReport) {
    let mut g = last();
    let now: BTreeSet<String> = r.keys.keys().map(|id| format!("{id:016x}")).collect();
    for gone in g.labels.difference(&now) {
        metrics::gauge!("sprig_encryption_files", "key_version" => gone.clone()).set(0.0);
    }
    for (id, s) in &r.keys {
        #[allow(clippy::cast_precision_loss)] // a file count
        metrics::gauge!("sprig_encryption_files", "key_version" => format!("{id:016x}"))
            .set(s.files as f64);
    }
    #[allow(clippy::cast_precision_loss)]
    metrics::gauge!("sprig_encryption_plain_files").set(r.plain.files as f64);
    g.labels = now;
}

/// One sweep of `engine`'s directory: counts, the unused older keys
/// (destroyed with `forget`), the metric.
fn sweep(engine: &Engine, forget: bool) -> Result<Value> {
    let k = keyring(engine)?;
    let (unused, report) = k.forget_unused(engine.data_dir(), forget)?;
    publish(&report);
    let mut v = report_json(&report, &unused);
    v["forgot"] = json!(forget);
    last().report = Some(v.clone());
    if forget && !unused.is_empty() {
        tracing::info!(
            keys = unused.len(),
            "encryption: forgot older data keys no file names"
        );
    }
    Ok(v)
}

/// Serves `POST {ROUTE}:<action>` with a JSON `body`.
///
/// # Errors
/// An unknown action or a bad body (39010); the engine isn't open or isn't
/// encrypted (39998); the keyring can't be written.
pub(crate) fn handle(path: &str, body: &[u8]) -> Result<Value> {
    let action = path
        .strip_prefix(ROUTE)
        .and_then(|a| a.strip_prefix(':'))
        .ok_or_else(|| bad(format!("no route {path}")))?;
    let v: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|e| bad(format!("keys: the body isn't JSON: {e}")))?
    };
    handle_on(&crate::node_engine::engine()?, action, &v)
}

/// [`handle`] on `engine`, for `action` with body `v`.
fn handle_on(engine: &Engine, action: &str, v: &Value) -> Result<Value> {
    let k = keyring(engine)?;
    match action {
        "list" => Ok(json!({
            "keys": keys_json(k),
            "kek": k.kek_id(),
            "last_sweep": last().report.clone(),
        })),
        "rotate" => {
            let purpose = match v.get("tenant") {
                None | Some(Value::Null) => Purpose::Node,
                Some(t) => Purpose::Tenant(
                    t.as_u64()
                        .filter(|t| *t != 0)
                        .ok_or_else(|| bad("keys:rotate: `tenant` is a tenant id"))?,
                ),
            };
            let id = k.rotate(purpose)?;
            let (p, tenant) = purpose_json(purpose);
            tracing::info!(key = %format!("{id:016x}"), purpose = p, tenant, "encryption: a data key was rotated");
            Ok(json!({"id": format!("{id:016x}"), "purpose": p, "tenant": tenant}))
        }
        "rewrap" => {
            let file = v
                .get("kek_file")
                .and_then(Value::as_str)
                .filter(|f| !f.trim().is_empty())
                .ok_or_else(|| bad("keys:rewrap: `kek_file` names the new KEK's file"))?;
            let kek = LocalKek::from_file(std::path::Path::new(file.trim()))?;
            let before = k.kek_id();
            k.rewrap(std::sync::Arc::new(kek))?;
            let after = k.kek_id();
            tracing::warn!(from = %before, to = %after, "encryption: the data keys were wrapped with a new KEK");
            Ok(json!({
                "kek": after,
                "previous_kek": before,
                "keys": k.keys().len(),
                "next": format!(
                    "set SPRIGDB_KEK_FILE={} before this node's next start: it refuses the old KEK",
                    file.trim()
                ),
            }))
        }
        "sweep" => {
            let forget = v
                .get("forget_unused")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            sweep(engine, forget)
        }
        other => Err(bad(format!(
            "keys: unknown action `{other}` (list, rotate, rewrap, sweep)"
        ))),
    }
}

/// Starts the daily sweep that keeps the metric current on an encrypted
/// engine (its first one a minute after the start). Once per process.
pub(crate) fn start(engine: &Engine) {
    static STARTED: OnceLock<()> = OnceLock::new();
    if engine.keyring().is_none() || STARTED.set(()).is_err() {
        return;
    }
    let weak = engine.downgrade();
    let spawned = std::thread::Builder::new()
        .name("sprig-key-sweep".into())
        .spawn(move || {
            let mut wait = Duration::from_secs(60);
            loop {
                std::thread::sleep(wait);
                wait = SWEEP_EVERY;
                let Some(e) = weak.upgrade() else { return };
                if let Err(err) = sweep(&e, false) {
                    tracing::warn!(error = %err, "encryption: the daily key sweep failed");
                }
            }
        });
    if let Err(e) = spawned {
        tracing::warn!(error = %e, "encryption: the daily key sweep didn't start");
    }
}

/// What a tenant's shred did on this node (SE2226).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Shredded {
    /// Change-log units forgotten.
    pub(crate) change_units: usize,
    /// Stream partitions forgotten.
    pub(crate) partitions: usize,
    /// Data keys destroyed.
    pub(crate) keys: usize,
    /// Files under the engine directory that still name a destroyed key
    /// (unreadable now; 0 is the expected count).
    pub(crate) sealed_left: u64,
}

/// A step of [`shred_tenant`], where the kill tests stop the process.
#[cfg(test)]
fn stop_at(step: &str) {
    if std::env::var("SPRIG_TEST_SHRED_ABORT").is_ok_and(|s| s == step) {
        std::process::abort();
    }
}
#[cfg(not(test))]
fn stop_at(_step: &str) {}

/// Shreds a dropped tenant's data on this node (SE2026, SE2226), once
/// none of its units is held here (`left` lists those still held: the
/// shred is refused then, and the next drop pass tries again):
/// 1. the change log and the stream log forget the tenant's units
///    (manifest first, then the files: SE2227), and its index folders go;
/// 2. the store compacts the tenant's key range and its units'
///    bookkeeping down to the last level, so no SST keeps a row the drop
///    deleted, nor an XA or commit-across-units record of its units
///    (SE2336; one shred compacts at a time);
/// 3. the logs forget again (a batch that was being applied at the drop),
///    then the keyring destroys the tenant's keys. The keys go last: they
///    are what says the shred is done, so a crash at any step before
///    leaves them, and the start pass ([`shred_orphans`]) runs the shred
///    again (SE2229).
///
/// # Errors
/// Units are left, or a step failed (the keys are then kept).
pub(crate) fn shred_tenant(
    engine: &Engine,
    tenant: u64,
    left: &[u64],
    changes: Option<&sprig_streams::changes::ChangeLog>,
    streams: Option<&sprig_streams::seg::SegLog>,
) -> Result<Shredded> {
    if tenant == 0 || sprig_engine::crypt::purpose_of_tenant(tenant) != Purpose::Tenant(tenant) {
        return Ok(Shredded::default());
    }
    if !left.is_empty() {
        return Err(SprigError::new(
            SprigCode::Internal,
            format!(
                "shred of tenant {tenant}: this node still holds its units {left:?}; \
                 the shred runs once they are dropped"
            ),
        ));
    }
    let mut done = Shredded::default();
    let forget_logs = |done: &mut Shredded| -> Result<()> {
        if let Some(c) = changes {
            done.change_units += c.forget_tenant(tenant)?;
        }
        if let Some(s) = streams {
            done.partitions += s.forget_tenant(tenant);
        }
        Ok(())
    };
    forget_logs(&mut done)?;
    forget_indexes(engine, tenant);
    stop_at("forgot");
    {
        static ONE: Mutex<()> = Mutex::new(());
        let _one = ONE.lock().unwrap_or_else(PoisonError::into_inner);
        let started = std::time::Instant::now();
        engine.store().compact_range(
            sprig_engine::store::Cf::Data,
            &sprig_engine::keys::tenant_range(tenant),
        )?;
        // Its units' bookkeeping too: the drop deleted their XA and
        // commit-across-units records there (SE2336).
        for r in bookkeeping_ranges(tenant) {
            engine
                .store()
                .compact_range(sprig_engine::store::Cf::Data, &r)?;
        }
        tracing::info!(
            tenant,
            ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "shred: compacted a dropped tenant's key range"
        );
    }
    stop_at("compacted");
    forget_logs(&mut done)?;
    // A one-node engine keeps the tenant's units: the floors the two logs
    // kept on them go up to the units' applied index, so the next
    // checkpoint trims their whole log (a replicated node's units are gone
    // with their floors). The backup archive's floor stays: the archive
    // takes the entries before the drop, or lets them go when it expires.
    for (u, applied) in engine.units() {
        if engine.is_replicated_unit(u)
            || sprig_engine::crypt::purpose_of_unit(u) != Purpose::Tenant(tenant)
        {
            continue;
        }
        for name in [sprig_streams::changes::FLOOR, sprig_streams::seg::FLOOR] {
            if engine.log_floor_of(u, name).is_some_and(|f| f < applied) {
                engine.set_log_floors(name, &[(u, applied)])?;
            }
        }
    }
    if let Some(k) = engine.keyring() {
        let ids: Vec<u64> = k
            .keys()
            .into_iter()
            .filter(|(_, p)| *p == Purpose::Tenant(tenant))
            .map(|(id, _)| id)
            .collect();
        done.keys = k.forget_tenant(tenant)?;
        stop_at("keys");
        if !ids.is_empty() {
            let report = sprig_engine::crypt::sweep::sweep_dir(engine.data_dir())?;
            done.sealed_left = ids
                .iter()
                .filter_map(|id| report.keys.get(id))
                .map(|s| s.files)
                .sum();
        }
    }
    if done.sealed_left > 0 {
        tracing::warn!(
            tenant,
            files = done.sealed_left,
            "shred: files still name a destroyed key of the tenant (they can't be read)"
        );
    }
    tracing::info!(
        tenant,
        change_units = done.change_units,
        partitions = done.partitions,
        keys = done.keys,
        "shred: a dropped tenant's data on this node is unreadable and its space reclaimed"
    );
    Ok(done)
}

/// The key ranges of the bookkeeping of `tenant`'s units, which lies
/// outside its key range: its own unit's, and every shard unit's it can
/// have (one range: their ids follow each other).
fn bookkeeping_ranges(tenant: u64) -> Vec<sprig_engine::keys::KeyRange> {
    use sprig_engine::keys::{KeyRange, unit_meta_key};
    use sprig_engine::shards::{MAX_SHARDED_TENANT, SHARD_BITS, SHARD_UNIT};
    let mut out = vec![KeyRange::prefix(&unit_meta_key(
        Engine::unit_of_tenant(tenant).0,
        b"",
    ))];
    if tenant < MAX_SHARDED_TENANT {
        out.push(KeyRange::new(
            unit_meta_key(SHARD_UNIT | (tenant << SHARD_BITS), b""),
            unit_meta_key(SHARD_UNIT | ((tenant + 1) << SHARD_BITS), b""),
        ));
    }
    out
}

/// The tenant's full-text and vector index files (`idx/u<t>`,
/// `vidx/u<t>`): through their managers when they run, else the folders.
fn forget_indexes(engine: &Engine, tenant: u64) {
    match crate::engine::vector::manager() {
        Some(m) => m.forget_tenant(tenant),
        None => remove_dir(
            &engine
                .data_dir()
                .join(crate::engine::vector::ROOT)
                .join(format!("u{tenant}")),
        ),
    }
    match crate::engine::fulltext::manager() {
        Some(m) => m.forget_tenant(tenant),
        None => remove_dir(&engine.data_dir().join("idx").join(format!("u{tenant}"))),
    }
}

fn remove_dir(p: &std::path::Path) {
    if let Err(e) = std::fs::remove_dir_all(p)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(dir = %p.display(), error = %e, "shred: a dropped tenant's folder wasn't removed");
    }
}

/// [`shred_tenant`] with the node's change log and stream log.
pub(crate) fn shred_here(engine: &Engine, tenant: u64, left: &[u64]) {
    let changes = crate::changelog::changes();
    let streams = crate::kafka::engine::streams();
    // A log that isn't open here but has files would read segments sealed
    // with the keys at its next open: the keys stay until it forgot them.
    let unopened = [
        ("changes", changes.is_none()),
        ("streams", streams.is_none()),
    ]
    .into_iter()
    .find(|(d, closed)| *closed && engine.data_dir().join(d).exists());
    if let Some((d, _)) = unopened {
        tracing::warn!(
            tenant,
            log = d,
            "shred: the log isn't open on this node; a dropped tenant's keys stay until it is"
        );
        return;
    }
    if let Err(e) = shred_tenant(
        engine,
        tenant,
        left,
        changes.as_ref(),
        streams.as_ref().map(|s| s.log()),
    ) {
        tracing::warn!(tenant, error = %e, "shred: a dropped tenant's data here wasn't shredded yet");
    }
}

/// The start pass (SE2229): every tenant this node still holds a data key
/// of whose directory entry (`tenants/<id>`, read linearizably) is gone
/// was dropped and its shred didn't finish (a crash between its steps):
/// its drop runs again, and with it the shred.
pub(crate) async fn shred_orphans(global: std::sync::Arc<dyn sprig_meta::MetaStore>) {
    let Some(engine) = crate::node_engine::engine_if_open() else {
        return;
    };
    let Some(k) = engine.keyring() else {
        return;
    };
    let tenants: BTreeSet<u64> = k
        .keys()
        .into_iter()
        .filter_map(|(_, p)| match p {
            Purpose::Tenant(t) => Some(t),
            _ => None,
        })
        .collect();
    for t in tenants {
        let Ok(key) = global.tier().key(&format!("tenants/{t}")) else {
            continue;
        };
        if matches!(
            global
                .get(&key, sprig_meta::Consistency::Linearizable)
                .await,
            Ok(None)
        ) {
            tracing::info!(
                tenant = t,
                "shred: a dropped tenant's keys are still here; its drop runs again"
            );
            let _ =
                tokio::task::spawn_blocking(move || crate::node_engine::drop_tenant_units(t)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use sprig_engine::crypt::{Choice, Secret};

    fn kek_file(dir: &std::path::Path, name: &str, byte: u8) -> std::path::PathBuf {
        let p = dir.join(name);
        sprig_engine::crypt::provider::write_new_key(&p, &Secret::new([byte; 32])).unwrap();
        p
    }

    #[test]
    #[allow(clippy::many_single_char_names)] // a, b: the two rotated keys
    fn the_keys_routes_list_rotate_sweep_and_rewrap() {
        let dir = std::env::temp_dir().join(format!("sprig-keys-route-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("engine")).unwrap();
        let old = kek_file(&dir, "old.kek", 1);
        let ring = Keyring::open(
            &dir.join("engine"),
            std::sync::Arc::new(LocalKek::from_file(&old).unwrap()),
        )
        .unwrap();
        let mut c = sprig_engine::EngineConfig::new(dir.join("engine"));
        c.store = sprig_engine::StoreKind::Rocks;
        c.checkpoint_interval = Duration::ZERO;
        c.encryption = Choice::With(std::sync::Arc::clone(&ring));
        let e = Engine::open(c).unwrap();
        let list = handle_on(&e, "list", &json!({})).unwrap();
        let before = list["keys"].as_array().unwrap().len();
        assert!(
            list["kek"].as_str().is_some_and(|k| !k.is_empty()),
            "{list}"
        );
        // A tenant's key, then a second one: only the newer is the newest.
        let a = handle_on(&e, "rotate", &json!({"tenant": 77})).unwrap();
        let b = handle_on(&e, "rotate", &json!({"tenant": 77})).unwrap();
        assert_eq!(a["purpose"], "tenant");
        assert_eq!(b["tenant"], 77);
        let list = handle_on(&e, "list", &json!({})).unwrap();
        let keys = list["keys"].as_array().unwrap();
        assert_eq!(keys.len(), before + 2, "{list}");
        let of = |id: &Value| keys.iter().find(|k| k["id"] == *id).unwrap().clone();
        assert_eq!(of(&a["id"])["newest"], false);
        assert_eq!(of(&b["id"])["newest"], true);
        // No file names tenant 77's older key: the sweep lists it, and
        // forgets it only when asked.
        let sw = handle_on(&e, "sweep", &json!({})).unwrap();
        assert!(sw["unused"].as_array().unwrap().contains(&a["id"]), "{sw}");
        assert!(!sw["unused"].as_array().unwrap().contains(&b["id"]), "{sw}");
        let sw = handle_on(&e, "sweep", &json!({"forget_unused": true})).unwrap();
        assert_eq!(sw["forgot"], true);
        let list = handle_on(&e, "list", &json!({})).unwrap();
        assert!(list["last_sweep"].is_object(), "{list}");
        assert!(
            !list["keys"]
                .as_array()
                .unwrap()
                .iter()
                .any(|k| k["id"] == a["id"]),
            "{list}"
        );
        // A new KEK: the answer names it and says what to set.
        let new = kek_file(&dir, "new.kek", 2);
        let r = handle_on(
            &e,
            "rewrap",
            &json!({"kek_file": new.display().to_string()}),
        )
        .unwrap();
        assert_ne!(r["kek"], r["previous_kek"], "{r}");
        assert!(
            r["next"].as_str().unwrap().contains("SPRIGDB_KEK_FILE="),
            "{r}"
        );
        // Bad bodies and unknown actions are refused with 39010.
        for (a, b) in [
            ("rotate", json!({"tenant": "x"})),
            ("rewrap", json!({})),
            ("nosuch", json!({})),
        ] {
            let err = handle_on(&e, a, &b).unwrap_err();
            assert_eq!(
                err.code(),
                Some(SprigCode::AdminRequestInvalid),
                "{a}: {err}"
            );
        }
        drop(e);
        // The keyring opens with the new KEK only.
        assert!(
            Keyring::open(
                &dir.join("engine"),
                std::sync::Arc::new(LocalKek::from_file(&old).unwrap())
            )
            .is_err()
        );
        assert!(
            Keyring::open(
                &dir.join("engine"),
                std::sync::Arc::new(LocalKek::from_file(&new).unwrap())
            )
            .is_ok()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod shred_tests {
    //! SE2226–SE2229: a dropped tenant's data on a one-node engine (the
    //! replicated path is the live test's).
    #![allow(clippy::unwrap_used)]

    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use bytes::Bytes;
    use sprig_engine::crypt::{Choice, Keyring, LocalKek, Secret};
    use sprig_engine::txn::{ReadMode, TxnOptions};
    use sprig_engine::{Engine, EngineConfig, StoreKind};
    use sprig_streams::changes::{ChangeConfig, ChangeLog};
    use sprig_streams::seg::{Key, SegConfig, SegLog};

    use super::*;

    /// The dropped tenant and the one that stays (its accounts' sum is
    /// checked after every step).
    const GONE: u64 = 9_100_001;
    const KEPT: u64 = 9_100_002;
    const ACCOUNTS: u32 = 20;

    fn row(tenant: u64, id: u32) -> Vec<u8> {
        sprig_engine::keys::encode(
            tenant,
            0,
            5,
            sprig_engine::keys::kind::PRIMARY,
            0,
            &id.to_be_bytes(),
            None,
        )
    }

    struct Node {
        engine: Engine,
        changes: ChangeLog,
        streams: SegLog,
    }

    fn kek(root: &Path) -> PathBuf {
        let p = root.join("kek");
        if !p.exists() {
            sprig_engine::crypt::provider::write_new_key(&p, &Secret::new([3; 32])).unwrap();
        }
        p
    }

    /// The node's engine, change log and stream log, keyring from its file.
    fn open(root: &Path) -> Node {
        open_as(root, true)
    }

    /// [`open`], or a plaintext node (`sealed` false), whose store files
    /// show what they hold in their bytes.
    fn open_as(root: &Path, sealed: bool) -> Node {
        let dir = root.join("engine");
        std::fs::create_dir_all(&dir).unwrap();
        let mut c = EngineConfig::new(&dir);
        c.store = StoreKind::Rocks;
        c.checkpoint_interval = Duration::ZERO;
        c.log.sync = sprig_engine::log::SyncMode::Off;
        c.budget.engine_mb = 64;
        c.encryption = if sealed {
            let kek = LocalKek::from_file(&kek(root)).unwrap();
            Choice::With(Keyring::open(&dir, Arc::new(kek)).unwrap())
        } else {
            Choice::Off
        };
        // The node opened before may still be closing: its change and stream
        // logs' threads let go of its engine a moment after the drop, and
        // the store stays locked until then (a busy host: 7 in 60 runs of
        // the gateway lib, SE2349).
        let until = std::time::Instant::now() + Duration::from_secs(10);
        let engine = loop {
            match Engine::open(c.clone()) {
                Ok(e) => break e,
                Err(e)
                    if e.message.contains("lock hold by current process")
                        && std::time::Instant::now() < until =>
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => panic!("engine: {e}"),
            }
        };
        let changes = ChangeLog::open(&engine, dir.join("changes"), ChangeConfig::default())
            .unwrap_or_else(|e| panic!("change log: {e}"));
        let streams = SegLog::open(&engine, dir.join("streams"), SegConfig::default())
            .unwrap_or_else(|e| panic!("stream log: {e}"));
        Node {
            engine,
            changes,
            streams,
        }
    }

    fn put(e: &Engine, k: Vec<u8>, v: &[u8]) {
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.put(k, Bytes::copy_from_slice(v)).unwrap();
        t.commit().unwrap().wait().unwrap();
    }

    fn get(e: &Engine, k: &[u8]) -> Option<Bytes> {
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.get(k, ReadMode::Snapshot)
            .unwrap()
            .expect_ready()
            .unwrap()
    }

    fn kept_sum(e: &Engine) -> u64 {
        (0..ACCOUNTS)
            .map(|i| {
                let v = get(e, &row(KEPT, i)).expect("an account of the kept tenant is gone");
                u64::from_be_bytes(v.as_ref().try_into().unwrap())
            })
            .sum()
    }

    /// Both tenants' rows (the dropped one's change-log records too), a
    /// stream partition of the dropped tenant, all on disk.
    fn fill(n: &Node) {
        for i in 0..ACCOUNTS {
            put(&n.engine, row(KEPT, i), &100u64.to_be_bytes());
        }
        for i in 0..200u32 {
            put(&n.engine, row(GONE, i), b"shred-me-7f3a9c1-payload");
        }
        let k = Key {
            tenant: GONE,
            stream: 1,
            partition: 0,
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for _ in 0..5 {
            rt.block_on(n.streams.append(
                k,
                &sprig_streams::seg::testing::batch_bytes(3, 1_000, 64),
                Duration::from_secs(10),
            ))
            .unwrap();
        }
        n.streams.flush().unwrap();
        let u = Engine::unit_of_tenant(GONE);
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while n.engine.last_applied_of(u) < n.engine.consensus().durable_index(u)
            && std::time::Instant::now() < until
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        n.changes.flush().unwrap();
        n.engine.store().flush_all().unwrap();
    }

    fn change_dir(root: &Path) -> PathBuf {
        root.join("engine")
            .join("changes")
            .join(format!("u{:020}", Engine::unit_of_tenant(GONE).0))
    }

    fn stream_dir(root: &Path) -> PathBuf {
        root.join("engine").join("streams").join(format!("t{GONE}"))
    }

    fn tenant_keys(e: &Engine) -> Vec<u64> {
        e.keyring()
            .unwrap()
            .keys()
            .into_iter()
            .filter(|(_, p)| *p == Purpose::Tenant(GONE))
            .map(|(id, _)| id)
            .collect()
    }

    /// The drop and the shred, as `drop_tenant_units` runs them here.
    fn drop_and_shred(n: &Node) -> Result<Shredded> {
        let (cleared, left) = crate::node_engine::drop_tenant_data_here(&n.engine, GONE);
        assert_eq!((cleared, left.clone()), (1, Vec::new()));
        shred_tenant(&n.engine, GONE, &left, Some(&n.changes), Some(&n.streams))
    }

    /// Everything the shred promises, on a node opened again from disk.
    fn assert_shredded(root: &Path, former: &[u64]) {
        let n = open(root);
        assert_eq!(
            tenant_keys(&n.engine),
            Vec::<u64>::new(),
            "the keyring still holds the tenant's keys"
        );
        let report = sprig_engine::crypt::sweep::sweep_dir(n.engine.data_dir()).unwrap();
        for id in former {
            assert!(
                !report.names(*id),
                "a file still names destroyed key {id:016x}: {report:?}"
            );
        }
        assert!(
            !change_dir(root).exists(),
            "the change log's unit folder is still there"
        );
        assert!(
            !stream_dir(root).exists(),
            "the tenant's stream folder is still there"
        );
        assert!(
            get(&n.engine, &row(GONE, 7)).is_none(),
            "a dropped row reads back"
        );
        assert_eq!(kept_sum(&n.engine), 100 * u64::from(ACCOUNTS));
        put(&n.engine, row(KEPT, 0), &100u64.to_be_bytes());
    }

    fn root(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("sprig-shred-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn a_shred_is_refused_while_a_unit_of_the_tenant_is_left() {
        let d = root("refused");
        let n = open(&d);
        fill(&n);
        let before = tenant_keys(&n.engine);
        assert!(!before.is_empty(), "the tenant has no key to start with");
        let e =
            shred_tenant(&n.engine, GONE, &[GONE], Some(&n.changes), Some(&n.streams)).unwrap_err();
        assert!(e.message.contains("still holds its units"), "{e}");
        assert_eq!(tenant_keys(&n.engine), before);
        assert!(change_dir(&d).exists() && stream_dir(&d).exists());
        drop(n);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_dropped_tenants_data_is_shredded_and_the_node_opens_again() {
        let d = root("all");
        let former;
        {
            let n = open(&d);
            fill(&n);
            former = tenant_keys(&n.engine);
            assert!(!former.is_empty());
            assert!(change_dir(&d).exists() && stream_dir(&d).exists());
            let done = drop_and_shred(&n).unwrap();
            assert_eq!(done.keys, former.len(), "{done:?}");
            assert_eq!(done.sealed_left, 0, "{done:?}");
            assert!(done.change_units >= 1 && done.partitions >= 1, "{done:?}");
        }
        assert_shredded(&d, &former);
        // And once more: nothing came back.
        assert_shredded(&d, &former);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The keys under `unit`'s bookkeeping field `field`.
    fn bookkeeping(e: &Engine, unit: u64, field: &[u8]) -> Vec<Vec<u8>> {
        use sprig_engine::store::{Cf, IterOpts};
        let r =
            sprig_engine::keys::KeyRange::prefix(&sprig_engine::keys::unit_meta_key(unit, field));
        let mut it = e.store().iter(Cf::Data, IterOpts::range(&r));
        it.seek(&r.start);
        let mut out = Vec::new();
        while it.valid() {
            out.push(it.key().to_vec());
            it.next();
        }
        out
    }

    /// 2 KiB of pseudo-random bytes from `seed` (xorshift).
    fn noise(seed: u64) -> Vec<u8> {
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..2048)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x.to_be_bytes()[0]
            })
            .collect()
    }

    /// The store files (`rocksdb/*.sst`) whose bytes hold `marker`.
    fn files_holding(root: &Path, marker: &[u8]) -> Vec<PathBuf> {
        std::fs::read_dir(root.join("engine").join("rocksdb"))
            .unwrap()
            .filter_map(|f| Some(f.ok()?.path()))
            .filter(|p| p.extension().is_some_and(|x| x == "sst"))
            .filter(|p| {
                std::fs::read(p).is_ok_and(|b| b.windows(marker.len()).any(|w| w == marker))
            })
            .collect()
    }

    /// A transaction record of `unit` (the engine's format: 1, committed,
    /// its commit timestamp, its units) written through the unit's log.
    fn transaction_record(e: &Engine, unit: u64, txid: u64, units: &[u64]) {
        let mut field = b"tr:".to_vec();
        field.extend_from_slice(&txid.to_be_bytes());
        let mut v = vec![1u8, 1];
        v.extend_from_slice(&7u64.to_be_bytes());
        v.extend_from_slice(&u32::try_from(units.len()).unwrap().to_be_bytes());
        for u in units {
            v.extend_from_slice(&u.to_be_bytes());
        }
        let mut p = sprig_engine::log::Payload::new();
        p.put(
            sprig_engine::store::Cf::Data,
            &sprig_engine::keys::unit_meta_key(unit, &field),
            &v,
        );
        e.consensus()
            .propose(
                sprig_engine::UnitId(unit),
                p.into_bytes(),
                sprig_engine::Durability::Local,
            )
            .and_then(|t| t.wait_applied())
            .unwrap();
    }

    /// SE2336: a one-node drop deletes what the dropped tenant's unit keeps
    /// of its XA branches and commits across units beside its applied
    /// index (`xa:`, `xs:` and `tp:` records hold row values), and the
    /// shred compacts it out of the store's files. A transaction record
    /// naming another tenant's unit stays for that unit's resolver.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn a_drop_deletes_the_units_xa_and_cross_unit_records_and_the_shred_compacts_them() {
        use sprig_engine::txn::{CrossFault, CrossStage};
        // Row values no compressor shrinks, so the files' bytes hold them
        // as they are wherever they lie; a window of each is looked for.
        let xa_value = noise(1);
        let tp_value = noise(2);
        let (xa_mark, tp_mark) = (&xa_value[1000..1032], &tp_value[1000..1032]);
        let d = root("records");
        let n = open_as(&d, false);
        for i in 0..ACCOUNTS {
            put(&n.engine, row(KEPT, i), &100u64.to_be_bytes());
        }
        put(&n.engine, row(GONE, 1), b"a row");
        let unit = Engine::unit_of_tenant(GONE).0;
        let kept_unit = Engine::unit_of_tenant(KEPT).0;
        // An XA branch left prepared (its writes are in its `xa:` record).
        let mut t = n.engine.begin(TxnOptions::default()).unwrap();
        t.put(row(GONE, 2), Bytes::from(xa_value.clone())).unwrap();
        t.xa_prepare(b"shred-xid").unwrap().wait().unwrap();
        // An XA branch across units whose record is in another tenant's
        // unit (its first write's): the tenant's unit holds its share
        // record (`xs:`, SE2290), with the row value written there.
        let home_unit = Engine::unit_of_tenant(GONE - 1).0;
        let mut t = n.engine.begin(TxnOptions::default()).unwrap();
        t.put(row(GONE - 1, 1), Bytes::from_static(b"home"))
            .unwrap();
        t.put(row(GONE, 4), Bytes::from_static(b"a share's row"))
            .unwrap();
        t.xa_prepare(b"shred-share").unwrap().wait().unwrap();
        // A commit across the two tenants' units whose coordinator stopped
        // after the prepare: the other tenant's unit, with more writes,
        // anchors it, and the tenant's unit holds a `tp:` record.
        n.engine
            .txn_shared()
            .set_cross_unit_faults(Some(Arc::new(|s| match s {
                CrossStage::Prepared => CrossFault::CoordinatorLost,
                _ => CrossFault::Go,
            })));
        let mut t = n.engine.begin(TxnOptions::default()).unwrap();
        t.put(row(GONE, 3), Bytes::from(tp_value.clone())).unwrap();
        for i in [1_000, 1_001] {
            t.put(row(KEPT, i), Bytes::from_static(b"other")).unwrap();
        }
        assert!(t.commit().and_then(|c| c.wait()).is_err());
        n.engine.txn_shared().set_cross_unit_faults(None);
        // Transaction records: one naming only the tenant's units, one
        // naming the other tenant's unit too.
        let shard = sprig_engine::shards::shard_unit(GONE, 2).unwrap().0;
        transaction_record(&n.engine, unit, 71, &[unit, shard]);
        transaction_record(&n.engine, unit, 72, &[unit, kept_unit]);
        // Applied (a prepare waits for the log, not the store), then in
        // the store's files.
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while (bookkeeping(&n.engine, unit, b"xa:").is_empty()
            || bookkeeping(&n.engine, unit, b"xs:").is_empty()
            || bookkeeping(&n.engine, unit, b"tp:").is_empty())
            && std::time::Instant::now() < until
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        n.engine.store().flush_all().unwrap();
        // The control: the records are there, and in the files.
        assert_eq!(bookkeeping(&n.engine, unit, b"xa:").len(), 1);
        assert_eq!(bookkeeping(&n.engine, unit, b"xs:").len(), 1);
        assert_eq!(bookkeeping(&n.engine, unit, b"tp:").len(), 1);
        let records = bookkeeping(&n.engine, unit, b"tr:").len();
        assert!(records >= 2, "{records}");
        assert!(
            !files_holding(&d, xa_mark).is_empty(),
            "the control: no file holds the XA record"
        );
        assert!(
            !files_holding(&d, tp_mark).is_empty(),
            "the control: no file holds the prepare record"
        );

        let kept_records = bookkeeping(&n.engine, kept_unit, b"t");
        let (cleared, left) = crate::node_engine::drop_tenant_data_here(&n.engine, GONE);
        assert_eq!((cleared, left.clone()), (1, Vec::new()));
        assert_eq!(
            bookkeeping(&n.engine, unit, b"xa:"),
            Vec::<Vec<u8>>::new(),
            "the dropped unit's XA prepare records survive the drop"
        );
        assert_eq!(
            bookkeeping(&n.engine, unit, b"xs:"),
            Vec::<Vec<u8>>::new(),
            "the dropped unit's XA share records survive the drop"
        );
        // SE2372's limit: the branch's record in its own (another tenant's)
        // unit keeps every write of the branch, the share's too.
        assert_eq!(bookkeeping(&n.engine, home_unit, b"xa:").len(), 1);
        assert_eq!(
            bookkeeping(&n.engine, unit, b"tp:"),
            Vec::<Vec<u8>>::new(),
            "the dropped unit's prepare records survive the drop"
        );
        assert_eq!(
            bookkeeping(&n.engine, unit, b"tr:").len(),
            records - 1,
            "only the record naming the tenant's units alone goes"
        );
        let mut naming_kept = b"tr:".to_vec();
        naming_kept.extend_from_slice(&72u64.to_be_bytes());
        assert_eq!(bookkeeping(&n.engine, unit, &naming_kept).len(), 1);
        // The other tenant's records of the commit stay for its resolver.
        assert_eq!(bookkeeping(&n.engine, kept_unit, b"t"), kept_records);
        shred_tenant(&n.engine, GONE, &left, Some(&n.changes), Some(&n.streams)).unwrap();
        // A file the compaction replaced goes once no reader holds it.
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while !(files_holding(&d, xa_mark).is_empty() && files_holding(&d, tp_mark).is_empty())
            && std::time::Instant::now() < until
        {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(
            files_holding(&d, xa_mark),
            Vec::<PathBuf>::new(),
            "a store file still holds the XA record's row value"
        );
        assert_eq!(
            files_holding(&d, tp_mark),
            Vec::<PathBuf>::new(),
            "a store file still holds the prepare record's row value"
        );
        assert_eq!(kept_sum(&n.engine), 100 * u64::from(ACCOUNTS));
        drop(n);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// SE2336: the records of the tenant's units lie outside its key range
    /// (so its compaction alone needn't reach them in a large store), and
    /// inside the bookkeeping ranges the shred also compacts; another
    /// tenant's units' records lie outside those.
    #[test]
    fn the_shred_compacts_every_bookkeeping_range_of_the_tenants_units() {
        use sprig_engine::keys::{KeyRange, tenant_range, unit_meta_key};
        use sprig_engine::shards::shard_unit;
        let inside = |r: &KeyRange, k: &[u8]| {
            k >= r.start.as_slice() && r.end.as_deref().is_none_or(|e| k < e)
        };
        let ranges = bookkeeping_ranges(GONE);
        let last = (1u32 << sprig_engine::shards::SHARD_BITS) - 1;
        for unit in [
            Engine::unit_of_tenant(GONE).0,
            shard_unit(GONE, 2).unwrap().0,
            shard_unit(GONE, last).unwrap().0,
        ] {
            for field in [
                &b"xa:x"[..],
                b"xs:x",
                b"tp:0123456789abcdef",
                b"tr:01234567",
            ] {
                let k = unit_meta_key(unit, field);
                assert!(!inside(&tenant_range(GONE), &k), "{unit:x}");
                assert!(
                    ranges.iter().any(|r| inside(r, &k)),
                    "{unit:x} not compacted"
                );
            }
        }
        for unit in [
            Engine::unit_of_tenant(KEPT).0,
            Engine::unit_of_tenant(GONE - 1).0,
            shard_unit(KEPT, 2).unwrap().0,
            shard_unit(GONE - 1, last).unwrap().0,
        ] {
            let k = unit_meta_key(unit, b"xa:x");
            assert!(!ranges.iter().any(|r| inside(r, &k)), "{unit:x} compacted");
        }
    }

    /// The child of [`a_kill_at_each_shred_step_leaves_a_node_that_opens`]:
    /// fills a node, drops the tenant and dies at the step it is told.
    #[test]
    fn shred_child() {
        let Ok(dir) = std::env::var("SPRIG_TEST_SHRED_DIR") else {
            return;
        };
        let d = PathBuf::from(dir);
        let n = open(&d);
        fill(&n);
        std::fs::write(
            d.join("former"),
            tenant_keys(&n.engine)
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
        .unwrap();
        let _ = drop_and_shred(&n);
        // Past every step: the parent then sees a clean exit.
    }

    #[test]
    fn a_kill_at_each_shred_step_leaves_a_node_that_opens() {
        let exe = std::env::current_exe().unwrap();
        for step in ["forgot", "compacted", "keys"] {
            let d = root(&format!("kill-{step}"));
            let st = std::process::Command::new(&exe)
                .args([
                    "--exact",
                    "keys::shred_tests::shred_child",
                    "--test-threads",
                    "1",
                ])
                .env("SPRIG_TEST_SHRED_DIR", &d)
                .env("SPRIG_TEST_SHRED_ABORT", step)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .unwrap();
            assert!(!st.success(), "step {step}: the child wasn't killed ({st})");
            let former: Vec<u64> = std::fs::read_to_string(d.join("former"))
                .unwrap()
                .lines()
                .map(|l| l.parse().unwrap())
                .collect();
            assert!(!former.is_empty(), "step {step}");
            {
                // The node opens with the other tenant intact; the start
                // pass then runs the drop and the shred again.
                let n = open(&d);
                assert_eq!(
                    kept_sum(&n.engine),
                    100 * u64::from(ACCOUNTS),
                    "step {step}"
                );
                let (_, left) = crate::node_engine::drop_tenant_data_here(&n.engine, GONE);
                let done = shred_tenant(&n.engine, GONE, &left, Some(&n.changes), Some(&n.streams))
                    .unwrap_or_else(|e| panic!("step {step}: {e}"));
                assert_eq!(done.sealed_left, 0, "step {step}: {done:?}");
            }
            assert_shredded(&d, &former);
            let _ = std::fs::remove_dir_all(&d);
        }
    }
}
