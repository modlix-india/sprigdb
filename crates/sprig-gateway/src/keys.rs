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
