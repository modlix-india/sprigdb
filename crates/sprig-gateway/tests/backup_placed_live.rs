//! A tenant's shard led on a node holding no copy of the tenant's unit is
//! archived and restored (SE2393), live on six replicated gateways with
//! own shard placement and spread shard leaders, one backup location for
//! all (`SPRIG_LIVE_BACKUP_DIR`).
//!
//! `bp_1_a_shard_led_where_no_tenant_copy_is_archives_and_restores`: a
//! SQL table split three ways, backed up. One shard unit's three voters
//! move, one at a time, to the three nodes without a copy of the tenant's
//! unit, so it is led on one of them; another shard's voter (not the
//! tenant's home) moves to one too. Rows are written to every shard after
//! the moves. Then:
//!
//! - every gateway's archive pass succeeds (before SE2393 the node leading
//!   the moved shard couldn't read the tenant's backup settings: 39301,
//!   the tenant's catalog can't load there, 39110), and no gateway's
//!   `sprig_backup_archive_stalled_units` (the `BackupArchiveStalled`
//!   alert's gauge) counts a unit;
//! - a restore of the tenant to a moment before the moves (into a new
//!   tenant) holds every row written before that moment, the moved
//!   shards' included. A moment after the moves can't be restored yet:
//!   the moved shard's new voters joined by snapshot past entries no
//!   archive holds, and the rebase backup that gap needs isn't taken
//!   where the shard is led (SE2426);
//! - a tenant-scope `backup.location` change reaches the node leading the
//!   moved shard within 45 s (its archive then writes to the new
//!   location), and with the tenant's unit leaderless that node's archive
//!   of the shard stalls (39301, the gauge) and writes nothing under
//!   default settings.
//!
//! `bp_2_backup_settings_reach_a_node_without_a_tenant_copy`: the same on
//! a child tenant, with a change at its parent's scope too (SE2427). Run
//! them one at a time (`--test-threads 1`).
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_SHARD_PLACEMENT=own SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on \
//!   SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on \
//!   SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIG_LIVE_BACKUP_DIR=$PWD/target/live-backups \
//!   SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 6
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh ctl settings set balancer.mode off --scope dc:dc-a --reason test --yes
//! eval "$(tools/live/stack.sh env live | grep '=' | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test backup_placed_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use sprig_catalog::units;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const IGNORE: &str = "live: tools/live/stack.sh up 6 with placement on, own placement, a backup dir, balancer off, and a tenant";
const NODES: u64 = 6;
/// Rows written before the split, and after the moves.
const BEFORE: u64 = 1200;
const AFTER: u64 = 600;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

/// The app user of the tenant the test makes (a child of the stack's).
/// Set by each test as it starts (the tests run one at a time).
static APP: Mutex<Option<String>> = Mutex::new(None);

fn app() -> String {
    APP.lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| var("SPRIG_LIVE_USER"))
}

/// The gateway the test's SQL and tenant admin calls go through: the home
/// of the tenant's unit, which holds a copy of its parent's too. With own
/// placement each is on three
/// of the six nodes, and the tenant's catalog loads only where both are
/// (39110 elsewhere: its users can't log in, its SQL can't run).
static GW: AtomicU64 = AtomicU64::new(1);

fn gw() -> u64 {
    GW.load(Ordering::SeqCst)
}

/// `tenant`'s unit descriptor, once it is written.
async fn descriptor(dc: &dyn MetaStore, tenant: u64) -> units::UnitDescriptor {
    let t0 = Instant::now();
    loop {
        if let Ok(Some(d)) = units::read(dc, tenant).await {
            return d;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "tenant {tenant}'s unit descriptor"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// `tools/live/stack.sh args...`; whether it succeeded.
fn stack(args: &[&str]) -> bool {
    std::process::Command::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tools/live/stack.sh"
    ))
    .args(args)
    .status()
    .is_ok_and(|s| s.success())
}

/// `sprigctl settings set <key> <value> --scope <scope>`.
fn set_setting(key: &str, value: &str, scope: &str) {
    let ctl = var("SPRIG_LIVE_SPRIGCTL");
    let mut words = ctl.split_whitespace();
    let out = std::process::Command::new(words.next().unwrap())
        .args(words)
        .args(["settings", "set", key, value, "--scope", scope])
        .args(["--reason", "backup_placed_live", "--yes"])
        .output()
        .expect("sprigctl runs");
    assert!(
        out.status.success(),
        "settings set {key} {value} at {scope}: {out:?}"
    );
    println!(
        "bp: set {key} = {value} at {scope}, done at {} ms: {}",
        now_ms(),
        String::from_utf8_lossy(&out.stdout).trim()
    );
}

fn base() -> u64 {
    var("SPRIG_LIVE_PORT").parse().unwrap()
}

fn now_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

async fn stores() -> (Arc<dyn MetaStore>, Arc<dyn MetaStore>) {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    (global, dc)
}

async fn tenant_id(global: &dyn MetaStore, name: &str) -> u64 {
    let prefix = global.tier().key("tenants/").unwrap();
    let t0 = Instant::now();
    loop {
        let page = global
            .list(
                &prefix,
                sprig_meta::ListOpts {
                    limit: 10_000,
                    ..sprig_meta::ListOpts::default()
                },
            )
            .await
            .unwrap();
        for kv in page.kvs {
            if let Ok(r) =
                sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
                && r.body.name == name
            {
                return r.body.tenant_id;
            }
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "no tenant {name} in the directory"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn http_addr(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_HTTP"))
}

/// One HTTP/1.0 request; `auth` as Basic.
async fn http(
    method: &str,
    addr: &str,
    path: &str,
    auth: Option<(&str, &str)>,
    body: Option<&Value>,
) -> (u16, Value) {
    use base64::Engine as _;
    let b = body.map(Value::to_string).unwrap_or_default();
    let Ok(mut s) = TcpStream::connect(addr).await else {
        return (0, Value::Null);
    };
    let auth = auth.map_or_else(String::new, |(u, p)| {
        format!(
            "Authorization: Basic {}\r\n",
            base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"))
        )
    });
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n{auth}\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(600), s.read_to_end(&mut out)).await;
    let text = String::from_utf8_lossy(&out);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (
        status,
        serde_json::from_str(body).unwrap_or_else(|_| Value::String(body.to_owned())),
    )
}

/// An admin route on gateway `n`.
async fn admin(n: u64, path: &str, body: &Value) -> (u16, Value) {
    http("POST", &http_addr(n), path, None, Some(body)).await
}

/// SQL through gateway `n`'s REST API as `user`, retried while the answer
/// is retryable (a leader moving: 39110, 39470, 39424, 1213, 1205, 503),
/// up to two minutes.
async fn sql_as(n: u64, user: &str, pw: &str, db: &str, q: &str) -> (u16, Value) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let r = http(
            "POST",
            &http_addr(n),
            &format!("/v1/databases/{db}/sql:execute"),
            Some((user, pw)),
            Some(&json!({"sql": q, "max_rows": 100_000})),
        )
        .await;
        let body = r.1.to_string();
        let retry = matches!(r.0, 0 | 429 | 503)
            || body.contains("39502")
            || ["1213", "1205", "39110", "39470", "39424", "39301"]
                .iter()
                .any(|c| body.contains(&format!("\"code\":{c}")));
        if !retry || Instant::now() > deadline {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn sql(n: u64, db: &str, q: &str) -> Value {
    let (st, v) = sql_as(n, &app(), &var("SPRIG_LIVE_PASSWORD"), db, q).await;
    assert_eq!(st, 200, "{q}: {v}");
    v
}

fn first_row(v: &Value) -> Vec<Value> {
    v["results"]
        .as_array()
        .and_then(|r| r.last())
        .and_then(|r| r["rows"].as_array())
        .and_then(|r| r.first())
        .and_then(|r| r.as_array().cloned())
        .unwrap_or_default()
}

fn num(v: &Value) -> u64 {
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .unwrap_or_else(|| panic!("not a number: {v}"))
}

/// Rows `from..to` of `bp_db.t`, 300 a statement, through [`gw`].
async fn insert_rows(from: u64, to: u64) {
    let mut i = from;
    while i < to {
        let end = (i + 300).min(to);
        let vals: Vec<String> = (i..end).map(|k| format!("({k}, 'v{k}')")).collect();
        sql(
            gw(),
            "bp_db",
            &format!("INSERT INTO t (id, v) VALUES {}", vals.join(",")),
        )
        .await;
        i = end;
    }
}

/// `(count, sum of ids)` of `bp_db.t` as `user` through gateway `n`.
async fn held(n: u64, user: &str, pw: &str) -> (u64, u64) {
    let (st, v) = sql_as(
        n,
        user,
        pw,
        "bp_db",
        "SELECT COUNT(*), COALESCE(SUM(id), 0) FROM t",
    )
    .await;
    assert_eq!(st, 200, "count as {user} on gw{n}: {v}");
    let r = first_row(&v);
    (num(&r[0]), num(&r[1]))
}

/// `shards:list` for `tenant` from the gateway that answers with the most
/// jobs (then objects).
async fn list(tenant: u64) -> Value {
    let mut best = Value::Null;
    // Jobs, then objects: a node without a copy of the tenant's unit
    // knows neither.
    let size = |v: &Value| {
        (
            v["jobs"].as_array().map_or(0, Vec::len),
            v["objects"].as_array().map_or(0, Vec::len),
        )
    };
    for n in 1..=NODES {
        let (st, v) = admin(
            n,
            "/admin/v1/engine/shards:list",
            &json!({"tenant": tenant}),
        )
        .await;
        if st == 200 && size(&v) >= size(&best) {
            best = v;
        }
    }
    best
}

async fn retired(tenant: u64, job: u64) {
    let t0 = Instant::now();
    loop {
        let mine: Vec<Value> = list(tenant).await["jobs"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|j| j["job"].as_u64() == Some(job))
            .collect();
        if !mine.is_empty() && mine.iter().all(|j| j["phase"] == "retired") {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "job {job} didn't cut over: {mine:?}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Which node leads `unit`, as the first gateway holding it reports.
async fn leader(unit: u64) -> Option<u64> {
    for n in 1..=NODES {
        let (_, rep) = http("GET", &http_addr(n), "/admin/v1/engine/units", None, None).await;
        let l = rep["units"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .find(|x| x["unit"].as_u64() == Some(unit))
            .and_then(|x| x["leader"].as_u64())
            .filter(|l| *l > 0);
        if l.is_some() {
            return l;
        }
    }
    None
}

/// Moves `unit`'s voter `from` to `to` and waits until it is done.
async fn move_voter(dc: &dyn MetaStore, tenant: u64, unit: u64, from: u64, to: u64) {
    let t0 = Instant::now();
    loop {
        match units::start_move_unit(dc, tenant, unit, from, to, "test: SE2393").await {
            Ok(_) => break,
            Err(e) => {
                assert!(
                    t0.elapsed() < Duration::from_secs(60),
                    "move of unit {unit} {from} -> {to}: {e}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    loop {
        let d = units::read_unit(dc, tenant, unit).await.unwrap().unwrap();
        if d.moving.is_none() && d.voters.contains(&to) && !d.voters.contains(&from) {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(180),
            "unit {unit} didn't move {from} -> {to}: {d:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Gateway `n`'s telemetry listener (its `/metrics` and readyz), as
/// tools/live/stack.sh places it: `SPRIG_LIVE_PORT` + 90 + n for gateways
/// 1 to 5, then 20 ports a gateway from + 520 (+ 12 for this listener).
/// SE2477: `base() + 90 + 6` reached no listener, so every gauge read on
/// gw6 was 0, and `bp_2` failed whenever the moved shard was led there.
fn telemetry_port(n: u64) -> u64 {
    if n <= 5 {
        base() + 90 + n
    } else {
        base() + 520 + 20 * (n - 6) + 12
    }
}

/// `metric` on gateway `n`, summed over its label sets. A telemetry
/// listener that doesn't answer within 10 s fails the test: a gauge read
/// as 0 there passes or fails a check by accident.
async fn metric(n: u64, name: &str) -> f64 {
    let addr = format!("127.0.0.1:{}", telemetry_port(n));
    let t0 = Instant::now();
    let mut s = loop {
        match TcpStream::connect(&addr).await {
            Ok(s) => break s,
            Err(e) => {
                assert!(
                    t0.elapsed() < Duration::from_secs(10),
                    "gw{n}'s telemetry listener {addr}: {e}"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    };
    let req = format!("GET /metrics HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    text.lines()
        .filter_map(|l| l.rsplit_once(' '))
        .filter(|(k, _)| *k == name || k.starts_with(&format!("{name}{{")))
        .map(|(_, v)| v.parse::<f64>().unwrap_or(0.0))
        .sum()
}

/// One archive pass on every gateway: the units each failed, and each
/// gateway's stalled-units gauge.
async fn archive_all() -> (Vec<String>, Vec<(u64, f64)>) {
    let mut failed = Vec::new();
    let mut stalled = Vec::new();
    for n in 1..=NODES {
        let (st, v) = admin(n, "/admin/v1/engine/backups:archive", &json!({})).await;
        assert_eq!(st, 200, "archive pass on gw{n}: {v}");
        if v["failed"].as_array().is_some_and(|f| !f.is_empty()) {
            failed.push(format!("gw{n}: {}", v["failed"]));
        }
        stalled.push((n, metric(n, "sprig_backup_archive_stalled_units").await));
    }
    (failed, stalled)
}

/// A child of `parent` (named `<parent>-<tag><pid><k>`) whose unit's home
/// holds a copy of the parent's unit too, made again until one does (own
/// placement puts each tenant's unit on three nodes of its own; a child's
/// catalog doesn't load where its parent's unit isn't, SE2425): its name,
/// id and home.
async fn child_by_parent(
    global: &dyn MetaStore,
    dc: &dyn MetaStore,
    parent: &str,
    tag: &str,
) -> (String, u64, u64) {
    let pd = descriptor(dc, tenant_id(global, parent).await).await;
    for k in 0..8 {
        let name = format!("{parent}-{tag}{}{k}", std::process::id());
        assert!(
            stack(&["tenant", &name, &var("SPRIG_LIVE_PASSWORD"), parent]),
            "stack.sh tenant {name} under {parent}"
        );
        let tenant = tenant_id(global, &name).await;
        let d = descriptor(dc, tenant).await;
        if pd.holds(d.home) {
            return (name, tenant, d.home);
        }
        println!(
            "bp: {name}'s unit on {:?} (home {}) has its home off its parent's {:?}",
            d.voters, d.home, pd.voters
        );
    }
    panic!(
        "no child of {parent} with its home on its parent's nodes {:?}",
        pd.voters
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 6 with placement on, own placement, a backup dir, balancer off, and a tenant"]
async fn bp_1_a_shard_led_where_no_tenant_copy_is_archives_and_restores() {
    placed_scenario(false).await;
}

/// SE2427: `bp_1`'s steps on a child tenant (the stack's tenant its
/// parent), then a `backup.pitr_days` change at the parent's scope reaches
/// the node leading the far shard (no copy of the tenant's unit) within
/// 45 s of the tenant's home. An ancestor's settings reach a tenant as a
/// change of its own catalog (the ancestry copy), so the far node's check
/// against the tenant's directory entry covers them too (SE2393). On 17
/// Dec, before SE2393's check, the home took the change after 12 s and the
/// far node still used the old window 45 s later, in 4 runs out of 4.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 6 with placement on, own placement, a backup dir, balancer off, and a tenant"]
async fn bp_2_backup_settings_reach_a_node_without_a_tenant_copy() {
    placed_scenario(true).await;
}

/// `bp_1`'s steps on a top-level tenant; with `nested`, `bp_2`'s on a child.
async fn placed_scenario(nested: bool) {
    let (global, dc) = stores().await;
    // bp_1: a top-level tenant (SE2393 takes a remote policy only for one).
    // bp_2: a child of the stack's tenant, its parent an ancestor scope.
    // Own placement puts the child's unit on three nodes of its own: made
    // again (a new child) until its home holds a copy of its parent's (the
    // test's SQL and tenant admin calls go to that home). A child
    // sharing none can't run SQL on any node (SE2425: its catalog needs the
    // parent's, 39110 where the parent's unit isn't).
    let parent = var("SPRIG_LIVE_TENANT");
    let (name, tenant, at) = if nested {
        child_by_parent(global.as_ref(), dc.as_ref(), &parent, "c").await
    } else {
        let name = format!("bp{}", std::process::id());
        assert!(
            stack(&["tenant", &name, &var("SPRIG_LIVE_PASSWORD")]),
            "stack.sh tenant {name}"
        );
        let tenant = tenant_id(global.as_ref(), &name).await;
        (name, tenant, descriptor(dc.as_ref(), tenant).await.home)
    };
    *APP.lock().unwrap() = Some(format!("{name}.app"));
    GW.store(at, Ordering::SeqCst);
    println!(
        "bp: tenant {tenant}'s SQL and admin calls through its home gw{at} (it holds the parent's copy too)"
    );
    sql(gw(), "-", "DROP DATABASE IF EXISTS bp_db").await;
    sql(gw(), "-", "CREATE DATABASE bp_db").await;
    let ids = |v: &Value| -> std::collections::BTreeSet<u64> {
        v["objects"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|o| o["object"].as_u64())
            .collect()
    };
    let before = ids(&list(tenant).await);
    sql(
        gw(),
        "bp_db",
        "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(40) NOT NULL)",
    )
    .await;
    insert_rows(0, BEFORE).await;
    let after = ids(&list(tenant).await);
    let new: Vec<u64> = after.difference(&before).copied().collect();
    assert_eq!(
        new.len(),
        1,
        "the table's object: before {before:?}, after {after:?}"
    );
    let table = new[0];
    let (st, v) = admin(
        gw(),
        "/admin/v1/engine/shards:split",
        &json!({"tenant": tenant, "object": table, "ways": 3}),
    )
    .await;
    assert_eq!(st, 200, "split: {v}");
    retired(tenant, v["job"].as_u64().unwrap()).await;
    let shards: Vec<u64> = v["targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let s = u32::try_from(t["shard"].as_u64().unwrap()).unwrap();
            sprig_engine::shards::shard_unit(tenant, s).unwrap().0
        })
        .collect();
    println!("bp: table {table} split three ways: units {shards:?}");
    tokio::time::sleep(Duration::from_secs(3)).await;

    // The backup the restore starts from.
    let (st, v) = admin(
        gw(),
        "/admin/v1/engine/backups:take",
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "backup: {v}");
    println!(
        "bp: backed up ({} units)",
        v["manifest"]["units"].as_array().map_or(0, Vec::len)
    );
    // The moment the restore goes to: after the backup, before the moves.
    let want = held(gw(), &app(), &var("SPRIG_LIVE_PASSWORD")).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let moment = now_ms();
    println!("bp: {want:?} (rows, sum) at moment {moment}, before the moves");
    assert_eq!(want.0, BEFORE);
    tokio::time::sleep(Duration::from_millis(200)).await;
    // The shards' leaders archive their logs past the moment while they
    // still lead: the far shard's voters are all replaced next, and its new
    // ones join by snapshot, so entries archived by nobody before the moves
    // are in no archive (SE2426 (c)). A write to every row first gives
    // each shard's archive an entry after the moment, so a restore knows
    // it saw everything up to it.
    sql(gw(), "bp_db", "UPDATE t SET v = CONCAT('u', id)").await;
    let (failed, _) = archive_all().await;
    assert!(
        failed.is_empty(),
        "archive passes before the moves: {failed:?}"
    );

    // One shard's voters all to the nodes without a copy of the tenant's
    // unit; one voter of another to one of them.
    let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
    let spare: Vec<u64> = (1..=NODES).filter(|n| !d.holds(*n)).collect();
    assert!(spare.len() >= 3, "three nodes without a copy: {d:?}");
    let far = shards[0];
    let fd = units::read_unit(dc.as_ref(), tenant, far)
        .await
        .unwrap()
        .expect("the shard placed on its own");
    for (from, to) in fd.voters.clone().into_iter().zip(spare.iter().copied()) {
        move_voter(dc.as_ref(), tenant, far, from, to).await;
    }
    let near = shards[1];
    let nd = units::read_unit(dc.as_ref(), tenant, near)
        .await
        .unwrap()
        .unwrap();
    let m = *nd.voters.iter().find(|v| **v != d.home).unwrap();
    move_voter(dc.as_ref(), tenant, near, m, spare[0]).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let led: Vec<(u64, Option<u64>)> = {
        let mut v = Vec::new();
        for &u in &shards {
            v.push((u, leader(u).await));
        }
        v
    };
    println!(
        "bp: tenant voters {:?}, no copy on {spare:?}; shard leaders {led:?}",
        d.voters
    );
    let far_leader = leader(far).await.expect("the moved shard's leader");
    assert!(
        spare.contains(&far_leader),
        "the shard is led where no copy of the tenant's unit is: {led:?}"
    );

    // Rows after the moves, in every shard.
    insert_rows(BEFORE, BEFORE + AFTER).await;
    let now_held = held(gw(), &app(), &var("SPRIG_LIVE_PASSWORD")).await;
    println!("bp: {now_held:?} (rows, sum) after the moves");
    assert_eq!(now_held.0, BEFORE + AFTER);

    // Every archive pass goes through; no stalled unit.
    let t0 = Instant::now();
    let (failed, stalled) = loop {
        let (failed, stalled) = archive_all().await;
        if failed.is_empty() && stalled.iter().all(|(_, s)| *s == 0.0) {
            break (failed, stalled);
        }
        println!("bp: archive failed {failed:?}, stalled units by gateway {stalled:?}");
        if t0.elapsed() > Duration::from_secs(40) {
            break (failed, stalled);
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    };
    println!("bp: archive passes: failed {failed:?}, stalled units by gateway {stalled:?}");
    assert!(
        failed.is_empty() && stalled.iter().all(|(_, s)| *s == 0.0),
        "the archive of a shard led on node {far_leader} (no copy of the tenant's unit) stalls: {failed:?} {stalled:?}"
    );

    // A restore to the moment before the moves holds every row then.
    let as_name = format!("{name}-bp{}", std::process::id());
    assert!(
        stack(&["tenant", &as_name, &var("SPRIG_LIVE_PASSWORD")]),
        "stack.sh tenant {as_name}"
    );
    let into = tenant_id(global.as_ref(), &as_name).await;
    let body = json!({"tenant": tenant, "into": into, "to_ms": moment, "replace": true});
    let t0 = Instant::now();
    // At the source's home, then (a retryable answer) the copy's.
    let via = [gw(), descriptor(dc.as_ref(), into).await.home];
    for i in 0.. {
        let (st, v) = admin(via[i % 2], "/admin/v1/engine/backups:restore", &body).await;
        if st == 200 {
            println!(
                "bp: restored into {as_name} ({into}) at {moment}: {}",
                v.to_string().chars().take(600).collect::<String>()
            );
            assert_eq!(v["reached"], true, "the restore reached its moment: {v}");
            assert!(
                v["entries"].as_u64().unwrap_or(0) > 0,
                "the restore brought rows: {v}"
            );
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(180)
                && (st == 0 || v["retryable"] == true || v.to_string().contains("retry")),
            "restore into {as_name} at {moment}: {st} {v}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    // The copy's rows aren't read here: with own placement no gateway may
    // read it (SE2425; `a_restored_copy_is_readable_within_60s` below).

    // A backup.* change at an ancestor's scope (bp_2) and at the tenant's
    // (both) reaches
    // the node archiving the moved shard within the policy's reuse window
    // (30 s) plus a pass: retention there takes the new point-in-time
    // window, and the new location.
    let l = leader(far).await.expect("the moved shard's leader");
    assert!(spare.contains(&l), "led on {l}");
    let (st, second) = admin(
        gw(),
        "/admin/v1/engine/backups:take",
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "second backup: {second}");
    let second_ms = second["manifest"]["taken_ms"]
        .as_u64()
        .or_else(|| second["taken_ms"].as_u64())
        .unwrap_or_else(|| panic!("the backup's taken_ms: {second}"));
    let retention = |n: u64| async move {
        let (st, v) = admin(
            n,
            "/admin/v1/engine/backups:retention",
            &json!({"tenant": tenant}),
        )
        .await;
        (st, v)
    };
    let (st, v) = retention(l).await;
    println!("bp: retention on gw{l} (7 days): {st} {v}");
    assert_eq!(st, 200, "retention on gw{l}: {v}");
    assert_ne!(
        v["base"].as_u64(),
        Some(second_ms),
        "7 days: the first backup is the base"
    );
    if nested {
        set_setting("backup.pitr_days", "0", &format!("tenant:{parent}"));
        let changed = Instant::now();
        let (mut home_at, mut far_at) = (None, None);
        loop {
            // The tenant's home (its own copy) and the node without one: the
            // far node must follow within 45 s of the home (its policy reuse
            // window plus a pass); the home itself within 120 s.
            for (n, at) in [(gw(), &mut home_at), (l, &mut far_at)] {
                let (st, v) = retention(n).await;
                if at.is_none() && st == 200 && v["base"].as_u64() == Some(second_ms) {
                    *at = Some(changed.elapsed());
                    println!(
                        "bp: gw{n} took the parent's pitr_days 0 after {:?}",
                        changed.elapsed()
                    );
                }
            }
            if far_at.is_some() && home_at.is_some() {
                break;
            }
            assert!(
                changed.elapsed() < Duration::from_secs(120),
                "the parent's pitr_days 0: home gw{} after {home_at:?}, gw{l} after {far_at:?} (120 s)",
                gw()
            );
            if let Some(h) = home_at {
                assert!(
                    changed.elapsed() < h + Duration::from_secs(45),
                    "gw{l} still uses the old point-in-time window 45 s after the home took it ({h:?})"
                );
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
    let store2 = format!("{}/store2", var("SPRIG_LIVE_BACKUP_DIR"));
    std::fs::create_dir_all(&store2).unwrap();
    set_setting("backup.location", &store2, &format!("tenant:{name}"));
    let changed = Instant::now();
    loop {
        let (st, v) = retention(l).await;
        // No backup at the new location yet: no base.
        if st == 200 && v["base"].is_null() {
            println!(
                "bp: gw{l} took the tenant's location after {:?}: {v}",
                changed.elapsed()
            );
            break;
        }
        assert!(
            changed.elapsed() < Duration::from_secs(45),
            "gw{l} still uses the old location: {st} {v}"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    insert_rows(BEFORE + AFTER, BEFORE + AFTER + 300).await;
    let (st, v) = admin(l, "/admin/v1/engine/backups:archive", &json!({})).await;
    assert_eq!(st, 200, "archive pass on gw{l}: {v}");
    assert!(
        v["failed"].as_array().is_none_or(Vec::is_empty),
        "archive pass on gw{l} at the new location: {v}"
    );
    let at_new = std::fs::read_dir(format!("{store2}/t{tenant}/log"))
        .map(Iterator::count)
        .unwrap_or(0);
    println!("bp: archive pass on gw{l} at the new location: {v}; {at_new} units' logs there");

    // The tenant's unit without a leader (two of its three voters down)
    // and the nodes without a copy restarted (no policy read before): the
    // moved shard's archive stalls visibly, never archives with defaults.
    // The moved shard's archived log at the default location (where an
    // archive under default settings would go).
    let far_default = format!(
        "{}/store/t{tenant}/log/u{far:020}",
        var("SPRIG_LIVE_BACKUP_DIR")
    );
    let count = |dir: &str| std::fs::read_dir(dir).map(Iterator::count).unwrap_or(0);
    let default_before = count(&far_default);
    let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
    let down: Vec<u64> = d
        .voters
        .iter()
        .copied()
        .filter(|v| *v != 1)
        .take(2)
        .collect();
    println!(
        "bp: before the kill: the tenant's unit {} led on {:?}, the moved shard {} on {:?}",
        sprig_engine::Engine::unit_of_tenant(tenant).0,
        leader(sprig_engine::Engine::unit_of_tenant(tenant).0).await,
        far,
        leader(far).await
    );
    for v in &down {
        assert!(stack(&["kill", &format!("gw{v}")]), "kill gw{v}");
    }
    for n in &spare {
        assert!(stack(&["kill", &format!("gw{n}")]), "kill gw{n}");
        assert!(stack(&["start", &format!("gw{n}")]), "start gw{n}");
    }
    println!(
        "bp: gw{down:?} down (the tenant's unit voters {:?}); gw{spare:?} restarted",
        d.voters
    );
    let t0 = Instant::now();
    let stalled_on = loop {
        println!(
            "bp: after {:?}: the tenant's unit led on {:?}, the moved shard {} on {:?}",
            t0.elapsed(),
            leader(sprig_engine::Engine::unit_of_tenant(tenant).0).await,
            far,
            leader(far).await
        );
        let mut seen = None;
        for &n in &spare {
            let (st, v) = admin(n, "/admin/v1/engine/backups:archive", &json!({})).await;
            let failed = v["failed"].to_string();
            let gauge = metric(n, "sprig_backup_archive_stalled_units").await;
            println!("bp: no tenant leader: gw{n} archive {st} {v}, stalled gauge {gauge}");
            if st == 200
                && failed.contains(&far.to_string())
                && failed.contains("39301")
                && gauge >= 1.0
            {
                seen = Some(n);
            }
        }
        if let Some(n) = seen {
            break n;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "the moved shard's archive didn't show as stalled with no tenant leader"
        );
        tokio::time::sleep(Duration::from_secs(5)).await;
    };
    // More writes can't commit (no tenant leader for the catalog), but the
    // shard's own log may have entries not archived yet: none of it went
    // to the default location.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let default_after = count(&far_default);
    println!(
        "bp: stalled on gw{stalled_on}; the shard's segments at the default location {default_before} -> {default_after}"
    );
    assert_eq!(
        default_after, default_before,
        "the shard was archived under default settings while its tenant's couldn't be read"
    );
    for v in &down {
        assert!(stack(&["start", &format!("gw{v}")]), "start gw{v}");
    }
    let t0 = Instant::now();
    loop {
        let (failed, stalled) = archive_all().await;
        if failed.is_empty() && stalled.iter().all(|(_, s)| *s == 0.0) {
            println!("bp: archive passes clean again after {:?}", t0.elapsed());
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(180),
            "the archive didn't recover: {failed:?} {stalled:?}"
        );
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

/// SE2425: a child tenant restored into a new top-level tenant is read
/// within 60 s on every gateway holding a copy of the new tenant's unit.
/// On 17 Dec (6 gateways, own placement) the copy of a child tenant, on
/// [1, 5, 6], was read on none for 3 minutes: its home logged 432 "catalog
/// load failed" for the source's parent (36000000000), 39110 (no copy of
/// that unit there). The restored catalog kept the source's ancestry, and
/// nothing made the tree loop copy the new tenant's own (none) until its
/// 300 s resync.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 6 with placement on, own placement, a backup dir, balancer off, and a tenant"]
async fn a_restored_copy_is_readable_within_60s() {
    let (global, dc) = stores().await;
    let parent = var("SPRIG_LIVE_TENANT");
    let pw = var("SPRIG_LIVE_PASSWORD");
    let (name, tenant, at) = child_by_parent(global.as_ref(), dc.as_ref(), &parent, "r").await;
    let user = format!("{name}.app");
    let run = |q: String| {
        let (user, pw) = (user.clone(), pw.clone());
        async move {
            let (st, v) = sql_as(at, &user, &pw, "-", &q).await;
            assert_eq!(st, 200, "{q}: {v}");
        }
    };
    run("CREATE DATABASE rc_db".into()).await;
    run("CREATE TABLE rc_db.t (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(40) NOT NULL)".into())
        .await;
    let vals: Vec<String> = (0..300).map(|k| format!("({k}, 'v{k}')")).collect();
    run(format!(
        "INSERT INTO rc_db.t (id, v) VALUES {}",
        vals.join(",")
    ))
    .await;
    let (st, v) = admin(
        at,
        "/admin/v1/engine/backups:take",
        &json!({"tenant": tenant}),
    )
    .await;
    assert_eq!(st, 200, "backup: {v}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let moment = now_ms();
    // A write after the moment, archived, so the restore sees past it.
    run("UPDATE rc_db.t SET v = CONCAT('u', id)".into()).await;
    let (failed, _) = archive_all().await;
    assert!(failed.is_empty(), "archive passes: {failed:?}");
    let as_name = format!("{name}-rc{}", std::process::id());
    assert!(
        stack(&["tenant", &as_name, &pw]),
        "stack.sh tenant {as_name}"
    );
    let into = tenant_id(global.as_ref(), &as_name).await;
    let body = json!({"tenant": tenant, "into": into, "to_ms": moment, "replace": true});
    let via = [at, descriptor(dc.as_ref(), into).await.home];
    let t0 = Instant::now();
    for i in 0.. {
        let (st, v) = admin(via[i % 2], "/admin/v1/engine/backups:restore", &body).await;
        if st == 200 {
            assert_eq!(v["reached"], true, "{v}");
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(180) && v.to_string().contains("retry"),
            "restore into {as_name}: {st} {v}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let want = (300, (0..300).sum::<u64>());
    let copy = descriptor(dc.as_ref(), into).await;
    let pd = descriptor(dc.as_ref(), tenant_id(global.as_ref(), &parent).await).await;
    println!(
        "bp: the copy {as_name} ({into}) on {:?} (home {}), the source's parent on {:?}",
        copy.voters, copy.home, pd.voters
    );
    let t1 = Instant::now();
    for &n in &copy.voters {
        let mut last;
        loop {
            last = http(
                "POST",
                &http_addr(n),
                "/v1/databases/rc_db/sql:execute",
                Some((&format!("{as_name}.app"), &pw)),
                Some(&json!({"sql": "SELECT COUNT(*), COALESCE(SUM(id), 0) FROM t"})),
            )
            .await;
            if last.0 == 200 || t1.elapsed() > Duration::from_secs(60) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert_eq!(
            last.0, 200,
            "the restored copy {as_name} ({into}) read on gw{n} within 60 s: {}",
            last.1
        );
        let r = first_row(&last.1);
        assert_eq!((num(&r[0]), num(&r[1])), want, "gw{n}: {}", last.1);
        println!("bp: the copy read on gw{n} after {:?}", t1.elapsed());
    }
}

/// SE2425 (fail-first): a child tenant whose unit is placed on nodes
/// holding no copy of its parent's unit runs SQL at its home within 60 s.
/// On 17 Dec (6 gateways, own placement) a child on [4, 5, 6], its parent
/// on [1, 2, 3], answered 39110 at its home for 2 minutes: "catalog load
/// failed" for the parent there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 6 with placement on, own placement, a backup dir, balancer off, and a tenant"]
async fn a_child_placed_away_from_its_parent_runs_sql_within_60s() {
    let (global, dc) = stores().await;
    let parent = var("SPRIG_LIVE_TENANT");
    let pw = var("SPRIG_LIVE_PASSWORD");
    let pd = descriptor(dc.as_ref(), tenant_id(global.as_ref(), &parent).await).await;
    let mut away = None;
    for k in 0..8 {
        let name = format!("{parent}-a{}{k}", std::process::id());
        assert!(
            stack(&["tenant", &name, &pw, &parent]),
            "stack.sh tenant {name} under {parent}"
        );
        let d = descriptor(dc.as_ref(), tenant_id(global.as_ref(), &name).await).await;
        println!(
            "bp: {name}'s unit on {:?} (home {}), its parent's on {:?}",
            d.voters, d.home, pd.voters
        );
        if !pd.holds(d.home) {
            away = Some((name, d.home));
            break;
        }
    }
    let (name, home) = away.expect("a child whose home holds no copy of its parent's unit");
    let user = format!("{name}.app");
    let t0 = Instant::now();
    let steps = [
        "CREATE DATABASE IF NOT EXISTS ca_db",
        "CREATE TABLE IF NOT EXISTS ca_db.t (id BIGINT NOT NULL PRIMARY KEY)",
        "INSERT IGNORE INTO ca_db.t (id) VALUES (1), (2), (3)",
        "SELECT COUNT(*) FROM ca_db.t",
    ];
    let mut last = (0, Value::Null);
    for q in steps {
        loop {
            last = http(
                "POST",
                &http_addr(home),
                "/v1/databases/-/sql:execute",
                Some((&user, &pw)),
                Some(&json!({"sql": q})),
            )
            .await;
            if last.0 == 200 || t0.elapsed() > Duration::from_secs(60) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert_eq!(
            last.0, 200,
            "{q} at {name}'s home gw{home} within 60 s: {}",
            last.1
        );
    }
    assert_eq!(num(&first_row(&last.1)[0]), 3, "{}", last.1);
    println!(
        "bp: {name} ran SQL at its home gw{home} after {:?}",
        t0.elapsed()
    );
}
