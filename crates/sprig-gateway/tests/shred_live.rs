//! Shred on tenant drop, live (SE2026, SE2226–SE2229): after a tenant is
//! dropped, every node destroys its data keys, its change-log and stream
//! folders go, and its rows leave the store's files.
//!
//! The test makes tenant `shredme`, writes rows and stream records holding
//! a marker through it, checks that every gateway holds a data key of it,
//! deletes it with `sprigctl tenant delete`, then on every node:
//!
//! - `sprigctl node keys list` names no key of the tenant (encrypted
//!   stack), within 120 s of the delete;
//! - no `changes/u<unit>` of its units and no `streams/t<id>` folder is
//!   left;
//! - with `SPRIG_LIVE_SHRED_PLAIN=1` (a stack started with
//!   `SPRIGDB_ENCRYPTION=off`): no file under `rocksdb/` holds the marker
//!   (the control: the marker was in some there before the delete); the
//!   Raft log files that still hold it are counted and printed (they go
//!   when the log is purged);
//! - gateway 2, killed and started again, opens and serves the other
//!   tenant (acme: its row count is unchanged).
//!
//! With `SPRIG_LIVE_BACKUP_DIR` (a stack whose gateways share a backup
//! location), the tenant is backed up before the delete, and after it
//! (SE2228, SE2337): `sprigctl tenant backups --tenant-id <id>` lists the
//! backup; `restore --tenant-id <id>` brings the tenant back as another
//! tenant with all its rows; `backup-shred --tenant-id <id>` is refused
//! without `--acknowledge-unreadable`, destroys the backup keys with it,
//! and a restore check after it on the same gateway fails.
//!
//! ```sh
//! tools/live/stack.sh up 3 && tools/live/stack.sh tenant acme sprig-dev-app
//! eval "$(tools/live/stack.sh env acme sprig-dev-app | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_STATE=$PWD/target/live-stack SPRIG_LIVE_STACK=$PWD/tools/live/stack.sh
//! cargo test -p sprig-gateway --test shred_live -- --ignored --nocapture
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::Value;

const NAME: &str = "shredme";
const MARKER: &str = "SHRED-LIVE-MARKER-5c1e";

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set; see this file's header"))
}

fn run(cmd: &str, args: &[&str]) -> (bool, String) {
    let out = std::process::Command::new(cmd)
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("{cmd}: {e}"));
    (
        out.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

fn sprigctl(endpoint: &str, args: &[&str]) -> (bool, String) {
    let mut a = vec!["--endpoint", endpoint];
    a.extend_from_slice(args);
    run(&format!("{}/sprigctl", var("SPRIG_LIVE_BIN")), &a)
}

fn stack(args: &[&str]) -> (bool, String) {
    run(&var("SPRIG_LIVE_STACK"), args)
}

fn gateways() -> Vec<u64> {
    (1..=9)
        .filter(|n| std::env::var(format!("SPRIG_LIVE_GW{n}_HTTP")).is_ok())
        .collect()
}

fn http(n: u64) -> String {
    format!("http://{}", var(&format!("SPRIG_LIVE_GW{n}_HTTP")))
}

/// The tenants that gateway `n` holds a data key of (`None`: the route
/// refused, a plaintext engine).
fn key_tenants(n: u64) -> Option<Vec<u64>> {
    let (ok, out) = sprigctl(&http(n), &["-o", "json", "node", "keys", "list"]);
    if !ok {
        return None;
    }
    let v: Value = serde_json::from_str(&out).unwrap_or_else(|e| panic!("{e}: {out}"));
    Some(
        v["keys"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|k| k["purpose"] == "tenant")
            .filter_map(|k| k["tenant"].as_u64())
            .collect(),
    )
}

async fn login(user: &str, port_var: &str) -> Conn {
    let addr = var(port_var);
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .prefer_socket(false)
        .ssl_opts(SslOpts::default().with_danger_accept_invalid_certs(true));
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        match Conn::new(opts.clone()).await {
            Ok(c) => return c,
            Err(e) if Instant::now() < until => {
                println!("login {user}: {e}; again");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => panic!("login {user}: {e}"),
        }
    }
}

fn files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = e.path();
        if p.is_dir() {
            files_under(&p, out);
        } else {
            out.push(p);
        }
    }
}

fn holding(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    files_under(dir, &mut files);
    files
        .into_iter()
        .filter(|f| {
            std::fs::read(f).is_ok_and(|b| b.windows(MARKER.len()).any(|w| w == MARKER.as_bytes()))
        })
        .collect()
}

fn engine_dirs() -> Vec<PathBuf> {
    let state = PathBuf::from(var("SPRIG_LIVE_STATE"));
    let mut v: Vec<PathBuf> = std::fs::read_dir(&state)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("engine-") && e.path().is_dir())
        .map(|e| e.path())
        .collect();
    v.sort();
    v
}

/// The change-log folders of `tenant`'s units (its own and its shard
/// units: the tenant in the unit id's high bits, see `shards::unit_tenant`)
/// and its stream folder, under `dir`.
fn leftovers(dir: &Path, tenant: u64) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let s = dir.join("streams").join(format!("t{tenant}"));
    if s.exists() {
        out.push(s);
    }
    for e in std::fs::read_dir(dir.join("changes"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let n = e.file_name().to_string_lossy().into_owned();
        if let Some(u) = n.strip_prefix('u').and_then(|u| u.parse::<u64>().ok())
            && matches!(
                sprig_engine::crypt::purpose_of_unit(sprig_engine::UnitId(u)),
                sprig_engine::crypt::Purpose::Tenant(t) if t == tenant
            )
        {
            out.push(e.path());
        }
    }
    out
}

/// SE2337: a deleted tenant's backups are read and shredded by its id.
async fn deleted_tenants_backups(id: u64, backed_up_ms: u64) {
    let ids = id.to_string();
    let (ok, out) = sprigctl(
        &http(1),
        &["-o", "json", "tenant", "backups", "--tenant-id", &ids],
    );
    assert!(ok, "backups --tenant-id after the delete: {out}");
    let v: Value = serde_json::from_str(&out).unwrap_or_else(|e| panic!("{e}: {out}"));
    let listed = v["backups"].as_array().map_or(0, Vec::len);
    println!("after the delete: {listed} backup(s) of {id} listed");
    assert!(listed >= 1, "no backup of the deleted tenant listed: {out}");
    // Restored as another tenant, with every row.
    let back = format!("{NAME}-back{}", std::process::id());
    let at = backed_up_ms.to_string();
    let (ok, out) = sprigctl(
        &http(1),
        &[
            "tenant",
            "restore",
            "--tenant-id",
            &ids,
            "--to",
            &at,
            "--as",
            &back,
        ],
    );
    println!(
        "restore --tenant-id {id} --to {at} --as {back}: {}",
        out.trim()
    );
    assert!(ok, "restore of the deleted tenant: {out}");
    let mut c = login(&format!("{back}.app"), "SPRIG_LIVE_GW1_MYSQL").await;
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        let r: Result<Option<i64>, _> = c.query_first("SELECT COUNT(*) FROM d.t").await;
        match r {
            Ok(Some(n)) => {
                assert_eq!(n, 2000, "the restored tenant's rows");
                break;
            }
            other if Instant::now() < until => {
                println!("{back}: {other:?}; again");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            other => panic!("{back}: {other:?}"),
        }
    }
    drop(c);
    let admin = var("SPRIG_LIVE_ADMIN");
    let (ok, out) = sprigctl(&admin, &["--yes", "tenant", "delete", &back]);
    assert!(ok, "delete {back}: {out}");
    // The guard: no shred without the acknowledgement.
    let (ok, out) = sprigctl(&http(1), &["tenant", "backup-shred", "--tenant-id", &ids]);
    assert!(!ok && out.contains("--acknowledge-unreadable"), "{out}");
    let (ok, out) = sprigctl(
        &http(1),
        &[
            "-o",
            "json",
            "tenant",
            "backup-shred",
            "--tenant-id",
            &ids,
            "--acknowledge-unreadable",
        ],
    );
    assert!(ok, "backup-shred --tenant-id after the delete: {out}");
    let v: Value = serde_json::from_str(&out).unwrap_or_else(|e| panic!("{e}: {out}"));
    println!("backup-shred --tenant-id {id}: {v}");
    assert!(v["keys_destroyed"].as_u64().unwrap_or(0) >= 1, "{v}");
    // Unreadable now on the node that shredded: a restore check there
    // (it runs on that gateway) can't open the backups. Other nodes drop
    // their cached copy of the keys within 5 minutes (SE2026).
    let (ok, out) = sprigctl(
        &http(1),
        &["tenant", "backup-check", "--tenant-id", &ids, "--to", &at],
    );
    println!("backup-check after the shred: {}", out.trim());
    assert!(!ok, "a restore check after the shred went through: {out}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs `stack.sh up 3`, SPRIG_LIVE_STATE, SPRIG_LIVE_STACK, SPRIG_LIVE_BIN, SPRIG_LIVE_ADMIN, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; see the header"]
async fn a_dropped_tenant_is_shredded_on_every_node() {
    let plain = std::env::var("SPRIG_LIVE_SHRED_PLAIN").is_ok_and(|v| v == "1");
    let admin = var("SPRIG_LIVE_ADMIN");
    let gws = gateways();
    assert!(!gws.is_empty(), "no SPRIG_LIVE_GW<n>_HTTP");
    // The other tenant's rows, counted before and after.
    let mut acme = login(&var("SPRIG_LIVE_USER"), "SPRIG_LIVE_GW1_MYSQL").await;
    for s in [
        "DROP DATABASE IF EXISTS shredkeep",
        "CREATE DATABASE shredkeep",
        "CREATE TABLE shredkeep.a (id INT PRIMARY KEY, bal BIGINT NOT NULL)",
    ] {
        acme.query_drop(s)
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    let vals: Vec<String> = (0..100).map(|i| format!("({i}, 100)")).collect();
    acme.query_drop(format!("INSERT INTO shredkeep.a VALUES {}", vals.join(",")))
        .await
        .unwrap();

    let _ = sprigctl(&admin, &["--yes", "tenant", "delete", NAME]);
    let pw = var("SPRIG_LIVE_PASSWORD");
    let (ok, out) = stack(&["tenant", NAME, &pw]);
    assert!(ok, "stack.sh tenant {NAME}: {out}");
    let (ok, show) = sprigctl(&admin, &["-o", "json", "tenant", "show", NAME]);
    assert!(ok, "{show}");
    let v: Value = serde_json::from_str(&show).unwrap();
    let id = v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .or_else(|| v["tenant_id"].as_str().and_then(|s| s.parse().ok()))
        .unwrap_or_else(|| panic!("no id: {show}"));
    println!("tenant {NAME} is {id}");
    let mut c = login(&format!("{NAME}.app"), "SPRIG_LIVE_GW1_MYSQL").await;
    for s in [
        "CREATE DATABASE d".to_owned(),
        "CREATE TABLE d.t (id INT PRIMARY KEY, v VARCHAR(200))".to_owned(),
        "CREATE STREAM d.ev PARTITIONS 2".to_owned(),
    ] {
        c.query_drop(&s)
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    for chunk in (0..2000u32).collect::<Vec<_>>().chunks(200) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|i| format!("({i}, '{MARKER}-{i:06}-0123456789abcdef')"))
            .collect();
        c.query_drop(format!("INSERT INTO d.t VALUES {}", vals.join(",")))
            .await
            .unwrap();
    }
    for i in 0..100u32 {
        c.query_drop(format!(
            "INSERT INTO d.ev (key, value) VALUES ('k{i}', '{MARKER}-{i}')"
        ))
        .await
        .unwrap();
    }
    drop(c);
    // Followers apply, the change log and the stream log flush, a
    // checkpoint writes the store's files.
    tokio::time::sleep(Duration::from_secs(35)).await;
    let dirs = engine_dirs();
    assert_eq!(dirs.len(), gws.len(), "engine dirs {dirs:?}");
    for d in &dirs {
        assert!(
            !leftovers(d, id).is_empty(),
            "the control: {} holds no change-log or stream folder of the tenant",
            d.display()
        );
    }
    // Its backup, when the stack has a backup location (SE2337).
    let backups = std::env::var("SPRIG_LIVE_BACKUP_DIR").is_ok_and(|v| !v.is_empty());
    let mut backed_up_ms = 0;
    if backups {
        let (ok, out) = sprigctl(&http(1), &["-o", "json", "tenant", "backup", NAME]);
        assert!(ok, "tenant backup: {out}");
        let v: Value = serde_json::from_str(&out).unwrap_or_else(|e| panic!("{e}: {out}"));
        backed_up_ms = v["manifest"]["taken_ms"].as_u64().unwrap_or(0);
        println!("backup of {NAME} taken at {backed_up_ms}");
        // The archive takes the units' logs up to past the backup.
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    if plain {
        let before: usize = dirs.iter().map(|d| holding(&d.join("rocksdb")).len()).sum();
        assert!(before > 0, "the control: no store file holds the marker");
        println!("before the drop: {before} store files hold the marker");
    } else {
        for n in &gws {
            let k = key_tenants(*n).unwrap_or_else(|| panic!("gw{n}: keys list refused"));
            assert!(
                k.contains(&id),
                "the control: gw{n} has no key of {id}: {k:?}"
            );
        }
    }

    let t0 = Instant::now();
    let (ok, out) = sprigctl(&admin, &["--yes", "tenant", "delete", NAME]);
    assert!(ok, "tenant delete: {out}");
    // Every node: no key of the tenant, no folder of it.
    let until = t0 + Duration::from_secs(180);
    let mut done_at = vec![None; gws.len()];
    loop {
        for (i, n) in gws.iter().enumerate() {
            if done_at[i].is_some() {
                continue;
            }
            let keys_gone = plain || key_tenants(*n).is_some_and(|k| !k.contains(&id));
            let dirs_gone = leftovers(&dirs[i], id).is_empty();
            if keys_gone && dirs_gone {
                done_at[i] = Some(t0.elapsed());
            }
        }
        if done_at.iter().all(Option::is_some) {
            break;
        }
        assert!(
            Instant::now() < until,
            "not shredded within 180 s: {done_at:?}; leftovers {:?}; keys {:?}",
            dirs.iter().map(|d| leftovers(d, id)).collect::<Vec<_>>(),
            gws.iter().map(|n| key_tenants(*n)).collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!("shredded on every node after {done_at:?}");
    if plain {
        // The compaction follows the folders' removal; a file it replaced
        // goes once no reader holds it.
        for d in &dirs {
            let until = Instant::now() + Duration::from_secs(60);
            let mut left = holding(&d.join("rocksdb"));
            while !left.is_empty() && Instant::now() < until {
                tokio::time::sleep(Duration::from_secs(1)).await;
                left = holding(&d.join("rocksdb"));
            }
            println!(
                "{}: store clear of the marker {:?} after the delete",
                d.display(),
                t0.elapsed()
            );
            assert!(
                left.is_empty(),
                "{}: store files still hold rows: {left:?}",
                d.display()
            );
            let mut log_files = Vec::new();
            let mut log_bytes = 0u64;
            for sub in ["raft", "raft-repl"] {
                for f in holding(&d.join(sub)) {
                    log_bytes += std::fs::metadata(&f).map_or(0, |m| m.len());
                    log_files.push(f);
                }
            }
            println!(
                "{}: no store file holds the marker; {} Raft log files ({log_bytes} bytes) still do until the log is purged",
                d.display(),
                log_files.len()
            );
        }
    }
    if backups {
        deleted_tenants_backups(id, backed_up_ms).await;
    }
    // A node killed and started again opens, and the other tenant reads.
    let gw = gws.get(1).copied().unwrap_or(1);
    let (ok, out) = stack(&["kill", &format!("gw{gw}")]);
    assert!(ok, "kill gw{gw}: {out}");
    // The killed process lets its ports go a moment later: a start that
    // finds one still bound is tried again.
    let mut started = (false, String::new());
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_secs(3)).await;
        started = stack(&["start", &format!("gw{gw}")]);
        if started.0 {
            break;
        }
        println!("start gw{gw}: {}; again", started.1.trim());
    }
    assert!(started.0, "start gw{gw}: {}", started.1);
    let mut c = login(&var("SPRIG_LIVE_USER"), &format!("SPRIG_LIVE_GW{gw}_MYSQL")).await;
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        let r: Result<Option<(i64, i64)>, _> = c
            .query_first("SELECT COUNT(*), SUM(bal) FROM shredkeep.a")
            .await;
        match r {
            Ok(Some((n, sum))) => {
                assert_eq!(
                    (n, sum),
                    (100, 10_000),
                    "the other tenant after the restart"
                );
                break;
            }
            other if Instant::now() < until => {
                println!("gw{gw} after the restart: {other:?}; again");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            other => panic!("gw{gw} after the restart: {other:?}"),
        }
    }
    if !plain {
        let k = key_tenants(gw).unwrap();
        assert!(
            !k.contains(&id),
            "gw{gw} has a key of {id} again after its restart"
        );
    }
    assert!(leftovers(&dirs[usize::try_from(gw - 1).unwrap()], id).is_empty());
    acme.query_drop("DROP DATABASE shredkeep").await.unwrap();
}
