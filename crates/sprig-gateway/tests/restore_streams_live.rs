//! A restore into another tenant never touches the source tenant's stream
//! files (SE1675), on an engine-only stack (`tools/live/stack.sh`, 1 or 3
//! gateways): a tenant with a table and a 3-partition stream is backed up
//! and restored into a new tenant (`sprigctl tenant restore --as`). The
//! source's stream files on every gateway are byte-identical before and
//! after, and so are its records and offsets. The new tenant gets the same
//! rows and the same records at the same offsets, including what was
//! written after the backup (replayed from the archive), with stream
//! partition groups (`SPRIGDB_ENGINE_STREAM_GROUPS`, auto) or without
//! (`0`): SE1675, SE1676, SE1678, SE1679.
//!
//! A second test kills (`kill -9`) gateway 1 at a different moment of each
//! of several restores of a 24,200-record stream (`SPRIG_LIVE_STACK`: the stack script), starts it
//! again and retries the restore into the same tenant: it finishes with
//! the source's rows, records (no duplicate, no gap) and consumer-group
//! offsets (SE1683, SE1684; the lead's condition 3).
//!
//! ```sh
//! SPRIG_LIVE_BACKUP_DIR=$PWD/target/live-backups tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_PORT SPRIG_LIVE_BIN SPRIG_LIVE_STATE SPRIG_LIVE_GATEWAYS=3
//! export SPRIG_LIVE_STACK=$PWD/tools/live/stack.sh
//! cargo test -p sprig-gateway --test restore_streams_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

fn var(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("live test run without {name}: see tools/live/README.md"))
}

/// Whether the stack runs stream partition groups (printed with the run)
/// (`SPRIGDB_ENGINE_STREAM_GROUPS`, auto unless `0`).
fn groups_on() -> bool {
    std::env::var("SPRIGDB_ENGINE_STREAM_GROUPS")
        .ok()
        .is_none_or(|v| v.trim() != "0")
}

fn gateways() -> u64 {
    std::env::var("SPRIG_LIVE_GATEWAYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

async fn connect_as(user: &str) -> Conn {
    let addr = var("SPRIG_LIVE_GW1_MYSQL");
    let (host, port) = addr.rsplit_once(':').unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let o = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(user))
            .pass(Some(var("SPRIG_LIVE_PASSWORD")))
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
            .prefer_socket(false);
        match Conn::new(o).await {
            Ok(c) => return c,
            Err(e) if Instant::now() > deadline => panic!("login {user}: {e}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}

/// Runs `q`, retrying a retryable answer (a leadership settling) for a
/// minute.
async fn must(c: &mut Conn, q: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match c.query_drop(q).await {
            Ok(()) => return,
            Err(e)
                if Instant::now() < deadline
                    && ["39110", "39502", "39441"]
                        .iter()
                        .any(|x| e.to_string().contains(x)) =>
            {
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            Err(e) => panic!("{q}: {e}"),
        }
    }
}

/// `POST <path>` on gateway `n`'s HTTP port (the stack's admin needs no
/// login): the status and body.
async fn admin(n: u64, path: &str, body: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let base: u64 = var("SPRIG_LIVE_PORT").parse().unwrap();
    let addr = format!("127.0.0.1:{}", base + 100 * n + 1);
    let mut s = tokio::net::TcpStream::connect(&addr).await.unwrap();
    s.write_all(
        format!(
            "POST {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut b = Vec::new();
    s.read_to_end(&mut b).await.unwrap();
    let text = String::from_utf8_lossy(&b).into_owned();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|x| x.parse().ok())
        .unwrap_or(0);
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_owned();
    (status, body)
}

fn sprigctl(args: &[&str]) -> (bool, String) {
    let out = std::process::Command::new(format!("{}/sprigctl", var("SPRIG_LIVE_BIN")))
        .args(args)
        .output()
        .expect("sprigctl runs");
    (
        out.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

fn tenant_id(name: &str) -> u64 {
    let (ok, show) = sprigctl(&[
        "--endpoint",
        &var("SPRIG_LIVE_ADMIN"),
        "-o",
        "json",
        "tenant",
        "show",
        name,
    ]);
    assert!(ok, "{show}");
    let v: serde_json::Value = serde_json::from_str(show.trim()).unwrap();
    v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .unwrap()
}

/// Every file under `dir` with its bytes (empty when `dir` is missing).
fn files_under(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        let Ok(rd) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                todo.push(p);
            } else if let Ok(b) = std::fs::read(&p) {
                out.insert(p.strip_prefix(dir).unwrap().to_path_buf(), b);
            }
        }
    }
    out
}

/// Tenant `t`'s stream files on every gateway.
fn stream_files(t: u64) -> Vec<BTreeMap<PathBuf, Vec<u8>>> {
    let state = PathBuf::from(var("SPRIG_LIVE_STATE"));
    (1..=gateways())
        .map(|n| files_under(&state.join(format!("engine-{n}/streams/t{t}"))))
        .collect()
}

/// Group `group`'s committed offsets ((topic, partition) -> next offset),
/// read over Kafka as `user` (the stack's Kafka listener runs without TLS),
/// from the group's coordinator.
async fn committed(user: &str, group: &str) -> BTreeMap<(String, i32), i64> {
    use sprig_proto_kafka::client::Client;
    use sprig_proto_kafka::messages::{
        FindCoordinatorRequest, FindCoordinatorResponse, OffsetFetchRequest, OffsetFetchResponse,
        offset_fetch_request,
    };
    let base: u64 = var("SPRIG_LIVE_PORT").parse().unwrap();
    let connect = |n: u64| async move {
        let tcp = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", base + 100 * n + 2))
            .await
            .unwrap();
        let mut c = Client::new(tcp, "restore-live");
        c.sasl_plain(user, &var("SPRIG_LIVE_PASSWORD"))
            .await
            .unwrap();
        c
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut c = connect(1).await;
        let r: FindCoordinatorResponse = c
            .call(
                4,
                &FindCoordinatorRequest {
                    key_type: 0,
                    coordinator_keys: vec![group.into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let node = u64::try_from(r.coordinators[0].node_id).unwrap_or(1).max(1);
        let mut c = connect(node).await;
        let r: OffsetFetchResponse = c
            .call(
                8,
                &OffsetFetchRequest {
                    groups: vec![offset_fetch_request::OffsetFetchRequestGroup {
                        group_id: group.into(),
                        topics: None,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        if r.groups.first().is_some_and(|g| g.error_code == 0) {
            return r.groups[0]
                .topics
                .iter()
                .flat_map(|t| {
                    t.partitions
                        .iter()
                        .map(|p| ((t.name.clone(), p.partition_index), p.committed_offset))
                })
                .collect();
        }
        assert!(
            Instant::now() < deadline,
            "group {group}: offsets unreadable: {r:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// What a tenant holds: the table's rows, and each stream partition's
/// records (offset, key, value).
async fn held(
    c: &mut Conn,
) -> (
    Vec<(i64, String)>,
    BTreeMap<u32, Vec<(i64, String, String)>>,
) {
    let rows: Vec<(i64, String)> = c
        .query("SELECT id, v FROM rsx_db.t ORDER BY id")
        .await
        .unwrap();
    let recs: Vec<(u32, i64, String, String)> = c
        .query(
            "SELECT partition_no, offset_no, CAST(key AS CHAR), CAST(value AS CHAR) \
             FROM rsx_db.ev ORDER BY partition_no, offset_no",
        )
        .await
        .unwrap();
    let mut stream: BTreeMap<u32, Vec<(i64, String, String)>> = BTreeMap::new();
    for (p, o, k, v) in recs {
        stream.entry(p).or_default().push((o, k, v));
    }
    (rows, stream)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_STATE, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN; tools/live/README.md"]
async fn a_restore_into_a_new_tenant_never_touches_the_source_streams() {
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(&name);
    println!(
        "tenant {name} ({tenant}), stream groups on: {}",
        groups_on()
    );
    let mut c = connect_as(&var("SPRIG_LIVE_USER")).await;
    let _ = c.query_drop("DROP STREAM rsx_db.ev IMMEDIATE").await;
    must(&mut c, "DROP DATABASE IF EXISTS rsx_db").await;
    must(&mut c, "CREATE DATABASE rsx_db").await;
    must(
        &mut c,
        "CREATE TABLE rsx_db.t (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(40) NOT NULL)",
    )
    .await;
    for b in 0..5 {
        let vals: Vec<String> = (b * 100..(b + 1) * 100)
            .map(|i| format!("({i}, 'v{i}')"))
            .collect();
        must(
            &mut c,
            &format!("INSERT INTO rsx_db.t (id, v) VALUES {}", vals.join(",")),
        )
        .await;
    }
    must(&mut c, "CREATE STREAM rsx_db.ev PARTITIONS 3").await;
    for i in 0..300 {
        must(
            &mut c,
            &format!(
                "INSERT INTO rsx_db.ev (key, value) VALUES ('k{}', 'r{i}')",
                i % 17
            ),
        )
        .await;
    }
    let source = held(&mut c).await;
    assert_eq!(source.0.len(), 500);
    assert_eq!(source.1.values().map(Vec::len).sum::<usize>(), 300);
    // Backed up, and the archive up to date.
    let (st, b) = admin(
        1,
        "/admin/v1/engine/backups:take",
        &format!("{{\"tenant\":{tenant}}}"),
    )
    .await;
    println!("backup: {st} {b}");
    assert_eq!(st, 200, "{b}");
    // Records and rows after the backup reach the restore through the
    // archive (SE1679).
    for i in 300..350 {
        must(
            &mut c,
            &format!(
                "INSERT INTO rsx_db.ev (key, value) VALUES ('k{}', 'r{i}')",
                i % 17
            ),
        )
        .await;
    }
    must(&mut c, "INSERT INTO rsx_db.t (id, v) VALUES (500, 'v500')").await;
    let source = held(&mut c).await;
    // A consumer group that read part of each partition (SE1678: its
    // offsets are restored after the records they point into).
    for p in 0..3u32 {
        let hw = source
            .1
            .get(&p)
            .and_then(|r| r.last())
            .map_or(0, |r| r.0 + 1);
        must(
            &mut c,
            &format!(
                "CALL sprig.commit_offset('rsxg', 'rsx_db.ev', {p}, {})",
                hw.saturating_sub(5).max(0)
            ),
        )
        .await;
    }
    let group = committed(&var("SPRIG_LIVE_USER"), "rsxg").await;
    println!("group rsxg: {group:?}");
    assert_eq!(group.len(), 3, "{group:?}");
    for n in 1..=gateways() {
        let _ = admin(n, "/admin/v1/engine/backups:archive", "{}").await;
    }
    let files_before = stream_files(tenant);
    assert!(
        files_before.iter().any(|f| !f.is_empty()),
        "no stream files of tenant {tenant} under $SPRIG_LIVE_STATE/engine-N/streams"
    );
    let as_name = format!("{name}rs{}", std::process::id() % 10_000);
    let (ok, out) = sprigctl(&[
        "--endpoint",
        &format!(
            "http://127.0.0.1:{}",
            var("SPRIG_LIVE_PORT").parse::<u64>().unwrap() + 101
        ),
        "tenant",
        "restore",
        &name,
        "--to",
        "now",
        "--as",
        &as_name,
    ]);
    println!("restore into {as_name}: ok {ok}\n{out}");
    // The source is as it was, file for file and record for record.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let files_after = stream_files(tenant);
    for (n, (a, b)) in files_before.iter().zip(&files_after).enumerate() {
        assert_eq!(
            a.keys().collect::<Vec<_>>(),
            b.keys().collect::<Vec<_>>(),
            "gw{}: the source's stream files changed",
            n + 1
        );
        for (p, bytes) in a {
            assert!(b[p] == *bytes, "gw{}: {} changed", n + 1, p.display());
        }
    }
    assert_eq!(
        held(&mut c).await,
        source,
        "the source's rows or records changed"
    );
    // Every unit is backed up and restored (SE1676, SE1678): the new tenant
    // holds the same rows and the same records at the same offsets.
    assert!(ok, "the restore failed: {out}");
    let mut r = connect_as(&format!("{as_name}.app")).await;
    let got = held(&mut r).await;
    assert_eq!(got.0, source.0, "the restored tenant's rows");
    assert_eq!(got.1, source.1, "the restored tenant's records");
    // The consumer group resumes where it was: the same committed offsets,
    // at records equal to the source's.
    assert_eq!(
        committed(&format!("{as_name}.app"), "rsxg").await,
        group,
        "the restored tenant's consumer group"
    );
}

/// `stack.sh <cmd> gw<n>` (start, kill).
fn stack(cmd: &str, n: u64) {
    let script = var("SPRIG_LIVE_STACK");
    let ok = std::process::Command::new(&script)
        .args([cmd, &format!("gw{n}")])
        .status()
        .unwrap()
        .success();
    assert!(ok, "{script} {cmd} gw{n}");
}

/// Whether gateway `n`'s HTTP port answers.
async fn answers(n: u64) -> bool {
    let base: u64 = var("SPRIG_LIVE_PORT").parse().unwrap();
    tokio::net::TcpStream::connect(format!("127.0.0.1:{}", base + 100 * n + 1))
        .await
        .is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_STATE, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_LIVE_STACK; tools/live/README.md"]
async fn a_restore_killed_part_way_finishes_on_retry_without_duplicates() {
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(&name);
    println!(
        "tenant {name} ({tenant}), stream groups on: {}, {} gateway(s)",
        groups_on(),
        gateways()
    );
    let mut c = connect_as(&var("SPRIG_LIVE_USER")).await;
    let _ = c.query_drop("DROP STREAM rsx_db.ev IMMEDIATE").await;
    must(&mut c, "DROP DATABASE IF EXISTS rsx_db").await;
    must(&mut c, "CREATE DATABASE rsx_db").await;
    must(
        &mut c,
        "CREATE TABLE rsx_db.t (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(40) NOT NULL)",
    )
    .await;
    let vals: Vec<String> = (0..300).map(|i| format!("({i}, 'v{i}')")).collect();
    must(
        &mut c,
        &format!("INSERT INTO rsx_db.t (id, v) VALUES {}", vals.join(",")),
    )
    .await;
    // A stream large enough that its carry takes a while.
    must(&mut c, "CREATE STREAM rsx_db.ev PARTITIONS 3").await;
    let pad = "x".repeat(400);
    let write = |from: u32, to: u32| {
        (from..to)
            .map(|i| format!("('k{}', 'r{i}{pad}')", i % 17))
            .collect::<Vec<_>>()
    };
    for b in 0..120u32 {
        let rows = write(b * 200, (b + 1) * 200);
        must(
            &mut c,
            &format!(
                "INSERT INTO rsx_db.ev (key, value) VALUES {}",
                rows.join(",")
            ),
        )
        .await;
    }
    let (st, b) = admin(
        1,
        "/admin/v1/engine/backups:take",
        &format!("{{\"tenant\":{tenant}}}"),
    )
    .await;
    assert_eq!(st, 200, "{b}");
    let rows = write(24_000, 24_200);
    must(
        &mut c,
        &format!(
            "INSERT INTO rsx_db.ev (key, value) VALUES {}",
            rows.join(",")
        ),
    )
    .await;
    for p in 0..3u32 {
        must(
            &mut c,
            &format!(
                "CALL sprig.commit_offset('rsxk', 'rsx_db.ev', {p}, {})",
                100 + p
            ),
        )
        .await;
    }
    let source = held(&mut c).await;
    assert_eq!(source.1.values().map(Vec::len).sum::<usize>(), 24_200);
    let group = committed(&var("SPRIG_LIVE_USER"), "rsxk").await;
    assert_eq!(group.len(), 3, "{group:?}");
    for n in 1..=gateways() {
        let _ = admin(n, "/admin/v1/engine/backups:archive", "{}").await;
    }
    drop(c);
    let (mut finished, mut retried) = (0, 0);
    let backups = || async {
        if answers(1).await {
            admin(
                1,
                "/admin/v1/engine/backups:list",
                &format!("{{\"tenant\":{tenant}}}"),
            )
            .await
        } else {
            (0, "gw1 down".to_owned())
        }
    };
    for (round, kill_ms) in [50u64, 150, 300, 600, 1_200].into_iter().enumerate() {
        // The target tenant and its login first: the kill lands inside the
        // restore, not before its tenant exists.
        let as_name = format!("{name}rk{}x{round}", std::process::id() % 10_000);
        let made = std::process::Command::new(var("SPRIG_LIVE_STACK"))
            .args(["tenant", &as_name])
            .status()
            .unwrap()
            .success();
        assert!(made, "stack.sh tenant {as_name}");
        let into = tenant_id(&as_name);
        let body = format!("{{\"tenant\":{tenant},\"into\":{into},\"replace\":true}}");
        let b = body.clone();
        let run = tokio::spawn(async move {
            tokio::time::timeout(
                Duration::from_secs(120),
                admin(1, "/admin/v1/engine/backups:restore", &b),
            )
            .await
            .unwrap_or((0, "timed out".to_owned()))
        });
        tokio::time::sleep(Duration::from_millis(kill_ms)).await;
        stack("kill", 1);
        let (st, out) = run
            .await
            .unwrap_or((0, "the request task failed".to_owned()));
        stack("start", 1);
        let deadline = Instant::now() + Duration::from_secs(90);
        while !answers(1).await {
            assert!(Instant::now() < deadline, "gw1 didn't come back");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        if st == 200 {
            finished += 1;
        } else {
            // The retry, into the same tenant (replace: it holds the logs
            // of the part-way restore), until it isn't refused as
            // retryable (leaderships settling after the restart).
            let deadline = Instant::now() + Duration::from_secs(120);
            loop {
                let (st, b) = if answers(1).await {
                    admin(1, "/admin/v1/engine/backups:restore", &body).await
                } else {
                    (0, String::new())
                };
                if st == 200 {
                    break;
                }
                if Instant::now() >= deadline || (st != 0 && !b.contains("\"retryable\":true")) {
                    let (ls, lb) = backups().await;
                    panic!(
                        "round {round}: the retry failed: {st} {b}\n(the killed restore: {out}; \
                         backups now: {ls} {})",
                        lb.chars().take(600).collect::<String>()
                    );
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            retried += 1;
        }
        println!(
            "round {round} (kill at {kill_ms} ms): {}",
            if st == 200 {
                "finished before the kill".to_owned()
            } else {
                format!(
                    "killed ({st} {}), retried",
                    out.chars().take(160).collect::<String>()
                )
            }
        );
        let mut r = connect_as(&format!("{as_name}.app")).await;
        let got = held(&mut r).await;
        assert_eq!(got.0, source.0, "round {round}: the restored rows");
        assert_eq!(got.1, source.1, "round {round}: the restored records");
        assert_eq!(
            committed(&format!("{as_name}.app"), "rsxk").await,
            group,
            "round {round}: the restored consumer group"
        );
    }
    println!("kill rounds: {finished} finished before the kill, {retried} killed and retried");
    assert!(retried > 0, "no kill landed inside a restore");
}
