//! A restore killed part-way leaves its tenant refusing every protocol
//! with 39561 (`ER_SPRIG_RESTORE_UNFINISHED`), across a restart, until a
//! retry finishes (the data complete) or an operator cancels (the tenant
//! empty and usable): SE1960–SE1969, on an engine-only stack
//! (`tools/live/stack.sh`, 1 or 3 gateways).
//!
//! Each round creates a target tenant (with its login `app`), starts a
//! restore of the source into it through gateway 1's Admin API, and kills
//! (`kill -9`) gateway 1 a little later. When the kill landed inside the
//! restore, the tenant is checked over MySQL, MariaDB, MongoDB, Redis,
//! Bolt, Kafka, HTTP and the native port (each must answer 39561 or its
//! message), `restore-status` and the Admin API must show it, gateway 1 is
//! killed and started again and the tenant must still be refused; then
//! the first such round retries (`sprigctl tenant restore --retry`: every
//! row back) and the next cancels (`sprigctl tenant restore-cancel
//! --empty`: no rows, its own `app` login works, a new table takes writes).
//!
//! ```sh
//! SPRIG_LIVE_BACKUP_DIR=$PWD/target/live-backups tools/live/stack.sh up 1
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_PORT SPRIG_LIVE_BIN SPRIG_LIVE_STATE SPRIG_LIVE_GATEWAYS=1
//! export SPRIG_LIVE_STACK=$PWD/tools/live/stack.sh
//! cargo test -p sprig-gateway --test restore_unfinished_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::many_single_char_names,
    missing_docs
)]

use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::BytesMut;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use sprig_proto_mongo::scram::ScramClient;
use sprig_proto_native::frame::{Frame, FrameCodec, Kind, PREFACE};
use sprig_proto_native::messages::{AuthChallenge, AuthResponse, AuthStart, Error, Hello};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const ROWS: u32 = 60_000;

fn var(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("live test run without {name}: see tools/live/README.md"))
}

fn gateways() -> u64 {
    std::env::var("SPRIG_LIVE_GATEWAYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

fn base() -> u64 {
    var("SPRIG_LIVE_PORT").parse().unwrap()
}

/// Gateway `n`'s address for listener offset `off` (`stack.sh port`).
fn addr(n: u64, off: u64) -> String {
    format!("127.0.0.1:{}", base() + 100 * n + off)
}

/// Whether `text` is the unfinished-restore refusal.
fn is_refusal(text: &str) -> bool {
    let t = text.to_ascii_lowercase();
    t.contains("39561") || t.contains("restore unfinished") || t.contains("restore_unfinished")
}

async fn mysql(n: u64, off: u64, user: &str) -> Result<Conn, String> {
    let a = addr(n, off);
    let (host, port) = a.rsplit_once(':').unwrap();
    let o = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(user))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    tokio::time::timeout(Duration::from_secs(30), Conn::new(o))
        .await
        .map_err(|_| "timeout".to_owned())?
        .map_err(|e| e.to_string())
}

/// A MySQL login that must succeed (retried while the node settles).
async fn connect(user: &str) -> Conn {
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        match mysql(1, 6, user).await {
            Ok(c) => return c,
            Err(e) if Instant::now() > deadline => panic!("login {user}: {e}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}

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

/// `method path` on gateway `n`'s HTTP port with optional Basic
/// credentials: the status and body.
async fn http(n: u64, method: &str, path: &str, auth: Option<&str>, body: &str) -> (u16, String) {
    let a = addr(n, 1);
    let Ok(mut s) = TcpStream::connect(&a).await else {
        return (0, "down".into());
    };
    let auth = auth.map_or_else(String::new, |u| {
        format!(
            "Authorization: Basic {}\r\n",
            base64::engine::general_purpose::STANDARD
                .encode(format!("{u}:{}", var("SPRIG_LIVE_PASSWORD")))
        )
    });
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {a}\r\nContent-Type: application/json\r\n{auth}\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    if s.write_all(req.as_bytes()).await.is_err() {
        return (0, "write failed".into());
    }
    let mut b = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(150), s.read_to_end(&mut b)).await;
    let text = String::from_utf8_lossy(&b).into_owned();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|x| x.parse().ok())
        .unwrap_or(0);
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_owned();
    (status, body)
}

async fn admin(path: &str, body: &str) -> (u16, String) {
    http(1, "POST", path, None, body).await
}

fn sprigctl(args: &[&str]) -> (bool, String) {
    sprigctl_at(&var("SPRIG_LIVE_ADMIN"), args)
}

/// `sprigctl` against gateway 1's own HTTP endpoint: the backup commands
/// are its node-local routes (it passes tenant lookups to the controller).
fn sprigctl_gw(args: &[&str]) -> (bool, String) {
    sprigctl_at(&format!("http://{}", addr(1, 1)), args)
}

fn sprigctl_at(endpoint: &str, args: &[&str]) -> (bool, String) {
    let out = std::process::Command::new(format!("{}/sprigctl", var("SPRIG_LIVE_BIN")))
        .arg("--endpoint")
        .arg(endpoint)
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
    let (ok, show) = sprigctl(&["-o", "json", "tenant", "show", name]);
    assert!(ok, "{show}");
    let v: serde_json::Value = serde_json::from_str(show.trim()).unwrap();
    v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .unwrap()
}

fn stack(args: &[&str]) {
    let script = var("SPRIG_LIVE_STACK");
    let ok = std::process::Command::new(&script)
        .args(args)
        .status()
        .unwrap()
        .success();
    assert!(ok, "{script} {args:?}");
}

async fn answers(n: u64) -> bool {
    TcpStream::connect(addr(n, 1)).await.is_ok()
}

/// Kills gateway 1 and starts it again.
async fn restart_gw1() {
    stack(&["kill", "gw1"]);
    stack(&["start", "gw1"]);
    let deadline = Instant::now() + Duration::from_secs(90);
    while !answers(1).await {
        assert!(Instant::now() < deadline, "gw1 didn't come back");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// `:status` of tenant `into`: whether a mark holds it.
async fn marked(into: u64) -> bool {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (st, b) = admin(
            "/admin/v1/engine/backups:status",
            &format!("{{\"tenant\":{into}}}"),
        )
        .await;
        if st == 200 {
            let v: serde_json::Value = serde_json::from_str(&b).unwrap();
            return !v["unfinished"].is_null();
        }
        assert!(Instant::now() < deadline, ":status: {st} {b}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn mongo_login(n: u64, user: &str) -> Result<(), String> {
    let uri = format!(
        "mongodb://{user}:{}@{}/?authSource=admin&directConnection=true&serverSelectionTimeoutMS=10000",
        var("SPRIG_LIVE_PASSWORD"),
        addr(n, 4)
    );
    let c = mongodb::Client::with_uri_str(&uri)
        .await
        .map_err(|e| e.to_string())?;
    c.database("rux_db")
        .run_command(mongodb::bson::doc! {"ping": 1})
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

async fn redis_login(n: u64, user: &str) -> Result<(), String> {
    let c = redis::Client::open(format!("redis://{}/", addr(n, 9))).map_err(|e| e.to_string())?;
    let mut r = c
        .get_multiplexed_async_connection()
        .await
        .map_err(|e| e.to_string())?;
    redis::cmd("AUTH")
        .arg(user)
        .arg(var("SPRIG_LIVE_PASSWORD"))
        .query_async::<redis::Value>(&mut r)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

async fn bolt_login(n: u64, user: &str) -> Result<(), String> {
    let s = TcpStream::connect(addr(n, 0))
        .await
        .map_err(|e| e.to_string())?;
    let mut c = sprig_proto_bolt::client::BoltClient::handshake(s, None)
        .await
        .map_err(|e| format!("{e:?}"))?;
    tokio::time::timeout(
        Duration::from_secs(20),
        c.login(user, &var("SPRIG_LIVE_PASSWORD")),
    )
    .await
    .map_err(|_| "timeout".to_owned())?
    .map_err(|e| format!("{e:?}"))
}

async fn kafka_login(n: u64, user: &str) -> Result<(), String> {
    let tcp = TcpStream::connect(addr(n, 2))
        .await
        .map_err(|e| e.to_string())?;
    let mut c = sprig_proto_kafka::client::Client::new(tcp, "restore-unfinished-live");
    tokio::time::timeout(
        Duration::from_secs(20),
        c.sasl_plain(user, &var("SPRIG_LIVE_PASSWORD")),
    )
    .await
    .map_err(|_| "timeout".to_owned())?
    .map_err(|e| format!("{e:?}"))
}

/// A native-port login (Hello, SCRAM-SHA-256): `Ok` on `AuthOk`, the error
/// frame's text otherwise.
async fn native_login(n: u64, user: &str) -> Result<(), String> {
    async fn frame(s: &mut TcpStream, buf: &mut BytesMut, codec: &mut FrameCodec) -> Frame {
        loop {
            if let Some(f) = codec.decode(buf).unwrap() {
                return f;
            }
            let n = tokio::time::timeout(Duration::from_secs(30), s.read_buf(buf))
                .await
                .expect("a frame within 30 s")
                .unwrap();
            assert!(n > 0, "the server closed the connection");
        }
    }
    async fn send(s: &mut TcpStream, codec: &mut FrameCodec, f: &Frame) {
        let mut b = BytesMut::new();
        codec.encode(f, &mut b).unwrap();
        s.write_all(&b).await.unwrap();
    }
    let describe = |f: &Frame| {
        if f.kind == Kind::Error
            && let Ok(e) = f.decode::<Error>()
        {
            return format!("error {} {}: {}", e.code, e.name, e.message);
        }
        format!("{:?}", f.kind)
    };
    let mut s = TcpStream::connect(addr(n, 10))
        .await
        .map_err(|e| e.to_string())?;
    let (mut buf, mut codec) = (BytesMut::new(), FrameCodec::default());
    s.write_all(&PREFACE).await.unwrap();
    let hello = Hello {
        min_version: 1,
        max_version: 1,
        driver_name: "restore_unfinished_live".into(),
        ..Hello::default()
    };
    send(
        &mut s,
        &mut codec,
        &Frame::message(Kind::Hello, 0, 1, &hello),
    )
    .await;
    let w = frame(&mut s, &mut buf, &mut codec).await;
    if w.kind != Kind::Welcome {
        return Err(describe(&w));
    }
    let pw = var("SPRIG_LIVE_PASSWORD");
    let mut scram = ScramClient::new(user, pw.as_bytes(), "restunfnonce0123456789");
    let start = AuthStart {
        mechanism: "SCRAM-SHA-256".into(),
        login: user.into(),
        payload: scram.first(),
    };
    send(
        &mut s,
        &mut codec,
        &Frame::message(Kind::AuthStart, 0, 2, &start),
    )
    .await;
    let c = frame(&mut s, &mut buf, &mut codec).await;
    if c.kind != Kind::AuthChallenge {
        return Err(describe(&c));
    }
    let ch: AuthChallenge = c.decode().unwrap();
    let Ok(fin) = scram.finish(&ch.payload) else {
        return Err("bad challenge".into());
    };
    send(
        &mut s,
        &mut codec,
        &Frame::message(Kind::AuthResponse, 0, 2, &AuthResponse { payload: fin }),
    )
    .await;
    let ok = frame(&mut s, &mut buf, &mut codec).await;
    if ok.kind == Kind::AuthOk {
        Ok(())
    } else {
        Err(describe(&ok))
    }
}

/// One login over protocol `name` on gateway `n`: `Ok` if it succeeded,
/// else the error's text.
async fn login(name: &str, n: u64, user: &str) -> Result<(), String> {
    match name {
        "mysql" => mysql(n, 6, user).await.map(|_| ()),
        "mariadb" => mysql(n, 7, user).await.map(|_| ()),
        "mongodb" => mongo_login(n, user).await,
        "redis" => redis_login(n, user).await,
        "bolt" => bolt_login(n, user).await,
        "kafka" => kafka_login(n, user).await,
        "native" => native_login(n, user).await,
        _ => {
            let (st, b) = http(
                n,
                "POST",
                "/v1/databases/-/sql:execute",
                Some(user),
                r#"{"sql": "SELECT 1"}"#,
            )
            .await;
            if st == 200 {
                Ok(())
            } else {
                Err(format!("{st} {b}"))
            }
        }
    }
}

const PROTOCOLS: [&str; 8] = [
    "mysql", "mariadb", "mongodb", "redis", "bolt", "kafka", "native", "http",
];

/// Every protocol refuses `user` (of a tenant an unfinished restore holds)
/// with 39561, on every gateway. A login that succeeds fails the test at
/// once; other errors (a node still settling after a start) are retried
/// for a minute.
async fn every_protocol_refuses(user: &str, round: usize, when: &str) {
    let mut wrong: Vec<String> = Vec::new();
    for n in 1..=gateways() {
        for name in PROTOCOLS {
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                match login(name, n, user).await {
                    Ok(()) => panic!(
                        "round {round} ({when}), gateway {n}, {name}: the login of a tenant an \
                         unfinished restore holds succeeded"
                    ),
                    Err(e) if is_refusal(&e) => break,
                    Err(e) => {
                        if Instant::now() >= deadline {
                            wrong.push(format!(
                                "gateway {n}, {name}: {}",
                                e.chars().take(300).collect::<String>()
                            ));
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }
            }
        }
        println!(
            "round {round} ({when}), gateway {n}: {} protocols checked",
            PROTOCOLS.len()
        );
    }
    assert!(
        wrong.is_empty(),
        "round {round} ({when}): not refused with 39561:\n{}",
        wrong.join("\n")
    );
    println!("round {round} ({when}): every protocol answers 39561 on every gateway");
}

/// `COUNT(*)` and `SUM(CRC32(v))` of `rux_db.t` as `user` on every
/// gateway, right after a restore. A connection that closes (a forwarded
/// session whose tenant's leader moved, SE1840) or a retryable answer is
/// tried again; any other read error, a 1049 above all (SE1942), fails.
async fn read_all(user: &str, round: usize, what: &str) -> (u64, u64) {
    let mut first = None;
    for n in 1..=gateways() {
        let deadline = Instant::now() + Duration::from_secs(90);
        let got: (u64, u64) = loop {
            let r = match mysql(n, 6, user).await {
                Ok(mut c) => c
                    .query_first::<(u64, u64), _>("SELECT COUNT(*), SUM(CRC32(v)) FROM rux_db.t")
                    .await
                    .map_err(|e| e.to_string()),
                Err(e) => Err(e),
            };
            match r {
                Ok(Some(v)) => break v,
                Ok(None) => panic!("round {round}, {what}: no row on gateway {n}"),
                Err(e)
                    if !e.contains("1049") && !e.contains("1146") && Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => panic!("round {round}, {what}: read on gateway {n}: {e}"),
            }
        };
        if let Some(f) = first {
            assert_eq!(got, f, "round {round}, {what}: gateway {n} reads otherwise");
        }
        first = Some(got);
    }
    first.unwrap()
}

async fn row_count(c: &mut Conn) -> u64 {
    c.query_first::<u64, _>("SELECT COUNT(*) FROM rux_db.t")
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs `stack.sh up 1|3` with SPRIG_LIVE_BACKUP_DIR, and SPRIG_LIVE_PORT, SPRIG_LIVE_STATE, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_LIVE_STACK; tools/live/README.md"]
async fn a_killed_restore_refuses_every_protocol_until_retried_or_cancelled() {
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(&name);
    println!("source {name} ({tenant}), {} gateway(s)", gateways());
    let mut c = connect(&var("SPRIG_LIVE_USER")).await;
    must(&mut c, "DROP DATABASE IF EXISTS rux_db").await;
    must(&mut c, "CREATE DATABASE rux_db").await;
    must(
        &mut c,
        "CREATE TABLE rux_db.t (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(500) NOT NULL)",
    )
    .await;
    // Large enough that a restore takes a while to write.
    let pad = "y".repeat(400);
    for b in 0..(ROWS / 1_000) {
        let vals: Vec<String> = (b * 1_000..(b + 1) * 1_000)
            .map(|i| format!("({i}, 'v{i}{pad}')"))
            .collect();
        must(
            &mut c,
            &format!("INSERT INTO rux_db.t (id, v) VALUES {}", vals.join(",")),
        )
        .await;
    }
    let sum: (u64, u64) = c
        .query_first("SELECT COUNT(*), SUM(CRC32(v)) FROM rux_db.t")
        .await
        .unwrap()
        .unwrap();
    drop(c);
    let (st, b) = admin(
        "/admin/v1/engine/backups:take",
        &format!("{{\"tenant\":{tenant}}}"),
    )
    .await;
    assert_eq!(st, 200, "{b}");
    // A plain log-mode restore into a new tenant (sprigctl's flow), read at
    // once on every gateway: SE1942's symptom was 1049 "Unknown database"
    // here for minutes.
    let plain = format!("{name}rp{}", std::process::id() % 10_000);
    let (ok, out) = sprigctl_gw(&["tenant", "restore", &name, "--to", "now", "--as", &plain]);
    assert!(ok, "the plain restore: {out}");
    let got = read_all(&format!("{plain}.app"), 0, "a plain log-mode restore").await;
    assert_eq!(got, sum, "the plain restore's rows");
    println!(
        "plain log-mode restore: {} rows, read at once on every gateway",
        got.0
    );
    let (mut retried, mut cancelled, mut finished) = (false, false, 0);
    // The rebuild takes 1-2 s here; the write follows (seen live).
    let delays = [
        1_500u64, 2_000, 1_200, 2_500, 1_800, 3_000, 1_000, 2_200, 1_400, 2_800, 1_600, 3_500,
    ];
    for (round, kill_ms) in delays.into_iter().enumerate() {
        if retried && cancelled {
            break;
        }
        let as_name = format!("{name}ru{}x{round}", std::process::id() % 10_000);
        stack(&["tenant", &as_name]);
        let into = tenant_id(&as_name);
        let user = format!("{as_name}.app");
        let body = format!("{{\"tenant\":{tenant},\"into\":{into},\"replace\":true}}");
        let b = body.clone();
        let run = tokio::spawn(async move { admin("/admin/v1/engine/backups:restore", &b).await });
        tokio::time::sleep(Duration::from_millis(kill_ms)).await;
        stack(&["kill", "gw1"]);
        let (st, out) = run.await.unwrap_or((0, "task failed".into()));
        stack(&["start", "gw1"]);
        let deadline = Instant::now() + Duration::from_secs(90);
        while !answers(1).await {
            assert!(Instant::now() < deadline, "gw1 didn't come back");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        if st == 200 || !marked(into).await {
            // Finished before the kill, or killed before it marked the
            // target (which it then never touched).
            assert!(!marked(into).await, "round {round}");
            finished += 1;
            println!(
                "round {round} (kill at {kill_ms} ms): not held ({st} {})",
                out.chars().take(120).collect::<String>()
            );
            continue;
        }
        println!(
            "round {round} (kill at {kill_ms} ms): killed inside the restore, the tenant is held"
        );
        every_protocol_refuses(&user, round, "after the kill").await;
        let (ok, show) = sprigctl_gw(&["tenant", "restore-status", &as_name]);
        assert!(ok && show.contains("39561"), "{show}");
        // A restart keeps it.
        restart_gw1().await;
        assert!(
            marked(into).await,
            "round {round}: the mark went with a restart"
        );
        every_protocol_refuses(&user, round, "after a restart").await;
        if !retried {
            let deadline = Instant::now() + Duration::from_secs(180);
            loop {
                let (ok, out) = sprigctl_gw(&[
                    "tenant", "restore", &name, "--to", "now", "--as", &as_name, "--retry",
                ]);
                if ok {
                    break;
                }
                assert!(
                    Instant::now() < deadline && out.contains("retry"),
                    "round {round}: the retry failed: {out}"
                );
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            assert!(
                !marked(into).await,
                "round {round}: the retry left the mark"
            );
            // Read at once, on every gateway: the restored catalog is there
            // (SE1942: no 1049 "Unknown database" after a log-mode restore).
            let got = read_all(&user, round, "the retried restore").await;
            assert_eq!(got, sum, "round {round}: the retried restore's rows");
            println!("round {round}: retried, {} rows back", got.0);
            retried = true;
            continue;
        }
        // A cancel: an explicit, empty, usable tenant.
        {
            let (ok, out) = sprigctl_gw(&["tenant", "restore-cancel", &as_name, "--empty"]);
            assert!(!ok, "a cancel without --reason: {out}");
            let (ok, out) = sprigctl_gw(&[
                "tenant",
                "restore-cancel",
                &as_name,
                "--reason",
                "live test",
            ]);
            assert!(
                !ok && out.contains("--empty"),
                "a cancel without --empty: {out}"
            );
            let (ok, out) = sprigctl_gw(&[
                "tenant",
                "restore-cancel",
                &as_name,
                "--reason",
                "live test",
                "--empty",
            ]);
            assert!(ok, "round {round}: the cancel failed: {out}");
            assert!(!marked(into).await);
            // Empty and usable on every gateway: its own login, no restored
            // data; a write on gateway 1 reads back everywhere.
            for n in 1..=gateways() {
                let deadline = Instant::now() + Duration::from_secs(90);
                let mut r = loop {
                    match mysql(n, 6, &user).await {
                        Ok(c) => break c,
                        Err(e) if Instant::now() > deadline => {
                            panic!(
                                "round {round}: login {user} on gateway {n} after the cancel: {e}"
                            )
                        }
                        Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
                    }
                };
                match r.query_drop("SELECT COUNT(*) FROM rux_db.t").await {
                    Err(e) => assert!(
                        e.to_string().contains("1049") || e.to_string().contains("1146"),
                        "round {round}, gateway {n}: {e}"
                    ),
                    Ok(()) => assert_eq!(row_count(&mut r).await, 0),
                }
            }
            let mut r = connect(&user).await;
            must(&mut r, "CREATE DATABASE IF NOT EXISTS ruc_db").await;
            must(&mut r, "CREATE TABLE ruc_db.n (id INT PRIMARY KEY)").await;
            must(&mut r, "INSERT INTO ruc_db.n VALUES (1), (2)").await;
            for n in 1..=gateways() {
                let mut c = mysql(n, 6, &user).await.unwrap();
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    let got: Result<Option<u64>, _> =
                        c.query_first("SELECT COUNT(*) FROM ruc_db.n").await;
                    match got {
                        Ok(Some(2)) => break,
                        other if Instant::now() > deadline => {
                            panic!(
                                "round {round}, gateway {n}: the write after the cancel: {other:?}"
                            )
                        }
                        _ => tokio::time::sleep(Duration::from_millis(500)).await,
                    }
                }
            }
            println!("round {round}: cancelled; the tenant is empty and takes writes");
            cancelled = true;
        }
    }
    println!("rounds: {finished} not held by a kill; retried {retried}, cancelled {cancelled}");
    assert!(retried && cancelled, "no two kills landed inside a restore");
}
