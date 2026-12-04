//! `ALTER TRIGGER ... DISABLE | ENABLE` of an after-commit trigger, through
//! a live deployment: rows inserted while the trigger is disabled don't
//! run; `ENABLE` resumes from where it stopped, so they run then, each
//! once, and rows inserted after it run as before. A repeat says it was
//! already in that state; the trigger's log has a line per change.
//!
//! The module's state, its dead letters and its log are read through the
//! documented logic routes (docs/reference/api.md, docs/sql/logic.md "Logs
//! and dead letters"): `GET /v1/databases/{db}/logic/trigger/{name}`,
//! `.../deadLetters` and `.../logs` (the catalog is not a SQL table on the
//! storage engine).
//!
//! Needs a gateway with a worker and a tenant user who may create
//! databases and routines. Run by `tools/live/run.sh gateway`, or by hand:
//!
//! ```sh
//! export SPRIG_TEST_LOGIC_GATEWAY=127.0.0.1:43306,127.0.0.1:43080   # MySQL wire, HTTP
//! export SPRIG_TEST_LOGIC_USER=acme.app SPRIG_TEST_LOGIC_PASSWORD=...
//! cargo test -p sprig-gateway --test trigger_toggle_live -- --ignored --nocapture
//! ```
//!
//! Works in the database `trigger_toggle_live`, dropped afterwards.

#![allow(clippy::unwrap_used, clippy::too_many_lines, missing_docs)]

use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use sprig_testkit::skip;

const GATEWAY: &str = "SPRIG_TEST_LOGIC_GATEWAY";
const DB: &str = "trigger_toggle_live";

/// The session and the gateway's HTTP listener (the second address of
/// `SPRIG_TEST_LOGIC_GATEWAY`).
async fn connect(test: &str) -> Option<(Conn, String)> {
    let Some(v) = skip::var(GATEWAY) else {
        skip::report_missing(GATEWAY, test);
        return None;
    };
    let urls = skip::urls(&v);
    let Some(http) = urls.get(1).cloned() else {
        skip::report_missing("SPRIG_TEST_LOGIC_GATEWAY's HTTP address (mysql,http)", test);
        return None;
    };
    let (host, port) = urls[0].rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(std::env::var("SPRIG_TEST_LOGIC_USER").ok())
        .pass(std::env::var("SPRIG_TEST_LOGIC_PASSWORD").ok())
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ));
    Some((Conn::new(opts).await.unwrap(), http))
}

/// `GET path` on the HTTP listener `addr` as the test user: the JSON body.
async fn http_get(addr: &str, path: &str) -> serde_json::Value {
    use base64::Engine as _;
    use http_body_util::BodyExt as _;
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!(
            "{}:{}",
            std::env::var("SPRIG_TEST_LOGIC_USER").unwrap_or_default(),
            std::env::var("SPRIG_TEST_LOGIC_PASSWORD").unwrap_or_default()
        ))
    );
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = hyper::Request::builder()
        .method("GET")
        .uri(path)
        .header("host", addr)
        .header("authorization", auth)
        .body(http_body_util::Full::new(bytes::Bytes::new()))
        .unwrap();
    let (mut tx, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(tcp))
        .await
        .unwrap();
    tokio::spawn(conn);
    let resp = tx.send_request(req).await.unwrap();
    let b = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&b).unwrap_or(serde_json::Value::Null)
}

/// Runs `q`; its warnings (the statement's notes), joined.
async fn must(c: &mut Conn, q: &str) -> String {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
    let w: Vec<(String, u32, String)> = c.query("SHOW WARNINGS").await.unwrap();
    w.into_iter()
        .map(|(_, _, m)| m)
        .collect::<Vec<_>>()
        .join("; ")
}

struct Checks {
    failed: Vec<String>,
}

impl Checks {
    fn check(&mut self, name: &str, ok: bool, detail: impl std::fmt::Display) {
        if ok {
            println!("ok   {name}: {detail}");
        } else {
            println!("FAIL {name}: {detail}");
            self.failed.push(format!("{name}: {detail}"));
        }
    }
}

async fn copies(c: &mut Conn) -> u64 {
    c.query_first(format!("SELECT COUNT(*) FROM {DB}.copies"))
        .await
        .unwrap()
        .unwrap_or(0)
}

/// Waits up to `limit` for `want` copies; the count and the wait.
async fn wait_copies(c: &mut Conn, want: u64, limit: Duration) -> (u64, f64) {
    let t0 = Instant::now();
    loop {
        let n = copies(c).await;
        if n >= want || t0.elapsed() > limit {
            return (n, t0.elapsed().as_secs_f64());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn insert(c: &mut Conn, from: u32, to: u32) {
    let values: Vec<String> = (from..=to).map(|k| format!("({k}, 0)")).collect();
    must(
        c,
        &format!("INSERT INTO {DB}.src (id, n) VALUES {}", values.join(", ")),
    )
    .await;
}

#[ignore = "live: needs SPRIG_TEST_LOGIC_GATEWAY (mysql,http), SPRIG_TEST_LOGIC_USER, SPRIG_TEST_LOGIC_PASSWORD; tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_after_commit_trigger_disables_and_resumes_where_it_stopped() {
    let Some((mut c, http)) =
        connect("an_after_commit_trigger_disables_and_resumes_where_it_stopped").await
    else {
        panic!("live test run without its environment: see tools/live/README.md");
    };
    let module = format!("/v1/databases/{DB}/logic/trigger/copy");
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(&mut c, &format!("USE {DB}")).await;
    must(
        &mut c,
        "CREATE TABLE src (id BIGINT PRIMARY KEY, n INT NOT NULL)",
    )
    .await;
    // The key makes a second run of a row fail loudly (1062), so "each
    // once" is checked by the table itself.
    must(
        &mut c,
        "CREATE TABLE copies (id BIGINT PRIMARY KEY, at DATETIME(6) NOT NULL)",
    )
    .await;
    let mut ck = Checks { failed: Vec::new() };
    must(
        &mut c,
        "CREATE TRIGGER copy AFTER COMMIT ON src FOR INSERT LANGUAGE javascript AS $$
export default function (row) {
  db.exec('INSERT INTO copies (id, at) VALUES (?, NOW(6))', [row.id]);
}
$$",
    )
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;

    // 1. Enabled: rows 1 to 10 run.
    insert(&mut c, 1, 10).await;
    let (n, secs) = wait_copies(&mut c, 10, Duration::from_secs(60)).await;
    ck.check(
        "enabled: rows 1 to 10 run",
        n == 10,
        format!("{n} copies after {secs:.1} s"),
    );

    // 2. Disabled: the note, the module's state, nothing runs.
    let note = must(&mut c, "ALTER TRIGGER copy DISABLE").await;
    ck.check(
        "DISABLE answers with its note",
        note.contains("trigger copy")
            && note.contains("disabled")
            && note.contains("position is kept"),
        &note,
    );
    let m = http_get(&http, &module).await;
    let state = m["module"]["state"].as_str().map(str::to_owned);
    ck.check(
        "the module is disabled in the catalog",
        state.as_deref() == Some("disabled"),
        format!("{m}"),
    );
    let again = must(&mut c, "ALTER TRIGGER copy DISABLE").await;
    ck.check(
        "a second DISABLE is a note",
        again.contains("was already disabled"),
        &again,
    );
    // The job ends at its next check of the module (5 s).
    tokio::time::sleep(Duration::from_secs(7)).await;
    insert(&mut c, 11, 20).await;
    tokio::time::sleep(Duration::from_secs(15)).await;
    let n = copies(&mut c).await;
    ck.check(
        "disabled: rows 11 to 20 don't run (15 s)",
        n == 10,
        format!("{n} copies"),
    );

    // 3. Enabled again: rows 11 to 20 run from the kept position, then 21
    // to 30 as usual.
    let t_enable = Instant::now();
    let note = must(&mut c, "ALTER TRIGGER copy ENABLE").await;
    ck.check(
        "ENABLE answers with its note",
        note.contains("trigger copy")
            && note.contains("enabled")
            && note.contains("resumes from where it stopped"),
        &note,
    );
    let (n, _) = wait_copies(&mut c, 20, Duration::from_secs(60)).await;
    let secs = t_enable.elapsed().as_secs_f64();
    ck.check(
        "enabled again: rows 11 to 20 run once, from where it stopped",
        n == 20,
        format!("{n} copies, {secs:.1} s after ENABLE"),
    );
    insert(&mut c, 21, 30).await;
    let (n, secs) = wait_copies(&mut c, 30, Duration::from_secs(60)).await;
    ck.check(
        "rows after ENABLE run as before",
        n == 30,
        format!("{n} copies after {secs:.1} s"),
    );
    let missing: Option<u64> = c
        .query_first(format!(
            "SELECT COUNT(*) FROM {DB}.src s LEFT JOIN {DB}.copies k ON k.id = s.id WHERE k.id IS NULL"
        ))
        .await
        .unwrap();
    ck.check(
        "every row has its copy",
        missing == Some(0),
        format!("{missing:?} missing"),
    );
    let d = http_get(&http, &format!("{module}/deadLetters")).await;
    ck.check(
        "no dead letter (a second run would fail on the key)",
        d["dead_letters"].as_array().is_some_and(Vec::is_empty),
        format!("{d}"),
    );
    let logs = http_get(&http, &format!("{module}/logs")).await;
    let mut lines: Vec<(u64, String)> = logs["logs"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .filter(|l| l["source"] == "deploy")
        .filter_map(|l| {
            let m = l["message"].as_str()?;
            m.contains("abled by ")
                .then(|| (l["log_id"].as_u64().unwrap_or(0), m.to_owned()))
        })
        .collect();
    lines.sort();
    let lines: Vec<String> = lines.into_iter().map(|(_, m)| m).collect();
    ck.check(
        "the trigger's log has a line per change",
        lines.len() == 2
            && lines[0].starts_with("disabled by")
            && lines[1].starts_with("enabled by"),
        format!("{lines:?}"),
    );

    must(&mut c, &format!("DROP DATABASE {DB}")).await;
    assert!(ck.failed.is_empty(), "{:#?}", ck.failed);
}
