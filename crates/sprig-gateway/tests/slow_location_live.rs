//! Moves keep going while a tenant's backup location is slow (review20 L1,
//! bkfix2), live on six replicated gateways with own shard placement and
//! spread shard leaders, as `backup_placed_live` runs.
//!
//! `slow_location_moves_keep_going`: a new top-level tenant whose
//! `backup.location` (tenant scope) is a fake S3 bucket served by this test
//! process (std only: PUT, GET, `list-type=2` LIST, DELETE, HEAD, kept-alive
//! HTTP/1.1, the signature ignored). Three tables, each split four ways
//! (12 shard units, the splits' cap is four ways); the gateway leading the
//! most shard units is `L`. A backup is taken at the fake and every shard
//! unit led on `L` is seen archived there. Then the fake's slow switch goes
//! on (every PUT of a name holding `/log/` waits `SPRIG_SLOW_PUT_SECS`,
//! default 60 s, before it is stored and answered), every row is updated
//! (so each unit's archive is behind its log), and every shard unit led on
//! `L` (at most 6) moves its voter on `L` to a node without a copy, all at
//! once. Each such move runs on `L`: Promote (catch-up, the archive pass,
//! `AddNode`), then the hand-off (the archive pass, the transfer), then the
//! new leader takes `L` out and finishes the descriptor.
//!
//! The moves must all be done (descriptor without `moving`, voters without
//! `L`, with the target) within
//! `ceil(n / 2) * (2 * 10 s + 15 s) + 30 s` for `n` moves:
//!
//! - each archive pass before a voter leaves answers its caller within 10 s
//!   (`ARCHIVE_BEFORE_HAND_OFF`) whatever the location does, and each move
//!   has two on `L` (Promote's and the hand-off's);
//! - both steps are claimed and spawned: at most `MOVES_AT_ONCE` = 2 run at
//!   once on a node, and no other unit's step waits behind them;
//! - 15 s a move for the rest of its two steps on `L`: the target's
//!   catch-up (a small shard's snapshot), `AddNode`, `WARM_FOR` (2 s), the
//!   transfer's drain and landing (up to 2.2 s), and the move loop's 1 s
//!   ticks between steps;
//! - 30 s once: the last moves' Remove and Finish on their new leaders (a
//!   tick each), the start of the moves and this test's 0.5 s polling.
//!
//! Before the fix the hand-off ran inline in the move loop, and its archive
//! pass ran whole-node passes that blocked on the archiver's lock and on
//! the slow PUTs, past its 10 s: at least one slow PUT (60 s) per hand-off,
//! one after another on `L`, so `n` moves take at least `n * 60 s` (4
//! moves: 240 s against a bound of 100 s; 2 moves: 120 s against 65 s).
//! The test waits up to `max(bound, 2 * n * slow) + 120 s` so an old run
//! reports its time, then fails at the bound. It also checks that the
//! location really was slow during the moves (at least one log PUT
//! waited), and that every row still reads after the moves. The location goes back to the stack's
//! (`$SPRIG_LIVE_BACKUP_DIR/store`) at the end.
//!
//! ```sh
//! export SPRIG_LIVE_BACKUP_DIR=$PWD/target/live-backups
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_SHARD_PLACEMENT=own SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on \
//!   SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on \
//!   SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 6
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh ctl settings set balancer.mode off --scope dc:dc-a --reason test --yes
//! eval "$(tools/live/stack.sh env live | grep '=' | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test slow_location_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::doc_markdown,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::TcpListener;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sprig_catalog::units;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const IGNORE: &str = "live: tools/live/stack.sh up 6 with placement on, own placement, a backup dir, balancer off, and a tenant";
const NODES: u64 = 6;
/// Tables, each split [`WAYS`] ways (the split route's cap).
const TABLES: u64 = 3;
const WAYS: u64 = 4;
/// Rows per table.
const ROWS: u64 = 800;
/// Moves started at once, at most.
const MAX_MOVES: usize = 6;
/// `ARCHIVE_BEFORE_HAND_OFF` (gateway backup.rs): an archive pass before a
/// voter leaves answers within this.
const CAP_SECS: u64 = 10;
/// `MOVES_AT_ONCE` (ops/moves.rs): steps one node runs at once.
const AT_ONCE: u64 = 2;
/// A move's two steps on the leaving node, apart from their archive passes.
const STEP_SLACK_SECS: u64 = 15;
/// The last moves' Remove and Finish, and the polling.
const TAIL_SECS: u64 = 30;
const BUCKET: &str = "slowbk";

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

/// How long a slow PUT waits: `SPRIG_SLOW_PUT_SECS` (default 60), 15 to
/// 100 (the gateways' S3 client gives up reading after 120 s).
fn slow_secs() -> u64 {
    std::env::var("SPRIG_SLOW_PUT_SECS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(60)
        .clamp(15, 100)
}

// ---------------------------------------------------------------------------
// The fake S3 location.

/// An S3-compatible bucket served from this process on 127.0.0.1, enough
/// for the gateways' S3 client (crates/sprig-backup/src/s3.rs): path-style
/// requests, kept-alive HTTP/1.1, every answer with a Content-Length, the
/// signature not checked.
#[derive(Default)]
struct FakeS3 {
    /// Object name (the path after the bucket) to its bytes.
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    /// While above 0: each PUT of a name holding `/log/` waits this many
    /// seconds (or until it is set to 0) before it is stored and answered.
    slow_secs: AtomicU64,
    /// PUTs that waited.
    slowed: AtomicU64,
    /// Requests answered.
    answered: AtomicU64,
}

/// One request as the fake reads it.
struct Request {
    method: String,
    /// The path, `%XX`-decoded: `/<bucket>[/<name>]`.
    path: String,
    /// The query's pairs, decoded.
    query: Vec<(String, String)>,
    /// It carries `If-None-Match: *`.
    if_absent: bool,
    body: Vec<u8>,
}

impl FakeS3 {
    /// Listens on 127.0.0.1 (a free port), a thread per connection: the
    /// fake and its port.
    fn start() -> (Arc<Self>, u16) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let fake = Arc::new(Self::default());
        let served = Arc::clone(&fake);
        std::thread::Builder::new()
            .name("fake-s3".into())
            .spawn(move || {
                for conn in listener.incoming().flatten() {
                    let s = Arc::clone(&served);
                    let _ = std::thread::Builder::new()
                        .name("fake-s3-conn".into())
                        .spawn(move || s.serve(conn));
                }
            })
            .unwrap();
        (fake, port)
    }

    /// The names stored under `prefix`.
    fn names(&self, prefix: &str) -> Vec<String> {
        self.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect()
    }

    /// Requests on one connection until the client closes it.
    fn serve(&self, conn: std::net::TcpStream) {
        let _ = conn.set_nodelay(true);
        let Ok(mut out) = conn.try_clone() else {
            return;
        };
        let mut rd = BufReader::new(conn);
        while let Some(req) = read_request(&mut rd) {
            let (status, body) = self.answer(&req);
            if write_reply(&mut out, status, &body, req.method == "HEAD").is_err() {
                return;
            }
        }
    }

    fn answer(&self, req: &Request) -> (u16, Vec<u8>) {
        self.answered.fetch_add(1, Ordering::SeqCst);
        let rest = req.path.trim_start_matches('/');
        let name = rest.split_once('/').map_or("", |(_, n)| n);
        match (req.method.as_str(), name.is_empty()) {
            // The bucket itself (`create_bucket`): it is there.
            ("PUT", true) => (200, Vec::new()),
            ("GET", true) => (200, self.list(req).into_bytes()),
            ("PUT", false) => self.put(name, req),
            ("GET" | "HEAD", false) => {
                let found = self.objects.lock().unwrap().get(name).cloned();
                found.map_or_else(|| (404, error_xml("NoSuchKey")), |b| (200, b))
            }
            ("DELETE", false) => {
                self.objects.lock().unwrap().remove(name);
                (204, Vec::new())
            }
            _ => (405, error_xml("MethodNotAllowed")),
        }
    }

    /// A PUT: slow under `/log/` while the switch is on; 412 for
    /// `If-None-Match: *` on a name already there.
    fn put(&self, name: &str, req: &Request) -> (u16, Vec<u8>) {
        let slow = self.slow_secs.load(Ordering::SeqCst);
        if slow > 0 && name.contains("/log/") {
            self.slowed.fetch_add(1, Ordering::SeqCst);
            let since = Instant::now();
            while self.slow_secs.load(Ordering::SeqCst) > 0
                && since.elapsed() < Duration::from_secs(slow)
            {
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        let mut objects = self.objects.lock().unwrap();
        if req.if_absent && objects.contains_key(name) {
            return (412, error_xml("PreconditionFailed"));
        }
        objects.insert(name.to_owned(), req.body.clone());
        (200, Vec::new())
    }

    /// ListObjectsV2: every name under `prefix` (after `start-after`, if
    /// given), in order, in one page.
    fn list(&self, req: &Request) -> String {
        let prefix = query_arg(req, "prefix");
        let after = query_arg(req, "start-after");
        let objects = self.objects.lock().unwrap();
        let found: Vec<(&String, usize)> = objects
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && k.as_str() > after)
            .map(|(k, v)| (k, v.len()))
            .collect();
        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        let _ = write!(
            xml,
            "<Name>{BUCKET}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount>\
             <MaxKeys>{}</MaxKeys><IsTruncated>false</IsTruncated>",
            xml_escape(prefix),
            found.len(),
            found.len().max(1000)
        );
        for (k, size) in found {
            let _ = write!(
                xml,
                "<Contents><Key>{}</Key><Size>{size}</Size></Contents>",
                xml_escape(k)
            );
        }
        xml.push_str("</ListBucketResult>");
        xml
    }
}

fn query_arg<'a>(req: &'a Request, key: &str) -> &'a str {
    req.query
        .iter()
        .find(|(k, _)| k == key)
        .map_or("", |(_, v)| v.as_str())
}

fn error_xml(code: &str) -> Vec<u8> {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{code}</Message></Error>"
    )
    .into_bytes()
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// `%XX` decoding (the client encodes everything but `A-Za-z0-9-_.~`, and
/// `/` in paths).
fn unescape(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && let Some(x) = b
                .get(i + 1..i + 3)
                .and_then(|h| std::str::from_utf8(h).ok())
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(x);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// One request (line, headers, a Content-Length body); `None` at the
/// connection's end or on a malformed request.
fn read_request(rd: &mut BufReader<std::net::TcpStream>) -> Option<Request> {
    let mut line = String::new();
    if rd.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let mut words = line.split_whitespace();
    let method = words.next()?.to_owned();
    let target = words.next()?.to_owned();
    let (mut len, mut if_absent) = (0_usize, false);
    loop {
        let mut raw = String::new();
        if rd.read_line(&mut raw).ok()? == 0 {
            return None;
        }
        let header = raw.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((k, v)) = header.split_once(':') {
            let (k, v) = (k.trim(), v.trim());
            if k.eq_ignore_ascii_case("content-length") {
                len = v.parse().ok()?;
            } else if k.eq_ignore_ascii_case("if-none-match") {
                if_absent = v == "*";
            }
        }
    }
    let mut body = vec![0_u8; len];
    rd.read_exact(&mut body).ok()?;
    let (path, qs) = target.split_once('?').unwrap_or((target.as_str(), ""));
    let query = qs
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (unescape(k), unescape(v))
        })
        .collect();
    Some(Request {
        method,
        path: unescape(path),
        query,
        if_absent,
        body,
    })
}

/// One answer, kept alive: a Content-Length on all but 204, no body for
/// HEAD or 204.
fn write_reply(
    out: &mut std::net::TcpStream,
    status: u16,
    body: &[u8],
    head: bool,
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        404 => "Not Found",
        412 => "Precondition Failed",
        _ => "Error",
    };
    let mut msg =
        format!("HTTP/1.1 {status} {reason}\r\nContent-Type: application/xml\r\n").into_bytes();
    if status != 204 {
        msg.extend_from_slice(format!("Content-Length: {}\r\n", body.len()).as_bytes());
    }
    msg.extend_from_slice(b"\r\n");
    if !head && status != 204 {
        msg.extend_from_slice(body);
    }
    out.write_all(&msg)?;
    out.flush()
}

// ---------------------------------------------------------------------------
// The stack (as backup_placed_live reaches it).

/// The app user of the tenant the test makes.
static APP: Mutex<Option<String>> = Mutex::new(None);

fn app() -> String {
    APP.lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| var("SPRIG_LIVE_USER"))
}

/// The gateway the test's SQL and tenant admin calls go through: the
/// tenant's home.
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

/// The descriptor of `tenant`'s unit `unit` placed on its own.
async fn unit_descriptor(dc: &dyn MetaStore, tenant: u64, unit: u64) -> units::UnitDescriptor {
    let t0 = Instant::now();
    loop {
        if let Ok(Some(d)) = units::read_unit(dc, tenant, unit).await {
            return d;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "unit {unit}'s own descriptor (own placement)"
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
        .args(["--reason", "slow_location_live", "--yes"])
        .output()
        .expect("sprigctl runs");
    assert!(
        out.status.success(),
        "settings set {key} {value} at {scope}: {out:?}"
    );
    println!(
        "sl: set {key} = {value} at {scope}: {}",
        String::from_utf8_lossy(&out.stdout).trim()
    );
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

/// Rows `0..ROWS` of `sl_db.t<table>`, 200 a statement, through [`gw`].
async fn insert_rows(table: u64) {
    let mut i = 0;
    while i < ROWS {
        let end = (i + 200).min(ROWS);
        let vals: Vec<String> = (i..end).map(|k| format!("({k}, 'v{k}')")).collect();
        sql(
            gw(),
            "sl_db",
            &format!("INSERT INTO t{table} (id, v) VALUES {}", vals.join(",")),
        )
        .await;
        i = end;
    }
}

/// Every row of every table rewritten (`v` = `<tag><id>`): an entry in
/// every shard unit.
async fn update_all(tag: &str) {
    for k in 0..TABLES {
        sql(
            gw(),
            "sl_db",
            &format!("UPDATE t{k} SET v = CONCAT('{tag}', id)"),
        )
        .await;
    }
}

/// `shards:list` for `tenant` from the gateway that answers with the most
/// jobs (then objects).
async fn list(tenant: u64) -> Value {
    let mut best = Value::Null;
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

fn object_ids(v: &Value) -> BTreeSet<u64> {
    v["objects"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|o| o["object"].as_u64())
        .collect()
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

/// The leader of each of `wanted` that a gateway reports (units without
/// one left out).
async fn leaders_now(wanted: &[u64]) -> BTreeMap<u64, u64> {
    let mut out = BTreeMap::new();
    for n in 1..=NODES {
        let (_, rep) = http("GET", &http_addr(n), "/admin/v1/engine/units", None, None).await;
        for entry in rep["units"].as_array().into_iter().flatten() {
            if let (Some(u), Some(l)) = (entry["unit"].as_u64(), entry["leader"].as_u64())
                && l > 0
                && wanted.contains(&u)
            {
                out.entry(u).or_insert(l);
            }
        }
    }
    out
}

/// Starts the move of `unit`'s voter `from` to `to` (retried for a minute).
async fn start_move(dc: &dyn MetaStore, tenant: u64, unit: u64, from: u64, to: u64) {
    let t0 = Instant::now();
    loop {
        match units::start_move_unit(
            dc,
            tenant,
            unit,
            from,
            to,
            "test: moves with a slow backup location (review20 L1)",
        )
        .await
        {
            Ok(_) => return,
            Err(e) => {
                assert!(
                    t0.elapsed() < Duration::from_secs(60),
                    "move of unit {unit} {from} -> {to}: {e}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 6 with placement on, own placement, a backup dir, balancer off, and a tenant"]
async fn slow_location_moves_keep_going() {
    let slow = slow_secs();
    let (global, dc) = stores().await;
    let pw = var("SPRIG_LIVE_PASSWORD");
    let name = format!("sl{}", std::process::id());
    assert!(stack(&["tenant", &name, &pw]), "stack.sh tenant {name}");
    let tenant = tenant_id(global.as_ref(), &name).await;
    let home = descriptor(dc.as_ref(), tenant).await.home;
    *APP.lock().unwrap() = Some(format!("{name}.app"));
    GW.store(home, Ordering::SeqCst);
    println!("sl: tenant {name} ({tenant}), its SQL and admin calls through its home gw{home}");

    // The fake location at the tenant's scope, first: the tables and splits
    // below give the policy's reuse window (30 s) time to pass everywhere.
    let (fake, port) = FakeS3::start();
    let dir = var("SPRIG_LIVE_BACKUP_DIR");
    let cred = format!("{dir}/slow-s3-{}.cred", std::process::id());
    std::fs::write(
        &cred,
        "access_key = slow-live-test\nsecret_key = slow-live-test\n",
    )
    .unwrap();
    let prefix = format!("p{}", std::process::id());
    let location =
        format!("s3://{BUCKET}/{prefix}?endpoint=http://127.0.0.1:{port}&credentials={cred}");
    let scope = format!("tenant:{name}");
    set_setting("backup.location", &location, &scope);
    // A name in the fake, as the tenant's archive and backups write it.
    let at = |rest: &str| format!("{prefix}/t{tenant}/{rest}");

    // Three tables, each split four ways.
    sql(gw(), "-", "DROP DATABASE IF EXISTS sl_db").await;
    sql(gw(), "-", "CREATE DATABASE sl_db").await;
    let mut shards: Vec<u64> = Vec::new();
    for k in 0..TABLES {
        let before = object_ids(&list(tenant).await);
        sql(
            gw(),
            "sl_db",
            &format!("CREATE TABLE t{k} (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(40) NOT NULL)"),
        )
        .await;
        insert_rows(k).await;
        let after = object_ids(&list(tenant).await);
        let new: Vec<u64> = after.difference(&before).copied().collect();
        assert_eq!(
            new.len(),
            1,
            "table t{k}'s object: before {before:?}, after {after:?}"
        );
        let (st, v) = admin(
            gw(),
            "/admin/v1/engine/shards:split",
            &json!({"tenant": tenant, "object": new[0], "ways": WAYS}),
        )
        .await;
        assert_eq!(st, 200, "split of t{k}: {v}");
        retired(tenant, v["job"].as_u64().unwrap()).await;
        let mine: Vec<u64> = v["targets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|target| {
                let shard = u32::try_from(target["shard"].as_u64().unwrap()).unwrap();
                sprig_engine::shards::shard_unit(tenant, shard).unwrap().0
            })
            .collect();
        println!("sl: table t{k} (object {}) split: units {mine:?}", new[0]);
        shards.extend(mine);
    }

    // Where they are led, once two looks 3 s apart agree.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let t0 = Instant::now();
    let mut last = BTreeMap::new();
    let led = loop {
        let now = leaders_now(&shards).await;
        if now.len() == shards.len() && now == last {
            break now;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(90),
            "the shard units' leaders didn't settle: {now:?} of {shards:?}"
        );
        last = now;
        tokio::time::sleep(Duration::from_secs(3)).await;
    };
    let mut per_node: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for (&u, &l) in &led {
        per_node.entry(l).or_default().push(u);
    }
    let (from, mut moved) = per_node
        .iter()
        .max_by_key(|(n, us)| (us.len(), std::cmp::Reverse(**n)))
        .map(|(n, us)| (*n, us.clone()))
        .unwrap();
    moved.truncate(MAX_MOVES);
    println!(
        "sl: shard units by leader {per_node:?}; moving the {} led on gw{from}: {moved:?}",
        moved.len()
    );
    assert!(
        moved.len() >= 2,
        "two shard units led on one node at least: {per_node:?}"
    );

    // A backup at the fake (taken again until the home uses the new
    // location), so the tenant's archive goes there.
    let t0 = Instant::now();
    loop {
        let (st, v) = admin(
            gw(),
            "/admin/v1/engine/backups:take",
            &json!({"tenant": tenant}),
        )
        .await;
        let there = fake.names(&at("backups/")).len();
        println!(
            "sl: backup on gw{} after {:?}: {st}; manifests at the fake: {there}",
            gw(),
            t0.elapsed()
        );
        if st == 200 && there > 0 {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "no backup reached the fake location: {st} {v}"
        );
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    // Every unit to move archived at the fake by `from`.
    update_all("a").await;
    let t0 = Instant::now();
    loop {
        let (st, v) = admin(from, "/admin/v1/engine/backups:archive", &json!({})).await;
        let missing: Vec<u64> = moved
            .iter()
            .copied()
            .filter(|u| fake.names(&at(&format!("log/u{u:020}/"))).is_empty())
            .collect();
        if missing.is_empty() {
            println!(
                "sl: gw{from} archives every unit to move at the fake after {:?}",
                t0.elapsed()
            );
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "gw{from} didn't archive units {missing:?} at the fake: {st} {v}"
        );
        tokio::time::sleep(Duration::from_secs(3)).await;
    }

    // The location slows down, then every unit's log goes past its archive:
    // each move's archive passes have a slow PUT to make.
    fake.slow_secs.store(slow, Ordering::SeqCst);
    update_all("b").await;
    println!("sl: every log PUT now waits {slow} s");

    // Every move at once, to nodes without a copy, spread over them.
    let mut used: BTreeMap<u64, usize> = BTreeMap::new();
    let mut pending: BTreeMap<u64, (u64, Instant)> = BTreeMap::new();
    let started = Instant::now();
    for &u in &moved {
        let d = unit_descriptor(dc.as_ref(), tenant, u).await;
        let to = (1..=NODES)
            .filter(|n| !d.holds(*n))
            .min_by_key(|n| (used.get(n).copied().unwrap_or(0), *n))
            .unwrap_or_else(|| panic!("a node without a copy of unit {u}: {d:?}"));
        *used.entry(to).or_default() += 1;
        start_move(dc.as_ref(), tenant, u, from, to).await;
        pending.insert(u, (to, Instant::now()));
        println!(
            "sl: unit {u} (voters {:?}) moves gw{from} -> gw{to}",
            d.voters
        );
    }
    let count = u64::try_from(moved.len()).unwrap();
    let bound =
        Duration::from_secs(count.div_ceil(AT_ONCE) * (2 * CAP_SECS + STEP_SLACK_SECS) + TAIL_SECS);
    let give_up = bound.max(Duration::from_secs(2 * count * slow)) + Duration::from_secs(120);
    // Per unit: (its own time, the time since the first move started).
    let mut took: BTreeMap<u64, (Duration, Duration)> = BTreeMap::new();
    let mut ended_badly: BTreeMap<u64, String> = BTreeMap::new();
    while took.len() + ended_badly.len() < moved.len() && started.elapsed() < give_up {
        for (&u, &(to, since)) in &pending {
            if took.contains_key(&u) || ended_badly.contains_key(&u) {
                continue;
            }
            let d = unit_descriptor(dc.as_ref(), tenant, u).await;
            if d.moving.is_some() {
                continue;
            }
            if d.voters.contains(&to) && !d.voters.contains(&from) {
                took.insert(u, (since.elapsed(), started.elapsed()));
                println!(
                    "sl: unit {u} moved gw{from} -> gw{to} in {:?} (voters {:?})",
                    since.elapsed(),
                    d.voters
                );
            } else {
                ended_badly.insert(u, format!("{d:?}"));
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let slowed = fake.slowed.load(Ordering::SeqCst);
    fake.slow_secs.store(0, Ordering::SeqCst);
    let last_done = took.values().map(|(_, all)| *all).max();
    println!(
        "sl: {} of {count} moves done, the last at {last_done:?} (bound {bound:?}, waited up to {give_up:?}); \
         {slowed} log PUTs waited {slow} s",
        took.len()
    );
    for (u, (own, all)) in &took {
        println!(
            "sl: unit {u}: gw{from} -> gw{}: {own:?} (done at {all:?})",
            pending[u].0
        );
    }

    // The location back to the stack's, and the fake left once the
    // gateways stop calling it (at most a minute).
    set_setting("backup.location", &format!("{dir}/store"), &scope);
    let t0 = Instant::now();
    let mut seen = fake.answered.load(Ordering::SeqCst);
    let mut quiet = Instant::now();
    while quiet.elapsed() < Duration::from_secs(15) && t0.elapsed() < Duration::from_secs(60) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = fake.answered.load(Ordering::SeqCst);
        if now != seen {
            seen = now;
            quiet = Instant::now();
        }
    }
    let _ = std::fs::remove_file(&cred);

    // Every row still reads, with the last update.
    let want = (ROWS, (0..ROWS).sum::<u64>());
    for k in 0..TABLES {
        let v = sql(
            gw(),
            "sl_db",
            &format!("SELECT COUNT(*), COALESCE(SUM(id), 0) FROM t{k} WHERE v LIKE 'b%'"),
        )
        .await;
        let r = first_row(&v);
        assert_eq!((num(&r[0]), num(&r[1])), want, "t{k} after the moves: {v}");
    }

    assert!(
        ended_badly.is_empty(),
        "moves ended without leaving gw{from}: {ended_badly:?}"
    );
    assert_eq!(
        took.len(),
        moved.len(),
        "moves not done within {give_up:?}: done {took:?} of {moved:?}"
    );
    assert!(
        slowed > 0,
        "no log PUT waited: the moves didn't meet a slow location"
    );
    let last_done = last_done.unwrap();
    assert!(
        last_done <= bound,
        "{count} moves from gw{from} with a slow location took {last_done:?}, past \
         ceil({count}/2) * (2 * {CAP_SECS} s + {STEP_SLACK_SECS} s) + {TAIL_SECS} s = {bound:?}"
    );
}
