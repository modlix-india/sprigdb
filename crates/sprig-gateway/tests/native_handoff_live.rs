//! The native protocol on three nodes, live: a login through any node is
//! served by the node leading the tenant, and when that node stops, the
//! client's connection ends and a new login through the same node reaches
//! the new leader, with the data intact.
//!
//! The administrator (`<tenant>.app`, over the MySQL wire) creates database
//! `nathand` with table `t` and user `nathand_u`. Then, for each node:
//!
//! - a native login there as `nathand_u` (SCRAM-SHA-256; lz4, zstd or no
//!   compression, so the hand-off carries a compressed `AuthStart` too), a
//!   write and a read on a channel;
//! - the nodes' metrics: a node that doesn't lead the tenant counts the
//!   login `forwarded`, and the leader counts it `ok`.
//!
//! Then a connection through a node that doesn't lead holds an open channel
//! while the leader stops. The connection ends (with `Goaway`, or closed),
//! and a new login through the same node, retried until another node leads,
//! reads every row and writes one more. The stopped node starts again at
//! the end.
//!
//! ```sh
//! tools/live/stack.sh up 3 && tools/live/stack.sh tenant acme sprig-dev-app
//! eval "$(tools/live/stack.sh env acme sprig-dev-app | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_BIN=<target>/debug SPRIG_LIVE_PORT=<base port> SPRIG_OPS_STACK=$PWD/tools/live/stack.sh
//! cargo test -p sprig-gateway --test native_handoff_live -- --ignored --nocapture
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    missing_docs,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::time::{Duration, Instant};

use bytes::BytesMut;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use sprig_proto_mongo::scram::ScramClient;
use sprig_proto_native::frame::{Compression, Frame, FrameCodec, Kind, PREFACE};
use sprig_proto_native::messages::{
    AuthChallenge, AuthResponse, AuthStart, ColumnType, Error, Goaway, Hello, OpenChannel, Request,
    ResultHeader, SqlRequest, Welcome, request, sql_request,
};
use sprig_proto_native::rows::{Value, WireType, decode_batch};
use sprig_testkit::skip;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const DB: &str = "nathand";
const USER: &str = "nathand_u";
const PW: &str = "Nathand-pw-1";

fn var(name: &str) -> String {
    skip::var(name).unwrap_or_else(|| {
        panic!("{name} is not set: a live test needs its environment (tools/live/README.md)")
    })
}

fn base() -> u64 {
    var("SPRIG_LIVE_PORT").parse().unwrap()
}

/// Node `n`'s native listener, as `stack.sh env` prints it.
fn native(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_NATIVE"))
}

fn stack(args: &[&str]) {
    let st = std::process::Command::new("bash")
        .arg(var("SPRIG_OPS_STACK"))
        .args(args)
        .status()
        .expect("stack.sh");
    assert!(st.success(), "stack.sh {args:?}");
}

fn sprigctl(args: &[&str]) -> String {
    let out = std::process::Command::new(format!("{}/sprigctl", var("SPRIG_LIVE_BIN")))
        .arg("--endpoint")
        .arg(var("SPRIG_LIVE_ADMIN"))
        .args(args)
        .output()
        .expect("sprigctl runs");
    assert!(
        out.status.success(),
        "sprigctl {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// A plain `GET` of `path` at `addr`: the body, empty when nothing answers.
async fn http_get(addr: &str, path: &str) -> String {
    let Ok(Ok(mut s)) =
        tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr)).await
    else {
        return String::new();
    };
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    if s.write_all(req.as_bytes()).await.is_err() {
        return String::new();
    }
    let mut out = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(10), s.read_to_end(&mut out)).await;
    let text = String::from_utf8_lossy(&out);
    text.split_once("\r\n\r\n")
        .map_or_else(String::new, |(_, b)| b.to_owned())
}

/// The leader of `unit` as node `n` knows it.
async fn leader_of(n: u64, unit: u64) -> Option<u64> {
    let body = http_get(
        &format!("127.0.0.1:{}", base() + 100 * n + 1),
        "/admin/v1/engine/units",
    )
    .await;
    let v: serde_json::Value = serde_json::from_str(&body).ok()?;
    v["units"]
        .as_array()?
        .iter()
        .find(|u| u["unit"].as_u64() == Some(unit))
        .and_then(|u| u["leader"].as_u64())
}

/// `metric` on node `n`, summed over its label sets that contain every
/// one of `labels`.
async fn metric(n: u64, metric: &str, labels: &[&str]) -> f64 {
    let text = http_get(&format!("127.0.0.1:{}", base() + 90 + n), "/metrics").await;
    let mut sum = 0.0;
    for l in text.lines() {
        let Some((name, v)) = l.rsplit_once(' ') else {
            continue;
        };
        if (name == metric || name.starts_with(&format!("{metric}{{")))
            && labels.iter().all(|x| name.contains(x))
        {
            sum += v.parse::<f64>().unwrap_or(0.0);
        }
    }
    sum
}

/// A native connection with channel 1 open in `nathand`.
struct Native {
    s: TcpStream,
    buf: BytesMut,
    codec: FrameCodec,
    next_id: u32,
}

impl Native {
    async fn send(&mut self, f: &Frame) -> Result<(), String> {
        let mut b = BytesMut::new();
        self.codec.encode(f, &mut b).map_err(|e| e.to_string())?;
        self.s.write_all(&b).await.map_err(|e| e.to_string())
    }

    /// The next frame; `None` when the server closed the connection.
    async fn frame(&mut self, within: Duration) -> Option<Frame> {
        let deadline = Instant::now() + within;
        loop {
            if let Some(f) = self.codec.decode(&mut self.buf).unwrap() {
                return Some(f);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            let Ok(read) = tokio::time::timeout(left, self.s.read_buf(&mut self.buf)).await else {
                panic!("no frame within {within:?}");
            };
            if !matches!(read, Ok(n) if n > 0) {
                return None;
            }
        }
    }

    async fn must_frame(&mut self) -> Result<Frame, String> {
        self.frame(Duration::from_secs(30))
            .await
            .ok_or_else(|| "the server closed the connection".to_owned())
    }

    /// Preface, Hello (asking for `compression`), SCRAM-SHA-256 as
    /// `<tenant>.nathand_u`, channel 1 in `nathand`.
    async fn login(addr: &str, compression: Option<&str>) -> Result<Self, String> {
        let s = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(addr))
            .await
            .map_err(|_| format!("connect {addr}: timed out"))?
            .map_err(|e| format!("connect {addr}: {e}"))?;
        let mut n = Self {
            s,
            buf: BytesMut::new(),
            codec: FrameCodec::default(),
            next_id: 1,
        };
        n.s.write_all(&PREFACE).await.map_err(|e| e.to_string())?;
        let hello = Hello {
            min_version: 1,
            max_version: 1,
            driver_name: "native_handoff_live".into(),
            compression: compression.into_iter().map(str::to_owned).collect(),
            ..Hello::default()
        };
        n.send(&Frame::message(Kind::Hello, 0, 1, &hello)).await?;
        let w = n.must_frame().await?;
        if w.kind != Kind::Welcome {
            return Err(format!("Hello answered {}", describe(&w)));
        }
        let welcome: Welcome = w.decode().unwrap();
        let chosen = Compression::from_name(&welcome.compression).unwrap_or_default();
        assert_eq!(
            chosen.name(),
            compression.unwrap_or(""),
            "the codec asked for"
        );
        n.codec.set_compression(chosen);
        let login = format!("{}.{USER}", var("SPRIG_LIVE_TENANT"));
        let mut scram = ScramClient::new(&login, PW.as_bytes(), "nathandnonce0123456789");
        let start = AuthStart {
            mechanism: "SCRAM-SHA-256".into(),
            login: login.clone(),
            payload: scram.first(),
        };
        n.send(&Frame::message(Kind::AuthStart, 0, 2, &start))
            .await?;
        let c = n.must_frame().await?;
        if c.kind != Kind::AuthChallenge {
            return Err(format!("AuthStart answered {}", describe(&c)));
        }
        let ch: AuthChallenge = c.decode().unwrap();
        let fin = scram.finish(&ch.payload).map_err(|e| format!("{e:?}"))?;
        n.send(&Frame::message(
            Kind::AuthResponse,
            0,
            2,
            &AuthResponse { payload: fin },
        ))
        .await?;
        let ok = n.must_frame().await?;
        if ok.kind != Kind::AuthOk {
            return Err(format!("AuthResponse answered {}", describe(&ok)));
        }
        let open = Request {
            body: Some(request::Body::OpenChannel(OpenChannel {
                channel: 1,
                database: DB.into(),
                ..OpenChannel::default()
            })),
            ..Request::default()
        };
        n.send(&Frame::message(Kind::Request, 0, 3, &open)).await?;
        let d = n.must_frame().await?;
        if d.kind != Kind::Done {
            return Err(format!("open_channel answered {}", describe(&d)));
        }
        Ok(n)
    }

    /// Runs `sql` on channel 1: its rows, or its error.
    async fn run(&mut self, sql: &str) -> Result<Vec<Vec<Value>>, String> {
        let id = self.next_id;
        self.next_id += 1;
        let req = Request {
            body: Some(request::Body::Sql(SqlRequest {
                op: Some(sql_request::Op::Query(sql.into())),
                ..SqlRequest::default()
            })),
            ..Request::default()
        };
        self.send(&Frame::message(Kind::Request, 1, id, &req))
            .await?;
        let mut types: Vec<WireType> = Vec::new();
        let mut rows = Vec::new();
        loop {
            let f = self.must_frame().await?;
            match f.kind {
                Kind::ResultHeader => {
                    let h: ResultHeader = f.decode().unwrap();
                    types = h
                        .columns
                        .iter()
                        .map(|c| ColumnType::try_from(c.r#type).unwrap().wire().unwrap())
                        .collect();
                }
                Kind::RowBatch => rows.extend(decode_batch(&types, &f.body).unwrap()),
                Kind::Error => return Err(format!("{sql}: {}", describe(&f))),
                Kind::Done if f.last => return Ok(rows),
                Kind::Done => {}
                other => return Err(format!("{sql}: unexpected {other:?}")),
            }
        }
    }

    /// Reads until the connection ends: the `Goaway` reason it sent, if
    /// any.
    async fn until_end(&mut self, within: Duration) -> Option<Error> {
        let mut reason = None;
        while let Some(f) = self.frame(within).await {
            if f.kind == Kind::Goaway {
                reason = f.decode::<Goaway>().ok().and_then(|g| g.reason);
            }
        }
        reason
    }
}

fn describe(f: &Frame) -> String {
    if f.kind == Kind::Error
        && let Ok(e) = f.decode::<Error>()
    {
        return format!("error {} {}: {}", e.code, e.name, e.message);
    }
    format!("{:?}", f.kind)
}

fn count(rows: &[Vec<Value>]) -> i64 {
    match rows.first().and_then(|r| r.first()) {
        Some(Value::Int(n)) => *n,
        Some(Value::UInt(n)) => i64::try_from(*n).unwrap(),
        other => panic!("not a count: {other:?}"),
    }
}

async fn admin() -> Conn {
    let addr = var("SPRIG_LIVE_GW1_MYSQL");
    let (host, port) = addr.split_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .prefer_socket(false)
        .stmt_cache_size(0)
        .ssl_opts(SslOpts::default().with_danger_accept_invalid_certs(true));
    Conn::new(opts).await.expect("the administrator's login")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs `stack.sh up 3`, SPRIG_LIVE_PORT, SPRIG_LIVE_GW<n>_NATIVE, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_ADMIN, SPRIG_LIVE_BIN, SPRIG_OPS_STACK; tools/live/README.md"]
async fn logins_reach_the_leader_through_any_node_and_follow_it_when_it_moves() {
    let t = var("SPRIG_LIVE_TENANT");
    let show: serde_json::Value =
        serde_json::from_str(sprigctl(&["-o", "json", "tenant", "show", &t]).trim()).unwrap();
    let tenant = show["tenant_id"]
        .as_u64()
        .or_else(|| show["id"].as_u64())
        .expect("the tenant's id");

    let mut a = admin().await;
    for s in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("DROP USER IF EXISTS '{USER}'@'%'"),
        format!("CREATE DATABASE {DB}"),
        format!("CREATE TABLE {DB}.t (id INT PRIMARY KEY, node INT)"),
        format!("CREATE USER '{USER}'@'%' IDENTIFIED BY '{PW}'"),
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {DB}.* TO '{USER}'@'%'"),
    ] {
        a.query_drop(&s)
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }

    let mut leader = None;
    for _ in 0..120 {
        leader = leader_of(1, tenant).await;
        if leader.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let l1 = leader.expect("the tenant's leader");
    println!("tenant {t} ({tenant}) is led by node {l1}");

    // A login through each node, served by the leader.
    let codecs = [Some("lz4"), Some("zstd"), None];
    for n in 1..=3u64 {
        let codec = codecs[usize::try_from(n - 1).unwrap()];
        let forwarded = |k| metric(k, "sprig_native_logins_total", &["result=\"forwarded\""]);
        let served = || metric(l1, "sprig_native_logins_total", &["result=\"ok\""]);
        let (fwd0, ok0) = (forwarded(n).await, served().await);
        let mut c = Native::login(&native(n), codec)
            .await
            .unwrap_or_else(|e| panic!("login through node {n} ({codec:?}): {e}"));
        c.run(&format!("INSERT INTO t VALUES ({n}, {n})"))
            .await
            .unwrap();
        let rows = c.run("SELECT COUNT(*) FROM t").await.unwrap();
        assert_eq!(count(&rows), i64::try_from(n).unwrap(), "through node {n}");
        let (fwd1, ok1) = (forwarded(n).await, served().await);
        println!(
            "node {n} ({codec:?}): forwarded {fwd0} -> {fwd1}, served on node {l1} {ok0} -> {ok1}"
        );
        // The client's Hello reaches the serving node's session, handed
        // over or not.
        let attrs = c
            .run(
                "SELECT ATTR_VALUE FROM performance_schema.session_connect_attrs \
                 WHERE ATTR_NAME = '_client_name'",
            )
            .await
            .unwrap();
        println!("node {n}: attrs {attrs:?}");
        assert_eq!(attrs, vec![vec![Value::Text("native_handoff_live".into())]]);
        if n == l1 {
            assert!(
                (fwd1 - fwd0).abs() < f64::EPSILON,
                "the leader serves its own logins"
            );
        } else {
            assert!(
                (fwd1 - fwd0 - 1.0).abs() < f64::EPSILON,
                "node {n} handed the login on"
            );
        }
        assert!(ok1 >= ok0 + 1.0, "the leader logged it in");
    }

    // The leader stops while a connection through another node is open.
    let f = (1..=3u64).find(|n| *n != l1).unwrap();
    let mut held = Native::login(&native(f), Some("lz4")).await.unwrap();
    assert_eq!(count(&held.run("SELECT COUNT(*) FROM t").await.unwrap()), 3);
    stack(&["stop", &format!("gw{l1}")]);
    let end = held.until_end(Duration::from_secs(90)).await;
    println!("the held connection ended: Goaway {end:?}");
    if let Some(reason) = end {
        let code = reason.code;
        assert!(
            [39_000, 39_502].contains(&code),
            "Goaway {code}: draining or moved"
        );
        // A move may name the new leader's native listener: never the
        // stopped node's.
        println!("leader hint: {:?}", reason.leader);
        if code == 39_502 && !reason.leader.is_empty() {
            let others: Vec<String> = (1..=3u64).filter(|n| *n != l1).map(native).collect();
            assert!(
                others.contains(&reason.leader),
                "{} in {others:?}",
                reason.leader
            );
        }
    }

    // A new login through the same node reaches the new leader.
    let deadline = Instant::now() + Duration::from_secs(180);
    let (mut c, rows) = loop {
        match Native::login(&native(f), None).await {
            Ok(mut c) => match c.run("SELECT COUNT(*) FROM t").await {
                Ok(rows) => break (c, rows),
                Err(e) => println!("read through node {f}: {e}"),
            },
            Err(e) => println!("login through node {f}: {e}"),
        }
        assert!(
            Instant::now() < deadline,
            "no login through node {f} after the move"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    assert_eq!(count(&rows), 3, "every row survived the move");
    c.run("INSERT INTO t VALUES (10, 10)").await.unwrap();
    let mut l2 = None;
    for _ in 0..60 {
        l2 = leader_of(f, tenant).await.filter(|l| *l != l1);
        if l2.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!("node {} leads now", l2.expect("a new leader"));
    assert_eq!(count(&c.run("SELECT COUNT(*) FROM t").await.unwrap()), 4);
    drop(c);

    stack(&["start", &format!("gw{l1}")]);
    let mut a = admin().await;
    for s in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("DROP USER IF EXISTS '{USER}'@'%'"),
    ] {
        let _ = a.query_drop(&s).await;
    }
}
