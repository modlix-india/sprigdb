//! Key-value writes in SQL (`CALL sprig.kv_*`, SE1920–SE1925) against the
//! same writes over RESP and the `KeyValue` API, live on the stack of
//! `tools/live/stack.sh`.
//!
//! - **Redis databases** (`redis.db3`): one script of writes (every type,
//!   expiry set, changed and removed, counters, pops, deletes, a wide hash,
//!   a binary value, refused commands) runs three times, on three key
//!   prefixes: over RESP (port 6379's protocol), as `CALL sprig.kv_*` on
//!   the MySQL port, and on the native port (54726's protocol). Every
//!   reply must agree (a Redis error and its SQL error number), and so must
//!   what is left: type, encoding, value, element counts, expiry (exactly
//!   for an absolute one), the SQL relations' rows, and the keyspace events
//!   each write sent, in order.
//! - **Namespaces**: the same script on two namespaces, through the API's
//!   `Exec` and through SQL; entries (type, value, expiry, a version that
//!   moves with each write and that `Put`'s `if_version` accepts) and the
//!   SQL relations must agree.
//! - **Transactions**: a call inside `BEGIN` is seen by the transaction's
//!   own reads, by nobody else until `COMMIT`, not at all after `ROLLBACK`;
//!   a Redis write of a key the transaction wrote waits for it; under
//!   `autocommit = 0` the call opens the transaction.
//! - **Prepared calls**: `CALL sprig.kv_set(?, ?, ?)` prepared on both SQL
//!   ports.
//! - **Rights and row-level security**: a key policy on `redis.db3`
//!   (each user's own prefix) binds the calls as it binds RESP: the same
//!   answers to the same writes from the same user (39363 outside the
//!   prefix, deletes of hidden keys deleting nothing), on both SQL ports;
//!   a user without rights gets 1142 (RESP: NOPERM).
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test kv_sql_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use base64::Engine as _;
use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};
use serde_json::{Value as Json, json};
use sprig_proto_mongo::scram::ScramClient;
use sprig_proto_native::frame::{Frame, FrameCodec, Kind, PREFACE};
use sprig_proto_native::messages::{
    AuthChallenge, AuthOk, AuthResponse, AuthStart, ColumnType, Done, Error, Hello, OpenChannel,
    Request, ResultHeader, SqlRequest, request, sql_request,
};
use sprig_proto_native::rows::{RowEncoder, Value, WireType, decode_batch};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// The Redis database the script writes.
const DB: u32 = 3;
const TARGET: &str = "redis.db3";
/// The namespaces' database.
const NSDB: &str = "kvsql_ns";
const PW: &str = "Kvsql-pw-1";

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set: see tools/live/README.md"))
}

fn tenant() -> String {
    var("SPRIG_LIVE_TENANT")
}

fn admin() -> (String, String) {
    (var("SPRIG_LIVE_USER"), var("SPRIG_LIVE_PASSWORD"))
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

/// What a write answered, in a form RESP and SQL share.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Answer {
    /// Rows of the reply, as text (`NULL` for NULL / nil).
    Rows(Vec<String>),
    /// The error number (a RESP error mapped to the SQL number it stands
    /// for).
    Refused(u16),
    /// An SQL statement without a result set.
    Changed(u64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum R {
    Simple(String),
    Err(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Arr(Option<Vec<R>>),
}

impl R {
    fn text(&self) -> String {
        match self {
            R::Simple(s) | R::Err(s) => s.clone(),
            R::Int(i) => i.to_string(),
            R::Bulk(Some(b)) => String::from_utf8_lossy(b).into_owned(),
            R::Bulk(None) | R::Arr(None) => "NULL".into(),
            R::Arr(Some(v)) => {
                format!("[{}]", v.iter().map(R::text).collect::<Vec<_>>().join(", "))
            }
        }
    }

    fn rows(&self, out: &mut Vec<String>) {
        match self {
            R::Arr(Some(v)) => v.iter().for_each(|x| x.rows(out)),
            other => out.push(other.text()),
        }
    }

    /// The answer an SQL call gives for this reply.
    fn answer(&self) -> Answer {
        match self {
            R::Err(e) => Answer::Refused(resp_code(e)),
            other => {
                let mut v = Vec::new();
                other.rows(&mut v);
                Answer::Rows(v)
            }
        }
    }
}

/// The SQL error number a RESP error stands for.
fn resp_code(e: &str) -> u16 {
    if e.starts_with("WRONGTYPE") {
        return 39730;
    }
    if e.starts_with("NOPERM") {
        return 1142;
    }
    if let Some(rest) = e.strip_prefix("SPRIG ")
        && let Some(n) = rest.split(' ').nth(1).and_then(|n| n.parse().ok())
    {
        return n;
    }
    39724
}

/// A plain RESP2 connection, binary-safe.
struct Resp {
    r: tokio::io::BufReader<TcpStream>,
}

impl Resp {
    async fn open(addr: &str, who: &str, pw: &str, db: u32) -> Self {
        let s = TcpStream::connect(addr).await.unwrap();
        let mut c = Self {
            r: tokio::io::BufReader::new(s),
        };
        let auth = c.cmd(&[b"AUTH", who.as_bytes(), pw.as_bytes()]).await;
        assert_eq!(auth, R::Simple("OK".into()), "AUTH {who}");
        assert_eq!(
            c.cmd(&[b"SELECT", db.to_string().as_bytes()]).await,
            R::Simple("OK".into())
        );
        c
    }

    async fn send(&mut self, cmd: &[&[u8]]) {
        let mut out = format!("*{}\r\n", cmd.len()).into_bytes();
        for a in cmd {
            out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            out.extend_from_slice(a);
            out.extend_from_slice(b"\r\n");
        }
        self.r.get_mut().write_all(&out).await.unwrap();
    }

    async fn cmd(&mut self, cmd: &[&[u8]]) -> R {
        self.send(cmd).await;
        self.read(Duration::from_secs(30)).await.expect("a reply")
    }

    async fn words(&mut self, s: &str) -> R {
        let parts: Vec<&[u8]> = s.split(' ').map(str::as_bytes).collect();
        self.cmd(&parts).await
    }

    async fn line(&mut self, wait: Duration) -> Option<String> {
        let mut l = String::new();
        match tokio::time::timeout(wait, self.r.read_line(&mut l)).await {
            Ok(Ok(n)) if n > 0 => Some(l.trim_end_matches(['\r', '\n']).to_owned()),
            Ok(_) => panic!("the Redis connection closed"),
            Err(_) => None,
        }
    }

    fn read(
        &mut self,
        wait: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<R>> + Send + '_>> {
        Box::pin(async move {
            let l = self.line(wait).await?;
            let (t, rest) = l.split_at(1);
            Some(match t {
                "+" => R::Simple(rest.to_owned()),
                "-" => R::Err(rest.to_owned()),
                ":" => R::Int(rest.parse().unwrap()),
                "$" => {
                    let n: i64 = rest.parse().unwrap();
                    if n < 0 {
                        R::Bulk(None)
                    } else {
                        let mut b = vec![0; usize::try_from(n).unwrap() + 2];
                        self.r.read_exact(&mut b).await.unwrap();
                        b.truncate(b.len() - 2);
                        R::Bulk(Some(b))
                    }
                }
                "*" => {
                    let n: i64 = rest.parse().unwrap();
                    if n < 0 {
                        R::Arr(None)
                    } else {
                        let mut v = Vec::new();
                        for _ in 0..n {
                            v.push(self.read(Duration::from_secs(30)).await.unwrap());
                        }
                        R::Arr(Some(v))
                    }
                }
                other => panic!("unknown RESP type {other}"),
            })
        })
    }
}

fn mysql_text(v: &mysql_async::Value) -> String {
    use mysql_async::Value as V;
    match v {
        V::NULL => "NULL".into(),
        V::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        V::Int(i) => i.to_string(),
        V::UInt(i) => i.to_string(),
        V::Float(f) => f.to_string(),
        V::Double(f) => f.to_string(),
        other => format!("{other:?}"),
    }
}

fn native_text(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Int(i) => i.to_string(),
        Value::UInt(i) => i.to_string(),
        Value::Float32(f) => f.to_string(),
        Value::Float64(f) => f.to_string(),
        Value::Text(s) => s.clone(),
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        other => format!("{other:?}"),
    }
}

/// A MySQL-wire session.
struct Wire(Conn);

impl Wire {
    async fn login(addr: &str, user: &str, pw: &str) -> Self {
        let (host, port) = addr.split_once(':').unwrap();
        let opts = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(user.to_owned()))
            .pass(Some(pw))
            .prefer_socket(false)
            .stmt_cache_size(0)
            .ssl_opts(SslOpts::default().with_danger_accept_invalid_certs(true));
        Self(
            Conn::new(opts)
                .await
                .unwrap_or_else(|e| panic!("login {user} at {addr}: {e}")),
        )
    }

    fn code(e: &mysql_async::Error) -> u16 {
        match e {
            mysql_async::Error::Server(s) => s.code,
            other => panic!("not a server error: {other}"),
        }
    }

    async fn run(&mut self, sql: &str) -> Answer {
        match self.0.query_iter(sql).await {
            Err(e) => Answer::Refused(Self::code(&e)),
            Ok(mut r) => {
                let has_rows = r.columns().is_some_and(|c| !c.is_empty());
                let rows: Vec<Row> = match r.collect().await {
                    Ok(rows) => rows,
                    Err(e) => return Answer::Refused(Self::code(&e)),
                };
                let affected = r.affected_rows();
                drop(r);
                if has_rows {
                    Answer::Rows(
                        rows.iter()
                            .map(|row| {
                                (0..row.len())
                                    .map(|i| {
                                        row.as_ref(i).map_or_else(|| "NULL".into(), mysql_text)
                                    })
                                    .collect::<Vec<_>>()
                                    .join("|")
                            })
                            .collect(),
                    )
                } else {
                    Answer::Changed(affected)
                }
            }
        }
    }

    async fn ok(&mut self, sql: &str) {
        self.0
            .query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn prepared(&mut self, sql: &str, params: Vec<mysql_async::Value>) -> Answer {
        let stmt = match self.0.prep(sql).await {
            Ok(s) => s,
            Err(e) => return Answer::Refused(Self::code(&e)),
        };
        let out = match self.0.exec_iter(&stmt, params).await {
            Err(e) => Answer::Refused(Self::code(&e)),
            Ok(mut r) => match r.collect::<Row>().await {
                Err(e) => Answer::Refused(Self::code(&e)),
                Ok(rows) => Answer::Rows(
                    rows.iter()
                        .map(|row| {
                            (0..row.len())
                                .map(|i| row.as_ref(i).map_or_else(|| "NULL".into(), mysql_text))
                                .collect::<Vec<_>>()
                                .join("|")
                        })
                        .collect(),
                ),
            },
        };
        let _ = self.0.close(stmt).await;
        out
    }
}

/// A native-protocol session: one connection, channel 1.
struct Native {
    s: TcpStream,
    buf: BytesMut,
    codec: FrameCodec,
    next_id: u32,
}

fn describe(f: &Frame) -> String {
    if f.kind == Kind::Error
        && let Ok(e) = f.decode::<Error>()
    {
        return format!("error {} {}: {}", e.code, e.name, e.message);
    }
    format!("{:?}", f.kind)
}

impl Native {
    async fn send(&mut self, f: &Frame) {
        let mut b = BytesMut::new();
        self.codec.encode(f, &mut b).unwrap();
        self.s.write_all(&b).await.unwrap();
    }

    async fn frame(&mut self) -> Frame {
        loop {
            if let Some(f) = self.codec.decode(&mut self.buf).unwrap() {
                return f;
            }
            let n = tokio::time::timeout(Duration::from_secs(60), self.s.read_buf(&mut self.buf))
                .await
                .expect("a frame within 60 s")
                .unwrap();
            assert!(n > 0, "the server closed the connection");
        }
    }

    /// Preface, Hello, SCRAM-SHA-256 as `login`, channel 1.
    async fn login(addr: &str, login: &str, pw: &str) -> Self {
        let s = TcpStream::connect(addr)
            .await
            .unwrap_or_else(|e| panic!("connect {addr}: {e}"));
        let mut n = Self {
            s,
            buf: BytesMut::new(),
            codec: FrameCodec::default(),
            next_id: 1,
        };
        n.s.write_all(&PREFACE).await.unwrap();
        let hello = Hello {
            min_version: 1,
            max_version: 1,
            driver_name: "kv_sql_live".into(),
            ..Hello::default()
        };
        n.send(&Frame::message(Kind::Hello, 0, 1, &hello)).await;
        let w = n.frame().await;
        assert_eq!(w.kind, Kind::Welcome, "{w:?}");
        let mut scram = ScramClient::new(login, pw.as_bytes(), "kvsqlnonce0123456789ab");
        let start = AuthStart {
            mechanism: "SCRAM-SHA-256".into(),
            login: login.to_owned(),
            payload: scram.first(),
        };
        n.send(&Frame::message(Kind::AuthStart, 0, 2, &start)).await;
        let c = n.frame().await;
        assert_eq!(
            c.kind,
            Kind::AuthChallenge,
            "login {login}: {}",
            describe(&c)
        );
        let ch: AuthChallenge = c.decode().unwrap();
        let fin = scram.finish(&ch.payload).unwrap();
        n.send(&Frame::message(
            Kind::AuthResponse,
            0,
            2,
            &AuthResponse { payload: fin },
        ))
        .await;
        let ok = n.frame().await;
        assert_eq!(ok.kind, Kind::AuthOk, "login {login}: {}", describe(&ok));
        let m: AuthOk = ok.decode().unwrap();
        assert!(scram.verify(&m.payload), "the server proved itself");
        let open = Request {
            body: Some(request::Body::OpenChannel(OpenChannel {
                channel: 1,
                ..OpenChannel::default()
            })),
            ..Request::default()
        };
        n.send(&Frame::message(Kind::Request, 0, 3, &open)).await;
        let d = n.frame().await;
        assert_eq!(
            d.kind,
            Kind::Done,
            "open channel as {login}: {}",
            describe(&d)
        );
        n
    }

    async fn request(
        &mut self,
        op: sql_request::Op,
        types: Vec<WireType>,
        params: Vec<Value>,
    ) -> (Answer, u32) {
        let id = self.next_id;
        self.next_id += 1;
        let mut sql = SqlRequest {
            op: Some(op),
            ..SqlRequest::default()
        };
        if !types.is_empty() {
            let mut enc = RowEncoder::new(types.clone());
            enc.push(&params).unwrap();
            sql.param_types = types
                .iter()
                .map(|t| i32::from(ColumnType::from_wire(*t)))
                .collect();
            sql.params = enc.finish().to_vec();
        }
        let req = Request {
            body: Some(request::Body::Sql(sql)),
            ..Request::default()
        };
        self.send(&Frame::message(Kind::Request, 1, id, &req)).await;
        let mut types = Vec::new();
        let mut header = false;
        let mut rows = Vec::new();
        loop {
            let f = self.frame().await;
            assert_eq!((f.channel, f.request), (1, id), "{}", describe(&f));
            match f.kind {
                Kind::ResultHeader => {
                    let h: ResultHeader = f.decode().unwrap();
                    types = h
                        .columns
                        .iter()
                        .map(|c| ColumnType::try_from(c.r#type).unwrap().wire().unwrap())
                        .collect();
                    header = !h.columns.is_empty();
                }
                Kind::RowBatch => {
                    for r in decode_batch(&types, &f.body).unwrap() {
                        rows.push(r.iter().map(native_text).collect::<Vec<_>>().join("|"));
                    }
                }
                Kind::Error => {
                    let e: Error = f.decode().unwrap();
                    return (Answer::Refused(u16::try_from(e.code).unwrap()), 0);
                }
                Kind::Done if f.last => {
                    let d: Done = f.decode().unwrap();
                    let answer = if header {
                        Answer::Rows(rows)
                    } else {
                        Answer::Changed(d.affected_rows)
                    };
                    return (answer, d.statement_id);
                }
                Kind::Done => {}
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    async fn run(&mut self, sql: &str) -> Answer {
        self.request(sql_request::Op::Query(sql.into()), Vec::new(), Vec::new())
            .await
            .0
    }

    async fn prepared(&mut self, sql: &str, types: Vec<WireType>, params: Vec<Value>) -> Answer {
        let (prep, stmt) = self
            .request(sql_request::Op::Prepare(sql.into()), Vec::new(), Vec::new())
            .await;
        if let Answer::Refused(_) = prep {
            return prep;
        }
        let (answer, _) = self
            .request(sql_request::Op::Execute(stmt), types, params)
            .await;
        let _ = self
            .request(sql_request::Op::Close(stmt), Vec::new(), Vec::new())
            .await;
        answer
    }
}

type Http = Client<HttpConnector, Full<Bytes>>;

async fn api(h: &Http, ns: &str, rpc: &str, body: &Json) -> (u16, Json) {
    let (u, p) = admin();
    let req = hyper::Request::builder()
        .method("POST")
        .uri(format!(
            "http://{}/v1/databases/{NSDB}/namespaces/{ns}:{rpc}",
            var("SPRIG_LIVE_GW1_HTTP")
        ))
        .header("content-type", "application/json")
        .header(
            "authorization",
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"))
            ),
        )
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    match h.request(req).await {
        Ok(r) => {
            let st = r.status().as_u16();
            let b = r.into_body().collect().await.unwrap().to_bytes();
            (
                st,
                serde_json::from_slice(&b)
                    .unwrap_or_else(|_| Json::String(String::from_utf8_lossy(&b).into_owned())),
            )
        }
        Err(e) => (0, Json::String(e.to_string())),
    }
}

// ---------------------------------------------------------------------------
// The script
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Checks {
    n: usize,
    failed: Vec<String>,
}

impl Checks {
    fn same<T: PartialEq + std::fmt::Debug>(&mut self, what: &str, a: &T, b: &T) {
        self.n += 1;
        if a != b {
            let m = format!("{what}\n    one:   {a:?}\n    other: {b:?}");
            eprintln!("FAIL {m}");
            self.failed.push(m);
        }
    }

    fn ok(&mut self, what: &str, pass: bool, detail: impl FnOnce() -> String) {
        self.n += 1;
        if !pass {
            let m = format!("{what}: {}", detail());
            eprintln!("FAIL {m}");
            self.failed.push(m);
        }
    }

    fn finish(self, name: &str) {
        eprintln!("{name}: {} checks, {} failed", self.n, self.failed.len());
        assert!(
            self.failed.is_empty(),
            "{} of {} checks failed:\n{}",
            self.failed.len(),
            self.n,
            self.failed.join("\n")
        );
    }
}

/// An absolute expiry, ms since the epoch, an hour from now.
fn at_ms() -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    u64::try_from(now).unwrap() / 1000 * 1000 + 3_600_000
}

/// One write: the procedure call (after `CALL sprig.`) and the Redis
/// command, `{t}` the target, `{k}` the key prefix, `{at}` an absolute
/// expiry.
struct Op {
    sql: String,
    resp: Vec<Vec<u8>>,
}

fn op(sql: &str, resp: &str) -> Op {
    Op {
        sql: sql.to_owned(),
        resp: resp.split(' ').map(|w| w.as_bytes().to_vec()).collect(),
    }
}

fn script() -> Vec<Op> {
    let mut v = vec![
        op("kv_set('{t}', '{k}s1', 'hello')", "SET {k}s1 hello"),
        op("kv_set('{t}', '{k}s2', 'v', 60000)", "SET {k}s2 v PX 60000"),
        op("kv_set('{t}', '{k}s2', 'w', NULL, 'xx')", "SET {k}s2 w XX"),
        op("kv_set('{t}', '{k}s3', 'x', NULL, 'nx')", "SET {k}s3 x NX"),
        op("kv_set('{t}', '{k}s3', 'y', NULL, 'nx')", "SET {k}s3 y NX"),
        op("kv_set('{t}', '{k}s4', 'z', 90000)", "SET {k}s4 z PX 90000"),
        op("kv_append('{t}', '{k}s1', '_world')", "APPEND {k}s1 _world"),
        op("kv_incr('{t}', '{k}n1')", "INCRBY {k}n1 1"),
        op("kv_incr('{t}', '{k}n1', -7)", "INCRBY {k}n1 -7"),
        op(
            "kv_incrbyfloat('{t}', '{k}f1', 2.5)",
            "INCRBYFLOAT {k}f1 2.5",
        ),
        op("kv_expire('{t}', '{k}s1', 120000)", "PEXPIRE {k}s1 120000"),
        op(
            "kv_expire('{t}', '{k}s1', 1000, 'gt')",
            "PEXPIRE {k}s1 1000 GT",
        ),
        op("kv_expireat('{t}', '{k}s3', {at})", "PEXPIREAT {k}s3 {at}"),
        op("kv_persist('{t}', '{k}s4')", "PERSIST {k}s4"),
        op(
            "kv_hset('{t}', '{k}h1', 'a', '1', 'b', '2', 'c', '3')",
            "HSET {k}h1 a 1 b 2 c 3",
        ),
        op("kv_hset('{t}', '{k}h1', 'a', '9')", "HSET {k}h1 a 9"),
        op("kv_hdel('{t}', '{k}h1', 'b', 'zz')", "HDEL {k}h1 b zz"),
        op("kv_hincr('{t}', '{k}h1', 'c', 10)", "HINCRBY {k}h1 c 10"),
        op("kv_hincr('{t}', '{k}h1', 'd')", "HINCRBY {k}h1 d 1"),
        op(
            "kv_lpush('{t}', '{k}l1', 'a', 'b', 'c')",
            "LPUSH {k}l1 a b c",
        ),
        op("kv_rpush('{t}', '{k}l1', 'd', 'e')", "RPUSH {k}l1 d e"),
        op("kv_lpop('{t}', '{k}l1')", "LPOP {k}l1"),
        op("kv_rpop('{t}', '{k}l1', 2)", "RPOP {k}l1 2"),
        op("kv_lpop('{t}', '{k}nolist')", "LPOP {k}nolist"),
        op("kv_sadd('{t}', '{k}si', 1, 2, 3)", "SADD {k}si 1 2 3"),
        op(
            "kv_sadd('{t}', '{k}st', 'a', 'b', 'c', 'd')",
            "SADD {k}st a b c d",
        ),
        op("kv_srem('{t}', '{k}st', 'b', 'q')", "SREM {k}st b q"),
        op(
            "kv_zadd('{t}', '{k}zs', 1, 'a', 2, 'b', 3, 'c')",
            "ZADD {k}zs 1 a 2 b 3 c",
        ),
        op("kv_zadd('{t}', '{k}zs', 5, 'a')", "ZADD {k}zs 5 a"),
        op("kv_zincr('{t}', '{k}zs', 2.5, 'b')", "ZINCRBY {k}zs 2.5 b"),
        op("kv_zrem('{t}', '{k}zs', 'c', 'q')", "ZREM {k}zs c q"),
        op("kv_set('{t}', '{k}gone', 'x')", "SET {k}gone x"),
        op("kv_del('{t}', '{k}gone', '{k}none')", "DEL {k}gone {k}none"),
        // Refused: a wrong type, not a number, a bad expiry.
        op("kv_incr('{t}', '{k}h1')", "INCRBY {k}h1 1"),
        op("kv_incr('{t}', '{k}s1', 'x')", "INCRBY {k}s1 x"),
        op("kv_set('{t}', '{k}s5', 'v', 0)", "SET {k}s5 v PX 0"),
        op("kv_lpush('{t}', '{k}s1', 'x')", "LPUSH {k}s1 x"),
    ];
    // A hash past the inline encoding.
    let mut sql = "kv_hset('{t}', '{k}big'".to_owned();
    let mut resp = "HSET {k}big".to_owned();
    for i in 0..150 {
        write!(sql, ", 'f{i}', 'value-{i}'").unwrap();
        write!(resp, " f{i} value-{i}").unwrap();
    }
    sql.push(')');
    v.push(op(&sql, &resp));
    // A binary value.
    v.push(Op {
        sql: "kv_set('{t}', '{k}bin', x'00ff0d0a20')".into(),
        resp: vec![
            b"SET".to_vec(),
            b"{k}bin".to_vec(),
            vec![0, 0xff, 0x0d, 0x0a, 0x20],
        ],
    });
    v
}

/// The keys the script leaves (and some it doesn't), by suffix.
const KEYS: &[&str] = &[
    "s1", "s2", "s3", "s4", "s5", "n1", "f1", "h1", "l1", "nolist", "si", "st", "zs", "gone",
    "big", "bin",
];

fn fill(s: &str, t: &str, k: &str, at: u64) -> String {
    s.replace("{t}", t)
        .replace("{k}", k)
        .replace("{at}", &at.to_string())
}

fn fill_resp(c: &[Vec<u8>], k: &str, at: u64) -> Vec<Vec<u8>> {
    c.iter()
        .map(|a| {
            if let Ok(s) = std::str::from_utf8(a) {
                fill(s, "", k, at).into_bytes()
            } else {
                a.clone()
            }
        })
        .collect()
}

/// Every observable of `key` over RESP (expiry to the second for a
/// relative one; `exact`: to the millisecond).
async fn resp_state(r: &mut Resp, key: &str) -> Vec<String> {
    let k = key.as_bytes();
    let kind = r.cmd(&[b"TYPE", k]).await.text();
    let mut out = vec![
        kind.clone(),
        r.cmd(&[b"OBJECT", b"ENCODING", k]).await.text(),
        r.cmd(&[b"EXISTS", k]).await.text(),
    ];
    let pttl = match r.cmd(&[b"PTTL", k]).await {
        R::Int(n) if n >= 0 => format!("ttl~{}", (n + 2500) / 5000),
        other => other.text(),
    };
    out.push(pttl);
    let read: Vec<&[u8]> = match kind.as_str() {
        "string" => vec![b"GET", k],
        "hash" => vec![b"HGETALL", k],
        "list" => vec![b"LRANGE", k, b"0", b"-1"],
        "set" => vec![b"SMEMBERS", k],
        "zset" => vec![b"ZRANGE", k, b"0", b"-1", b"WITHSCORES"],
        _ => Vec::new(),
    };
    if !read.is_empty() {
        let mut v = Vec::new();
        r.cmd(&read).await.rows(&mut v);
        if kind == "set" || kind == "hash" {
            if kind == "hash" {
                let mut pairs: Vec<String> = v.chunks(2).map(|c| c.join("=")).collect();
                pairs.sort();
                v = pairs;
            } else {
                v.sort();
            }
        }
        out.push(v.join(","));
    }
    for c in [&b"HLEN"[..], b"LLEN", b"SCARD", b"ZCARD", b"STRLEN"] {
        let n = r.cmd(&[c, k]).await;
        if let R::Int(n) = n {
            out.push(format!("{}={n}", String::from_utf8_lossy(c)));
        }
    }
    out
}

/// `key`'s rows in the SQL relations of database `db` (`table` the key
/// table): its key row, then its elements from each element relation.
async fn sql_state(w: &mut Wire, db: &str, table: &str, key: &str, exact_expiry: bool) -> Answer {
    let exp = if exact_expiry {
        "expires_at"
    } else {
        "expires_at IS NULL"
    };
    let k = key.replace('\'', "''");
    let mut rows = Vec::new();
    for q in [
        format!("SELECT type, HEX(v), {exp} FROM {db}.{table} WHERE k = '{k}'"),
        format!("SELECT field, HEX(value) FROM {db}.{table}__hash WHERE k = '{k}' ORDER BY field"),
        format!("SELECT idx, HEX(item) FROM {db}.{table}__list WHERE k = '{k}' ORDER BY idx"),
        format!("SELECT HEX(member) FROM {db}.{table}__set WHERE k = '{k}' ORDER BY member"),
        format!(
            "SELECT HEX(member), score, score_class FROM {db}.{table}__zset WHERE k = '{k}' ORDER BY member"
        ),
    ] {
        match w.run(&q).await {
            Answer::Rows(r) => {
                rows.push(format!("-- {}", r.len()));
                rows.extend(r);
            }
            other => return other,
        }
    }
    Answer::Rows(rows)
}

/// The keyspace events of database `DB` a subscriber sees, per key, in
/// order: a raw connection subscribed to `__keyspace@3__:<prefix>*`.
struct Events {
    r: Resp,
}

impl Events {
    async fn open(addr: &str, prefix: &str) -> Self {
        let (u, p) = admin();
        let mut r = Resp::open(addr, &u, &p, DB).await;
        let pat = format!("__keyspace@{DB}__:{prefix}*");
        let ok = r.cmd(&[b"PSUBSCRIBE", pat.as_bytes()]).await;
        assert!(matches!(ok, R::Arr(Some(_))), "PSUBSCRIBE: {ok:?}");
        Self { r }
    }

    /// The events so far: key -> events, waiting `quiet` after the last.
    async fn take(&mut self, quiet: Duration) -> BTreeMap<String, Vec<String>> {
        let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
        while let Some(m) = self.r.read(quiet).await {
            if let R::Arr(Some(v)) = m
                && v.len() == 4
            {
                let ch = v[2].text();
                let key = ch.split_once(':').map_or(ch.clone(), |(_, k)| k.to_owned());
                out.entry(key).or_default().push(v[3].text());
            }
        }
        out
    }
}

/// The events of keys under `prefix`, by suffix.
fn by_suffix(ev: &BTreeMap<String, Vec<String>>, prefix: &str) -> BTreeMap<String, Vec<String>> {
    ev.iter()
        .filter_map(|(k, v)| k.strip_prefix(prefix).map(|s| (s.to_owned(), v.clone())))
        .collect()
}

#[ignore = "live: needs the stack of tools/live/stack.sh; see the module docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_sql_writes_match_resp() {
    let mysql = var("SPRIG_LIVE_GW1_MYSQL");
    let native = var("SPRIG_LIVE_GW1_NATIVE");
    let redis = var("SPRIG_LIVE_GW1_REDIS");
    let (au, ap) = admin();
    let mut ck = Checks::default();
    let mut w = Wire::login(&mysql, &au, &ap).await;
    let mut n = Native::login(&native, &au, &ap).await;
    let mut r = Resp::open(&redis, &au, &ap, DB).await;
    // The SQL database Redis tables are read in.
    w.ok("CREATE DATABASE IF NOT EXISTS redis").await;
    for p in ["kvr:", "kvm:", "kvn:"] {
        let keys: Vec<String> = KEYS.iter().map(|s| format!("{p}{s}")).collect();
        let mut c: Vec<&[u8]> = vec![b"DEL"];
        c.extend(keys.iter().map(String::as_bytes));
        r.cmd(&c).await;
    }
    // Keyspace events on, for this tenant.
    let cs = r.words("CONFIG SET notify-keyspace-events KEA").await;
    ck.ok(
        "CONFIG SET notify-keyspace-events",
        cs == R::Simple("OK".into()),
        || format!("{cs:?}"),
    );
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let mut ev = Events::open(&redis, "kv").await;
    let at = at_ms();
    let mut per_step = 0;
    for o in script() {
        let want = r
            .cmd(
                &fill_resp(&o.resp, "kvr:", at)
                    .iter()
                    .map(Vec::as_slice)
                    .collect::<Vec<_>>(),
            )
            .await
            .answer();
        let m = w
            .run(&format!("CALL sprig.{}", fill(&o.sql, TARGET, "kvm:", at)))
            .await;
        let nn = n
            .run(&format!("CALL sprig.{}", fill(&o.sql, TARGET, "kvn:", at)))
            .await;
        let label: String = o.sql.chars().take(60).collect();
        ck.same(&format!("reply of {label} (RESP vs 3306)"), &want, &m);
        ck.same(&format!("reply of {label} (RESP vs native)"), &want, &nn);
        per_step += 1;
    }
    ck.ok("script ran", per_step > 30, || per_step.to_string());
    let events = ev.take(Duration::from_millis(2000)).await;
    let (er, em, en) = (
        by_suffix(&events, "kvr:"),
        by_suffix(&events, "kvm:"),
        by_suffix(&events, "kvn:"),
    );
    ck.ok("events arrived", !er.is_empty(), || format!("{events:?}"));
    ck.same("keyspace events (RESP vs 3306)", &er, &em);
    ck.same("keyspace events (RESP vs native)", &er, &en);
    for s in KEYS {
        let a = resp_state(&mut r, &format!("kvr:{s}")).await;
        let b = resp_state(&mut r, &format!("kvm:{s}")).await;
        let c = resp_state(&mut r, &format!("kvn:{s}")).await;
        ck.same(&format!("state of {s} (RESP vs 3306)"), &a, &b);
        ck.same(&format!("state of {s} (RESP vs native)"), &a, &c);
        let exact = *s == "s3";
        let a = sql_state(&mut w, "redis", "db3", &format!("kvr:{s}"), exact).await;
        let b = sql_state(&mut w, "redis", "db3", &format!("kvm:{s}"), exact).await;
        let c = sql_state(&mut w, "redis", "db3", &format!("kvn:{s}"), exact).await;
        // Not hollow: a key the script leaves has its one row.
        if ["s1", "h1", "l1", "zs", "big", "bin"].contains(s) {
            ck.ok(
                &format!("SQL row of {s} read"),
                matches!(&a, Answer::Rows(r) if r.get(1).is_some_and(|x| !x.starts_with("-- "))),
                || format!("{a:?}"),
            );
        }
        ck.same(&format!("SQL rows of {s} (RESP vs 3306)"), &a, &b);
        ck.same(&format!("SQL rows of {s} (RESP vs native)"), &a, &c);
    }
    // The absolute expiry is exact.
    let e = w
        .run("SELECT COUNT(DISTINCT expires_at) FROM redis.db3 WHERE k IN ('kvr:s3', 'kvm:s3', 'kvn:s3') AND expires_at IS NOT NULL")
        .await;
    ck.same("one absolute expiry", &e, &Answer::Rows(vec!["1".into()]));
    // Prepared calls on both SQL ports.
    let p = w
        .prepared(
            "CALL sprig.kv_set(?, ?, ?)",
            vec![TARGET.into(), "kvm:prep".into(), b"p\x00q".to_vec().into()],
        )
        .await;
    ck.same(
        "prepared kv_set (3306)",
        &p,
        &Answer::Rows(vec!["OK".into()]),
    );
    let p = n
        .prepared(
            "CALL sprig.kv_hset(?, ?, ?, ?)",
            vec![
                WireType::String,
                WireType::String,
                WireType::String,
                WireType::Bytes,
            ],
            vec![
                Value::Text(TARGET.into()),
                Value::Text("kvn:prep".into()),
                Value::Text("f".into()),
                Value::Bytes(Bytes::from_static(b"p\x00q")),
            ],
        )
        .await;
    ck.same(
        "prepared kv_hset (native)",
        &p,
        &Answer::Rows(vec!["1".into()]),
    );
    let g = r.words("GET kvm:prep").await;
    ck.same(
        "prepared value over RESP",
        &g,
        &R::Bulk(Some(b"p\x00q".to_vec())),
    );
    let g = r.words("HGET kvn:prep f").await;
    ck.same(
        "prepared field over RESP",
        &g,
        &R::Bulk(Some(b"p\x00q".to_vec())),
    );
    // Arguments from a subquery and expressions.
    let a = w
        .run("CALL sprig.kv_set(CONCAT('redis.', 'db3'), (SELECT CONCAT('kvm:', 'expr')), REPEAT('ab', 3), 50000 + 10000)")
        .await;
    ck.same("expression arguments", &a, &Answer::Rows(vec!["OK".into()]));
    let g = r.words("GET kvm:expr").await;
    ck.same("expression value", &g, &R::Bulk(Some(b"ababab".to_vec())));
    // Wrong calls.
    for (sql, code) in [
        ("CALL sprig.kv_set('redis.db3', 'k')", 1318),
        ("CALL sprig.kv_set('redis.db3', NULL, 'v')", 1318),
        (
            "CALL sprig.kv_set('redis.db3', 'k', 'v', NULL, 'maybe')",
            1318,
        ),
        ("CALL sprig.kv_hset('redis.db3', 'k', 'f')", 1318),
        ("CALL sprig.kv_set('redis.db3__hash', 'k', 'v')", 1318),
        ("CALL sprig.kv_set(NULL, 'k', 'v')", 1318),
        ("CALL sprig.kv_set('db3', 'k', 'v')", 1046),
    ] {
        let a = w.run(sql).await;
        ck.same(&format!("refused: {sql}"), &a, &Answer::Refused(code));
        let b = n.run(sql).await;
        ck.same(
            &format!("refused (native): {sql}"),
            &b,
            &Answer::Refused(code),
        );
    }
    // In the logical database, `db3` alone names it.
    w.ok("USE redis").await;
    let a = w.run("CALL sprig.kv_set('db3', 'kvm:short', 'v')").await;
    ck.same(
        "db3 in database redis",
        &a,
        &Answer::Rows(vec!["OK".into()]),
    );
    let g = r.words("GET kvm:short").await;
    ck.same(
        "db3 in database redis wrote db 3",
        &g,
        &R::Bulk(Some(b"v".to_vec())),
    );
    // DML on the tables stays refused (39729).
    let a = w
        .run("INSERT INTO redis.db3 (k, type, v) VALUES ('kvm:dml', 'string', 'v')")
        .await;
    ck.same("INSERT into redis.db3", &a, &Answer::Refused(39729));
    let _ = r.words("CONFIG SET notify-keyspace-events \"\"").await;
    let _ = r
        .cmd(&[b"CONFIG", b"SET", b"notify-keyspace-events", b""])
        .await;
    ck.finish("kv_sql_writes_match_resp");
}

#[ignore = "live: needs the stack of tools/live/stack.sh; see the module docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_sql_calls_join_the_transaction() {
    let mysql = var("SPRIG_LIVE_GW1_MYSQL");
    let native = var("SPRIG_LIVE_GW1_NATIVE");
    let redis = var("SPRIG_LIVE_GW1_REDIS");
    let (au, ap) = admin();
    let mut ck = Checks::default();
    let mut w = Wire::login(&mysql, &au, &ap).await;
    let mut n = Native::login(&native, &au, &ap).await;
    let mut r = Resp::open(&redis, &au, &ap, DB).await;
    w.ok("CREATE DATABASE IF NOT EXISTS redis").await;
    w.ok("CREATE DATABASE IF NOT EXISTS kvsql_tx").await;
    w.ok("DROP TABLE IF EXISTS kvsql_tx.t").await;
    w.ok("CREATE TABLE kvsql_tx.t (id INT PRIMARY KEY, v VARCHAR(20))")
        .await;
    r.words("DEL kvt:a kvt:b kvt:c kvt:h kvt:n").await;
    // Committed: seen by the transaction, by nobody else until COMMIT.
    w.ok("BEGIN").await;
    let a = w
        .run("CALL sprig.kv_set('redis.db3', 'kvt:a', 'one')")
        .await;
    ck.same(
        "kv_set in a transaction",
        &a,
        &Answer::Rows(vec!["OK".into()]),
    );
    w.ok("INSERT INTO kvsql_tx.t VALUES (1, 'x')").await;
    let a = w
        .run("CALL sprig.kv_hset('redis.db3', 'kvt:h', 'f', 'v')")
        .await;
    ck.same(
        "kv_hset in a transaction",
        &a,
        &Answer::Rows(vec!["1".into()]),
    );
    let seen = w.run("SELECT v FROM redis.db3 WHERE k = 'kvt:a'").await;
    ck.same(
        "the transaction reads its own write",
        &seen,
        &Answer::Rows(vec!["one".into()]),
    );
    let other = r.words("GET kvt:a").await;
    ck.same("RESP doesn't see it before COMMIT", &other, &R::Bulk(None));
    let o = n
        .run("SELECT COUNT(*) FROM redis.db3 WHERE k = 'kvt:a'")
        .await;
    ck.same(
        "another SQL session doesn't see it",
        &o,
        &Answer::Rows(vec!["0".into()]),
    );
    // A Redis write of the key waits for the transaction.
    let redis2 = redis.clone();
    let (u2, p2) = (au.clone(), ap.clone());
    let writer = tokio::spawn(async move {
        let mut r2 = Resp::open(&redis2, &u2, &p2, DB).await;
        let t = std::time::Instant::now();
        let a = r2.words("APPEND kvt:a _two").await;
        (a, t.elapsed())
    });
    tokio::time::sleep(Duration::from_millis(700)).await;
    ck.ok("the Redis write waits", !writer.is_finished(), || {
        "finished early".into()
    });
    w.ok("COMMIT").await;
    let (a, waited) = writer.await.unwrap();
    ck.same("the Redis write after COMMIT", &a, &R::Int(7));
    ck.ok(
        "it waited for the COMMIT",
        waited >= Duration::from_millis(500),
        || format!("{waited:?}"),
    );
    let g = r.words("GET kvt:a").await;
    ck.same(
        "value after COMMIT",
        &g,
        &R::Bulk(Some(b"one_two".to_vec())),
    );
    let g = r.words("HGET kvt:h f").await;
    ck.same("hash after COMMIT", &g, &R::Bulk(Some(b"v".to_vec())));
    // Rolled back: nothing left, the table row neither.
    w.ok("BEGIN").await;
    let _ = w
        .run("CALL sprig.kv_set('redis.db3', 'kvt:b', 'gone')")
        .await;
    let _ = w.run("CALL sprig.kv_del('redis.db3', 'kvt:a')").await;
    w.ok("INSERT INTO kvsql_tx.t VALUES (2, 'y')").await;
    w.ok("ROLLBACK").await;
    let g = r.words("EXISTS kvt:b").await;
    ck.same("rolled back key absent", &g, &R::Int(0));
    let g = r.words("GET kvt:a").await;
    ck.same(
        "rolled back delete undone",
        &g,
        &R::Bulk(Some(b"one_two".to_vec())),
    );
    let c = w.run("SELECT COUNT(*) FROM kvsql_tx.t").await;
    ck.same(
        "rolled back row absent",
        &c,
        &Answer::Rows(vec!["1".into()]),
    );
    // A refused call inside a transaction leaves it open and changes nothing.
    w.ok("BEGIN").await;
    let _ = w.run("CALL sprig.kv_incr('redis.db3', 'kvt:n')").await;
    let e = w.run("CALL sprig.kv_incr('redis.db3', 'kvt:h')").await;
    ck.same("wrong type in a transaction", &e, &Answer::Refused(39730));
    let _ = w.run("CALL sprig.kv_incr('redis.db3', 'kvt:n')").await;
    w.ok("COMMIT").await;
    let g = r.words("GET kvt:n").await;
    ck.same("the transaction went on", &g, &R::Bulk(Some(b"2".to_vec())));
    // autocommit = 0 opens the transaction.
    w.ok("SET autocommit = 0").await;
    let _ = w
        .run("CALL sprig.kv_set('redis.db3', 'kvt:c', 'ac0')")
        .await;
    let g = r.words("EXISTS kvt:c").await;
    ck.same("autocommit=0: not yet", &g, &R::Int(0));
    w.ok("COMMIT").await;
    let g = r.words("GET kvt:c").await;
    ck.same(
        "autocommit=0: after COMMIT",
        &g,
        &R::Bulk(Some(b"ac0".to_vec())),
    );
    w.ok("SET autocommit = 1").await;
    // The native port's transactions too.
    let _ = n.run("BEGIN").await;
    let _ = n
        .run("CALL sprig.kv_rpush('redis.db3', 'kvt:l', 'x', 'y')")
        .await;
    let g = r.words("EXISTS kvt:l").await;
    ck.same("native: not before COMMIT", &g, &R::Int(0));
    let _ = n.run("COMMIT").await;
    let g = r.words("LRANGE kvt:l 0 -1").await;
    ck.same(
        "native: after COMMIT",
        &g,
        &R::Arr(Some(vec![
            R::Bulk(Some(b"x".to_vec())),
            R::Bulk(Some(b"y".to_vec())),
        ])),
    );
    r.words("DEL kvt:a kvt:b kvt:c kvt:h kvt:n kvt:l").await;
    w.ok("DROP DATABASE kvsql_tx").await;
    ck.finish("kv_sql_calls_join_the_transaction");
}

#[ignore = "live: needs the stack of tools/live/stack.sh; see the module docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_sql_writes_match_the_api_on_namespaces() {
    let mysql = var("SPRIG_LIVE_GW1_MYSQL");
    let native = var("SPRIG_LIVE_GW1_NATIVE");
    let (au, ap) = admin();
    let mut ck = Checks::default();
    let h: Http = Client::builder(TokioExecutor::new()).build_http();
    let mut w = Wire::login(&mysql, &au, &ap).await;
    let mut n = Native::login(&native, &au, &ap).await;
    let _ = w.run(&format!("DROP DATABASE IF EXISTS {NSDB}")).await;
    let at = at_ms();
    let mut count = 0;
    for o in script() {
        let cmd: Vec<String> = fill_resp(&o.resp, "k:", at)
            .iter()
            .map(|a| String::from_utf8_lossy(a).into_owned())
            .collect();
        // Exec carries text; the binary value's lossy text is what both get.
        if o.sql.contains("x'00ff") {
            continue;
        }
        let (st, api_reply) = api(&h, "via_api", "exec", &json!({"command": cmd})).await;
        let m = w
            .run(&format!(
                "CALL sprig.{}",
                fill(&o.sql, &format!("{NSDB}.via_sql"), "k:", at)
            ))
            .await;
        let nn = n
            .run(&format!(
                "CALL sprig.{}",
                fill(&o.sql, &format!("{NSDB}.via_native"), "k:", at)
            ))
            .await;
        let label: String = o.sql.chars().take(60).collect();
        ck.same(
            &format!("namespace reply of {label} (3306 vs native)"),
            &m,
            &nn,
        );
        let api_ok = st == 200
            && api_reply
                .get("reply")
                .is_some_and(|r| r.get("error").is_none());
        let sql_ok = matches!(m, Answer::Rows(_));
        ck.same(
            &format!("namespace success of {label} (API vs SQL)"),
            &api_ok,
            &sql_ok,
        );
        count += 1;
    }
    ck.ok("namespace script ran", count > 30, || count.to_string());
    for s in KEYS {
        let key = format!("k:{s}");
        let get = |ns: &'static str| {
            let h = h.clone();
            let key = key.clone();
            async move {
                let (_, v) = api(&h, ns, "get", &json!({"key": key})).await;
                v
            }
        };
        let (a, b, c) = (
            get("via_api").await,
            get("via_sql").await,
            get("via_native").await,
        );
        let strip = |v: &Json| {
            let mut v = v.clone();
            if let Some(e) = v.get_mut("entry").and_then(Json::as_object_mut) {
                let ver = e.remove("version");
                e.insert(
                    "has_version".into(),
                    json!(
                        ver.and_then(|x| x.as_str().map(|s| s != "0"))
                            .unwrap_or(false)
                    ),
                );
                // Relative expiries differ by when they were set.
                if *s != "s3"
                    && let Some(x) = e.get_mut("expires_at_ms")
                {
                    *x = json!(x.as_str() != Some("0"));
                }
            }
            v
        };
        ck.same(&format!("entry {s} (API vs 3306)"), &strip(&a), &strip(&b));
        ck.same(
            &format!("entry {s} (API vs native)"),
            &strip(&a),
            &strip(&c),
        );
        let exact = *s == "s3";
        let x = sql_state(&mut w, NSDB, "via_api", &key, exact).await;
        let y = sql_state(&mut w, NSDB, "via_sql", &key, exact).await;
        let z = sql_state(&mut w, NSDB, "via_native", &key, exact).await;
        if ["s1", "h1", "zs", "big"].contains(s) {
            ck.ok(
                &format!("namespace SQL row of {s} read"),
                matches!(&x, Answer::Rows(r) if r.get(1).is_some_and(|x| !x.starts_with("-- "))),
                || format!("{x:?}"),
            );
        }
        if *s == "s1" {
            ck.ok(
                &format!("namespace entry {s} found"),
                b.get("found") == Some(&json!(true)),
                || format!("{b}"),
            );
        }
        ck.same(&format!("namespace SQL rows of {s} (API vs 3306)"), &x, &y);
        ck.same(
            &format!("namespace SQL rows of {s} (API vs native)"),
            &x,
            &z,
        );
    }
    // Versions: a SQL write moves it, and Put's if_version takes it.
    let (_, e1) = api(&h, "via_sql", "get", &json!({"key": "k:s1"})).await;
    let v1 = e1["entry"]["version"].as_str().unwrap_or("0").to_owned();
    let _ = w
        .run(&format!(
            "CALL sprig.kv_append('{NSDB}.via_sql', 'k:s1', '!')"
        ))
        .await;
    let (_, e2) = api(&h, "via_sql", "get", &json!({"key": "k:s1"})).await;
    let v2 = e2["entry"]["version"].as_str().unwrap_or("0").to_owned();
    ck.ok(
        "a SQL write moves the version",
        v1 != "0" && v2 != v1,
        || format!("{v1} -> {v2}"),
    );
    let (st, put) = api(
        &h,
        "via_sql",
        "put",
        &json!({"key": "k:s1", "text": "cas", "if_version": v2}),
    )
    .await;
    ck.ok(
        "Put if_version of the SQL write's version",
        st == 200,
        || format!("{st} {put}"),
    );
    let (st, put) = api(
        &h,
        "via_sql",
        "put",
        &json!({"key": "k:s1", "text": "stale", "if_version": v1}),
    )
    .await;
    ck.ok(
        "Put if_version of an older version refused",
        st != 200,
        || format!("{st} {put}"),
    );
    let _ = w.run(&format!("DROP DATABASE IF EXISTS {NSDB}")).await;
    ck.finish("kv_sql_writes_match_the_api_on_namespaces");
}

#[ignore = "live: needs the stack of tools/live/stack.sh; see the module docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_sql_calls_obey_rights_and_row_level_security() {
    let mysql = var("SPRIG_LIVE_GW1_MYSQL");
    let native = var("SPRIG_LIVE_GW1_NATIVE");
    let redis = var("SPRIG_LIVE_GW1_REDIS");
    let (au, ap) = admin();
    let t = tenant();
    let mut ck = Checks::default();
    let mut w = Wire::login(&mysql, &au, &ap).await;
    let mut ar = Resp::open(&redis, &au, &ap, DB).await;
    w.ok("CREATE DATABASE IF NOT EXISTS redis").await;
    for u in ["kvsql_alice", "kvsql_bob", "kvsql_carol"] {
        let _ = w.run(&format!("DROP USER IF EXISTS '{u}'@'%'")).await;
        w.ok(&format!("CREATE USER '{u}'@'%' IDENTIFIED BY '{PW}'"))
            .await;
    }
    for u in ["kvsql_alice", "kvsql_bob"] {
        w.ok(&format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON redis.* TO '{u}'@'%'"
        ))
        .await;
    }
    for k in ["kvsql_alice:a", "kvsql_bob:b"] {
        ar.cmd(&[b"SET", k.as_bytes(), b"seed"]).await;
    }
    ar.words("DEL kvsql_alice:new kvsql_alice:h kvsql_bob:new")
        .await;
    let _ = w.run("DROP POLICY IF EXISTS kvsql_own ON redis.db3").await;
    w.ok("CREATE POLICY kvsql_own ON redis.db3 USING (k LIKE CONCAT(SUBSTRING_INDEX(CURRENT_USER(), '@', 1), ':%'))").await;
    w.ok("ALTER TABLE redis.db3 ENABLE ROW LEVEL SECURITY")
        .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let alice = format!("{t}.kvsql_alice");
    let mut aw = Wire::login(&mysql, &alice, PW).await;
    let mut an = Native::login(&native, &alice, PW).await;
    let mut a = Resp::open(&redis, &alice, PW, DB).await;
    // The same writes as alice over RESP and over SQL: the same answers.
    let writes: &[(&str, &str)] = &[
        (
            "kv_set('redis.db3', 'kvsql_alice:new', 'x')",
            "SET kvsql_alice:new x",
        ),
        (
            "kv_set('redis.db3', 'kvsql_bob:new', 'x')",
            "SET kvsql_bob:new x",
        ),
        (
            "kv_set('redis.db3', 'kvsql_bob:b', 'x')",
            "SET kvsql_bob:b x",
        ),
        ("kv_del('redis.db3', 'kvsql_bob:b')", "DEL kvsql_bob:b"),
        (
            "kv_expire('redis.db3', 'kvsql_bob:b', 1000)",
            "PEXPIRE kvsql_bob:b 1000",
        ),
        (
            "kv_hset('redis.db3', 'kvsql_alice:h', 'f', 'v')",
            "HSET kvsql_alice:h f v",
        ),
        (
            "kv_hset('redis.db3', 'kvsql_bob:b', 'f', 'v')",
            "HSET kvsql_bob:b f v",
        ),
        (
            "kv_incr('redis.db3', 'kvsql_bob:n')",
            "INCRBY kvsql_bob:n 1",
        ),
        (
            "kv_del('redis.db3', 'kvsql_alice:new', 'kvsql_alice:h')",
            "DEL kvsql_alice:new kvsql_alice:h",
        ),
    ];
    for (sql, resp) in writes {
        // RESP first, then SQL on each port, each from the same state:
        // undo what the RESP write did.
        let want = a.words(resp).await.answer();
        let _ = ar.words("DEL kvsql_alice:new kvsql_alice:h").await;
        let _ = ar.words("SET kvsql_bob:b seed").await;
        let m = aw.run(&format!("CALL sprig.{sql}")).await;
        let _ = ar.words("DEL kvsql_alice:new kvsql_alice:h").await;
        let _ = ar.words("SET kvsql_bob:b seed").await;
        let nn = an.run(&format!("CALL sprig.{sql}")).await;
        let _ = ar.words("DEL kvsql_alice:new kvsql_alice:h").await;
        let _ = ar.words("SET kvsql_bob:b seed").await;
        ck.same(&format!("alice: {sql} (RESP vs 3306)"), &want, &m);
        ck.same(&format!("alice: {sql} (RESP vs native)"), &want, &nn);
    }
    // The policy's refusals are 39363 and a hidden key is untouched.
    let m = aw
        .run("CALL sprig.kv_set('redis.db3', 'kvsql_bob:b', 'stolen')")
        .await;
    ck.same("alice can't write bob's key", &m, &Answer::Refused(39363));
    let g = ar.words("GET kvsql_bob:b").await;
    ck.same("bob's key untouched", &g, &R::Bulk(Some(b"seed".to_vec())));
    let m = aw
        .run("CALL sprig.kv_del('redis.db3', 'kvsql_bob:b')")
        .await;
    ck.same(
        "alice deleting bob's key deletes nothing",
        &m,
        &Answer::Rows(vec!["0".into()]),
    );
    // Inside a transaction, too.
    aw.ok("BEGIN").await;
    let m = aw
        .run("CALL sprig.kv_set('redis.db3', 'kvsql_bob:b', 'stolen')")
        .await;
    ck.same(
        "alice in a transaction can't write bob's key",
        &m,
        &Answer::Refused(39363),
    );
    let m = aw
        .run("CALL sprig.kv_set('redis.db3', 'kvsql_alice:new', 'mine')")
        .await;
    ck.same(
        "alice in a transaction writes her own",
        &m,
        &Answer::Rows(vec!["OK".into()]),
    );
    aw.ok("COMMIT").await;
    let g = ar.words("GET kvsql_alice:new").await;
    ck.same(
        "alice's own key after COMMIT",
        &g,
        &R::Bulk(Some(b"mine".to_vec())),
    );
    // No rights: 1142 on both ports (RESP: NOPERM).
    let carol = format!("{t}.kvsql_carol");
    let mut cw = Wire::login(&mysql, &carol, PW).await;
    let mut cn = Native::login(&native, &carol, PW).await;
    let mut c = Resp::open(&redis, &carol, PW, DB).await;
    let want = c.words("SET kvsql_carol:x v").await.answer();
    ck.same("carol over RESP", &want, &Answer::Refused(1142));
    let m = cw
        .run("CALL sprig.kv_set('redis.db3', 'kvsql_carol:x', 'v')")
        .await;
    ck.same("carol on 3306", &m, &Answer::Refused(1142));
    let m = cn
        .run("CALL sprig.kv_set('redis.db3', 'kvsql_carol:x', 'v')")
        .await;
    ck.same("carol on native", &m, &Answer::Refused(1142));
    let m = cw.run("CALL sprig.kv_set('kvsql_none.ns', 'k', 'v')").await;
    ck.same("carol making a namespace", &m, &Answer::Refused(1142));
    // Clean up.
    let _ = w
        .run("ALTER TABLE redis.db3 DISABLE ROW LEVEL SECURITY")
        .await;
    let _ = w.run("DROP POLICY IF EXISTS kvsql_own ON redis.db3").await;
    ar.words(
        "DEL kvsql_alice:a kvsql_bob:b kvsql_alice:new kvsql_alice:h kvsql_bob:new kvsql_bob:n",
    )
    .await;
    for u in ["kvsql_alice", "kvsql_bob", "kvsql_carol"] {
        let _ = w.run(&format!("DROP USER IF EXISTS '{u}'@'%'")).await;
    }
    ck.finish("kv_sql_calls_obey_rights_and_row_level_security");
}

/// The stack's `sprigctl` (`SPRIG_LIVE_SPRIGCTL`) with `args`: whether it
/// succeeded, and what it printed.
fn sprigctl(args: &[&str]) -> (bool, String) {
    let ctl: Vec<String> = var("SPRIG_LIVE_SPRIGCTL")
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    let out = std::process::Command::new(&ctl[0])
        .args(&ctl[1..])
        .args(args)
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr),
    )
}

/// A tenant made now, with login `<name>.app` and password [`PW`].
fn new_tenant(name: &str) -> String {
    let (ok, out) = sprigctl(&["tenant", "create", name, "--yes"]);
    assert!(ok, "tenant create {name}: {out}");
    for _ in 0..20 {
        let (ok, _) = sprigctl(&[
            "tenant",
            "user",
            "add",
            name,
            "app",
            "--password",
            PW,
            "--native",
            "--if-not-exists",
            "--yes",
        ]);
        if ok {
            return format!("{name}.app");
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    panic!("tenant user add {name}: never succeeded");
}

/// SE1970: on a tenant made now, with no SQL database named by
/// `redis.logical_database`, a Redis database reads from SQL after the
/// tenant's first key-value write: a `CALL sprig.kv_*` on 3306, one on the
/// native port, or a Redis login and `HSET`. Each way gets its own new
/// tenant.
#[ignore = "live: needs the stack of tools/live/stack.sh; see the module docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_sql_fresh_tenant_reads_its_redis_databases() {
    let mysql = var("SPRIG_LIVE_GW1_MYSQL");
    let native = var("SPRIG_LIVE_GW1_NATIVE");
    let redis = var("SPRIG_LIVE_GW1_REDIS");
    let stamp = at_ms() / 1000 % 1_000_000;
    let mut ck = Checks::default();
    let read = "SELECT field, value FROM redis.db0__hash WHERE k = 'h'";
    let want = Answer::Rows(vec!["f|v".into()]);
    for via in ["3306", "native", "resp"] {
        let name = format!("kvfresh{}{stamp}", &via[..1]);
        let login = new_tenant(&name);
        let mut w = Wire::login(&mysql, &login, PW).await;
        let before = w.run("SHOW DATABASES LIKE 'redis'").await;
        ck.same(
            &format!("{via}: a new tenant has no redis database"),
            &before,
            &Answer::Rows(Vec::new()),
        );
        let wrote = match via {
            "3306" => {
                let a = w
                    .run("CALL sprig.kv_hset('redis.db0', 'h', 'f', 'v')")
                    .await;
                matches!(a, Answer::Rows(_))
            }
            "native" => {
                let mut n = Native::login(&native, &login, PW).await;
                let a = n
                    .run("CALL sprig.kv_hset('redis.db0', 'h', 'f', 'v')")
                    .await;
                matches!(a, Answer::Rows(_))
            }
            _ => {
                let mut r = Resp::open(&redis, &login, PW, 0).await;
                r.words("HSET h f v").await == R::Int(1)
            }
        };
        ck.ok(&format!("{via}: the first write"), wrote, String::new);
        // A Redis login makes the database off its own path: give it a
        // moment; a call makes it before it writes.
        let mut got = w.run(read).await;
        for _ in 0..50 {
            if got == want || via != "resp" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            got = w.run(read).await;
        }
        ck.same(&format!("{via}: read on 3306"), &got, &want);
        let mut n = Native::login(&native, &login, PW).await;
        ck.same(
            &format!("{via}: read on the native port"),
            &n.run(read).await,
            &want,
        );
        // The same session, a second call: nothing new to make.
        let again = w
            .run("CALL sprig.kv_hset('redis.db0', 'h', 'g', 'w')")
            .await;
        ck.ok(
            &format!("{via}: a second call"),
            matches!(again, Answer::Rows(_)),
            || format!("{again:?}"),
        );
        drop((w, n));
        let (ok, out) = sprigctl(&["tenant", "delete", &name, "--yes"]);
        ck.ok(&format!("{via}: tenant delete"), ok, || out);
    }
    ck.finish("kv_sql_fresh_tenant_reads_its_redis_databases");
}
