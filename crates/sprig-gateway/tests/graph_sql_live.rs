//! Graph writes in SQL (`INSERT INTO GRAPH` and the rest, SE1930–SE1935)
//! against the same writes over Bolt, live on the stack of
//! `tools/live/stack.sh`.
//!
//! - **The differential**: one script of writes (nodes with every property
//!   kind, relationships between matched nodes, a uniqueness clash,
//!   `MERGE` twice, property and label changes, a plain `DELETE` refused
//!   at commit, relationship deletes, `DETACH DELETE`, nodes and
//!   relationships from SQL tables' rows, `RETURNING`, a map property
//!   refused) runs on three graphs with the same index and constraint:
//!   over Bolt, as SQL on the MySQL port and as SQL on the native port.
//!   Every answer must agree (Bolt's update counters against the OK
//!   packet's text and count; Bolt's failure against the SQL error
//!   number; returned rows), and so must what is left: every node (id,
//!   labels, properties), every relationship (id, ends, type,
//!   properties), the indexes and what reads through them find, read over
//!   Bolt and through `GRAPH_TABLE`.
//! - **Transactions**: a write inside `BEGIN` is seen by the transaction's
//!   own `GRAPH_TABLE` reads, by nobody else until `COMMIT`, not at all
//!   after `ROLLBACK` or a `ROLLBACK TO SAVEPOINT`; a plain `DELETE` of a
//!   node that keeps a relationship fails at `COMMIT` (39906) and leaves
//!   everything; a table row and a graph node commit or roll back
//!   together; `autocommit = 0` opens the transaction. The same
//!   transactions over Bolt end the same way.
//! - **Prepared writes**: `?` on both SQL ports.
//! - **Rights and row-level security**: a user with only `SELECT` is
//!   refused (1142) as Bolt refuses it (`Forbidden`); a user with grants on
//!   single labels writes only those, over SQL as over Bolt; an SQL
//!   source's table policies filter the rows that become nodes.
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test graph_sql_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::many_single_char_names,
    missing_docs
)]

use std::time::Duration;

use bytes::BytesMut;
use mysql_async::Value as M;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};
use sprig_proto_bolt::PackValue;
use sprig_proto_bolt::client::{BoltClient, ClientError};
use sprig_proto_mongo::scram::ScramClient;
use sprig_proto_native::frame::{Frame, FrameCodec, Kind, PREFACE};
use sprig_proto_native::messages::{
    AuthChallenge, AuthOk, AuthResponse, AuthStart, ColumnType, Done, Error, Hello, OpenChannel,
    Request, ResultHeader, SqlRequest, request, sql_request,
};
use sprig_proto_native::rows::{RowEncoder, Value, WireType, decode_batch};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// A prepared write: its SQL, its Cypher, Bolt's parameters, the MySQL
/// port's, and the native port's types and values.
type PreparedCase = (
    &'static str,
    &'static str,
    Vec<(&'static str, PackValue)>,
    Vec<M>,
    Vec<WireType>,
    Vec<Value>,
);

const DB: &str = "gsql";
const PW: &str = "Gsql-pw-1";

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

/// What a write answered, in a form Bolt and SQL share.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Answer {
    /// The update counters as the OK packet's text lists them, and their
    /// sum.
    Changed(String, u64),
    /// Returned rows, as text.
    Rows(Vec<String>),
    /// A refusal, by kind.
    Refused(String),
}

/// An SQL error number as the kind of refusal it is.
fn sql_refusal(code: u16) -> String {
    match code {
        1062 => "unique".into(),
        39906 => "has-relationships".into(),
        1142 => "denied".into(),
        39900 => "syntax".into(),
        39909 => "type".into(),
        other => format!("sql {other}"),
    }
}

/// A Bolt failure as the kind of refusal it is.
fn bolt_refusal(e: &ClientError) -> String {
    match e.code.as_str() {
        "Neo.ClientError.Schema.ConstraintValidationFailed"
            if e.message.contains("relationships") =>
        {
            "has-relationships".into()
        }
        "Neo.ClientError.Schema.ConstraintValidationFailed" => "unique".into(),
        "Neo.ClientError.Security.Forbidden" => "denied".into(),
        "Neo.ClientError.Statement.SyntaxError" => "syntax".into(),
        "Neo.ClientError.Statement.TypeError" => "type".into(),
        other => format!("bolt {other}: {}", e.message),
    }
}

/// Bolt's update counters in the OK packet's words and order.
fn counters(summary: &PackValue) -> (String, u64) {
    const WORDS: &[(&str, &str)] = &[
        ("nodes-created", "Nodes created"),
        ("nodes-deleted", "Nodes deleted"),
        ("relationships-created", "Relationships created"),
        ("relationships-deleted", "Relationships deleted"),
        ("properties-set", "Properties set"),
        ("labels-added", "Labels added"),
        ("labels-removed", "Labels removed"),
    ];
    let stats = summary.get("stats");
    let mut parts = Vec::new();
    let mut n = 0u64;
    for (k, w) in WORDS {
        if let Some(PackValue::Int(v)) = stats.and_then(|s| s.get(k))
            && *v > 0
        {
            parts.push(format!("{w}: {v}"));
            n += u64::try_from(*v).unwrap();
        }
    }
    (parts.join(", "), n)
}

/// A Bolt value as canonical text (maps by key).
fn show(v: &PackValue) -> String {
    match v {
        PackValue::Null => "null".into(),
        PackValue::Bool(b) => b.to_string(),
        PackValue::Int(i) => i.to_string(),
        PackValue::Float(f) => format!("{f:?}"),
        PackValue::Bytes(b) => format!("bytes{b:?}"),
        PackValue::String(s) => format!("{s:?}"),
        PackValue::List(l) => format!("[{}]", l.iter().map(show).collect::<Vec<_>>().join(", ")),
        PackValue::Map(m) => {
            let mut kv: Vec<String> = m.iter().map(|(k, v)| format!("{k}: {}", show(v))).collect();
            kv.sort();
            format!("{{{}}}", kv.join(", "))
        }
        PackValue::Struct { tag, fields } => format!(
            "s{tag:02x}({})",
            fields.iter().map(show).collect::<Vec<_>>().join(", ")
        ),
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

fn row_text(row: &Row) -> String {
    (0..row.len())
        .map(|i| row.as_ref(i).map_or_else(|| "NULL".into(), mysql_text))
        .collect::<Vec<_>>()
        .join("|")
}

// ---------------------------------------------------------------------------
// Clients
// ---------------------------------------------------------------------------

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
        let rows: Vec<Row> = match self.0.query(sql).await {
            Ok(r) => r,
            Err(e) => return Answer::Refused(sql_refusal(Self::code(&e))),
        };
        if rows.is_empty() && !sql.contains("RETURNING") && !sql.trim_start().starts_with("SELECT")
        {
            return Answer::Changed(self.0.info().into_owned(), self.0.affected_rows());
        }
        Answer::Rows(rows.iter().map(row_text).collect())
    }

    /// Rows of a read, or the error number.
    async fn rows(&mut self, sql: &str) -> Result<Vec<String>, u16> {
        self.0
            .query::<Row, _>(sql)
            .await
            .map(|r| r.iter().map(row_text).collect())
            .map_err(|e| Self::code(&e))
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
            Err(e) => return Answer::Refused(sql_refusal(Self::code(&e))),
        };
        let out = match self.0.exec::<Row, _, _>(&stmt, params).await {
            Err(e) => Answer::Refused(sql_refusal(Self::code(&e))),
            Ok(rows) if rows.is_empty() && !sql.contains("RETURNING") => {
                Answer::Changed(self.0.info().into_owned(), self.0.affected_rows())
            }
            Ok(rows) => Answer::Rows(rows.iter().map(row_text).collect()),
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
            driver_name: "graph_sql_live".into(),
            ..Hello::default()
        };
        n.send(&Frame::message(Kind::Hello, 0, 1, &hello)).await;
        let w = n.frame().await;
        assert_eq!(w.kind, Kind::Welcome, "{w:?}");
        let mut scram = ScramClient::new(login, pw.as_bytes(), "gsqlnonce0123456789abcd");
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
                    return (
                        Answer::Refused(sql_refusal(u16::try_from(e.code).unwrap())),
                        0,
                    );
                }
                Kind::Done if f.last => {
                    let d: Done = f.decode().unwrap();
                    let answer = if header {
                        Answer::Rows(rows)
                    } else {
                        // The native Done has no info text: the count only.
                        Answer::Changed(String::new(), d.affected_rows)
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

/// A Bolt session.
struct Bolt {
    c: BoltClient<TcpStream>,
    /// In an explicit transaction (its `BEGIN` named the graph).
    in_tx: bool,
}

impl Bolt {
    async fn login(addr: &str, user: &str, pw: &str) -> Self {
        let s = TcpStream::connect(addr).await.unwrap();
        let mut c = BoltClient::handshake(s, None).await.unwrap();
        c.login(user, pw)
            .await
            .unwrap_or_else(|e| panic!("bolt login {user}: {e}"));
        Self { c, in_tx: false }
    }

    fn db(graph: &str) -> Vec<(&'static str, PackValue)> {
        vec![("db", PackValue::str(format!("{DB}.{graph}")))]
    }

    /// A statement: counters, rows (`RETURN`) or the refusal.
    async fn run(&mut self, graph: &str, q: &str, params: Vec<(&str, PackValue)>) -> Answer {
        let db = if self.in_tx {
            Vec::new()
        } else {
            Self::db(graph)
        };
        match self.c.query(q, params, db).await {
            Err(e) => {
                // A failed statement ends a Bolt transaction.
                self.in_tx = false;
                Answer::Refused(bolt_refusal(&e))
            }
            Ok(r) if r.fields.is_empty() => {
                let (text, n) = counters(&r.summary);
                Answer::Changed(text, n)
            }
            Ok(r) => Answer::Rows(
                r.records
                    .iter()
                    .map(|rec| rec.iter().map(bolt_cell).collect::<Vec<_>>().join("|"))
                    .collect(),
            ),
        }
    }

    async fn begin(&mut self, graph: &str) {
        self.c.begin(Self::db(graph)).await.unwrap();
        self.in_tx = true;
    }

    /// `COMMIT`: `None`, or the refusal.
    async fn commit(&mut self) -> Option<String> {
        self.in_tx = false;
        self.c.commit().await.err().map(|e| bolt_refusal(&e))
    }

    async fn rollback(&mut self) {
        self.in_tx = false;
        self.c.rollback().await.unwrap();
    }

    /// Rows as canonical text.
    async fn rows(&mut self, graph: &str, q: &str) -> Vec<String> {
        let r = self
            .c
            .query(q, Vec::new(), Self::db(graph))
            .await
            .unwrap_or_else(|e| panic!("{graph}: {q}: {e}"));
        r.records
            .iter()
            .map(|rec| rec.iter().map(show).collect::<Vec<_>>().join(" | "))
            .collect()
    }
}

/// A returned Bolt value as the SQL side's text shows it (strings bare).
fn bolt_cell(v: &PackValue) -> String {
    match v {
        PackValue::String(s) => s.clone(),
        PackValue::Null => "NULL".into(),
        other => show(other),
    }
}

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

// ---------------------------------------------------------------------------
// The script
// ---------------------------------------------------------------------------

/// One write: the SQL statement (`{g}` is the graph's qualified name) and
/// the Cypher a Bolt client sends for it.
struct Op {
    sql: &'static str,
    cy: &'static str,
}

const fn op(sql: &'static str, cy: &'static str) -> Op {
    Op { sql, cy }
}

const SCRIPT: &[Op] = &[
    op(
        "INSERT INTO GRAPH {g} (:Person {name: 'Ann', age: 31, born: date('1994-05-01'), tags: ['a', 'b']}), (:Person:Admin {name: 'Bob', age: 40, score: 1.5})",
        "CREATE (:Person {name: 'Ann', age: 31, born: date('1994-05-01'), tags: ['a', 'b']}), (:Person:Admin {name: 'Bob', age: 40, score: 1.5})",
    ),
    op(
        "INSERT INTO GRAPH {g} (a)-[:KNOWS {since: 2020, w: 0.5}]->(b) FROM MATCH (a:Person), (b:Person) WHERE a.name = 'Ann' AND b.name = 'Bob'",
        "MATCH (a:Person), (b:Person) WHERE a.name = 'Ann' AND b.name = 'Bob' CREATE (a)-[:KNOWS {since: 2020, w: 0.5}]->(b)",
    ),
    // The uniqueness constraint.
    op(
        "INSERT INTO GRAPH {g} (:Person {name: 'Ann'})",
        "CREATE (:Person {name: 'Ann'})",
    ),
    op(
        "MERGE INTO GRAPH {g} (p:Person {name: 'Cat'}) ON CREATE SET p.age = 20 ON MATCH SET p.age = p.age + 1",
        "MERGE (p:Person {name: 'Cat'}) ON CREATE SET p.age = 20 ON MATCH SET p.age = p.age + 1",
    ),
    op(
        "MERGE INTO GRAPH {g} (p:Person {name: 'Cat'}) ON CREATE SET p.age = 20 ON MATCH SET p.age = p.age + 1",
        "MERGE (p:Person {name: 'Cat'}) ON CREATE SET p.age = 20 ON MATCH SET p.age = p.age + 1",
    ),
    // A SET that clashes with the constraint.
    op(
        "UPDATE GRAPH {g} SET p.name = 'Bob' FROM MATCH (p:Person {name: 'Cat'})",
        "MATCH (p:Person {name: 'Cat'}) SET p.name = 'Bob'",
    ),
    op(
        "UPDATE GRAPH {g} SET p.age = p.age + 1, p:Senior REMOVE p.tags FROM MATCH (p:Person) WHERE p.age >= 31",
        "MATCH (p:Person) WHERE p.age >= 31 SET p.age = p.age + 1, p:Senior REMOVE p.tags",
    ),
    op(
        "UPDATE GRAPH {g} REMOVE p:Admin FROM MATCH (p:Admin)",
        "MATCH (p:Admin) REMOVE p:Admin",
    ),
    op(
        "UPDATE GRAPH {g} SET p.x = 1 FROM MATCH (p:Nobody)",
        "MATCH (p:Nobody) SET p.x = 1",
    ),
    // Refused at commit: Ann keeps her relationship.
    op(
        "DELETE p FROM GRAPH {g} MATCH (p:Person {name: 'Ann'})",
        "MATCH (p:Person {name: 'Ann'}) DELETE p",
    ),
    // Nodes from a table's rows.
    op(
        "INSERT INTO GRAPH {g} (:Customer {cid: c.id, name: c.name, since: c.since, score: c.score}) FROM (SELECT id, name, since, score FROM gsql.gcust ORDER BY id) AS c",
        "UNWIND [{id: 1, name: 'Xi', since: date('2020-01-02'), score: 1.5}, {id: 2, name: 'it\\'s', since: date('2021-03-04'), score: null}] AS c CREATE (:Customer {cid: c.id, name: c.name, since: c.since, score: c.score})",
    ),
    // Relationships from a table's rows, to matched nodes.
    op(
        "INSERT INTO GRAPH {g} (c)-[:BOUGHT {qty: o.qty}]->(p) FROM (SELECT cid, pname, qty FROM gsql.gord ORDER BY cid, pname) AS o, MATCH (c:Customer), (p:Person) WHERE c.cid = o.cid AND p.name = o.pname",
        "UNWIND [{cid: 1, pname: 'Bob', qty: 2}, {cid: 2, pname: 'Bob', qty: 5}, {cid: 2, pname: 'Dan', qty: 1}] AS o MATCH (c:Customer), (p:Person) WHERE c.cid = o.cid AND p.name = o.pname CREATE (c)-[:BOUGHT {qty: o.qty}]->(p)",
    ),
    op(
        "INSERT INTO GRAPH {g} (t:Tag {name: 'x'}) RETURNING t.name AS name, size(t.name) AS len",
        "CREATE (t:Tag {name: 'x'}) RETURN t.name AS name, size(t.name) AS len",
    ),
    op(
        "DELETE r FROM GRAPH {g} MATCH ()-[r:KNOWS]->() WHERE r.since < 2021",
        "MATCH ()-[r:KNOWS]->() WHERE r.since < 2021 DELETE r",
    ),
    op(
        "DELETE p FROM GRAPH {g} MATCH (p:Person {name: 'Ann'})",
        "MATCH (p:Person {name: 'Ann'}) DELETE p",
    ),
    op(
        "DETACH DELETE p FROM GRAPH {g} MATCH (p:Person {name: 'Cat'}) RETURNING count(*) AS n",
        "MATCH (p:Person {name: 'Cat'}) DETACH DELETE p RETURN count(*) AS n",
    ),
    op(
        "INSERT INTO GRAPH {g} (:Note {s: 'it''s', t: 'a\\\\b'})",
        "CREATE (:Note {s: 'it\\'s', t: 'a\\\\b'})",
    ),
    // A map can't be a property.
    op(
        "INSERT INTO GRAPH {g} (:Bad {m: {a: 1}})",
        "CREATE (:Bad {m: {a: 1}})",
    ),
];

/// Drops and makes graph `g` with the script's constraint and index.
async fn fresh_graph(w: &mut Wire, b: &mut Bolt, g: &str) {
    w.ok(&format!("DROP GRAPH IF EXISTS {DB}.{g}")).await;
    w.ok(&format!("CREATE GRAPH {DB}.{g}")).await;
    for q in [
        "CREATE CONSTRAINT person_name FOR (p:Person) REQUIRE p.name IS UNIQUE",
        "CREATE INDEX person_age FOR (p:Person) ON (p.age)",
    ] {
        let a = b.run(g, q, Vec::new()).await;
        assert!(!matches!(a, Answer::Refused(_)), "{g}: {q}: {a:?}");
    }
}

/// What graph `g` holds, read over Bolt and through `GRAPH_TABLE`.
async fn dump(w: &mut Wire, b: &mut Bolt, g: &str, ids: bool) -> Vec<String> {
    let mut out = Vec::new();
    let (n_q, r_q) = if ids {
        (
            "MATCH (n) RETURN id(n), labels(n), properties(n) ORDER BY id(n)",
            "MATCH (a)-[r]->(b) RETURN id(r), id(a), type(r), properties(r), id(b) ORDER BY id(r)",
        )
    } else {
        (
            "MATCH (n) RETURN labels(n), properties(n)",
            "MATCH (a)-[r]->(b) RETURN properties(a), type(r), properties(r), properties(b)",
        )
    };
    let mut nodes = b.rows(g, n_q).await;
    let mut rels = b.rows(g, r_q).await;
    if !ids {
        nodes.sort();
        rels.sort();
    }
    out.extend(nodes.into_iter().map(|r| format!("node {r}")));
    out.extend(rels.into_iter().map(|r| format!("rel {r}")));
    for q in [
        "SHOW INDEXES YIELD name, type, entityType, labelsOrTypes, properties, state RETURN * ORDER BY name",
        "MATCH (p:Person {age: 41}) RETURN p.name ORDER BY p.name",
        "MATCH (p:Person) WHERE p.age > 30 RETURN p.name, p.age ORDER BY p.name",
        "MATCH (p:Person {name: 'Bob'}) RETURN p.age, labels(p)",
    ] {
        out.extend(b.rows(g, q).await.into_iter().map(|r| format!("{q}: {r}")));
    }
    let gt = format!(
        "SELECT t.l, t.p FROM GRAPH_TABLE ({DB}.{g} MATCH (n) COLUMNS (labels(n) AS l, properties(n) AS p)) AS t ORDER BY t.l, t.p"
    );
    match w.rows(&gt).await {
        Ok(rows) => out.extend(rows.into_iter().map(|r| format!("graph_table {r}"))),
        Err(c) => out.push(format!("graph_table error {c}")),
    }
    out
}

/// The SQL answer as the native port gives it (no info text).
fn without_info(a: &Answer) -> Answer {
    match a {
        Answer::Changed(_, n) => Answer::Changed(String::new(), *n),
        other => other.clone(),
    }
}

async fn setup_tables(w: &mut Wire) {
    w.ok(&format!("CREATE DATABASE IF NOT EXISTS {DB}")).await;
    w.ok(&format!("DROP TABLE IF EXISTS {DB}.gcust, {DB}.gord"))
        .await;
    w.ok(&format!(
        "CREATE TABLE {DB}.gcust (id INT PRIMARY KEY, name VARCHAR(20), since DATE, score DECIMAL(5,2))"
    ))
    .await;
    w.ok(&format!(
        "INSERT INTO {DB}.gcust VALUES (1, 'Xi', '2020-01-02', 1.50), (2, 'it''s', '2021-03-04', NULL)"
    ))
    .await;
    w.ok(&format!(
        "CREATE TABLE {DB}.gord (cid INT, pname VARCHAR(20), qty INT)"
    ))
    .await;
    w.ok(&format!(
        "INSERT INTO {DB}.gord VALUES (1, 'Bob', 2), (2, 'Bob', 5), (2, 'Dan', 1)"
    ))
    .await;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[ignore = "live: needs the stack of tools/live/stack.sh; tools/live/README.md"]
#[tokio::test]
async fn graph_sql_writes_match_bolt() {
    let (au, ap) = admin();
    let mut ck = Checks::default();
    let mut w = Wire::login(&var("SPRIG_LIVE_GW1_MYSQL"), &au, &ap).await;
    let mut b = Bolt::login(&var("SPRIG_LIVE_GW1_BOLT"), &au, &ap).await;
    let mut n = Native::login(&var("SPRIG_LIVE_GW1_NATIVE"), &au, &ap).await;
    setup_tables(&mut w).await;
    let (gb, gs, gn) = ("gs_bolt", "gs_sql", "gs_native");
    for g in [gb, gs, gn] {
        fresh_graph(&mut w, &mut b, g).await;
    }
    for (i, o) in SCRIPT.iter().enumerate() {
        let want = b.run(gb, o.cy, Vec::new()).await;
        let sql = o.sql.replace("{g}", &format!("{DB}.{gs}"));
        let got = w.run(&sql).await;
        ck.same(&format!("#{i} {sql} (Bolt vs 3306)"), &want, &got);
        let nsql = o.sql.replace("{g}", &format!("{DB}.{gn}"));
        let got_n = n.run(&nsql).await;
        ck.same(
            &format!("#{i} {nsql} (Bolt vs native)"),
            &without_info(&want),
            &without_info(&got_n),
        );
        // Not hollow: the answers say what the script expects.
        if i == 0 {
            ck.same(
                "the first insert's counters",
                &got,
                &Answer::Changed(
                    "Nodes created: 2, Properties set: 7, Labels added: 3".into(),
                    12,
                ),
            );
        }
        if i == 2 || i == 5 {
            ck.same(
                &format!("#{i} the constraint"),
                &got,
                &Answer::Refused("unique".into()),
            );
        }
        if i == 9 {
            ck.same(
                "#9 the commit check",
                &got,
                &Answer::Refused("has-relationships".into()),
            );
        }
    }
    let want = dump(&mut w, &mut b, gb, true).await;
    ck.ok(
        "the Bolt graph holds the script's elements",
        want.len() > 12,
        || format!("{want:#?}"),
    );
    let got = dump(&mut w, &mut b, gs, true).await;
    ck.same("the graph written over 3306 (Bolt's dump)", &want, &got);
    let got = dump(&mut w, &mut b, gn, true).await;
    ck.same("the graph written over 54726 (Bolt's dump)", &want, &got);
    for g in [gb, gs, gn] {
        w.ok(&format!("DROP GRAPH {DB}.{g}")).await;
    }
    ck.finish("graph_sql_writes_match_bolt");
}

#[ignore = "live: needs the stack of tools/live/stack.sh; tools/live/README.md"]
#[tokio::test]
async fn graph_sql_transactions_match_bolt() {
    let (au, ap) = admin();
    let mut ck = Checks::default();
    let mut w = Wire::login(&var("SPRIG_LIVE_GW1_MYSQL"), &au, &ap).await;
    let mut b = Bolt::login(&var("SPRIG_LIVE_GW1_BOLT"), &au, &ap).await;
    let mut watch = Bolt::login(&var("SPRIG_LIVE_GW1_BOLT"), &au, &ap).await;
    w.ok(&format!("CREATE DATABASE IF NOT EXISTS {DB}")).await;
    let (gs, gb) = ("gt_sql", "gt_bolt");
    for g in [gs, gb] {
        w.ok(&format!("DROP GRAPH IF EXISTS {DB}.{g}")).await;
        w.ok(&format!("CREATE GRAPH {DB}.{g}")).await;
    }
    w.ok(&format!("DROP TABLE IF EXISTS {DB}.gtt")).await;
    w.ok(&format!("CREATE TABLE {DB}.gtt (id INT PRIMARY KEY)"))
        .await;
    let ins = |n: i64| format!("INSERT INTO GRAPH {DB}.{gs} (:T {{n: {n}}})");
    let cre = |n: i64| format!("CREATE (:T {{n: {n}}})");
    let own =
        format!("SELECT COUNT(*) FROM GRAPH_TABLE ({DB}.{gs} MATCH (t:T) COLUMNS (t.n AS n)) AS x");
    let seen = "MATCH (t:T) RETURN count(t)";

    // 1. Inside the transaction only, then rolled back.
    w.ok("BEGIN").await;
    w.ok(&ins(1)).await;
    ck.same(
        "own read in the transaction",
        &w.rows(&own).await,
        &Ok(vec!["1".into()]),
    );
    ck.same(
        "another session before COMMIT",
        &watch.rows(gs, seen).await,
        &vec!["0".to_owned()],
    );
    w.ok("ROLLBACK").await;
    ck.same("after ROLLBACK", &w.rows(&own).await, &Ok(vec!["0".into()]));
    ck.same(
        "another session after ROLLBACK",
        &watch.rows(gs, seen).await,
        &vec!["0".to_owned()],
    );
    b.begin(gb).await;
    let _ = b.run(gb, &cre(1), Vec::new()).await;
    ck.same(
        "Bolt: own read",
        &b.run(gb, seen, Vec::new()).await,
        &Answer::Rows(vec!["1".into()]),
    );
    b.rollback().await;

    // 2. A savepoint, a relationship, COMMIT.
    w.ok("BEGIN").await;
    w.ok(&ins(2)).await;
    w.ok("SAVEPOINT s1").await;
    w.ok(&ins(3)).await;
    w.ok("ROLLBACK TO SAVEPOINT s1").await;
    w.ok(&format!(
        "INSERT INTO GRAPH {DB}.{gs} (a)-[:R]->(:T {{n: 4}}) FROM MATCH (a:T {{n: 2}})"
    ))
    .await;
    ck.same(
        "before COMMIT",
        &watch.rows(gs, seen).await,
        &vec!["0".to_owned()],
    );
    w.ok("COMMIT").await;
    ck.same(
        "after COMMIT",
        &watch.rows(gs, seen).await,
        &vec!["2".to_owned()],
    );
    b.begin(gb).await;
    let _ = b.run(gb, &cre(2), Vec::new()).await;
    let _ = b
        .run(
            gb,
            "MATCH (a:T {n: 2}) CREATE (a)-[:R]->(:T {n: 4})",
            Vec::new(),
        )
        .await;
    ck.same("Bolt: COMMIT", &b.commit().await, &None);

    // 3. The commit check refuses COMMIT.
    w.ok("BEGIN").await;
    let a = w
        .run(&format!(
            "DELETE a FROM GRAPH {DB}.{gs} MATCH (a:T {{n: 2}})"
        ))
        .await;
    ck.same(
        "the DELETE itself",
        &a,
        &Answer::Changed("Nodes deleted: 1".into(), 1),
    );
    let c = w.run("COMMIT").await;
    ck.same(
        "COMMIT refused",
        &c,
        &Answer::Refused("has-relationships".into()),
    );
    b.begin(gb).await;
    let _ = b.run(gb, "MATCH (a:T {n: 2}) DELETE a", Vec::new()).await;
    ck.same(
        "Bolt: COMMIT refused",
        &b.commit().await,
        &Some("has-relationships".to_owned()),
    );
    ck.same(
        "nothing deleted",
        &watch.rows(gs, seen).await,
        &vec!["2".to_owned()],
    );

    // 4. A table row and a node together.
    for (end, want_t, want_g) in [("ROLLBACK", "0", "2"), ("COMMIT", "1", "3")] {
        w.ok("BEGIN").await;
        w.ok(&format!("INSERT INTO {DB}.gtt VALUES (1)")).await;
        w.ok(&ins(5)).await;
        w.ok(end).await;
        ck.same(
            &format!("the table after {end}"),
            &w.rows(&format!("SELECT COUNT(*) FROM {DB}.gtt")).await,
            &Ok(vec![want_t.to_owned()]),
        );
        ck.same(
            &format!("the graph after {end}"),
            &watch.rows(gs, seen).await,
            &vec![want_g.to_owned()],
        );
    }
    b.begin(gb).await;
    let _ = b.run(gb, &cre(5), Vec::new()).await;
    b.rollback().await;
    b.begin(gb).await;
    let _ = b.run(gb, &cre(5), Vec::new()).await;
    ck.same("Bolt: COMMIT 5", &b.commit().await, &None);

    // 5. `autocommit = 0` opens the transaction.
    w.ok("SET autocommit = 0").await;
    w.ok(&ins(6)).await;
    ck.same(
        "autocommit = 0, before COMMIT",
        &watch.rows(gs, seen).await,
        &vec!["3".to_owned()],
    );
    w.ok("COMMIT").await;
    w.ok("SET autocommit = 1").await;
    ck.same(
        "autocommit = 0, after COMMIT",
        &watch.rows(gs, seen).await,
        &vec!["4".to_owned()],
    );
    let _ = b.run(gb, &cre(6), Vec::new()).await;

    // 6. Inside an XA transaction graph writes are refused.
    w.ok("XA START 'gsql1'").await;
    let a = w.run(&ins(7)).await;
    ck.ok(
        "XA refuses a graph write",
        matches!(a, Answer::Refused(_)),
        || format!("{a:?}"),
    );
    w.ok("XA END 'gsql1'").await;
    let _ = w.run("XA ROLLBACK 'gsql1'").await;

    let want = dump(&mut w, &mut b, gb, false).await;
    let got = dump(&mut w, &mut b, gs, false).await;
    ck.same("the two graphs after the transactions", &want, &got);
    for g in [gs, gb] {
        w.ok(&format!("DROP GRAPH {DB}.{g}")).await;
    }
    w.ok(&format!("DROP TABLE {DB}.gtt")).await;
    ck.finish("graph_sql_transactions_match_bolt");
}

#[ignore = "live: needs the stack of tools/live/stack.sh; tools/live/README.md"]
#[tokio::test]
async fn graph_sql_prepared_writes() {
    let (au, ap) = admin();
    let mut ck = Checks::default();
    let mut w = Wire::login(&var("SPRIG_LIVE_GW1_MYSQL"), &au, &ap).await;
    let mut b = Bolt::login(&var("SPRIG_LIVE_GW1_BOLT"), &au, &ap).await;
    let mut n = Native::login(&var("SPRIG_LIVE_GW1_NATIVE"), &au, &ap).await;
    w.ok(&format!("CREATE DATABASE IF NOT EXISTS {DB}")).await;
    let (gb, gs, gn) = ("gp_bolt", "gp_sql", "gp_native");
    for g in [gb, gs, gn] {
        w.ok(&format!("DROP GRAPH IF EXISTS {DB}.{g}")).await;
        w.ok(&format!("CREATE GRAPH {DB}.{g}")).await;
    }
    let writes: Vec<PreparedCase> = vec![
        (
            "INSERT INTO GRAPH {g} (:P {name: ?, age: ?, born: date(?)})",
            "CREATE (:P {name: $a, age: $b, born: date($c)})",
            vec![
                ("a", PackValue::str("Eve")),
                ("b", PackValue::Int(33)),
                ("c", PackValue::str("1993-02-03")),
            ],
            vec![M::from("Eve"), M::from(33), M::from("1993-02-03")],
            vec![WireType::String, WireType::Int64, WireType::String],
            vec![
                Value::Text("Eve".into()),
                Value::Int(33),
                Value::Text("1993-02-03".into()),
            ],
        ),
        (
            "UPDATE GRAPH {g} SET p.age = ? FROM MATCH (p:P) WHERE p.name = ?",
            "MATCH (p:P) WHERE p.name = $b SET p.age = $a",
            vec![("a", PackValue::Int(34)), ("b", PackValue::str("Eve"))],
            vec![M::from(34), M::from("Eve")],
            vec![WireType::Int64, WireType::String],
            vec![Value::Int(34), Value::Text("Eve".into())],
        ),
        (
            "INSERT INTO GRAPH {g} (:Q {v: r.v, w: ?}) FROM (SELECT ? AS v) AS r",
            "CREATE (:Q {v: $b, w: $a})",
            vec![("a", PackValue::str("o'k")), ("b", PackValue::str("it's"))],
            vec![M::from("o'k"), M::from("it's")],
            vec![WireType::String, WireType::String],
            vec![Value::Text("o'k".into()), Value::Text("it's".into())],
        ),
    ];
    for (sql, cy, bp, mp, nt, np) in writes {
        let want = b.run(gb, cy, bp).await;
        let got = w
            .prepared(&sql.replace("{g}", &format!("{DB}.{gs}")), mp)
            .await;
        ck.same(&format!("{sql} (Bolt vs 3306)"), &want, &got);
        let got = n
            .prepared(&sql.replace("{g}", &format!("{DB}.{gn}")), nt, np)
            .await;
        ck.same(
            &format!("{sql} (Bolt vs native)"),
            &without_info(&want),
            &without_info(&got),
        );
    }
    let want = dump(&mut w, &mut b, gb, true).await;
    ck.ok(
        "prepared writes left nodes",
        want.iter().filter(|r| r.starts_with("node")).count() == 2,
        || format!("{want:#?}"),
    );
    for g in [gs, gn] {
        let got = dump(&mut w, &mut b, g, true).await;
        ck.same(&format!("{g} against Bolt"), &want, &got);
    }
    for g in [gb, gs, gn] {
        w.ok(&format!("DROP GRAPH {DB}.{g}")).await;
    }
    ck.finish("graph_sql_prepared_writes");
}

#[ignore = "live: needs the stack of tools/live/stack.sh; tools/live/README.md"]
#[tokio::test]
async fn graph_sql_writes_obey_rights_and_row_level_security() {
    let (au, ap) = admin();
    let t = tenant();
    let mut ck = Checks::default();
    let mysql = var("SPRIG_LIVE_GW1_MYSQL");
    let bolt = var("SPRIG_LIVE_GW1_BOLT");
    let native = var("SPRIG_LIVE_GW1_NATIVE");
    let mut w = Wire::login(&mysql, &au, &ap).await;
    w.ok(&format!("CREATE DATABASE IF NOT EXISTS {DB}")).await;
    let g = "gr";
    w.ok(&format!("DROP GRAPH IF EXISTS {DB}.{g}")).await;
    w.ok(&format!("CREATE GRAPH {DB}.{g}")).await;
    let mut ab = Bolt::login(&bolt, &au, &ap).await;
    let _ = ab
        .run(
            g,
            "CREATE (:Person {name: 'seed'}), (:Admin {name: 'root'})",
            Vec::new(),
        )
        .await;
    for u in ["gsql_ro", "gsql_lbl", "gsql_rls"] {
        let _ = w.run(&format!("DROP USER IF EXISTS '{u}'@'%'")).await;
        w.ok(&format!("CREATE USER '{u}'@'%' IDENTIFIED BY '{PW}'"))
            .await;
    }
    // Reads only.
    w.ok(&format!("GRANT SELECT ON {DB}.* TO 'gsql_ro'@'%'"))
        .await;
    // Reads, and writes of Person nodes only.
    w.ok(&format!(
        "GRANT READ ON GRAPH {DB}.{g} NODES Person TO 'gsql_lbl'@'%'"
    ))
    .await;
    w.ok(&format!(
        "GRANT READ ON GRAPH {DB}.{g} NODES Admin TO 'gsql_lbl'@'%'"
    ))
    .await;
    w.ok(&format!(
        "GRANT CREATE, SET PROPERTY {{*}} ON GRAPH {DB}.{g} NODES Person TO 'gsql_lbl'@'%'"
    ))
    .await;
    // Full rights on the graph; a policy on the source table.
    w.ok(&format!(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON {DB}.* TO 'gsql_rls'@'%'"
    ))
    .await;
    w.ok(&format!("DROP TABLE IF EXISTS {DB}.gsrc")).await;
    w.ok(&format!(
        "CREATE TABLE {DB}.gsrc (id INT PRIMARY KEY, owner VARCHAR(32))"
    ))
    .await;
    w.ok(&format!(
        "INSERT INTO {DB}.gsrc VALUES (1, 'gsql_rls'), (2, 'someone'), (3, 'gsql_rls')"
    ))
    .await;
    let _ = w
        .run(&format!("DROP POLICY IF EXISTS gsql_own ON {DB}.gsrc"))
        .await;
    w.ok(&format!(
        "CREATE POLICY gsql_own ON {DB}.gsrc USING (owner = SUBSTRING_INDEX(CURRENT_USER(), '@', 1))"
    ))
    .await;
    w.ok(&format!("ALTER TABLE {DB}.gsrc ENABLE ROW LEVEL SECURITY"))
        .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let gq = format!("{DB}.{g}");
    // The same writes from the same user over Bolt, 3306 and 54726.
    let cases: &[(&str, &[(&str, &str)])] = &[
        (
            "gsql_ro",
            &[
                (
                    "INSERT INTO GRAPH {g} (:Person {name: 'ro'})",
                    "CREATE (:Person {name: 'ro'})",
                ),
                (
                    "UPDATE GRAPH {g} SET p.x = 1 FROM MATCH (p:Person)",
                    "MATCH (p:Person) SET p.x = 1",
                ),
                (
                    "DETACH DELETE p FROM GRAPH {g} MATCH (p:Person)",
                    "MATCH (p:Person) DETACH DELETE p",
                ),
            ],
        ),
        (
            "gsql_lbl",
            &[
                (
                    "INSERT INTO GRAPH {g} (:Person {name: 'lbl'})",
                    "CREATE (:Person {name: 'lbl'})",
                ),
                (
                    "INSERT INTO GRAPH {g} (:Admin {name: 'lbl'})",
                    "CREATE (:Admin {name: 'lbl'})",
                ),
                (
                    "UPDATE GRAPH {g} SET p.x = 1 FROM MATCH (p:Person {name: 'seed'})",
                    "MATCH (p:Person {name: 'seed'}) SET p.x = 1",
                ),
                (
                    "UPDATE GRAPH {g} SET p.x = 1 FROM MATCH (p:Admin)",
                    "MATCH (p:Admin) SET p.x = 1",
                ),
                (
                    "DELETE p FROM GRAPH {g} MATCH (p:Person {name: 'lbl'})",
                    "MATCH (p:Person {name: 'lbl'}) DELETE p",
                ),
            ],
        ),
    ];
    for (u, writes) in cases {
        let login = format!("{t}.{u}");
        let mut ub = Bolt::login(&bolt, &login, PW).await;
        let mut uw = Wire::login(&mysql, &login, PW).await;
        let mut un = Native::login(&native, &login, PW).await;
        for (sql, cy) in *writes {
            let sql = sql.replace("{g}", &gq);
            // Each from the same state: what the Bolt write did is undone
            // by the admin before the SQL write, and so on.
            let before = dump(&mut w, &mut ab, g, false).await;
            let want = ub.run(g, cy, Vec::new()).await;
            let after_bolt = dump(&mut w, &mut ab, g, false).await;
            restore(&mut ab, g).await;
            let got = uw.run(&sql).await;
            let after_sql = dump(&mut w, &mut ab, g, false).await;
            restore(&mut ab, g).await;
            let got_n = un.run(&sql).await;
            let after_native = dump(&mut w, &mut ab, g, false).await;
            restore(&mut ab, g).await;
            ck.same(&format!("{u}: {sql} (Bolt vs 3306)"), &want, &got);
            ck.same(
                &format!("{u}: {sql} (Bolt vs native)"),
                &without_info(&want),
                &without_info(&got_n),
            );
            ck.same(
                &format!("{u}: {sql}: what is left (3306)"),
                &after_bolt,
                &after_sql,
            );
            ck.same(
                &format!("{u}: {sql}: what is left (native)"),
                &after_bolt,
                &after_native,
            );
            if *u == "gsql_ro" {
                ck.same(
                    &format!("{u}: {sql} refused"),
                    &got,
                    &Answer::Refused("denied".into()),
                );
                ck.same(&format!("{u}: {sql} left nothing"), &before, &after_sql);
            }
        }
    }
    // gsql_lbl's answers: Person writes pass, Admin writes are refused.
    {
        let login = format!("{t}.gsql_lbl");
        let mut uw = Wire::login(&mysql, &login, PW).await;
        let a = uw
            .run(&format!(
                "INSERT INTO GRAPH {gq} (:Person {{name: 'lbl2'}})"
            ))
            .await;
        ck.ok(
            "a Person node is written",
            matches!(a, Answer::Changed(_, _)),
            || format!("{a:?}"),
        );
        let a = uw
            .run(&format!("INSERT INTO GRAPH {gq} (:Admin {{name: 'lbl2'}})"))
            .await;
        ck.same(
            "an Admin node is refused",
            &a,
            &Answer::Refused("denied".into()),
        );
        restore(&mut ab, g).await;
    }
    // The source table's policy: only the user's rows become nodes.
    {
        let login = format!("{t}.gsql_rls");
        let mut uw = Wire::login(&mysql, &login, PW).await;
        let a = uw
            .run(&format!(
                "INSERT INTO GRAPH {gq} (:Src {{id: s.id}}) FROM (SELECT id FROM {DB}.gsrc ORDER BY id) AS s RETURNING count(*) AS n"
            ))
            .await;
        ck.same(
            "rows the policy lets the user read",
            &a,
            &Answer::Rows(vec!["2".into()]),
        );
        let ids = ab.rows(g, "MATCH (s:Src) RETURN s.id ORDER BY s.id").await;
        ck.same("their nodes", &ids, &vec!["1".to_owned(), "3".to_owned()]);
    }
    w.ok(&format!("DROP GRAPH {DB}.{g}")).await;
    w.ok(&format!("DROP TABLE {DB}.gsrc")).await;
    for u in ["gsql_ro", "gsql_lbl", "gsql_rls"] {
        let _ = w.run(&format!("DROP USER IF EXISTS '{u}'@'%'")).await;
    }
    ck.finish("graph_sql_writes_obey_rights_and_row_level_security");
}

/// Graph `g` back to its seed: one `Person` named seed, one `Admin`.
async fn restore(b: &mut Bolt, g: &str) {
    let _ = b.run(g, "MATCH (n) DETACH DELETE n", Vec::new()).await;
    let _ = b
        .run(
            g,
            "CREATE (:Person {name: 'seed'}), (:Admin {name: 'root'})",
            Vec::new(),
        )
        .await;
}
