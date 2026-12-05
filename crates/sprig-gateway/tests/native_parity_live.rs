//! The native protocol against the MySQL wire, live, under row-level
//! security and grants: the same user, the same statements, the same
//! answers.
//!
//! The administrator (`<tenant>.app`) creates database `natpar_db` with
//! tables `docs` (protected), `members` (read by a policy's subquery),
//! `notes`, `sink` and `locked` (no user has a privilege on it), users
//! `natpar_alice`, `natpar_bob` (both in role `natpar_reader`),
//! `natpar_carol`, and `natpar_dave` (SELECT only), and these policies on
//! `docs`:
//!
//! ```text
//! own    PERMISSIVE  ALL     PUBLIC         USING (owner = CURRENT_USER())
//! team   PERMISSIVE  SELECT  natpar_reader  USING (team IN (SELECT team FROM members WHERE uid = CURRENT_USER()))
//! small  RESTRICTIVE ALL     PUBLIC         USING (amount < 1000) WITH CHECK (amount < 1000)
//! ```
//!
//! Each user logs in on both ports (SCRAM-SHA-256 on the native one) and
//! runs the same statements on each:
//!
//! - **reads**, with the role off and on: rows, counts, sums, joins,
//!   subqueries, the invisible column, `EXPLAIN`, a table the user has no
//!   privilege on (1142), and a SQL `PREPARE` of the protected table
//!   (39366);
//! - **prepared reads**: the protocol's prepare and execute, with
//!   parameters, over every key;
//! - **writes**, each from the seed on each port: updates and deletes of
//!   visible and hidden rows, inserts the policy's check refuses (39363),
//!   an upsert and a `REPLACE` onto a hidden row (39363) and onto the
//!   user's own, `INSERT ... SELECT`, a multi-table update, a prepared
//!   update with parameters, and writes the grants refuse (1142).
//!
//! An answer is its rows, or its affected rows and warnings, or its error
//! number; after a write, also the table as the administrator sees it. Both
//! ports must give the same answer to every statement. Some answers are
//! also checked against the policy (a user sees fewer rows than the
//! administrator; a hidden row's upsert is refused), so two equally wrong
//! ports don't pass.
//!
//! ```sh
//! tools/live/stack.sh up && tools/live/stack.sh tenant acme sprig-dev-app
//! export SPRIG_TEST_NATIVE_PARITY=127.0.0.1:45106,127.0.0.1:45108   # 3306 persona, native
//! cargo test -p sprig-gateway --test native_parity_live -- --ignored --nocapture
//! ```
//!
//! `SPRIG_TEST_NATIVE_PARITY_TENANT` names the tenant (default `acme`) and
//! `SPRIG_TEST_NATIVE_PARITY_PASSWORD` its `app` login's password (default
//! `sprig-dev-app`). The test drops its database, users and role at the
//! end.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    missing_docs,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::fmt::Write as _;
use std::time::Duration;

use bytes::BytesMut;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};
use sprig_proto_mongo::scram::ScramClient;
use sprig_proto_native::frame::{Frame, FrameCodec, Kind, PREFACE};
use sprig_proto_native::messages::{
    AuthChallenge, AuthOk, AuthResponse, AuthStart, ColumnType, Done, Error, Hello, OpenChannel,
    Request, ResultHeader, SqlRequest, request, sql_request,
};
use sprig_proto_native::rows::{RowEncoder, Value, WireType, decode_batch};
use sprig_testkit::skip;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const GATEWAY: &str = "SPRIG_TEST_NATIVE_PARITY";
const DB: &str = "natpar_db";
const PW: &str = "Natpar-pw-1";
const USERS: [&str; 4] = ["natpar_alice", "natpar_bob", "natpar_carol", "natpar_dave"];

fn tenant() -> String {
    std::env::var("SPRIG_TEST_NATIVE_PARITY_TENANT").unwrap_or_else(|_| "acme".into())
}

fn admin_password() -> String {
    std::env::var("SPRIG_TEST_NATIVE_PARITY_PASSWORD").unwrap_or_else(|_| "sprig-dev-app".into())
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

/// What a statement answered, in a form both ports share.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Answer {
    /// A result set, every value as text (`NULL` for NULL).
    Rows(Vec<Vec<String>>),
    /// A statement without a result set.
    Changed { affected: u64, warnings: u32 },
    /// The error number.
    Refused(u16),
}

impl Answer {
    fn refused(&self, code: u16) -> bool {
        *self == Answer::Refused(code)
    }

    fn row_count(&self) -> Option<usize> {
        match self {
            Answer::Rows(r) => Some(r.len()),
            _ => None,
        }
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

fn native_text(v: &Value, scale: u32) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Int(i) => i.to_string(),
        Value::UInt(i) => i.to_string(),
        Value::Float32(f) => f.to_string(),
        Value::Float64(f) => f.to_string(),
        Value::Decimal(d) => d.to_text(u8::try_from(scale).unwrap_or(0)),
        Value::Text(s) => s.clone(),
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        Value::Year(y) => y.to_string(),
        other => format!("{other:?}"),
    }
}

fn row_text(row: &Row) -> Vec<String> {
    (0..row.len())
        .map(|i| row.as_ref(i).map_or_else(|| "NULL".into(), mysql_text))
        .collect()
}

/// A MySQL-wire session.
struct Wire(Conn);

impl Wire {
    async fn login(addr: &str, user: &str, pw: &str, db: Option<&str>) -> Self {
        let (host, port) = addr.split_once(':').unwrap();
        let opts = OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(format!("{}.{user}", tenant())))
            .pass(Some(pw))
            .db_name(db)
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
                    Answer::Rows(rows.iter().map(row_text).collect())
                } else {
                    Answer::Changed {
                        affected,
                        warnings: u32::from(self.0.get_warnings()),
                    }
                }
            }
        }
    }

    async fn prepared(&mut self, sql: &str, params: Vec<mysql_async::Value>) -> Answer {
        let stmt = match self.0.prep(sql).await {
            Ok(s) => s,
            Err(e) => return Answer::Refused(Self::code(&e)),
        };
        let has_rows = !stmt.columns().is_empty();
        let out = match self.0.exec_iter(&stmt, params).await {
            Err(e) => Answer::Refused(Self::code(&e)),
            Ok(mut r) => match r.collect::<Row>().await {
                Err(e) => Answer::Refused(Self::code(&e)),
                Ok(rows) => {
                    let affected = r.affected_rows();
                    drop(r);
                    if has_rows {
                        Answer::Rows(rows.iter().map(row_text).collect())
                    } else {
                        Answer::Changed {
                            affected,
                            warnings: u32::from(self.0.get_warnings()),
                        }
                    }
                }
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

    /// Preface, Hello, SCRAM-SHA-256 as `<tenant>.<user>`, channel 1 in `db`.
    async fn login(addr: &str, user: &str, pw: &str, db: &str) -> Self {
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
            driver_name: "native_parity_live".into(),
            ..Hello::default()
        };
        n.send(&Frame::message(Kind::Hello, 0, 1, &hello)).await;
        let w = n.frame().await;
        assert_eq!(w.kind, Kind::Welcome, "{w:?}");
        let login = format!("{}.{user}", tenant());
        let mut scram = ScramClient::new(&login, pw.as_bytes(), "natparnonce0123456789");
        let start = AuthStart {
            mechanism: "SCRAM-SHA-256".into(),
            login: login.clone(),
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
                database: db.into(),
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
        let mut scales = Vec::new();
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
                    scales = h.columns.iter().map(|c| c.scale).collect();
                    header = !h.columns.is_empty();
                }
                Kind::RowBatch => {
                    for r in decode_batch(&types, &f.body).unwrap() {
                        rows.push(
                            r.iter()
                                .zip(&scales)
                                .map(|(v, s)| native_text(v, *s))
                                .collect(),
                        );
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
                        Answer::Changed {
                            affected: d.affected_rows,
                            warnings: d.warnings,
                        }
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

fn describe(f: &Frame) -> String {
    if f.kind == Kind::Error
        && let Ok(e) = f.decode::<Error>()
    {
        return format!("error {} {}: {}", e.code, e.name, e.message);
    }
    format!("{:?}", f.kind)
}

// ---------------------------------------------------------------------------
// The checks
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Checks {
    n: usize,
    failed: Vec<String>,
}

impl Checks {
    fn same(&mut self, what: &str, wire: &Answer, native: &Answer) {
        self.n += 1;
        if wire != native {
            self.failed.push(format!(
                "{what}\n    3306:   {wire:?}\n    native: {native:?}"
            ));
        }
    }

    fn ok(&mut self, what: &str, pass: bool, detail: impl FnOnce() -> String) {
        self.n += 1;
        if !pass {
            self.failed.push(format!("{what}: {}", detail()));
        }
    }
}

fn seed_rows() -> Vec<(i64, String, i64, &'static str, i64)> {
    let owners = ["natpar_alice@%", "natpar_bob@%", "natpar_carol@%"];
    (1..=30i64)
        .map(|i| {
            (
                i,
                owners[usize::try_from(i % 3).unwrap()].to_owned(),
                i % 4,
                match i {
                    5 => "topsecret",
                    7 => "sevensecret",
                    _ => "plain",
                },
                if i % 5 == 0 { 5000 } else { i * 10 },
            )
        })
        .collect()
}

async fn admin_exec(admin: &mut Wire, sql: &str) {
    admin
        .0
        .query_drop(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn teardown(admin: &mut Wire) {
    for u in USERS {
        let _ = admin
            .0
            .query_drop(format!("DROP USER IF EXISTS '{u}'@'%'"))
            .await;
    }
    let _ = admin
        .0
        .query_drop("DROP ROLE IF EXISTS 'natpar_reader'")
        .await;
    let _ = admin
        .0
        .query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
}

async fn setup(admin: &mut Wire) {
    teardown(admin).await;
    for s in [
        format!("CREATE DATABASE {DB}"),
        format!(
            "CREATE TABLE {DB}.docs (id INT PRIMARY KEY, owner VARCHAR(64) NOT NULL, team INT, \
             secret VARCHAR(32), amount INT, hid INT INVISIBLE DEFAULT 7, KEY k_secret (secret))"
        ),
        format!("CREATE TABLE {DB}.members (uid VARCHAR(64), team INT)"),
        format!("CREATE TABLE {DB}.notes (id INT PRIMARY KEY, doc_id INT, body VARCHAR(32))"),
        format!("CREATE TABLE {DB}.sink (id INT PRIMARY KEY, secret VARCHAR(32))"),
        format!("CREATE TABLE {DB}.locked (id INT PRIMARY KEY)"),
        format!("INSERT INTO {DB}.members VALUES ('natpar_alice@%', 1), ('natpar_bob@%', 2)"),
        format!("INSERT INTO {DB}.locked VALUES (1), (2)"),
    ] {
        admin_exec(admin, &s).await;
    }
    let notes: Vec<String> = (1..=30).map(|i| format!("({i}, {i}, 'n{i}')")).collect();
    admin_exec(
        admin,
        &format!("INSERT INTO {DB}.notes VALUES {}", notes.join(", ")),
    )
    .await;
    for u in USERS {
        admin_exec(
            admin,
            &format!("CREATE USER '{u}'@'%' IDENTIFIED BY '{PW}'"),
        )
        .await;
    }
    for u in &USERS[..3] {
        for t in ["docs", "members", "notes", "sink"] {
            admin_exec(
                admin,
                &format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {DB}.{t} TO '{u}'@'%'"),
            )
            .await;
        }
    }
    for t in ["docs", "members", "notes", "sink"] {
        admin_exec(
            admin,
            &format!("GRANT SELECT ON {DB}.{t} TO 'natpar_dave'@'%'"),
        )
        .await;
    }
    for s in [
        "CREATE ROLE 'natpar_reader'".to_owned(),
        "GRANT 'natpar_reader' TO 'natpar_alice'@'%', 'natpar_bob'@'%'".to_owned(),
        format!(
            "CREATE POLICY own ON {DB}.docs AS PERMISSIVE FOR ALL TO PUBLIC USING (owner = CURRENT_USER())"
        ),
        format!(
            "CREATE POLICY team ON {DB}.docs FOR SELECT TO natpar_reader \
             USING (team IN (SELECT team FROM members WHERE uid = CURRENT_USER()))"
        ),
        format!(
            "CREATE POLICY small ON {DB}.docs AS RESTRICTIVE FOR ALL USING (amount < 1000) WITH CHECK (amount < 1000)"
        ),
        format!("ALTER TABLE {DB}.docs ENABLE ROW LEVEL SECURITY"),
    ] {
        admin_exec(admin, &s).await;
    }
}

/// Puts `docs` and `sink` back to the seed.
async fn reseed(admin: &mut Wire) {
    admin_exec(admin, &format!("DELETE FROM {DB}.docs")).await;
    admin_exec(admin, &format!("DELETE FROM {DB}.sink")).await;
    let mut values = String::new();
    for (i, (id, owner, team, secret, amount)) in seed_rows().into_iter().enumerate() {
        if i > 0 {
            values.push_str(", ");
        }
        write!(values, "({id}, '{owner}', {team}, '{secret}', {amount})").unwrap();
    }
    admin_exec(
        admin,
        &format!("INSERT INTO {DB}.docs (id, owner, team, secret, amount) VALUES {values}"),
    )
    .await;
}

/// The tables as the administrator sees them.
async fn snapshot(admin: &mut Wire) -> Answer {
    let docs = admin
        .run(&format!(
            "SELECT id, owner, team, secret, amount, hid FROM {DB}.docs ORDER BY id"
        ))
        .await;
    let sink = admin
        .run(&format!("SELECT id, secret FROM {DB}.sink ORDER BY id"))
        .await;
    match (docs, sink) {
        (Answer::Rows(mut d), Answer::Rows(s)) => {
            d.push(vec!["-- sink".into()]);
            d.extend(s);
            Answer::Rows(d)
        }
        other => panic!("snapshot: {other:?}"),
    }
}

const READS: &[&str] = &[
    "SELECT id FROM docs ORDER BY id",
    "SELECT COUNT(*) FROM docs",
    "SELECT SUM(amount), MIN(id), MAX(id) FROM docs",
    "SELECT id, secret FROM docs WHERE secret <> 'plain' ORDER BY id",
    "SELECT * FROM docs WHERE id = 5",
    "SELECT * FROM docs WHERE secret = 'topsecret'",
    "SELECT team, COUNT(*), SUM(amount) FROM docs GROUP BY team ORDER BY team",
    "SELECT d.id, n.body FROM docs d JOIN notes n ON n.doc_id = d.id ORDER BY d.id",
    "SELECT n.id FROM notes n LEFT JOIN docs d ON d.id = n.doc_id WHERE d.id IS NULL ORDER BY n.id",
    "SELECT id FROM docs WHERE id IN (SELECT doc_id FROM notes WHERE id < 20) ORDER BY id",
    "SELECT (SELECT COUNT(*) FROM docs) AS c",
    "SELECT EXISTS (SELECT 1 FROM docs WHERE id = 10)",
    "SELECT id, hid FROM docs ORDER BY id LIMIT 4",
    "SELECT id FROM docs ORDER BY amount DESC, id LIMIT 3 OFFSET 1",
    "SELECT id FROM docs UNION SELECT id + 100 FROM docs ORDER BY 1",
    "WITH v AS (SELECT id, amount FROM docs) SELECT COUNT(*), SUM(amount) FROM v",
    "SELECT id FROM docs FOR UPDATE",
    "SELECT id FROM locked",
    "SELECT * FROM docs, locked",
    "PREPARE p FROM 'SELECT id FROM docs'",
    "SELECT CURRENT_USER(), DATABASE()",
];

const ROLE_ON: &str = "SET ROLE 'natpar_reader'";
const ROLE_OFF: &str = "SET ROLE NONE";

async fn reads(ck: &mut Checks, w: &mut Wire, n: &mut Native, user: &str, admin_rows: usize) {
    for role in [ROLE_OFF, ROLE_ON] {
        let (a, b) = (w.run(role).await, n.run(role).await);
        ck.same(&format!("{user}: {role}"), &a, &b);
        let tag = if role == ROLE_ON {
            "role on"
        } else {
            "role off"
        };
        for sql in READS {
            let (a, b) = (w.run(sql).await, n.run(sql).await);
            ck.same(&format!("{user} ({tag}): {sql}"), &a, &b);
        }
        let all = n.run(READS[0]).await;
        ck.ok(
            &format!("{user} ({tag}) sees fewer rows than the administrator"),
            all.row_count().is_some_and(|c| c < admin_rows),
            || format!("{all:?} vs {admin_rows}"),
        );
        let locked = n.run("SELECT id FROM locked").await;
        ck.ok(
            &format!("{user} ({tag}): locked is 1142"),
            locked.refused(1142),
            || format!("{locked:?}"),
        );
        let prep = n.run("PREPARE p FROM 'SELECT id FROM docs'").await;
        ck.ok(
            &format!("{user} ({tag}): PREPARE of docs is 39366"),
            prep.refused(39366),
            || format!("{prep:?}"),
        );
    }
    // Prepared reads with parameters, every key and a range.
    for id in 1..=31i64 {
        let sql = "SELECT id, secret, amount FROM docs WHERE id = ?";
        let a = w.prepared(sql, vec![id.into()]).await;
        let b = n
            .prepared(sql, vec![WireType::Int64], vec![Value::Int(id)])
            .await;
        ck.same(&format!("{user}: prepared {sql} [{id}]"), &a, &b);
    }
    for (lo, hi) in [(0i64, 100i64), (50, 400), (0, 10_000)] {
        let sql = "SELECT COUNT(*), SUM(amount) FROM docs WHERE amount BETWEEN ? AND ?";
        let a = w.prepared(sql, vec![lo.into(), hi.into()]).await;
        let b = n
            .prepared(
                sql,
                vec![WireType::Int64, WireType::Int64],
                vec![Value::Int(lo), Value::Int(hi)],
            )
            .await;
        ck.same(&format!("{user}: prepared {sql} [{lo}, {hi}]"), &a, &b);
    }
    let a = w
        .prepared("SELECT id FROM locked WHERE id = ?", vec![1i64.into()])
        .await;
    let b = n
        .prepared(
            "SELECT id FROM locked WHERE id = ?",
            vec![WireType::Int64],
            vec![Value::Int(1)],
        )
        .await;
    ck.same(&format!("{user}: prepared read of locked"), &a, &b);
    ck.ok(
        &format!("{user}: prepared read of locked is 1142"),
        b.refused(1142),
        || format!("{b:?}"),
    );
}

/// One write: its text, or a prepared statement and its parameters.
enum Write {
    Text(String),
    Prepared(String, Vec<i64>),
}

fn writes(user: &str) -> Vec<(String, Write)> {
    let me = format!("{user}@%");
    let rows = seed_rows();
    let own = rows
        .iter()
        .find(|r| r.1 == me && r.4 < 1000)
        .map_or(0, |r| r.0);
    let hidden = rows.iter().find(|r| r.1 != me).map_or(0, |r| r.0);
    let large_own = rows
        .iter()
        .find(|r| r.1 == me && r.4 >= 1000)
        .map_or(0, |r| r.0);
    let other = if user == "natpar_bob" {
        "natpar_carol@%"
    } else {
        "natpar_bob@%"
    };
    let t = |name: &str, sql: String| (name.to_owned(), Write::Text(sql));
    vec![
        t("update all", "UPDATE docs SET team = team + 0, amount = amount + 1".into()),
        t("update hidden", format!("UPDATE docs SET amount = 1 WHERE id = {hidden}")),
        t("update own", format!("UPDATE docs SET amount = 3 WHERE id = {own}")),
        t("update own over the cap", format!("UPDATE docs SET amount = 5000 WHERE id = {own}")),
        t("update a large own row", format!("UPDATE docs SET amount = 1 WHERE id = {large_own}")),
        t("update own out of the policy", format!("UPDATE docs SET owner = 'natpar_dave@%' WHERE id = {own}")),
        t("delete hidden", format!("DELETE FROM docs WHERE id = {hidden}")),
        t("delete own", format!("DELETE FROM docs WHERE id = {own}")),
        t("delete all", "DELETE FROM docs".into()),
        t("insert other owner", format!("INSERT INTO docs (id, owner, team, secret, amount) VALUES (900, '{other}', 0, 'x', 1)")),
        t("insert large", format!("INSERT INTO docs (id, owner, team, secret, amount) VALUES (901, '{me}', 0, 'x', 5000)")),
        t("insert own", format!("INSERT INTO docs (id, owner, team, secret, amount) VALUES (902, '{me}', 0, 'x', 7)")),
        t("insert onto a hidden key", format!("INSERT INTO docs (id, owner, team, secret, amount) VALUES ({hidden}, '{me}', 0, 'x', 1)")),
        t("upsert onto a hidden row", format!("INSERT INTO docs (id, owner, team, secret, amount) VALUES ({hidden}, '{me}', 0, 'x', 1) ON DUPLICATE KEY UPDATE amount = 2")),
        t("replace onto a hidden row", format!("REPLACE INTO docs (id, owner, team, secret, amount) VALUES ({hidden}, '{me}', 0, 'x', 1)")),
        t("upsert onto own row", format!("INSERT INTO docs (id, owner, team, secret, amount) VALUES ({own}, '{me}', 0, 'x', 1) ON DUPLICATE KEY UPDATE amount = 2")),
        t("replace onto own row", format!("REPLACE INTO docs (id, owner, team, secret, amount) VALUES ({own}, '{me}', 0, 'y', 4)")),
        t("insert ignore onto a hidden key", format!("INSERT IGNORE INTO docs (id, owner, team, secret, amount) VALUES ({hidden}, '{me}', 0, 'x', 1)")),
        t("insert select", "INSERT INTO sink SELECT id, secret FROM docs".into()),
        t("multi-table update", "UPDATE docs d JOIN notes n ON n.doc_id = d.id SET d.team = d.team + 1".into()),
        t("multi-table delete", "DELETE d FROM docs d JOIN notes n ON n.doc_id = d.id WHERE n.id < 10".into()),
        t("insert locked", "INSERT INTO locked VALUES (3)".into()),
        ("prepared update own".into(), Write::Prepared("UPDATE docs SET amount = ? WHERE id = ?".into(), vec![9, own])),
        ("prepared update hidden".into(), Write::Prepared("UPDATE docs SET amount = ? WHERE id = ?".into(), vec![9, hidden])),
        ("prepared insert large".into(), Write::Prepared("INSERT INTO docs (id, owner, team, secret, amount) VALUES (?, CURRENT_USER(), 0, 'p', ?)".into(), vec![903, 5000])),
    ]
}

async fn write_on(w: &mut Wire, n: &mut Native, native: bool, write: &Write) -> Answer {
    match (write, native) {
        (Write::Text(sql), false) => w.run(sql).await,
        (Write::Text(sql), true) => n.run(sql).await,
        (Write::Prepared(sql, p), false) => {
            w.prepared(sql, p.iter().map(|v| (*v).into()).collect())
                .await
        }
        (Write::Prepared(sql, p), true) => {
            n.prepared(
                sql,
                vec![WireType::Int64; p.len()],
                p.iter().map(|v| Value::Int(*v)).collect(),
            )
            .await
        }
    }
}

async fn write_checks(ck: &mut Checks, admin: &mut Wire, w: &mut Wire, n: &mut Native, user: &str) {
    for (name, write) in writes(user) {
        reseed(admin).await;
        let a = write_on(w, n, false, &write).await;
        let after_a = snapshot(admin).await;
        reseed(admin).await;
        let b = write_on(w, n, true, &write).await;
        let after_b = snapshot(admin).await;
        ck.same(&format!("{user}: {name}"), &a, &b);
        ck.same(
            &format!("{user}: {name}: the tables after"),
            &after_a,
            &after_b,
        );
        let want = match name.as_str() {
            "upsert onto a hidden row"
            | "replace onto a hidden row"
            | "insert other owner"
            | "insert large"
            | "update own out of the policy"
            | "prepared insert large" => Some(39363),
            "insert locked" => Some(1142),
            _ => None,
        };
        if let Some(code) = want {
            ck.ok(
                &format!("{user}: {name} is {code}"),
                b.refused(code),
                || format!("{b:?}"),
            );
        }
        if name == "update hidden" || name == "delete hidden" || name == "prepared update hidden" {
            ck.ok(
                &format!("{user}: {name} changes nothing"),
                matches!(b, Answer::Changed { affected: 0, .. }),
                || format!("{b:?}"),
            );
        }
    }
}

async fn dave_checks(ck: &mut Checks, admin: &mut Wire, w: &mut Wire, n: &mut Native) {
    // SELECT only: every write is refused by the grants, on both ports.
    for sql in [
        "INSERT INTO docs (id, owner, team, secret, amount) VALUES (950, 'natpar_dave@%', 0, 'x', 1)",
        "UPDATE docs SET amount = 1",
        "DELETE FROM docs",
        "REPLACE INTO docs (id, owner, team, secret, amount) VALUES (1, 'natpar_dave@%', 0, 'x', 1)",
        "INSERT INTO sink SELECT id, secret FROM docs",
    ] {
        reseed(admin).await;
        let (a, b) = (w.run(sql).await, n.run(sql).await);
        ck.same(&format!("natpar_dave: {sql}"), &a, &b);
        ck.ok(
            &format!("natpar_dave: {sql} is 1142"),
            b.refused(1142),
            || format!("{b:?}"),
        );
    }
    for sql in READS {
        let (a, b) = (w.run(sql).await, n.run(sql).await);
        ck.same(&format!("natpar_dave: {sql}"), &a, &b);
    }
}

#[ignore = "live: needs SPRIG_TEST_NATIVE_PARITY (3306 persona, native); tools/live/README.md"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_matches_the_mysql_wire_under_row_security_and_grants() {
    let Some(addrs) = skip::var(GATEWAY) else {
        skip::report_missing(
            GATEWAY,
            "native_matches_the_mysql_wire_under_row_security_and_grants",
        );
        panic!("live test run without its environment: see tools/live/README.md");
    };
    let addrs = skip::urls(&addrs);
    assert_eq!(
        addrs.len(),
        2,
        "{GATEWAY}: the 3306 persona's address, then the native one"
    );
    let (wire_addr, native_addr) = (addrs[0].as_str(), addrs[1].as_str());
    let mut admin = Wire::login(wire_addr, "app", &admin_password(), None).await;
    setup(&mut admin).await;
    reseed(&mut admin).await;
    let admin_rows = admin
        .run(&format!("SELECT id FROM {DB}.docs"))
        .await
        .row_count()
        .unwrap();

    let mut ck = Checks::default();
    for user in &USERS[..3] {
        let mut w = Wire::login(wire_addr, user, PW, Some(DB)).await;
        let mut n = Native::login(native_addr, user, PW, DB).await;
        reseed(&mut admin).await;
        reads(&mut ck, &mut w, &mut n, user, admin_rows).await;
        write_checks(&mut ck, &mut admin, &mut w, &mut n, user).await;
    }
    let mut w = Wire::login(wire_addr, "natpar_dave", PW, Some(DB)).await;
    let mut n = Native::login(native_addr, "natpar_dave", PW, DB).await;
    dave_checks(&mut ck, &mut admin, &mut w, &mut n).await;

    // A wrong password is refused on both ports alike (1045).
    let bad = Native::try_login(native_addr, "natpar_alice", "wrong").await;
    ck.ok("native: wrong password is 1045", bad == Some(1045), || {
        format!("{bad:?}")
    });

    teardown(&mut admin).await;
    println!("native parity: {} checks, {} failed", ck.n, ck.failed.len());
    assert!(
        ck.failed.is_empty(),
        "{} of {} checks failed:\n{}",
        ck.failed.len(),
        ck.n,
        ck.failed.join("\n")
    );
}

impl Native {
    /// A login that may fail: the refusal's error number, or `None` when
    /// it succeeded.
    async fn try_login(addr: &str, user: &str, pw: &str) -> Option<u16> {
        let s = TcpStream::connect(addr).await.unwrap();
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
            driver_name: "native_parity_live".into(),
            ..Hello::default()
        };
        n.send(&Frame::message(Kind::Hello, 0, 1, &hello)).await;
        let _ = n.frame().await;
        let login = format!("{}.{user}", tenant());
        let mut scram = ScramClient::new(&login, pw.as_bytes(), "natparnonce9876543210");
        let start = AuthStart {
            mechanism: "SCRAM-SHA-256".into(),
            login,
            payload: scram.first(),
        };
        n.send(&Frame::message(Kind::AuthStart, 0, 2, &start)).await;
        let mut f = n.frame().await;
        if f.kind == Kind::AuthChallenge {
            let ch: AuthChallenge = f.decode().unwrap();
            let fin = scram.finish(&ch.payload).unwrap();
            n.send(&Frame::message(
                Kind::AuthResponse,
                0,
                2,
                &AuthResponse { payload: fin },
            ))
            .await;
            f = n.frame().await;
        }
        match f.kind {
            Kind::AuthOk => None,
            Kind::Error => Some(u16::try_from(f.decode::<Error>().unwrap().code).unwrap()),
            other => panic!("login answered {other:?}"),
        }
    }
}
