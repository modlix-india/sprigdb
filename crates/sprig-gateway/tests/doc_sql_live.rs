//! Document writes in SQL (SE1819, SE1910–SE1915) against the same writes
//! over the MongoDB protocol, live on the stack of `tools/live/stack.sh`.
//!
//! - **Writes** (`doc_sql_writes_match_mongo`): one script of writes
//!   (inserts of every BSON type, field orders, generated and string
//!   `_id`s, a prepared insert, duplicates, `$jsonSchema` refusals, a
//!   validation's refusal, field updates, nested and array updates,
//!   removals, a counter past 2^53, `ON DUPLICATE KEY UPDATE`, `REPLACE`,
//!   deletes) runs on four collections with the same validator, the same
//!   `CREATE VALIDATION` and the same five indexes: as MongoDB commands
//!   (port 27017's protocol), and as SQL statements on the MySQL port, the
//!   native port (54726's protocol) and the MariaDB port. Every answer must
//!   agree (an error and the SQL number it stands for; a validation error's
//!   details), and so must what is left: each document's BSON bytes, the
//!   rows SQL reads, the collections' indexes and what a hinted scan of
//!   each finds, and the change-stream events each write sent, in order.
//! - **Transactions** (`doc_sql_writes_join_the_transaction`): a table row
//!   and documents written in one SQL transaction commit or roll back
//!   together, on both SQL ports; `autocommit = 0` opens the transaction; a
//!   failed statement undoes only itself; one statement writes a table and
//!   a collection; a MongoDB write of a document the transaction wrote
//!   waits for it; the change stream shows only what committed.
//! - **Row-level security** (`doc_sql_writes_obey_row_level_security`):
//!   policies made over MongoDB (`sprigCreatePolicy`) and written in SQL
//!   (`CREATE POLICY ... ON db.coll`, SE1781) bind SQL writes as they bind
//!   MongoDB's: the same answers to the same writes from the same user
//!   (39363 for a new document outside `WITH CHECK`, nothing changed or
//!   deleted outside `USING`), the same documents left; a user without the
//!   right gets 1142 (MongoDB: 13).
//!
//! ```sh
//! tools/live/stack.sh up 1 && tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test doc_sql_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::HashSet;
use std::time::Duration;

use bytes::BytesMut;
use mongodb::bson::spec::BinarySubtype;
use mongodb::bson::{self, Binary, Bson, DateTime, Decimal128, Document, doc, oid::ObjectId};
use mongodb::{ClientSession, Database};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};
use sprig_proto_mongo::scram::ScramClient;
use sprig_proto_native::frame::{Frame, FrameCodec, Kind, PREFACE};
use sprig_proto_native::messages::{
    AuthChallenge, AuthOk, AuthResponse, AuthStart, ColumnType, Done, Error, Hello, OpenChannel,
    Request, ResultHeader, SqlRequest, request, sql_request,
};
use sprig_proto_native::rows::{RowEncoder, Value, WireType, decode_batch};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// The database of the writes script.
const DB: &str = "docsql";
/// The database of the transactions test.
const TXDB: &str = "docsql_tx";
/// The database of the row-level security test.
const RLSDB: &str = "docsql_rls";
const PW: &str = "Docsql-pw-1";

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

/// What a write answered, in a form MongoDB and SQL share.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Out {
    /// Documents written (MongoDB: `n` of an insert or delete, `nModified`
    /// plus upserts of an update; SQL: affected rows).
    Done(u64),
    /// Rows of an SQL result, as text (`NULL` for NULL).
    Rows(Vec<String>),
    /// The SQL error number (a MongoDB error mapped to the number it stands
    /// for) and the message.
    Refused(i64, String),
}

impl Out {
    fn code(&self) -> Option<i64> {
        match self {
            Out::Refused(c, _) => Some(*c),
            _ => None,
        }
    }
}

/// The SQL error number a MongoDB error code stands for.
fn sql_code(code: i64, info: Option<&Document>) -> i64 {
    match code {
        11000 => 1062,
        121 => {
            let sprig = info
                .and_then(|i| i.get_document("details").ok())
                .and_then(|d| d.get_str("operatorName").ok())
                == Some("sprigValidation");
            if sprig { 39863 } else { 39667 }
        }
        13 => 1142,
        other => other,
    }
}

/// The SQL message a MongoDB validation error must have: a validation's
/// message alone (39863); the validator's details after
/// `Document failed validation: ` as relaxed Extended JSON (39667, SE1913).
fn validation_text(code: i64, msg: &str, info: Option<&Document>) -> String {
    match (code, info) {
        (39667, Some(i)) => format!(
            "Document failed validation: {}",
            Bson::Document(i.clone()).into_relaxed_extjson()
        ),
        _ => msg.to_owned(),
    }
}

fn num(d: &Document, key: &str) -> Option<u64> {
    match d.get(key)? {
        Bson::Int32(i) => u64::try_from(*i).ok(),
        Bson::Int64(i) => u64::try_from(*i).ok(),
        _ => None,
    }
}

fn mongo_error(e: &mongodb::error::Error) -> (i64, String) {
    match e.kind.as_ref() {
        mongodb::error::ErrorKind::Command(c) => (i64::from(c.code), c.message.clone()),
        mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(w)) => {
            (i64::from(w.code), w.message.clone())
        }
        other => (0, format!("{other:?}")),
    }
}

/// A MongoDB write command's reply as an [`Out`].
fn mongo_out(r: Result<Document, mongodb::error::Error>) -> Out {
    match r {
        Err(e) => {
            let (c, m) = mongo_error(&e);
            Out::Refused(sql_code(c, None), m)
        }
        Ok(reply) => {
            if let Ok(errs) = reply.get_array("writeErrors")
                && let Some(Bson::Document(e)) = errs.first()
            {
                let code = match e.get("code") {
                    Some(Bson::Int32(c)) => i64::from(*c),
                    Some(Bson::Int64(c)) => *c,
                    _ => 0,
                };
                let msg = e.get_str("errmsg").unwrap_or_default();
                let info = e.get_document("errInfo").ok();
                let sql = sql_code(code, info);
                return Out::Refused(sql, validation_text(sql, msg, info));
            }
            if let Ok(up) = reply.get_array("upserted") {
                let n = u64::try_from(up.len()).unwrap();
                return Out::Done(n + num(&reply, "nModified").unwrap_or(0));
            }
            Out::Done(
                num(&reply, "nModified")
                    .or_else(|| num(&reply, "n"))
                    .unwrap_or(0),
            )
        }
    }
}

/// Whether an SQL answer `s` stands for MongoDB's `m`, an SQL write
/// counting `factor` rows per document (`REPLACE` and an `ON DUPLICATE
/// KEY UPDATE` that updates: 2).
fn agrees(m: &Out, s: &Out, factor: u64) -> bool {
    match (m, s) {
        (Out::Done(a), Out::Done(b)) => a * factor == *b,
        // A validation's or the validator's error: the same text. Other
        // errors: the same number (a duplicate key's text is MySQL's).
        (Out::Refused(a, am), Out::Refused(b, bm)) => {
            a == b && (!matches!(a, 39667 | 39863) || am == bm)
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// SQL sessions
// ---------------------------------------------------------------------------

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

/// A MySQL-wire session (the MySQL or the MariaDB port).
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

    fn refused(e: &mysql_async::Error) -> Out {
        match e {
            mysql_async::Error::Server(s) => Out::Refused(i64::from(s.code), s.message.clone()),
            other => panic!("not a server error: {other}"),
        }
    }

    fn rows(rows: &[Row]) -> Vec<String> {
        rows.iter()
            .map(|row| {
                (0..row.len())
                    .map(|i| row.as_ref(i).map_or_else(|| "NULL".into(), mysql_text))
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect()
    }

    async fn run(&mut self, sql: &str) -> Out {
        match self.0.query_iter(sql).await {
            Err(e) => Self::refused(&e),
            Ok(mut r) => {
                let has_rows = r.columns().is_some_and(|c| !c.is_empty());
                let rows: Vec<Row> = match r.collect().await {
                    Ok(rows) => rows,
                    Err(e) => return Self::refused(&e),
                };
                let affected = r.affected_rows();
                drop(r);
                if has_rows {
                    Out::Rows(Self::rows(&rows))
                } else {
                    Out::Done(affected)
                }
            }
        }
    }

    async fn prepared(&mut self, sql: &str, params: &[&str]) -> Out {
        let stmt = match self.0.prep(sql).await {
            Ok(s) => s,
            Err(e) => return Self::refused(&e),
        };
        let vals: Vec<mysql_async::Value> = params
            .iter()
            .map(|p| mysql_async::Value::Bytes(p.as_bytes().to_vec()))
            .collect();
        let out = match self.0.exec_iter(&stmt, vals).await {
            Err(e) => Self::refused(&e),
            Ok(mut r) => {
                let has_rows = r.columns().is_some_and(|c| !c.is_empty());
                match r.collect::<Row>().await {
                    Err(e) => Self::refused(&e),
                    Ok(rows) => {
                        let affected = r.affected_rows();
                        drop(r);
                        if has_rows {
                            Out::Rows(Self::rows(&rows))
                        } else {
                            Out::Done(affected)
                        }
                    }
                }
            }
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
            driver_name: "doc_sql_live".into(),
            ..Hello::default()
        };
        n.send(&Frame::message(Kind::Hello, 0, 1, &hello)).await;
        let w = n.frame().await;
        assert_eq!(w.kind, Kind::Welcome, "{w:?}");
        let mut scram = ScramClient::new(login, pw.as_bytes(), "docsqlnonce0123456789a");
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
    ) -> (Out, u32) {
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
                    return (Out::Refused(i64::from(e.code), e.message), 0);
                }
                Kind::Done if f.last => {
                    let d: Done = f.decode().unwrap();
                    let out = if header {
                        Out::Rows(rows)
                    } else {
                        Out::Done(d.affected_rows)
                    };
                    return (out, d.statement_id);
                }
                Kind::Done => {}
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    async fn run(&mut self, sql: &str) -> Out {
        self.request(sql_request::Op::Query(sql.into()), Vec::new(), Vec::new())
            .await
            .0
    }

    async fn prepared(&mut self, sql: &str, params: &[&str]) -> Out {
        let (prep, stmt) = self
            .request(sql_request::Op::Prepare(sql.into()), Vec::new(), Vec::new())
            .await;
        if let Out::Refused(..) = prep {
            return prep;
        }
        let types = vec![WireType::String; params.len()];
        let vals = params
            .iter()
            .map(|p| Value::Text((*p).to_owned()))
            .collect();
        let (out, _) = self
            .request(sql_request::Op::Execute(stmt), types, vals)
            .await;
        let _ = self
            .request(sql_request::Op::Close(stmt), Vec::new(), Vec::new())
            .await;
        out
    }
}

/// An SQL session on one of the ports.
enum Sql {
    Wire(Wire),
    Native(Native),
}

impl Sql {
    async fn open(port: &str, user: &str, pw: &str) -> Self {
        match port {
            "native" => Sql::Native(Native::login(&var("SPRIG_LIVE_GW1_NATIVE"), user, pw).await),
            "mariadb" => Sql::Wire(Wire::login(&var("SPRIG_LIVE_GW1_MARIADB"), user, pw).await),
            _ => Sql::Wire(Wire::login(&var("SPRIG_LIVE_GW1_MYSQL"), user, pw).await),
        }
    }

    async fn run(&mut self, sql: &str) -> Out {
        match self {
            Sql::Wire(w) => w.run(sql).await,
            Sql::Native(n) => n.run(sql).await,
        }
    }

    async fn ok(&mut self, sql: &str) {
        let r = self.run(sql).await;
        assert!(r.code().is_none(), "{sql}: {r:?}");
    }

    async fn prepared(&mut self, sql: &str, params: &[&str]) -> Out {
        match self {
            Sql::Wire(w) => w.prepared(sql, params).await,
            Sql::Native(n) => n.prepared(sql, params).await,
        }
    }
}

// ---------------------------------------------------------------------------
// MongoDB helpers
// ---------------------------------------------------------------------------

async fn mongo_client(user: &str, pw: &str) -> mongodb::Client {
    let uri = format!(
        "mongodb://{user}:{pw}@{}/?authSource=admin&directConnection=true",
        var("SPRIG_LIVE_GW1_MONGO")
    );
    mongodb::Client::with_uri_str(&uri).await.unwrap()
}

async fn must(db: &Database, c: Document) -> Document {
    let shown = c.to_string();
    db.run_command(c)
        .await
        .unwrap_or_else(|e| panic!("{shown}: {e}"))
}

/// `d` with its first field (the collection a command names) set to `c`.
fn named(mut d: Document, c: &str) -> Document {
    let k = d.keys().next().unwrap().clone();
    d.insert(k, c);
    d
}

/// Every document of `c`, by `_id`.
async fn all_docs(db: &Database, c: &str) -> Vec<Document> {
    let r = must(
        db,
        doc! {"find": c, "sort": {"_id": 1}, "batchSize": 10_000},
    )
    .await;
    r.get_document("cursor")
        .unwrap()
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .map(|b| b.as_document().unwrap().clone())
        .collect()
}

/// A change stream on `c` (an aggregate with `$changeStream`, its cursor
/// read with `getMore` in the same session).
struct Stream {
    coll: String,
    id: i64,
    session: ClientSession,
    events: Vec<Document>,
}

impl Stream {
    async fn open(client: &mongodb::Client, db: &Database, c: &str) -> Self {
        let mut session = client.start_session().await.unwrap();
        let r = db
            .run_command(doc! {"aggregate": c, "pipeline": [{"$changeStream": {}}], "cursor": {}})
            .session(&mut session)
            .await
            .unwrap_or_else(|e| panic!("watch {c}: {e}"));
        let cur = r.get_document("cursor").unwrap();
        let events = cur
            .get_array("firstBatch")
            .map(|a| a.iter().map(|b| b.as_document().unwrap().clone()).collect())
            .unwrap_or_default();
        Self {
            coll: c.to_owned(),
            id: cur.get_i64("id").unwrap(),
            session,
            events,
        }
    }

    /// Reads events until `want` have come and two reads bring none (at
    /// most 30 s).
    async fn drain(&mut self, db: &Database, want: usize) -> &[Document] {
        let mut empty = 0;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while (self.events.len() < want || empty < 2) && tokio::time::Instant::now() < deadline {
            let r = db
                .run_command(
                    doc! {"getMore": self.id, "collection": self.coll.as_str(), "maxTimeMS": 400},
                )
                .session(&mut self.session)
                .await
                .unwrap_or_else(|e| panic!("getMore on {}: {e}", self.coll));
            let batch = r
                .get_document("cursor")
                .unwrap()
                .get_array("nextBatch")
                .cloned()
                .unwrap_or_default();
            if batch.is_empty() {
                empty += 1;
            } else {
                empty = 0;
                self.events
                    .extend(batch.iter().map(|b| b.as_document().unwrap().clone()));
            }
        }
        &self.events
    }
}

/// `v` with the generated `_id`s in `gen_ids` written as `"GEN"`.
fn masked(v: &Bson, gen_ids: &HashSet<ObjectId>) -> Bson {
    match v {
        Bson::ObjectId(o) if gen_ids.contains(o) => Bson::String("GEN".into()),
        Bson::Document(d) => Bson::Document(masked_doc(d, gen_ids)),
        Bson::Array(a) => Bson::Array(a.iter().map(|x| masked(x, gen_ids)).collect()),
        other => other.clone(),
    }
}

fn masked_doc(d: &Document, gen_ids: &HashSet<ObjectId>) -> Document {
    d.iter()
        .map(|(k, v)| (k.clone(), masked(v, gen_ids)))
        .collect()
}

/// A change event without what differs between collections and runs.
fn event_shape(e: &Document, gen_ids: &HashSet<ObjectId>) -> Document {
    let mut d = masked_doc(e, gen_ids);
    for k in [
        "_id",
        "clusterTime",
        "wallTime",
        "collectionUUID",
        "lsid",
        "txnNumber",
    ] {
        d.remove(k);
    }
    if let Ok(ns) = d.get_document_mut("ns") {
        ns.insert("coll", Bson::String("C".into()));
    }
    d
}

/// The generated `_id`s of `docs` (documents with `gen: "yes"`).
fn generated(docs: &[Document]) -> HashSet<ObjectId> {
    docs.iter()
        .filter(|d| d.get_str("gen").ok() == Some("yes"))
        .filter_map(|d| d.get_object_id("_id").ok())
        .collect()
}

fn ejson(d: &Document) -> String {
    Bson::Document(d.clone()).into_relaxed_extjson().to_string()
}

// ---------------------------------------------------------------------------
// Checks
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

// ---------------------------------------------------------------------------
// The writes script
// ---------------------------------------------------------------------------

/// One write: the MongoDB command (its first field names the collection)
/// and the SQL statement (`{C}` the collection).
struct Step {
    what: &'static str,
    mongo: Document,
    sql: String,
    /// Prepared on the SQL side with these values.
    params: Vec<String>,
    /// SQL affected rows per MongoDB document.
    factor: u64,
    /// What the native port answers instead: it counts the rows a write
    /// found, as with `CLIENT_FOUND_ROWS` (its executor's capabilities).
    found: Option<Out>,
}

fn step(what: &'static str, mongo: Document, sql: &str) -> Step {
    Step {
        what,
        mongo,
        sql: sql.to_owned(),
        params: Vec::new(),
        factor: 1,
        found: None,
    }
}

const OID: &str = "6730b2f0c1a4e5d6f7a8b9c0";

fn dec(s: &str) -> Bson {
    Bson::Decimal128(s.parse::<Decimal128>().unwrap())
}

fn set_one(id: Bson, set: Document) -> Document {
    doc! {"update": "C", "updates": [{"q": {"_id": id}, "u": set}]}
}

fn script() -> Vec<Step> {
    let oid = Bson::ObjectId(ObjectId::parse_str(OID).unwrap());
    let uuid = Bson::Binary(Binary {
        subtype: BinarySubtype::Uuid,
        bytes: (0u8..16).collect(),
    });
    let typed = doc! {
        "_id": oid.clone(), "name": "pear", "qty": 7_i64, "price": dec("59.90"),
        "at": DateTime::from_millis(1_762_510_500_000), "ratio": 5.0_f64,
        "big": 9_007_199_254_740_993_i64,
        "nested": {"z": 1, "a": {"y": 2, "b": 3}},
        "items": [{"p": dec("1.50"), "n": 2}],
        "u": uuid, "flag": true, "none": Bson::Null, "sku": "P1", "cat": "fruit",
    };
    let typed_json = r#"{"_id": "6730b2f0c1a4e5d6f7a8b9c0", "name": "pear", "qty": 7, "price": 59.90, "at": "2025-11-07T10:15:00.000Z", "ratio": 5.0, "big": 9007199254740993, "nested": {"z": 1, "a": {"y": 2, "b": 3}}, "items": [{"p": 1.50, "n": 2}], "u": "00010203-0405-0607-0809-0a0b0c0d0e0f", "flag": true, "none": null, "sku": "P1", "cat": "fruit"}"#;
    let typed_types = r#"{"_id": "objectId", "qty": "long", "price": "decimal", "at": "date", "items.0.p": "decimal", "u": "uuid"}"#;
    let w_oid = format!("_id = '{OID}'");
    let mut prepared = step(
        "a prepared insert",
        doc! {"insert": "C", "documents": [{"_id": 50, "name": "prep", "qty": 2,
        "when": DateTime::from_millis(1_767_323_045_006)}]},
        "INSERT INTO {C} (doc, _types) VALUES (?, ?)",
    );
    prepared.params = vec![
        r#"{"_id": 50, "name": "prep", "qty": 2, "when": "2026-01-02T03:04:05.006Z"}"#.into(),
        r#"{"when": "date"}"#.into(),
    ];
    let mut odku = step(
        "ON DUPLICATE KEY UPDATE of an existing document",
        doc! {"update": "C", "updates": [{"q": {"_id": 1}, "u": {"$set": {"qty": 9}}, "upsert": true}]},
        r#"INSERT INTO {C} (doc) VALUES ('{"_id": 1, "name": "x"}') ON DUPLICATE KEY UPDATE doc = JSON_SET(doc, '$.qty', 9)"#,
    );
    odku.factor = 2;
    let mut replace = step(
        "REPLACE of a document",
        doc! {"update": "C", "updates": [{"q": {"_id": 3}, "u": {"name": "z2", "sku": "Z1", "b": 1, "a": 2}}]},
        r#"REPLACE INTO {C} (doc) VALUES ('{"_id": 3, "name": "z2", "sku": "Z1", "b": 1, "a": 2}')"#,
    );
    replace.factor = 2;
    let mut unchanged = step(
        "update changing nothing",
        set_one(Bson::Int32(1), doc! {"$set": {"qty": 9}}),
        "UPDATE {C} SET doc = JSON_SET(doc, '$.qty', 9) WHERE _id = '1'",
    );
    unchanged.found = Some(Out::Done(1));
    vec![
        step(
            "insert with an int _id",
            doc! {"insert": "C", "documents": [{"_id": 1, "name": "apple", "qty": 5, "cat": "fruit",
            "tags": ["red", "sweet"], "sku": "A1"}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"_id": 1, "name": "apple", "qty": 5, "cat": "fruit", "tags": ["red", "sweet"], "sku": "A1"}')"#,
        ),
        step(
            "insert of every type",
            doc! {"insert": "C", "documents": [typed]},
            &format!("INSERT INTO {{C}} (doc, _types) VALUES ('{typed_json}', '{typed_types}')"),
        ),
        step(
            "insert keeps the field order",
            doc! {"insert": "C", "documents": [{"_id": 3, "zeta": 1, "alpha": 2, "mid": {"b": 1, "a": 2},
            "name": "z", "sku": "Z1"}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"_id": 3, "zeta": 1, "alpha": 2, "mid": {"b": 1, "a": 2}, "name": "z", "sku": "Z1"}')"#,
        ),
        step(
            "insert without an _id",
            doc! {"insert": "C", "documents": [{"_id": ObjectId::new(), "gen": "yes", "name": "g"}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"gen": "yes", "name": "g"}')"#,
        ),
        step(
            "insert with the _id column",
            doc! {"insert": "C", "documents": [{"_id": "77", "name": "idcol"}]},
            r#"INSERT INTO {C} (_id, doc) VALUES ('77', '{"name": "idcol"}')"#,
        ),
        step(
            "insert of two documents",
            doc! {"insert": "C", "documents": [{"_id": 10, "name": "t10", "grp": "tmp"},
            {"_id": 11, "name": "t11", "grp": "tmp"}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"_id": 10, "name": "t10", "grp": "tmp"}'), ('{"_id": 11, "name": "t11", "grp": "tmp"}')"#,
        ),
        prepared,
        step(
            "insert of a duplicate _id",
            doc! {"insert": "C", "documents": [{"_id": 1, "name": "dup"}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"_id": 1, "name": "dup"}')"#,
        ),
        step(
            "insert of a duplicate unique key",
            doc! {"insert": "C", "documents": [{"_id": 6, "name": "dupsku", "sku": "A1"}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"_id": 6, "name": "dupsku", "sku": "A1"}')"#,
        ),
        step(
            "insert the validator refuses (no name)",
            doc! {"insert": "C", "documents": [{"_id": 7, "qty": 1}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"_id": 7, "qty": 1}')"#,
        ),
        step(
            "insert the validator refuses (qty below 0)",
            doc! {"insert": "C", "documents": [{"_id": 8, "name": "neg", "qty": -3}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"_id": 8, "name": "neg", "qty": -3}')"#,
        ),
        step(
            "insert a validation refuses",
            doc! {"insert": "C", "documents": [{"_id": 9, "name": "huge", "qty": 5000}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"_id": 9, "name": "huge", "qty": 5000}')"#,
        ),
        step(
            "update of one field",
            set_one(Bson::Int32(1), doc! {"$set": {"qty": 6}}),
            "UPDATE {C} SET doc = JSON_SET(doc, '$.qty', 6) WHERE _id = '1'",
        ),
        step(
            "update adding fields",
            set_one(Bson::Int32(3), doc! {"$set": {"zeta2": "z", "alpha2": 1}}),
            "UPDATE {C} SET doc = JSON_SET(doc, '$.zeta2', 'z', '$.alpha2', 1) WHERE _id = '3'",
        ),
        step(
            "update of a typed document's other field",
            set_one(oid.clone(), doc! {"$set": {"name": "pear2"}}),
            &format!("UPDATE {{C}} SET doc = JSON_SET(doc, '$.name', 'pear2') WHERE {w_oid}"),
        ),
        step(
            "update of nested fields",
            set_one(
                oid.clone(),
                doc! {"$set": {"nested.a.c": 4, "nested.a.b": 30}},
            ),
            &format!(
                "UPDATE {{C}} SET doc = JSON_SET(doc, '$.nested.a.c', 4, '$.nested.a.b', 30) WHERE {w_oid}"
            ),
        ),
        step(
            "update of an array element",
            set_one(Bson::Int32(1), doc! {"$set": {"tags.0": "RED"}}),
            "UPDATE {C} SET doc = JSON_SET(doc, '$.tags[0]', 'RED') WHERE _id = '1'",
        ),
        step(
            "update removing a field",
            set_one(Bson::Int32(1), doc! {"$unset": {"cat": ""}}),
            "UPDATE {C} SET doc = JSON_REMOVE(doc, '$.cat') WHERE _id = '1'",
        ),
        step(
            "a counter past 2^53",
            set_one(oid.clone(), doc! {"$inc": {"big": 1_i64}}),
            &format!(
                "UPDATE {{C}} SET doc = JSON_SET(doc, '$.big', CAST(JSON_UNQUOTE(JSON_EXTRACT(doc, '$.big')) AS SIGNED) + 1) WHERE {w_oid}"
            ),
        ),
        step(
            "update appending to an array",
            set_one(Bson::Int32(1), doc! {"$push": {"tags": "crisp"}}),
            "UPDATE {C} SET doc = JSON_ARRAY_APPEND(doc, '$.tags', 'crisp') WHERE _id = '1'",
        ),
        step(
            "update the validator refuses",
            set_one(Bson::Int32(1), doc! {"$set": {"qty": -1}}),
            "UPDATE {C} SET doc = JSON_SET(doc, '$.qty', -1) WHERE _id = '1'",
        ),
        step(
            "update a validation refuses",
            set_one(Bson::Int32(1), doc! {"$set": {"qty": 2000}}),
            "UPDATE {C} SET doc = JSON_SET(doc, '$.qty', 2000) WHERE _id = '1'",
        ),
        step(
            "update to a duplicate unique key",
            set_one(Bson::Int32(1), doc! {"$set": {"sku": "P1"}}),
            "UPDATE {C} SET doc = JSON_SET(doc, '$.sku', 'P1') WHERE _id = '1'",
        ),
        step(
            "update of the documents a condition finds",
            doc! {"update": "C", "updates": [{"q": {"cat": "fruit"}, "u": {"$set": {"flag2": "y"}}, "multi": true}]},
            "UPDATE {C} SET doc = JSON_SET(doc, '$.flag2', 'y') WHERE JSON_VALUE(doc, '$.cat') = 'fruit'",
        ),
        odku,
        step(
            "ON DUPLICATE KEY UPDATE inserting",
            doc! {"update": "C", "updates": [{"q": {"_id": 12}, "u": {"$setOnInsert": {"name": "up", "qty": 1}}, "upsert": true}]},
            r#"INSERT INTO {C} (doc) VALUES ('{"_id": 12, "name": "up", "qty": 1}') ON DUPLICATE KEY UPDATE doc = JSON_SET(doc, '$.qty', 9)"#,
        ),
        unchanged,
        step(
            "update of a missing document",
            set_one(Bson::Int32(999), doc! {"$set": {"qty": 9}}),
            "UPDATE {C} SET doc = JSON_SET(doc, '$.qty', 9) WHERE _id = '999'",
        ),
        replace,
        step(
            "delete of one document",
            doc! {"delete": "C", "deletes": [{"q": {"_id": "77"}, "limit": 1}]},
            "DELETE FROM {C} WHERE _id = '77'",
        ),
        step(
            "delete of the documents a condition finds",
            doc! {"delete": "C", "deletes": [{"q": {"grp": "tmp"}, "limit": 0}]},
            "DELETE FROM {C} WHERE JSON_VALUE(doc, '$.grp') = 'tmp'",
        ),
        step(
            "delete of a missing document",
            doc! {"delete": "C", "deletes": [{"q": {"_id": 999}, "limit": 1}]},
            "DELETE FROM {C} WHERE _id = '999'",
        ),
    ]
}

/// The collections' validator.
fn validator() -> Document {
    doc! {"$jsonSchema": {
        "bsonType": "object",
        "required": ["name"],
        "properties": {
            "name": {"bsonType": "string"},
            "qty": {"bsonType": ["int", "long"], "minimum": 0},
        },
    }}
}

/// The collections' indexes, and the filter a hinted scan of each uses.
fn indexes() -> Vec<(Document, Document)> {
    vec![
        (
            doc! {"key": {"sku": 1}, "name": "sku_u", "unique": true, "sparse": true},
            doc! {},
        ),
        (
            doc! {"key": {"cat": 1, "qty": -1}, "name": "cat_qty"},
            doc! {},
        ),
        (doc! {"key": {"tags": 1}, "name": "tags"}, doc! {}),
        (
            doc! {"key": {"name": 1}, "name": "name_p", "partialFilterExpression": {"qty": {"$gt": 5}}},
            doc! {"qty": {"$gt": 5}},
        ),
        (doc! {"key": {"nested.a.y": 1}, "name": "nested"}, doc! {}),
    ]
}

/// The collections' validation (`CREATE VALIDATION`, ER-906).
const QTY_JS: &str = "export default function (row, old) {
  if (typeof row.qty === 'number' && row.qty > 1000) sprig.reject('qty is too large: ' + row.qty);
}";

/// The sides of the differential: the collection each writes, and the port
/// its SQL runs on (`None`: MongoDB).
const SIDES: [(&str, Option<&str>); 4] = [
    ("w_mongo", None),
    ("w_mysql", Some("mysql")),
    ("w_native", Some("native")),
    ("w_maria", Some("mariadb")),
];

#[ignore = "live: needs the stack of tools/live/stack.sh; see the module docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn doc_sql_writes_match_mongo() {
    let (au, ap) = admin();
    let mut ck = Checks::default();
    let client = mongo_client(&au, &ap).await;
    let mdb = client.database(DB);
    let mut admin_sql = Sql::open("mysql", &au, &ap).await;
    let _ = mdb.run_command(doc! {"dropDatabase": 1}).await;
    let _ = admin_sql
        .run(&format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    admin_sql.ok(&format!("CREATE DATABASE {DB}")).await;
    admin_sql.ok(&format!("USE {DB}")).await;
    for (c, _) in SIDES {
        must(&mdb, doc! {"create": c, "validator": validator()}).await;
        let idx: Vec<Document> = indexes().into_iter().map(|(i, _)| i).collect();
        must(&mdb, doc! {"createIndexes": c, "indexes": idx}).await;
        admin_sql
            .ok(&format!(
                "CREATE VALIDATION v_{c} ON {c} FOR INSERT, UPDATE LANGUAGE javascript AS $${QTY_JS}$$"
            ))
            .await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let mut streams = Vec::new();
    for (c, _) in SIDES {
        streams.push(Stream::open(&client, &mdb, c).await);
    }
    let mut sessions: Vec<Option<Sql>> = Vec::new();
    for (_, port) in SIDES {
        match port {
            None => sessions.push(None),
            Some(p) => {
                let mut s = Sql::open(p, &au, &ap).await;
                s.ok(&format!("USE {DB}")).await;
                sessions.push(Some(s));
            }
        }
    }

    // The script, write by write.
    for st in script() {
        let want = mongo_out(mdb.run_command(named(st.mongo.clone(), SIDES[0].0)).await);
        for (i, (c, port)) in SIDES.iter().enumerate().skip(1) {
            let sql = st.sql.replace("{C}", c);
            let s = sessions[i].as_mut().unwrap();
            let got = if st.params.is_empty() {
                s.run(&sql).await
            } else {
                let p: Vec<&str> = st.params.iter().map(String::as_str).collect();
                s.prepared(&sql, &p).await
            };
            let pass = match (&st.found, *port) {
                (Some(f), Some("native")) => &got == f,
                _ => agrees(&want, &got, st.factor),
            };
            ck.ok(
                &format!("{}: {} answers as MongoDB", st.what, port.unwrap()),
                pass,
                || format!("MongoDB {want:?}, SQL {got:?}\n    {sql}"),
            );
        }
    }

    // What is left: each document's BSON.
    let mongo_docs = all_docs(&mdb, SIDES[0].0).await;
    let gen_m = generated(&mongo_docs);
    ck.ok("one generated _id (an ObjectId)", gen_m.len() == 1, || {
        format!("{gen_m:?}")
    });
    let want_docs: Vec<Document> = mongo_docs.iter().map(|d| masked_doc(d, &gen_m)).collect();
    let mut gens = vec![gen_m.clone()];
    for (c, port) in SIDES.iter().skip(1) {
        let docs = all_docs(&mdb, c).await;
        let gen_ids = generated(&docs);
        let got: Vec<Document> = docs.iter().map(|d| masked_doc(d, &gen_ids)).collect();
        ck.same(
            &format!("{}: the documents' _ids", port.unwrap()),
            &want_docs
                .iter()
                .map(|d| d.get("_id").cloned())
                .collect::<Vec<_>>(),
            &got.iter()
                .map(|d: &Document| d.get("_id").cloned())
                .collect::<Vec<_>>(),
        );
        for (a, b) in want_docs.iter().zip(got.iter()) {
            ck.ok(
                &format!(
                    "{}: document {} is the same BSON",
                    port.unwrap(),
                    a.get("_id").map(ToString::to_string).unwrap_or_default()
                ),
                bson::to_vec(a).unwrap() == bson::to_vec(b).unwrap(),
                || format!("\n    MongoDB {}\n    SQL     {}", ejson(a), ejson(b)),
            );
        }
        gens.push(gen_ids);
    }

    // What SQL reads of each.
    let mut sql_rows = Vec::new();
    for (i, (c, _)) in SIDES.iter().enumerate() {
        let r = admin_sql
            .run(&format!("SELECT _id, doc, _types FROM {c} ORDER BY _id"))
            .await;
        let rows = match r {
            Out::Rows(rows) => rows,
            other => panic!("read {c}: {other:?}"),
        };
        let hex: Vec<String> = gens[i].iter().map(|o: &ObjectId| o.to_hex()).collect();
        sql_rows.push(
            rows.into_iter()
                .map(|r| hex.iter().fold(r, |r, h| r.replace(h.as_str(), "GEN")))
                .collect::<Vec<_>>(),
        );
    }
    for (i, (_, port)) in SIDES.iter().enumerate().skip(1) {
        ck.same(
            &format!("{}: the rows SQL reads", port.unwrap()),
            &sql_rows[0],
            &sql_rows[i],
        );
    }

    // The indexes and what each holds.
    let list = |r: Document| -> Vec<Document> {
        r.get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap()
            .iter()
            .map(|b| {
                let mut d = b.as_document().unwrap().clone();
                d.remove("ns");
                d
            })
            .collect()
    };
    let want_idx = list(must(&mdb, doc! {"listIndexes": SIDES[0].0}).await);
    ck.ok("six indexes", want_idx.len() == 6, || {
        format!("{want_idx:?}")
    });
    for (c, port) in SIDES.iter().skip(1) {
        let got = list(must(&mdb, doc! {"listIndexes": *c}).await);
        ck.same(&format!("{}: the indexes", port.unwrap()), &want_idx, &got);
    }
    for (i, (spec, filter)) in indexes().into_iter().enumerate() {
        let name = spec.get_str("name").unwrap().to_owned();
        let mut found: Vec<Vec<Bson>> = Vec::new();
        for (k, (c, _)) in SIDES.iter().enumerate() {
            let r = must(
                &mdb,
                doc! {"find": *c, "filter": filter.clone(), "hint": name.as_str(),
                "projection": {"_id": 1}, "batchSize": 10_000},
            )
            .await;
            found.push(
                r.get_document("cursor")
                    .unwrap()
                    .get_array("firstBatch")
                    .unwrap()
                    .iter()
                    .map(|b| masked(b.as_document().unwrap().get("_id").unwrap(), &gens[k]))
                    .collect(),
            );
        }
        ck.ok(
            &format!("index {name} holds documents"),
            !found[0].is_empty() || i == 4,
            String::new,
        );
        for (k, (_, port)) in SIDES.iter().enumerate().skip(1) {
            ck.same(
                &format!("{}: a scan of index {name}", port.unwrap()),
                &found[0],
                &found[k],
            );
        }
    }

    // The change events, in order.
    let n_want = streams[0].drain(&mdb, 1).await.len();
    let want_ev: Vec<Document> = streams[0]
        .events
        .iter()
        .map(|e| event_shape(e, &gens[0]))
        .collect();
    ck.ok("MongoDB's writes sent events", n_want >= 20, || {
        format!("{n_want} events")
    });
    for (k, (_, port)) in SIDES.iter().enumerate().skip(1) {
        let got: Vec<Document> = streams[k]
            .drain(&mdb, n_want)
            .await
            .iter()
            .map(|e| event_shape(e, &gens[k]))
            .collect();
        ck.same(
            &format!("{}: the number of change events", port.unwrap()),
            &want_ev.len(),
            &got.len(),
        );
        for (j, (a, b)) in want_ev.iter().zip(&got).enumerate() {
            ck.ok(
                &format!("{}: change event {j}", port.unwrap()),
                a == b,
                || format!("\n    MongoDB {}\n    SQL     {}", ejson(a), ejson(b)),
            );
        }
    }

    // Refusals with no MongoDB counterpart.
    let s = sessions[1].as_mut().unwrap();
    for (sql, code) in [
        ("INSERT INTO w_mysql (doc) VALUES ('[1, 2]')", 39667),
        (
            r#"INSERT INTO w_mysql (_id, doc) VALUES ('5', '{"_id": 6, "name": "x"}')"#,
            39667,
        ),
        ("UPDATE w_mysql SET _id = '2' WHERE _id = '1'", 39668),
    ] {
        let r = s.run(sql).await;
        ck.same(&format!("refused: {sql}"), &Some(code), &r.code());
    }

    let _ = mdb.run_command(doc! {"dropDatabase": 1}).await;
    let _ = admin_sql
        .run(&format!("DROP DATABASE IF EXISTS {DB}"))
        .await;
    ck.finish("doc_sql_writes_match_mongo");
}

// ---------------------------------------------------------------------------
// Transactions
// ---------------------------------------------------------------------------

async fn count(s: &mut Sql, sql: &str) -> String {
    match s.run(sql).await {
        Out::Rows(r) => r.join(","),
        other => format!("{other:?}"),
    }
}

#[ignore = "live: needs the stack of tools/live/stack.sh; see the module docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn doc_sql_writes_join_the_transaction() {
    let (au, ap) = admin();
    let mut ck = Checks::default();
    let client = mongo_client(&au, &ap).await;
    let mdb = client.database(TXDB);
    let mut admin_sql = Sql::open("mysql", &au, &ap).await;
    let _ = mdb.run_command(doc! {"dropDatabase": 1}).await;
    let _ = admin_sql
        .run(&format!("DROP DATABASE IF EXISTS {TXDB}"))
        .await;
    admin_sql.ok(&format!("CREATE DATABASE {TXDB}")).await;
    for port in ["mysql", "native"] {
        let c = format!("t_{port}");
        let t = format!("tt_{port}");
        must(&mdb, doc! {"create": c.as_str()}).await;
        admin_sql
            .ok(&format!(
                "CREATE TABLE {TXDB}.{t} (id INT PRIMARY KEY, v INT)"
            ))
            .await;
        let mut stream = Stream::open(&client, &mdb, &c).await;
        let mut s = Sql::open(port, &au, &ap).await;
        s.ok(&format!("USE {TXDB}")).await;
        let docs = |mdb: Database, c: String| async move { all_docs(&mdb, &c).await };

        // Rolled back: neither the row nor the document.
        s.ok("BEGIN").await;
        s.ok(&format!("INSERT INTO {t} VALUES (1, 1)")).await;
        s.ok(&format!(
            r#"INSERT INTO {c} (doc) VALUES ('{{"_id": 1, "v": 1}}')"#
        ))
        .await;
        ck.same(
            &format!("{port}: the transaction sees its document"),
            &count(&mut s, &format!("SELECT COUNT(*) FROM {c}")).await,
            &"1".to_owned(),
        );
        ck.same(
            &format!("{port}: MongoDB doesn't see it yet"),
            &docs(mdb.clone(), c.clone()).await.len(),
            &0,
        );
        s.ok("ROLLBACK").await;
        ck.same(
            &format!("{port}: rolled back, no document"),
            &docs(mdb.clone(), c.clone()).await.len(),
            &0,
        );
        ck.same(
            &format!("{port}: rolled back, no row"),
            &count(&mut s, &format!("SELECT COUNT(*) FROM {t}")).await,
            &"0".to_owned(),
        );

        // Committed: both, and the document's events.
        s.ok("BEGIN").await;
        s.ok(&format!("INSERT INTO {t} VALUES (1, 1)")).await;
        s.ok(&format!(
            r#"INSERT INTO {c} (doc) VALUES ('{{"_id": 1, "v": 1}}')"#
        ))
        .await;
        s.ok(&format!(
            "UPDATE {c} SET doc = JSON_SET(doc, '$.v', 2) WHERE _id = '1'"
        ))
        .await;
        s.ok("COMMIT").await;
        ck.same(
            &format!("{port}: committed document"),
            &docs(mdb.clone(), c.clone()).await,
            &vec![doc! {"_id": 1, "v": 2}],
        );
        ck.same(
            &format!("{port}: committed row"),
            &count(&mut s, &format!("SELECT COUNT(*) FROM {t}")).await,
            &"1".to_owned(),
        );

        // autocommit = 0 opens the transaction.
        s.ok("SET autocommit = 0").await;
        s.ok(&format!(
            r#"INSERT INTO {c} (doc) VALUES ('{{"_id": 2, "v": 1}}')"#
        ))
        .await;
        ck.same(
            &format!("{port}: autocommit 0, not committed yet"),
            &docs(mdb.clone(), c.clone()).await.len(),
            &1,
        );
        s.ok("COMMIT").await;
        s.ok("SET autocommit = 1").await;
        ck.same(
            &format!("{port}: autocommit 0, committed"),
            &docs(mdb.clone(), c.clone()).await.len(),
            &2,
        );

        // A failed statement undoes only itself.
        s.ok("BEGIN").await;
        s.ok(&format!(
            r#"INSERT INTO {c} (doc) VALUES ('{{"_id": 3, "v": 1}}')"#
        ))
        .await;
        let dup = s
            .run(&format!(
                r#"INSERT INTO {c} (doc) VALUES ('{{"_id": 4, "v": 1}}'), ('{{"_id": 1, "v": 9}}')"#
            ))
            .await;
        ck.same(
            &format!("{port}: duplicate in a transaction"),
            &dup.code(),
            &Some(1062),
        );
        s.ok("COMMIT").await;
        let ids: Vec<Bson> = docs(mdb.clone(), c.clone())
            .await
            .iter()
            .map(|d| d.get("_id").unwrap().clone())
            .collect();
        ck.same(
            &format!("{port}: the failed statement undid only itself"),
            &ids,
            &vec![Bson::Int32(1), Bson::Int32(2), Bson::Int32(3)],
        );

        // One statement writes the table and the collection.
        let r = s
            .run(&format!(
                "UPDATE {t}, {c} SET {t}.v = 10, {c}.doc = JSON_SET({c}.doc, '$.w', 1) WHERE {t}.id = 1 AND {c}._id = '1'"
            ))
            .await;
        ck.same(
            &format!("{port}: table and collection in one statement"),
            &r,
            &Out::Done(2),
        );
        ck.same(
            &format!("{port}: its row"),
            &count(&mut s, &format!("SELECT v FROM {t} WHERE id = 1")).await,
            &"10".to_owned(),
        );
        ck.same(
            &format!("{port}: its document"),
            &docs(mdb.clone(), c.clone()).await[0],
            &doc! {"_id": 1, "v": 2, "w": 1},
        );

        // A MongoDB write of a document the transaction wrote waits for it.
        s.ok("BEGIN").await;
        s.ok(&format!(
            "UPDATE {c} SET doc = JSON_SET(doc, '$.v', 3) WHERE _id = '1'"
        ))
        .await;
        let m2 = mdb.clone();
        let c2 = c.clone();
        let started = std::time::Instant::now();
        let waiter = tokio::spawn(async move {
            let r = m2
                .run_command(doc! {"update": c2.as_str(), "updates": [{"q": {"_id": 1}, "u": {"$set": {"m": 1}}}]})
                .await;
            (r.is_ok(), started.elapsed())
        });
        tokio::time::sleep(Duration::from_millis(1500)).await;
        ck.ok(
            &format!("{port}: the MongoDB update waits"),
            !waiter.is_finished(),
            String::new,
        );
        s.ok("COMMIT").await;
        let (ok, took) = waiter.await.unwrap();
        ck.ok(
            &format!("{port}: the MongoDB update ran after COMMIT"),
            ok && took >= Duration::from_millis(1400),
            || format!("ok {ok}, {took:?}"),
        );
        ck.same(
            &format!("{port}: both writes kept"),
            &docs(mdb.clone(), c.clone()).await[0],
            &doc! {"_id": 1, "v": 3, "w": 1, "m": 1},
        );

        // Events: only what committed, in order. A transaction that
        // inserts a document and then updates it sends one event (the
        // change log keeps one change per document and commit).
        let ev: Vec<String> = stream
            .drain(&mdb, 8)
            .await
            .iter()
            .map(|e| {
                format!(
                    "{}:{}",
                    e.get_str("operationType").unwrap_or("?"),
                    e.get_document("documentKey")
                        .ok()
                        .and_then(|k| k.get("_id"))
                        .map(ToString::to_string)
                        .unwrap_or_default()
                )
            })
            .collect();
        ck.same(
            &format!("{port}: change events"),
            &ev,
            &[
                "insert:1", "insert:2", "insert:3", "update:1", "update:1", "update:1",
            ]
            .iter()
            .map(|s| (*s).to_owned())
            .collect::<Vec<_>>(),
        );
    }
    let _ = mdb.run_command(doc! {"dropDatabase": 1}).await;
    let _ = admin_sql
        .run(&format!("DROP DATABASE IF EXISTS {TXDB}"))
        .await;
    ck.finish("doc_sql_writes_join_the_transaction");
}

// ---------------------------------------------------------------------------
// Row-level security
// ---------------------------------------------------------------------------

#[ignore = "live: needs the stack of tools/live/stack.sh; see the module docs"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn doc_sql_writes_obey_row_level_security() {
    let (au, ap) = admin();
    let t = tenant();
    let mut ck = Checks::default();
    let client = mongo_client(&au, &ap).await;
    let mdb = client.database(RLSDB);
    let mut admin_sql = Sql::open("mysql", &au, &ap).await;
    let _ = mdb.run_command(doc! {"dropDatabase": 1}).await;
    let _ = admin_sql
        .run(&format!("DROP DATABASE IF EXISTS {RLSDB}"))
        .await;
    admin_sql.ok(&format!("CREATE DATABASE {RLSDB}")).await;
    for u in ["docsql_alice", "docsql_bob", "docsql_carol"] {
        let _ = admin_sql
            .run(&format!("DROP USER IF EXISTS '{u}'@'%'"))
            .await;
        admin_sql
            .ok(&format!("CREATE USER '{u}'@'%' IDENTIFIED BY '{PW}'"))
            .await;
    }
    for u in ["docsql_alice", "docsql_bob"] {
        admin_sql
            .ok(&format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE, WATCH ON {RLSDB}.* TO '{u}'@'%'"
            ))
            .await;
    }
    admin_sql
        .ok(&format!("GRANT SELECT ON {RLSDB}.* TO 'docsql_carol'@'%'"))
        .await;
    let alice_owner = "docsql_alice@%";
    let bob_owner = "docsql_bob@%";
    // Policies made over MongoDB ("m") and written in SQL ("s").
    let own = "JSON_VALUE(doc, '$.owner') = CURRENT_USER()";
    for kind in ["m", "s"] {
        for side in ["mongo", "mysql", "native"] {
            let c = format!("{kind}_{side}");
            must(&mdb, doc! {"create": c.as_str()}).await;
            let seed: Vec<Document> = (1..=6)
                .map(|i| {
                    doc! {"_id": i, "owner": if i % 2 == 1 { alice_owner } else { bob_owner }, "n": i}
                })
                .collect();
            must(&mdb, doc! {"insert": c.as_str(), "documents": seed}).await;
            if kind == "m" {
                for p in [
                    doc! {"sprigCreatePolicy": c.as_str(), "name": "see", "commands": ["find"],
                    "using": {"n": {"$gte": 0}}},
                    doc! {"sprigCreatePolicy": c.as_str(), "name": "upd", "commands": ["update"],
                    "using": {"owner": "$$USER"}, "check": {"owner": "$$USER"}},
                    doc! {"sprigCreatePolicy": c.as_str(), "name": "del", "commands": ["remove"],
                    "using": {"owner": "$$USER"}},
                    doc! {"sprigCreatePolicy": c.as_str(), "name": "ins", "commands": ["insert"],
                    "check": {"owner": "$$USER"}},
                    doc! {"sprigRowSecurity": c.as_str(), "enable": true},
                ] {
                    must(&mdb, p).await;
                }
            } else {
                for p in [
                    format!("CREATE POLICY see ON {RLSDB}.{c} FOR SELECT USING (TRUE)"),
                    format!(
                        "CREATE POLICY upd ON {RLSDB}.{c} FOR UPDATE USING ({own}) WITH CHECK ({own})"
                    ),
                    format!("CREATE POLICY del ON {RLSDB}.{c} FOR DELETE USING ({own})"),
                    format!("CREATE POLICY ins ON {RLSDB}.{c} FOR INSERT WITH CHECK ({own})"),
                    format!("ALTER TABLE {RLSDB}.{c} ENABLE ROW LEVEL SECURITY"),
                ] {
                    admin_sql.ok(&p).await;
                }
            }
        }
    }
    tokio::time::sleep(Duration::from_millis(2000)).await;
    let alice = format!("{t}.docsql_alice");
    let ma = mongo_client(&alice, PW).await;
    let mda = ma.database(RLSDB);
    let mut sa = Vec::new();
    for port in ["mysql", "native"] {
        let mut s = Sql::open(port, &alice, PW).await;
        s.ok(&format!("USE {RLSDB}")).await;
        sa.push(s);
    }
    let writes: Vec<(&str, Document, String)> = vec![
        (
            "insert own",
            doc! {"insert": "C", "documents": [{"_id": 100, "owner": alice_owner, "n": 100}]},
            format!(
                r#"INSERT INTO {{C}} (doc) VALUES ('{{"_id": 100, "owner": "{alice_owner}", "n": 100}}')"#
            ),
        ),
        (
            "insert as another",
            doc! {"insert": "C", "documents": [{"_id": 101, "owner": bob_owner, "n": 101}]},
            format!(
                r#"INSERT INTO {{C}} (doc) VALUES ('{{"_id": 101, "owner": "{bob_owner}", "n": 101}}')"#
            ),
        ),
        (
            "update another's",
            set_one(Bson::Int32(2), doc! {"$set": {"x": 1}}),
            "UPDATE {C} SET doc = JSON_SET(doc, '$.x', 1) WHERE _id = '2'".into(),
        ),
        (
            "update own",
            set_one(Bson::Int32(1), doc! {"$set": {"x": 1}}),
            "UPDATE {C} SET doc = JSON_SET(doc, '$.x', 1) WHERE _id = '1'".into(),
        ),
        (
            "update own out of the policy",
            set_one(Bson::Int32(3), doc! {"$set": {"owner": bob_owner}}),
            format!(
                "UPDATE {{C}} SET doc = JSON_SET(doc, '$.owner', '{bob_owner}') WHERE _id = '3'"
            ),
        ),
        (
            "update all",
            doc! {"update": "C", "updates": [{"q": {}, "u": {"$set": {"y": 1}}, "multi": true}]},
            "UPDATE {C} SET doc = JSON_SET(doc, '$.y', 1)".into(),
        ),
        (
            "delete another's",
            doc! {"delete": "C", "deletes": [{"q": {"_id": 4}, "limit": 1}]},
            "DELETE FROM {C} WHERE _id = '4'".into(),
        ),
        (
            "delete own",
            doc! {"delete": "C", "deletes": [{"q": {"_id": 5}, "limit": 1}]},
            "DELETE FROM {C} WHERE _id = '5'".into(),
        ),
        (
            "delete all",
            doc! {"delete": "C", "deletes": [{"q": {}, "limit": 0}]},
            "DELETE FROM {C}".into(),
        ),
    ];
    for kind in ["m", "s"] {
        for (what, m, sql) in &writes {
            let want = mongo_out(
                mda.run_command(named(m.clone(), &format!("{kind}_mongo")))
                    .await,
            );
            for (i, port) in ["mysql", "native"].iter().enumerate() {
                let q = sql.replace("{C}", &format!("{kind}_{port}"));
                let got = sa[i].run(&q).await;
                ck.ok(
                    &format!("{kind}: {what}: {port} answers as MongoDB"),
                    agrees(&want, &got, 1),
                    || format!("MongoDB {want:?}, SQL {got:?}\n    {q}"),
                );
            }
        }
        let want = all_docs(&mdb, &format!("{kind}_mongo")).await;
        ck.ok(
            &format!("{kind}: the writes left bob's documents and none of alice's"),
            want.len() == 3,
            || format!("{want:?}"),
        );
        for port in ["mysql", "native"] {
            let got = all_docs(&mdb, &format!("{kind}_{port}")).await;
            ck.same(
                &format!("{kind}: {port}: the documents left"),
                &want.iter().map(ejson).collect::<Vec<_>>(),
                &got.iter().map(ejson).collect::<Vec<_>>(),
            );
        }
    }

    // No right to write: 1142 (MongoDB: 13).
    let carol = format!("{t}.docsql_carol");
    let mc = mongo_client(&carol, PW).await;
    let want = mongo_out(
        mc.database(RLSDB)
            .run_command(doc! {"insert": "m_mongo", "documents": [{"_id": 200}]})
            .await,
    );
    ck.same("carol: MongoDB refuses", &want.code(), &Some(1142));
    for port in ["mysql", "native"] {
        let mut s = Sql::open(port, &carol, PW).await;
        s.ok(&format!("USE {RLSDB}")).await;
        let got = s
            .run(r#"INSERT INTO m_mysql (doc) VALUES ('{"_id": 200}')"#)
            .await;
        ck.same(&format!("carol: {port} refuses"), &got.code(), &Some(1142));
    }

    let _ = mdb.run_command(doc! {"dropDatabase": 1}).await;
    let _ = admin_sql
        .run(&format!("DROP DATABASE IF EXISTS {RLSDB}"))
        .await;
    for u in ["docsql_alice", "docsql_bob", "docsql_carol"] {
        let _ = admin_sql
            .run(&format!("DROP USER IF EXISTS '{u}'@'%'"))
            .await;
    }
    ck.finish("doc_sql_writes_obey_row_level_security");
}
