use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use sprig_common::{CancellationToken, Result, SprigCode, SprigError};
use sprig_proto_mongo::scram::{Credential, ScramClient};
use sprig_proto_mysql::ColumnDef;
use sprig_proto_mysql::resultset::{ColumnFlags, column_type as ct};
use sprig_proto_native::frame::{Frame, FrameCodec, Kind, PREFACE};
use sprig_proto_native::messages::{
    AuthChallenge, AuthOk, AuthResponse, AuthStart, CloseChannel, ColumnType, Credit, Done, Error,
    Goaway, Hello, Layout, LayoutRequest, OpenChannel, Ping, ReadOptions, Request, ResultHeader,
    SqlRequest, Welcome, request, ryw_token, sql_request,
};
use sprig_proto_native::rows::{
    Date, DateTime, Decimal, RowEncoder, Time, Value, WireType, decode_batch,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use super::convert::{self, ColumnWire};
use super::login::{ConnFacts, NativeAuth, ScramLogin};
use super::sink::{NativeSink, Out, Outbound, Window};
use super::{Limits, NativeFrontend};
use crate::frontend::{ClientConn, Frontend, GatewayContext, InProtocolTls, MaybeTls, Protocol};
use crate::listener::ListenerSpec;
use crate::pipeline::{EndOfRows, ResultSink, RowFormat, RowValues};
use crate::session::{Principal, SessionTable};

// ---------------------------------------------------------------------------
// Conversions
// ---------------------------------------------------------------------------

fn def(col_type: u8, flags: ColumnFlags, charset: u16, decimals: u8) -> ColumnDef {
    ColumnDef {
        schema: Bytes::from_static(b"db"),
        table: Bytes::from_static(b"t"),
        org_table: Bytes::from_static(b"t"),
        name: Bytes::from_static(b"c"),
        org_name: Bytes::from_static(b"c"),
        ext_type: None,
        charset,
        length: 10,
        col_type,
        flags: flags.bits(),
        decimals,
    }
}

fn wire(col_type: u8, flags: ColumnFlags, charset: u16, decimals: u8) -> ColumnWire {
    convert::column_wire(&def(col_type, flags, charset, decimals))
}

#[test]
fn mysql_types_map_to_wire_types() {
    let none = ColumnFlags::empty();
    let uns = ColumnFlags::UNSIGNED;
    assert_eq!(wire(ct::TINY, none, 63, 0).wire, WireType::Int8);
    assert_eq!(wire(ct::TINY, uns, 63, 0).wire, WireType::UInt8);
    assert_eq!(wire(ct::INT24, none, 63, 0).wire, WireType::Int32);
    assert_eq!(wire(ct::LONGLONG, uns, 63, 0).wire, WireType::UInt64);
    assert_eq!(
        wire(ct::NEWDECIMAL, none, 63, 2),
        ColumnWire {
            wire: WireType::Decimal,
            scale: 2
        }
    );
    // A scale MySQL can't fix travels as text.
    assert_eq!(wire(ct::NEWDECIMAL, none, 63, 31).wire, WireType::String);
    assert_eq!(wire(ct::DATETIME, none, 63, 6).scale, 6);
    assert_eq!(wire(ct::VAR_STRING, none, 255, 0).wire, WireType::String);
    assert_eq!(wire(ct::VAR_STRING, none, 63, 0).wire, WireType::Bytes);
    assert_eq!(wire(ct::BLOB, none, 63, 0).wire, WireType::Bytes);
    assert_eq!(wire(ct::JSON, none, 63, 0).wire, WireType::Json);
    assert_eq!(wire(ct::NULL, none, 63, 0).wire, WireType::String);
    let c = convert::column(&def(
        ct::LONG,
        ColumnFlags::NOT_NULL | ColumnFlags::PRI_KEY | ColumnFlags::AUTO_INCREMENT,
        63,
        0,
    ));
    assert_eq!(c.r#type, i32::from(ColumnType::Int32));
    assert_eq!(c.sql_type, "int");
    assert!(!c.nullable && c.primary_key && c.auto_increment);
}

#[test]
fn text_values_read_by_their_column() {
    let w = |t: WireType, scale: u8| ColumnWire { wire: t, scale };
    let t = |c: ColumnWire, s: &str| convert::from_text(c, Some(s.as_bytes())).unwrap();
    assert_eq!(t(w(WireType::Int16, 0), "-7"), Value::Int(-7));
    assert_eq!(
        t(w(WireType::UInt64, 0), "18446744073709551615"),
        Value::UInt(u64::MAX)
    );
    assert_eq!(t(w(WireType::Float64, 0), "1e300"), Value::Float64(1e300));
    assert_eq!(
        t(w(WireType::Decimal, 2), "-12.3"),
        Value::Decimal(Decimal::from_i128(-1230))
    );
    assert_eq!(
        t(w(WireType::Date, 0), "0000-00-00"),
        Value::Date(Date::default())
    );
    assert_eq!(
        t(w(WireType::DateTime, 6), "2026-12-04 19:10:05.5"),
        Value::DateTime(DateTime {
            date: Date {
                year: 2026,
                month: 12,
                day: 4
            },
            hour: 19,
            minute: 10,
            second: 5,
            micros: 500_000
        })
    );
    assert_eq!(
        t(w(WireType::Time, 0), "-838:59:59"),
        Value::Time(Time {
            negative: true,
            days: 34,
            hour: 22,
            minute: 59,
            second: 59,
            micros: 0
        })
    );
    assert_eq!(t(w(WireType::Year, 0), "2026"), Value::Year(2026));
    assert_eq!(
        t(w(WireType::Json, 0), r#"{"a":1}"#),
        Value::Text(r#"{"a":1}"#.into())
    );
    assert_eq!(
        convert::from_text(w(WireType::Int8, 0), None).unwrap(),
        Value::Null
    );
    assert!(convert::from_text(w(WireType::Int32, 0), Some(b"x")).is_err());
    assert!(convert::from_text(w(WireType::Decimal, 1), Some(b"1.25")).is_err());
}

#[test]
fn binary_values_map_value_for_value() {
    use sprig_proto_mysql::Value as M;
    let w = |t: WireType| ColumnWire { wire: t, scale: 2 };
    assert_eq!(
        convert::from_binary(w(WireType::UInt32), &M::Int(5)).unwrap(),
        Value::UInt(5)
    );
    assert!(convert::from_binary(w(WireType::UInt32), &M::Int(-5)).is_err());
    assert_eq!(
        convert::from_binary(w(WireType::Decimal), &M::Bytes(Bytes::from_static(b"1.50"))).unwrap(),
        Value::Decimal(Decimal::from_i128(150))
    );
    assert_eq!(
        convert::from_binary(w(WireType::Year), &M::Int(1999)).unwrap(),
        Value::Year(1999)
    );
    assert!(convert::from_binary(w(WireType::Date), &M::Double(1.0)).is_err());
}

#[test]
fn parameters_bind_as_execute_parameters() {
    use sprig_proto_mysql::Value as M;
    use sprig_proto_mysql::command::ParamValue;
    let types = [
        WireType::Int32,
        WireType::UInt64,
        WireType::Decimal,
        WireType::String,
        WireType::Bytes,
        WireType::Date,
        WireType::Int8,
    ];
    let mut enc = RowEncoder::new(types.to_vec());
    enc.push(&[
        Value::Int(-1),
        Value::UInt(7),
        Value::Decimal(Decimal::from_i128(1234)),
        Value::Text("hi".into()),
        Value::Bytes(Bytes::from_static(b"\x00\x01")),
        Value::Date(Date {
            year: 2026,
            month: 1,
            day: 2,
        }),
        Value::Null,
    ])
    .unwrap();
    let body = enc.finish();
    let pt: Vec<i32> = types
        .iter()
        .map(|t| i32::from(ColumnType::from_wire(*t)))
        .collect();
    let p = convert::bind_params(&pt, &[0, 0, 2], &body).unwrap();
    assert_eq!(p.len(), 7);
    let v = |i: usize| match &p[i].value {
        ParamValue::Value(v) => v.clone(),
        ParamValue::LongData => panic!("long data"),
    };
    assert_eq!(v(0), M::Int(-1));
    assert!(p[1].is_unsigned());
    assert_eq!(v(2), M::Bytes(Bytes::from_static(b"12.34")));
    assert_eq!(p[2].type_code(), ct::NEWDECIMAL);
    assert_eq!(v(3), M::Bytes(Bytes::from_static(b"hi")));
    assert_eq!(p[4].type_code(), ct::BLOB);
    assert_eq!(p[5].type_code(), ct::DATE);
    assert_eq!(v(6), M::Null);
    // Not one row, or bytes that aren't row format: 39150.
    let e = convert::bind_params(&pt, &[], &[0]).unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::NativeProtocol));
    assert!(convert::bind_params(&[], &[], &[]).unwrap().is_empty());
}

#[test]
fn errors_carry_number_name_and_retry() {
    let e = convert::error_message(&SprigError::standard(1213, *b"40001", "Deadlock found"));
    assert_eq!((e.code, e.sqlstate.as_str()), (1213, "40001"));
    assert!(e.retryable);
    assert!(e.name.is_empty());
    let e = convert::error_message(&SprigError::new(SprigCode::NativeProtocol, "bad frame"));
    assert_eq!(e.code, 39_150);
    assert_eq!(e.name, "ER_SPRIG_NATIVE_PROTOCOL");
    assert_eq!(e.sqlstate, "08S01");
    assert!(!e.retryable);
    assert_eq!(e.retry_after_ms, 0);
}

#[test]
fn retryable_errors_say_how_long_to_wait() {
    let after = |e: SprigError| convert::error_message(&e).retry_after_ms;
    assert_eq!(
        after(SprigError::standard(1213, *b"40001", "Deadlock found")),
        0
    );
    assert_eq!(after(SprigError::new(SprigCode::MemoryLimit, "spent")), 250);
    assert_eq!(
        after(SprigError::new(SprigCode::AdmissionTimeout, "queue")),
        100
    );
    assert_eq!(
        after(SprigError::new(
            SprigCode::AdmissionBackoff,
            "this data center is returning from an outage and admits connections in steps; retry in 2345 ms"
        )),
        2345
    );
    assert_eq!(
        after(SprigError::new(SprigCode::AdmissionBackoff, "steps")),
        1000
    );
    // Not retryable: no wait.
    assert_eq!(after(SprigError::new(SprigCode::NativeProtocol, "bad")), 0);
}

#[tokio::test]
async fn a_leader_hint_needs_a_leader_and_a_code_that_names_one() {
    let mut e = convert::error_message(&SprigError::new(SprigCode::SessionMoved, "moved"));
    assert_eq!(e.code, 39_502);
    assert!(e.retryable);
    // One node, no registry: nothing known, so nothing said.
    convert::hint_leader(&mut e, Some(7)).await;
    assert!(e.leader.is_empty());
    let mut e = convert::error_message(&SprigError::new(SprigCode::MemoryLimit, "spent"));
    convert::hint_leader(&mut e, Some(7)).await;
    assert!(e.leader.is_empty());
}

// ---------------------------------------------------------------------------
// The sink and its window
// ---------------------------------------------------------------------------

fn int_def() -> ColumnDef {
    def(ct::LONGLONG, ColumnFlags::empty(), 63, 0)
}

/// A sink's frames, one at a time (a response's frames come together).
struct Frames(mpsc::Receiver<Outbound>, std::collections::VecDeque<Frame>);

impl Frames {
    fn new(rx: mpsc::Receiver<Outbound>) -> Self {
        Self(rx, std::collections::VecDeque::new())
    }

    async fn next(&mut self) -> Frame {
        if let Some(f) = self.1.pop_front() {
            return f;
        }
        match tokio::time::timeout(Duration::from_secs(5), self.0.recv()).await {
            Ok(Some(Outbound::Frame(f))) => f,
            Ok(Some(Outbound::Frames(fs))) => {
                self.1.extend(fs);
                self.1.pop_front().expect("frames")
            }
            other => panic!("no frame: {other:?}"),
        }
    }
}

#[tokio::test]
async fn batches_wait_for_the_window_and_credit_releases_them() {
    let (tx, rx) = mpsc::channel(16);
    let mut rx = Frames::new(rx);
    let window = Arc::new(Window::default());
    window.start(9, 1);
    let mut sink = NativeSink::new(Out(tx), 3, 9, Arc::clone(&window), 1);
    let producer = tokio::spawn(async move {
        sink.begin_rows(&[int_def()], RowFormat::Text)
            .await
            .unwrap();
        for i in 0..3u8 {
            let v = [Some(&[b'0' + i][..])];
            sink.row(RowValues::Text(&v)).await.unwrap();
        }
        sink.end_rows(EndOfRows::default()).await.unwrap();
        sink
    });
    let h = rx.next().await;
    assert_eq!((h.kind, h.channel, h.request), (Kind::ResultHeader, 3, 9));
    let b = rx.next().await;
    assert_eq!(b.kind, Kind::RowBatch);
    assert_eq!(
        decode_batch(&[WireType::Int64], &b.body).unwrap(),
        vec![vec![Value::Int(0)]]
    );
    // The window is spent: nothing more until a Credit.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), rx.0.recv())
            .await
            .is_err()
    );
    // Credit for another request is ignored.
    window.credit(8, 1 << 20);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), rx.0.recv())
            .await
            .is_err()
    );
    window.credit(9, 1 << 20);
    assert_eq!(rx.next().await.kind, Kind::RowBatch);
    assert_eq!(rx.next().await.kind, Kind::RowBatch);
    let d = rx.next().await;
    assert_eq!(d.kind, Kind::Done);
    assert!(d.last);
    let sink = producer.await.unwrap();
    assert_eq!(sink.stalls, 1);
    assert!(sink.finished());
}

#[tokio::test]
async fn a_capped_result_ends_truncated() {
    let (tx, rx) = mpsc::channel(16);
    let mut rx = Frames::new(rx);
    let window = Arc::new(Window::default());
    window.start(1, 1 << 20);
    let mut sink = NativeSink::new(Out(tx), 1, 1, window, 500).with_caps(2, 0);
    sink.begin_rows(&[int_def()], RowFormat::Text)
        .await
        .unwrap();
    for _ in 0..2 {
        sink.row(RowValues::Text(&[Some(b"1")])).await.unwrap();
    }
    let e = sink.row(RowValues::Text(&[Some(b"1")])).await.unwrap_err();
    assert!(e.to_string().contains("1317"), "{e}");
    assert!(sink.capped() && sink.finished());
    assert_eq!(rx.next().await.kind, Kind::ResultHeader);
    let b = rx.next().await;
    assert_eq!(decode_batch(&[WireType::Int64], &b.body).unwrap().len(), 2);
    let d = rx.next().await;
    assert!(d.decode::<Done>().unwrap().truncated && d.last);
}

/// review18 np2 1: the row past the cap isn't converted, so a value in it
/// that wouldn't convert doesn't replace the truncated `Done` and 1317.
#[tokio::test]
async fn a_row_past_the_cap_is_not_converted() {
    let (tx, rx) = mpsc::channel(16);
    let mut rx = Frames::new(rx);
    let window = Arc::new(Window::default());
    window.start(1, 1 << 20);
    let mut sink = NativeSink::new(Out(tx), 1, 1, window, 500).with_caps(2, 0);
    sink.begin_rows(&[int_def()], RowFormat::Text)
        .await
        .unwrap();
    for _ in 0..2 {
        sink.row(RowValues::Text(&[Some(b"1")])).await.unwrap();
    }
    // Not an integer: converting it would fail.
    let e = sink
        .row(RowValues::Text(&[Some(b"not a number")]))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("1317"), "{e}");
    assert!(sink.capped() && sink.finished());
    assert_eq!(rx.next().await.kind, Kind::ResultHeader);
    let b = rx.next().await;
    assert_eq!(decode_batch(&[WireType::Int64], &b.body).unwrap().len(), 2);
    let d = rx.next().await;
    assert!(d.decode::<Done>().unwrap().truncated && d.last);
}

#[tokio::test]
async fn a_small_answer_reaches_the_writer_as_one_message() {
    let (tx, mut rx) = mpsc::channel(16);
    let window = Arc::new(Window::default());
    window.start(4, 1 << 20);
    let mut sink = NativeSink::new(Out(tx), 2, 4, window, 500);
    sink.begin_rows(&[int_def()], RowFormat::Text)
        .await
        .unwrap();
    sink.row(RowValues::Text(&[Some(b"7")])).await.unwrap();
    // Nothing is handed over before the response's last frame.
    assert!(rx.try_recv().is_err());
    sink.end_rows(EndOfRows::default()).await.unwrap();
    match rx.try_recv() {
        Ok(Outbound::Frames(fs)) => {
            let kinds: Vec<Kind> = fs.iter().map(|f| f.kind).collect();
            assert_eq!(kinds, [Kind::ResultHeader, Kind::RowBatch, Kind::Done]);
            assert!(fs.iter().all(|f| (f.channel, f.request) == (2, 4)));
            assert!(fs.last().is_some_and(|f| f.last));
        }
        other => panic!("expected one Frames message: {other:?}"),
    }
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn done_carries_the_sessions_token_and_a_commits_timestamp() {
    let ok = || sprig_proto_mysql::packets::OkPacket {
        affected_rows: 1,
        ..sprig_proto_mysql::packets::OkPacket::default()
    };
    let last_done = |rx: &mut mpsc::Receiver<Outbound>| match rx.try_recv() {
        Ok(Outbound::Frame(f)) => f.decode::<Done>().unwrap(),
        other => panic!("expected a Done: {other:?}"),
    };
    let cell = Arc::new(std::sync::atomic::AtomicU64::new(40));
    let (tx, mut rx) = mpsc::channel(16);
    // A commit raises the token while the statement runs.
    let mut sink = NativeSink::new(Out(tx.clone()), 1, 1, Arc::default(), 10)
        .with_token(Arc::clone(&cell), false);
    cell.fetch_max(90, std::sync::atomic::Ordering::AcqRel);
    sink.ok(ok()).await.unwrap();
    let d = last_done(&mut rx);
    assert_eq!((d.commit_ts, d.ryw_token.clone()), (90, ryw_token(90)));
    // A statement that commits nothing: the token, no commit timestamp.
    let mut sink = NativeSink::new(Out(tx.clone()), 1, 2, Arc::default(), 10)
        .with_token(Arc::clone(&cell), false);
    sink.ok(ok()).await.unwrap();
    let d = last_done(&mut rx);
    assert_eq!((d.commit_ts, d.ryw_token), (0, ryw_token(90)));
    // `SET @sprig_read_token` raises it without a commit.
    let mut sink =
        NativeSink::new(Out(tx), 1, 3, Arc::default(), 10).with_token(Arc::clone(&cell), true);
    cell.fetch_max(120, std::sync::atomic::Ordering::AcqRel);
    sink.ok(ok()).await.unwrap();
    let d = last_done(&mut rx);
    assert_eq!((d.commit_ts, d.ryw_token), (0, ryw_token(120)));
}

// ---------------------------------------------------------------------------
// Whole connections against the canned executor
// ---------------------------------------------------------------------------

const PASSWORD: &[u8] = b"s3cret";

/// One account, `acme.ann` with [`PASSWORD`], and the bearer token `tok`.
struct TestAuth;

struct TestScram {
    known: bool,
}

fn credential() -> Credential {
    Credential::derive(PASSWORD, b"0123456789abcdef", 4096)
}

#[async_trait]
impl ScramLogin for TestScram {
    fn credential(&self) -> Credential {
        if self.known {
            credential()
        } else {
            Credential::derive(b"decoy", b"fedcba9876543210", 4096)
        }
    }

    async fn finish(self: Box<Self>, verified: bool) -> Result<Principal> {
        if verified && self.known {
            Ok(crate::http::studio::testcore::principal())
        } else {
            Err(super::login::access_denied("acme.ann"))
        }
    }
}

#[async_trait]
impl NativeAuth for TestAuth {
    async fn scram(&self, _c: &ConnFacts, login: &str) -> Box<dyn ScramLogin> {
        Box::new(TestScram {
            known: login == "acme.ann",
        })
    }

    async fn bearer(&self, _c: &ConnFacts, tenant: Option<&str>, token: &str) -> Result<Principal> {
        if token == "tok" && tenant == Some("acme") {
            Ok(crate::http::studio::testcore::principal())
        } else {
            Err(super::login::access_denied(""))
        }
    }

    async fn external(&self, _c: &ConnFacts, login: &str) -> Result<Principal> {
        Err(super::login::access_denied(login))
    }
}

fn engine(sessions: Arc<SessionTable>) -> Arc<crate::http::sql::SqlEngine> {
    let dc = sprig_common::ids::DcId::new("dc-a").unwrap();
    Arc::new(crate::http::sql::SqlEngine {
        executor: Arc::new(crate::pipeline::canned::CannedExecutor),
        sessions,
        api: crate::http::settings::ApiSettingsSource::Fixed(
            crate::http::settings::ApiSettings::default(),
        ),
        frontend: crate::mysql::settings::SettingsSource::Fixed(
            crate::mysql::settings::FrontendSettings::default(),
        ),
        hostname: "gw".into(),
        dc: dc.to_string(),
        gateway_id: "gw-test".into(),
        peers: None,
        txns: crate::http::sql::TxnRegistry::default(),
        draining: Arc::new(AtomicBool::new(false)),
        limiter: None,
        tenants: None,
        languages: crate::http::lang::Languages::default(),
    })
}

/// A served connection: the client's stream, the sessions, the close-soon
/// token and the serving task.
struct Served {
    client: TcpStream,
    sessions: Arc<SessionTable>,
    close_soon: CancellationToken,
    task: tokio::task::JoinHandle<Result<()>>,
}

async fn serve(limits: Limits) -> Served {
    let sessions = Arc::new(SessionTable::new(Arc::new(sprig_common::time::SystemClock)));
    let fe = Arc::new(
        NativeFrontend::new(engine(Arc::clone(&sessions)), Arc::new(TestAuth)).with_limits(limits),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
    let (sock, peer) = l.accept().await.unwrap();
    let close_soon = CancellationToken::new();
    let conn = ClientConn {
        stream: MaybeTls::Plain(sock),
        peer,
        listener: Arc::new(ListenerSpec::new(
            "native",
            Protocol::Native,
            "127.0.0.1:0".parse().unwrap(),
        )),
        generation: 1,
        in_protocol_tls: InProtocolTls::NotOffered,
        retired: CancellationToken::new(),
        close_soon: close_soon.clone(),
        transport: Arc::default(),
        acceptor: None,
    };
    let ctx = Arc::new(GatewayContext::with_sessions(
        Arc::new(sprig_common::time::SystemClock),
        Arc::clone(&sessions),
    ));
    let task = tokio::spawn(async move { fe.serve(conn, ctx).await });
    Served {
        client,
        sessions,
        close_soon,
        task,
    }
}

/// A minimal client: frames over the test's TCP stream.
struct Client {
    s: TcpStream,
    buf: BytesMut,
    codec: FrameCodec,
}

impl Client {
    fn new(s: TcpStream) -> Self {
        Self {
            s,
            buf: BytesMut::new(),
            codec: FrameCodec::default(),
        }
    }

    async fn send(&mut self, f: &Frame) {
        let mut b = BytesMut::new();
        self.codec.encode(f, &mut b).unwrap();
        self.s.write_all(&b).await.unwrap();
    }

    async fn request(&mut self, channel: u16, id: u32, req: &Request) {
        self.send(&Frame::message(Kind::Request, channel, id, req))
            .await;
    }

    /// The next frame; `None` when the server closed the connection.
    async fn next(&mut self) -> Option<Frame> {
        loop {
            if let Some(f) = self.codec.decode(&mut self.buf).unwrap() {
                return Some(f);
            }
            let n = tokio::time::timeout(Duration::from_secs(10), self.s.read_buf(&mut self.buf))
                .await
                .expect("a frame within 10 s")
                .unwrap_or(0);
            if n == 0 {
                return None;
            }
        }
    }

    async fn frame(&mut self) -> Frame {
        self.next().await.expect("a frame")
    }

    /// Preface, Hello, SCRAM as `login` with `password`; the server's last
    /// frame.
    async fn login(&mut self, login: &str, password: &[u8]) -> (Welcome, Frame) {
        self.s.write_all(&PREFACE).await.unwrap();
        let hello = Hello {
            min_version: 1,
            max_version: 1,
            driver_name: "test".into(),
            ..Hello::default()
        };
        self.send(&Frame::message(Kind::Hello, 0, 1, &hello)).await;
        let w = self.frame().await;
        assert_eq!(w.kind, Kind::Welcome);
        let welcome: Welcome = w.decode().unwrap();
        let mut scram = ScramClient::new(login, password, "cnonce0123456789");
        let start = AuthStart {
            mechanism: "SCRAM-SHA-256".into(),
            login: login.into(),
            payload: scram.first(),
        };
        self.send(&Frame::message(Kind::AuthStart, 0, 2, &start))
            .await;
        let c = self.frame().await;
        if c.kind != Kind::AuthChallenge {
            return (welcome, c);
        }
        let ch: AuthChallenge = c.decode().unwrap();
        let fin = scram.finish(&ch.payload).unwrap();
        self.send(&Frame::message(
            Kind::AuthResponse,
            0,
            2,
            &AuthResponse { payload: fin },
        ))
        .await;
        let ok = self.frame().await;
        if ok.kind == Kind::AuthOk {
            let m: AuthOk = ok.decode().unwrap();
            assert!(scram.verify(&m.payload), "the server proved itself");
        }
        (welcome, ok)
    }

    async fn open(&mut self, channel: u32, id: u32) -> Frame {
        let req = Request {
            body: Some(request::Body::OpenChannel(OpenChannel {
                channel,
                ..OpenChannel::default()
            })),
            ..Request::default()
        };
        self.request(0, id, &req).await;
        self.frame().await
    }
}

fn query(text: &str) -> Request {
    Request {
        body: Some(request::Body::Sql(SqlRequest {
            op: Some(sql_request::Op::Query(text.into())),
            ..SqlRequest::default()
        })),
        ..Request::default()
    }
}

/// Reads one response for (`channel`, `id`): its header, rows and end.
async fn response(
    c: &mut Client,
    channel: u16,
    id: u32,
) -> (Vec<WireType>, Vec<Vec<Value>>, Frame) {
    let mut types = Vec::new();
    let mut rows = Vec::new();
    loop {
        let f = c.frame().await;
        assert_eq!((f.channel, f.request), (channel, id), "{f:?}");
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
            Kind::Done | Kind::Error if f.last => return (types, rows, f),
            Kind::Done => {}
            other => panic!("{other:?}"),
        }
    }
}

#[tokio::test]
async fn scram_login_then_queries_on_a_channel() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    let (welcome, ok) = c.login("acme.ann", PASSWORD).await;
    assert_eq!(welcome.version, 1);
    assert!(welcome.mechanisms.contains(&"SCRAM-SHA-256".to_owned()));
    // A loopback peer may use a bearer token without TLS.
    assert!(welcome.mechanisms.contains(&"BEARER".to_owned()));
    assert!(!welcome.mechanisms.contains(&"EXTERNAL".to_owned()));
    assert_eq!(welcome.max_channels, 64);
    let auth: AuthOk = ok.decode().unwrap();
    assert_eq!((auth.tenant.as_str(), auth.user.as_str()), ("acme", "ann"));

    let opened = c.open(1, 10).await;
    assert_eq!(
        (opened.kind, opened.channel, opened.request),
        (Kind::Done, 0, 10)
    );
    // The channel is a gateway session, listed as `native`.
    let rows = served.sessions.list();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].protocol, Protocol::Native);

    c.request(1, 1, &query("SELECT 42")).await;
    let (types, rows, end) = response(&mut c, 1, 1).await;
    assert_eq!(types, [WireType::Int64]);
    assert_eq!(rows, vec![vec![Value::Int(42)]]);
    assert_eq!(end.kind, Kind::Done);

    c.request(1, 2, &query("SELECT 'héllo'")).await;
    let (types, rows, _) = response(&mut c, 1, 2).await;
    assert_eq!(types, [WireType::String]);
    assert_eq!(rows, vec![vec![Value::Text("héllo".into())]]);

    // Transactions show in Done.
    c.request(1, 3, &query("BEGIN")).await;
    let (_, _, end) = response(&mut c, 1, 3).await;
    assert!(end.decode::<Done>().unwrap().in_transaction);
    c.request(1, 4, &query("COMMIT")).await;
    let (_, _, end) = response(&mut c, 1, 4).await;
    assert!(!end.decode::<Done>().unwrap().in_transaction);

    // A statement's error answers that request only.
    c.request(1, 5, &query("NONSENSE")).await;
    let (_, _, end) = response(&mut c, 1, 5).await;
    assert_eq!(end.kind, Kind::Error);
    assert_eq!(end.decode::<Error>().unwrap().code, 1064);
    c.request(1, 6, &query("SELECT 1")).await;
    assert_eq!(response(&mut c, 1, 6).await.1, vec![vec![Value::Int(1)]]);

    // Ping on any channel.
    c.send(&Frame::message(Kind::Ping, 1, 77, &Ping { value: 5 }))
        .await;
    let pong = c.frame().await;
    assert_eq!((pong.kind, pong.request), (Kind::Pong, 77));
    assert_eq!(pong.decode::<Ping>().unwrap().value, 5);

    // Closing the channel closes its session.
    let close = Request {
        body: Some(request::Body::CloseChannel(CloseChannel { channel: 1 })),
        ..Request::default()
    };
    c.request(0, 11, &close).await;
    let d = c.frame().await;
    assert_eq!((d.kind, d.channel, d.request), (Kind::Done, 0, 11));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(served.sessions.list().is_empty());
    drop(c);
    served.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn read_options_raise_the_channels_own_token() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    assert_eq!(c.open(1, 1).await.kind, Kind::Done);
    assert_eq!(c.open(2, 2).await.kind, Kind::Done);
    let with_read = |text: &str, read: ReadOptions| Request {
        read: Some(read),
        ..query(text)
    };
    // A token from elsewhere: later answers on the channel carry at least it.
    let read = ReadOptions {
        ryw_token: ryw_token(5_000),
        ..ReadOptions::default()
    };
    c.request(1, 1, &with_read("SELECT 1", read)).await;
    let d = response(&mut c, 1, 1).await.2.decode::<Done>().unwrap();
    assert_eq!((d.ryw_token, d.commit_ts), (ryw_token(5_000), 0));
    c.request(1, 2, &query("SELECT 1")).await;
    let d = response(&mut c, 1, 2).await.2.decode::<Done>().unwrap();
    assert_eq!(d.ryw_token, ryw_token(5_000));
    // Another channel is another session, with its own token.
    c.request(2, 1, &query("SELECT 1")).await;
    let d = response(&mut c, 2, 1).await.2.decode::<Done>().unwrap();
    assert!(d.ryw_token.is_empty());
    // AS OF isn't served yet; a foreign token is refused. The request
    // fails, the channel goes on.
    let as_of = ReadOptions {
        as_of: 7,
        ..ReadOptions::default()
    };
    c.request(2, 2, &with_read("SELECT 1", as_of)).await;
    let end = response(&mut c, 2, 2).await.2;
    assert_eq!(
        (end.kind, end.decode::<Error>().unwrap().code),
        (Kind::Error, 1235)
    );
    let bad = ReadOptions {
        ryw_token: vec![9, 9],
        ..ReadOptions::default()
    };
    c.request(2, 3, &with_read("SELECT 1", bad)).await;
    let end = response(&mut c, 2, 3).await.2;
    assert_eq!(
        (end.kind, end.decode::<Error>().unwrap().code),
        (Kind::Error, 39_150)
    );
    c.request(2, 4, &query("SELECT 1")).await;
    assert_eq!(response(&mut c, 2, 4).await.1, vec![vec![Value::Int(1)]]);
    drop(c);
    served.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepared_statements_and_parameters() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    assert_eq!(c.open(1, 1).await.kind, Kind::Done);
    let prep = Request {
        body: Some(request::Body::Sql(SqlRequest {
            op: Some(sql_request::Op::Prepare("SELECT ?".into())),
            ..SqlRequest::default()
        })),
        ..Request::default()
    };
    c.request(1, 1, &prep).await;
    let h = c.frame().await;
    let header: ResultHeader = h.decode().unwrap();
    assert_eq!((header.columns.len(), header.params.len()), (1, 1));
    let d = c.frame().await;
    let id = d.decode::<Done>().unwrap().statement_id;
    assert!(d.last && id > 0);

    let mut enc = RowEncoder::new(vec![WireType::String]);
    enc.push(&[Value::Text("bound".into())]).unwrap();
    let exec = |stmt: u32, params: Bytes| Request {
        body: Some(request::Body::Sql(SqlRequest {
            op: Some(sql_request::Op::Execute(stmt)),
            param_types: vec![i32::from(ColumnType::String)],
            params: params.to_vec(),
            ..SqlRequest::default()
        })),
        ..Request::default()
    };
    c.request(1, 2, &exec(id, enc.finish())).await;
    let (_, rows, _) = response(&mut c, 1, 2).await;
    assert_eq!(rows, vec![vec![Value::Text("bound".into())]]);

    // An unknown statement id: 1243, for that request only.
    let mut enc = RowEncoder::new(vec![WireType::String]);
    enc.push(&[Value::Text("x".into())]).unwrap();
    c.request(1, 3, &exec(id + 100, enc.finish())).await;
    let (_, _, end) = response(&mut c, 1, 3).await;
    assert_eq!(end.decode::<Error>().unwrap().code, 1243);

    // A query with parameters runs once, prepared and closed.
    let mut enc = RowEncoder::new(vec![WireType::String]);
    enc.push(&[Value::Text("once".into())]).unwrap();
    let q = Request {
        body: Some(request::Body::Sql(SqlRequest {
            op: Some(sql_request::Op::Query("SELECT ?".into())),
            param_types: vec![i32::from(ColumnType::String)],
            params: enc.finish().to_vec(),
            ..SqlRequest::default()
        })),
        ..Request::default()
    };
    c.request(1, 4, &q).await;
    assert_eq!(
        response(&mut c, 1, 4).await.1,
        vec![vec![Value::Text("once".into())]]
    );

    let close = Request {
        body: Some(request::Body::Sql(SqlRequest {
            op: Some(sql_request::Op::Close(id)),
            ..SqlRequest::default()
        })),
        ..Request::default()
    };
    c.request(1, 5, &close).await;
    assert_eq!(response(&mut c, 1, 5).await.2.kind, Kind::Done);
    c.request(1, 6, &close).await;
    assert_eq!(response(&mut c, 1, 6).await.2.kind, Kind::Error);
}

#[tokio::test]
async fn pipelined_requests_answer_in_order_and_channels_run_side_by_side() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    assert_eq!(c.open(1, 1).await.kind, Kind::Done);
    assert_eq!(c.open(2, 2).await.kind, Kind::Done);
    // Channel 1 sleeps; channel 2 answers meanwhile.
    c.request(1, 1, &query("SELECT SLEEP(1)")).await;
    for id in 1..=3 {
        c.request(2, id, &query(&format!("SELECT {id}"))).await;
    }
    for id in 1..=3 {
        let (_, rows, _) = response(&mut c, 2, id).await;
        assert_eq!(rows, vec![vec![Value::Int(i64::from(id))]]);
    }
    let (_, rows, _) = response(&mut c, 1, 1).await;
    assert_eq!(rows, vec![vec![Value::Int(0)]]);
}

#[tokio::test]
async fn cancel_stops_a_running_and_a_queued_request() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    assert_eq!(c.open(1, 1).await.kind, Kind::Done);
    c.request(1, 1, &query("SELECT SLEEP(30)")).await;
    c.request(1, 2, &query("SELECT 2")).await;
    c.request(1, 3, &query("SELECT 3")).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    c.send(&Frame::new(Kind::Cancel, 1, 2, Bytes::new())).await;
    c.send(&Frame::new(Kind::Cancel, 1, 1, Bytes::new())).await;
    let (_, _, end) = response(&mut c, 1, 1).await;
    assert!(end.decode::<Done>().unwrap().cancelled, "{end:?}");
    let (_, _, end) = response(&mut c, 1, 2).await;
    assert!(end.decode::<Done>().unwrap().cancelled);
    assert_eq!(response(&mut c, 1, 3).await.1, vec![vec![Value::Int(3)]]);
}

#[tokio::test]
async fn kill_of_a_channels_session_ends_that_channel() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    assert_eq!(c.open(1, 1).await.kind, Kind::Done);
    assert_eq!(c.open(2, 2).await.kind, Kind::Done);
    let rows = served.sessions.list();
    let first = rows.iter().map(|r| r.id).min().unwrap();
    assert!(served.sessions.kill_conn(first));
    let e = c.frame().await;
    assert_eq!((e.kind, e.request), (Kind::Error, 0));
    assert_eq!(e.decode::<Error>().unwrap().code, 1927);
    // The other channel goes on.
    let other = if e.channel == 1 { 2 } else { 1 };
    c.request(other, 5, &query("SELECT 5")).await;
    assert_eq!(
        response(&mut c, other, 5).await.1,
        vec![vec![Value::Int(5)]]
    );
    // The killed one is no longer open.
    c.request(e.channel, 6, &query("SELECT 6")).await;
    assert_eq!(response(&mut c, e.channel, 6).await.2.kind, Kind::Error);
}

#[tokio::test]
async fn request_errors_answer_one_request_and_violations_end_the_connection() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    // A channel that isn't open; SQL on channel 0; a channel out of range.
    c.request(3, 1, &query("SELECT 1")).await;
    let e = c.frame().await;
    assert_eq!((e.kind, e.channel, e.request), (Kind::Error, 3, 1));
    assert_eq!(e.decode::<Error>().unwrap().code, 39_150);
    c.request(0, 2, &query("SELECT 1")).await;
    assert_eq!(c.frame().await.kind, Kind::Error);
    assert_eq!(c.open(65, 3).await.kind, Kind::Error);
    assert_eq!(c.open(1, 4).await.kind, Kind::Done);
    assert_eq!(c.open(1, 5).await.kind, Kind::Error);
    // The same request id twice in flight: Goaway, then the server closes.
    c.request(1, 9, &query("SELECT SLEEP(2)")).await;
    c.request(1, 9, &query("SELECT 1")).await;
    loop {
        match c.next().await {
            Some(f) if f.kind == Kind::Goaway => {
                let g: Goaway = f.decode().unwrap();
                assert_eq!(g.reason.unwrap().code, 39_150);
                break;
            }
            Some(_) => {}
            None => panic!("closed without Goaway"),
        }
    }
    while c.next().await.is_some() {}
    served.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn wrong_password_and_bad_preface_are_refused() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    let (_, f) = c.login("acme.ann", b"wrong").await;
    assert_eq!(f.kind, Kind::Error);
    assert_eq!(f.decode::<Error>().unwrap().code, 1045);
    assert!(c.next().await.is_none());

    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    c.s.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
    let f = c.frame().await;
    assert_eq!(f.kind, Kind::Error);
    assert_eq!(f.decode::<Error>().unwrap().code, 39_150);
    assert!(c.next().await.is_none());
}

#[tokio::test]
async fn bearer_login() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    c.s.write_all(&PREFACE).await.unwrap();
    let hello = Hello {
        min_version: 1,
        max_version: 3,
        compression: vec!["zstd".into()],
        ..Hello::default()
    };
    c.send(&Frame::message(Kind::Hello, 0, 1, &hello)).await;
    let w: Welcome = c.frame().await.decode().unwrap();
    assert_eq!((w.version, w.compression.as_str()), (1, "zstd"));
    c.codec
        .set_compression(sprig_proto_native::frame::Compression::Zstd);
    let start = AuthStart {
        mechanism: "BEARER".into(),
        login: "acme".into(),
        payload: b"tok".to_vec(),
    };
    c.send(&Frame::message(Kind::AuthStart, 0, 2, &start)).await;
    assert_eq!(c.frame().await.kind, Kind::AuthOk);
    assert_eq!(c.open(1, 3).await.kind, Kind::Done);
    // A large result comes compressed and reads back the same.
    c.request(1, 1, &query("SELECT REPEAT('a', 100000)")).await;
    let (_, rows, _) = response(&mut c, 1, 1).await;
    assert_eq!(rows, vec![vec![Value::Text("a".repeat(100_000))]]);
}

#[tokio::test]
async fn credit_frames_and_a_drain_goaway() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    assert_eq!(c.open(1, 1).await.kind, Kind::Done);
    // Credit for a request that isn't running is harmless.
    c.send(&Frame::message(Kind::Credit, 1, 99, &Credit { bytes: 10 }))
        .await;
    c.request(1, 1, &query("SELECT 1")).await;
    assert_eq!(response(&mut c, 1, 1).await.1, vec![vec![Value::Int(1)]]);
    served.close_soon.cancel();
    let g = c.frame().await;
    assert_eq!(g.kind, Kind::Goaway);
    assert_eq!(g.decode::<Goaway>().unwrap().reason.unwrap().code, 39_000);
    while c.next().await.is_some() {}
    served.task.await.unwrap().unwrap();
    assert!(served.sessions.list().is_empty());
}

#[tokio::test]
async fn a_tenant_served_elsewhere_ends_the_connection_with_goaway() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    assert_eq!(c.open(1, 1).await.kind, Kind::Done);
    assert_eq!(c.open(2, 2).await.kind, Kind::Done);
    let tenant = *served.sessions.tenants().iter().next().unwrap();
    assert_eq!(served.sessions.close_moved(tenant), 2);
    // Each channel ends with 39502; the connection says Goaway with it, so
    // the client reconnects (through any node) rather than reopening here.
    let mut ended = Vec::new();
    let mut goaway = None;
    while let Some(f) = c.next().await {
        match f.kind {
            Kind::Error => {
                assert_eq!(f.request, 0);
                assert_eq!(f.decode::<Error>().unwrap().code, 39_502);
                ended.push(f.channel);
            }
            Kind::Goaway => goaway = Some(f.decode::<Goaway>().unwrap().reason.unwrap().code),
            k => panic!("unexpected {}", k.name()),
        }
    }
    ended.sort_unstable();
    assert_eq!(ended, vec![1, 2]);
    assert_eq!(goaway, Some(39_502));
    served.task.await.unwrap().unwrap();
    assert!(served.sessions.list().is_empty());
}

#[tokio::test]
async fn a_layout_request_answers_where_the_tenant_is_served() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    let req = Request {
        body: Some(request::Body::Layout(LayoutRequest {})),
        ..Request::default()
    };
    c.request(0, 9, &req).await;
    let f = c.frame().await;
    assert_eq!(
        (f.kind, f.channel, f.request, f.last),
        (Kind::LAYOUT, 0, 9, true)
    );
    // One node, no replication: no unit names a node, so the driver stays.
    let l: Layout = f.decode().unwrap();
    assert!(l.units.is_empty(), "{l:?}");
    // The connection goes on.
    assert_eq!(c.open(1, 10).await.kind, Kind::Done);
    drop(c);
    served.task.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// SE2485 (c): a prepared statement's header kept, rows written straight
// ---------------------------------------------------------------------------

/// A sink's whole answer to one response: its frames in order.
async fn answer(
    sink: &mut NativeSink,
    rx: &mut mpsc::Receiver<Outbound>,
    columns: &[ColumnDef],
    rows: &[Vec<Option<&[u8]>>],
) -> Vec<Frame> {
    sink.begin_rows(columns, RowFormat::Binary).await.unwrap();
    for r in rows {
        sink.row(RowValues::Text(r)).await.unwrap();
    }
    sink.end_rows(EndOfRows::default()).await.unwrap();
    match rx.try_recv() {
        Ok(Outbound::Frames(fs)) => fs,
        other => panic!("expected one Frames message: {other:?}"),
    }
}

fn started() -> Arc<Window> {
    let w = Arc::new(Window::default());
    w.start(1, 1 << 20);
    w
}

#[tokio::test]
async fn an_execute_sends_its_statements_kept_header_until_the_columns_change() {
    let (tx, mut rx) = mpsc::channel(16);
    let cols = [int_def(), def(ct::VAR_STRING, ColumnFlags::empty(), 255, 0)];
    let row: Vec<Option<&[u8]>> = vec![Some(b"7"), Some(b"seven")];
    // The first execute builds the header, for the statement to keep.
    let mut first = NativeSink::new(Out(tx.clone()), 1, 1, started(), 10);
    let sent1 = answer(&mut first, &mut rx, &cols, std::slice::from_ref(&row)).await;
    assert_eq!(first.headers_built, 1);
    let kept = first.built.take().expect("a header to keep");
    // The next sends the same bytes and builds none.
    let mut next = NativeSink::new(Out(tx.clone()), 1, 2, started(), 10);
    next.set_header(Some(Arc::clone(&kept)));
    let sent2 = answer(&mut next, &mut rx, &cols, std::slice::from_ref(&row)).await;
    assert_eq!(next.headers_built, 0);
    assert!(next.built.is_none());
    assert_eq!(sent1.len(), sent2.len());
    for (one, two) in sent1.iter().zip(&sent2) {
        assert_eq!((one.kind, &one.body), (two.kind, &two.body));
    }
    assert_eq!(sent2[0].request, 2);
    // Other columns (a renamed one): built again, and kept anew.
    let mut renamed = cols.clone();
    renamed[1].name = Bytes::from_static(b"d");
    let mut changed = NativeSink::new(Out(tx), 1, 3, started(), 10);
    changed.set_header(Some(kept));
    let sent3 = answer(&mut changed, &mut rx, &renamed, &[row]).await;
    assert_eq!(changed.headers_built, 1);
    assert!(changed.built.is_some());
    let header: ResultHeader = sent3[0].decode().unwrap();
    assert_eq!(header.columns[1].name, "d");
    assert_eq!(
        decode_batch(&[WireType::Int64, WireType::String], &sent3[1].body).unwrap(),
        vec![vec![Value::Int(7), Value::Text("seven".into())]]
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // a value per column type, three ways
async fn rows_written_straight_match_the_value_conversion_for_every_type() {
    use sprig_proto_mysql::Value as M;
    use sprig_proto_mysql::resultset::{DateTime as MDateTime, Time as MTime};
    let none = ColumnFlags::empty();
    let defs = vec![
        def(ct::TINY, none, 63, 0),
        def(ct::LONGLONG, ColumnFlags::UNSIGNED, 63, 0),
        def(ct::FLOAT, none, 63, 0),
        def(ct::DOUBLE, none, 63, 0),
        def(ct::NEWDECIMAL, none, 63, 2),
        def(ct::DATE, none, 63, 0),
        def(ct::TIME, none, 63, 0),
        def(ct::DATETIME, none, 63, 6),
        def(ct::TIMESTAMP, none, 63, 0),
        def(ct::YEAR, none, 63, 0),
        def(ct::VAR_STRING, none, 255, 0),
        def(ct::VAR_STRING, none, 255, 0),
        def(ct::BLOB, none, 63, 0),
        def(ct::JSON, none, 63, 0),
        def(ct::BIT, none, 63, 0),
        def(ct::GEOMETRY, none, 63, 0),
        def(ct::VECTOR, none, 63, 0),
        def(ct::NEWDECIMAL, none, 63, 31),
    ];
    let wires: Vec<ColumnWire> = defs.iter().map(convert::column_wire).collect();
    let text: Vec<Option<&[u8]>> = vec![
        Some(b"-7"),
        Some(b"18446744073709551615"),
        Some(b"1.5"),
        Some(b"1e300"),
        Some(b"-12.3"),
        Some(b"2026-12-04"),
        Some(b"-838:59:59"),
        Some(b"2026-12-04 19:10:05.5"),
        Some(b"2026-12-04 19:10:05"),
        Some(b"2026"),
        Some("héllo".as_bytes()),
        Some(b"bad \xff utf-8"),
        Some(b"\x00\x01\xfe\xff"),
        Some(br#"{"a":1}"#),
        Some(b"\x01"),
        Some(b"\x00\x00\x00\x00\x01"),
        Some(b"\x00\x00\x80\x3f\x00\x00\x00\x40"),
        Some(b"1.0000000000000000000000000000000001"),
    ];
    let nulls: Vec<Option<&[u8]>> = vec![None; defs.len()];
    let dt = MDateTime {
        year: 2026,
        month: 12,
        day: 4,
        hour: 19,
        minute: 10,
        second: 5,
        micro: 500_000,
    };
    let binary = vec![
        M::Int(-7),
        M::UInt(u64::MAX),
        M::Float(1.5),
        M::Double(1e300),
        M::Bytes(Bytes::from_static(b"-12.30")),
        M::DateTime(dt),
        M::Time(MTime {
            negative: true,
            days: 34,
            hour: 22,
            minute: 59,
            second: 59,
            micro: 0,
        }),
        M::DateTime(dt),
        M::Null,
        M::Int(2026),
        M::Bytes(Bytes::from_static("wörld".as_bytes())),
        M::Null,
        M::Bytes(Bytes::from_static(b"\xff")),
        M::Bytes(Bytes::from_static(b"[]")),
        M::Bytes(Bytes::from_static(b"\x03")),
        M::Null,
        M::Bytes(Bytes::from_static(b"\x00\x00\x80\x3f")),
        M::Bytes(Bytes::from_static(b"2.5")),
    ];
    // The oracle: the old way, a `Value` per value, then `push`.
    let mut oracle = RowEncoder::new(wires.iter().map(|c| c.wire).collect());
    for r in [&text, &nulls] {
        let row: Vec<Value> = wires
            .iter()
            .zip(r)
            .map(|(c, v)| convert::from_text(*c, *v).unwrap())
            .collect();
        oracle.push(&row).unwrap();
    }
    let row: Vec<Value> = wires
        .iter()
        .zip(&binary)
        .map(|(c, v)| convert::from_binary(*c, v).unwrap())
        .collect();
    oracle.push(&row).unwrap();

    let (tx, mut rx) = mpsc::channel(16);
    let mut sink = NativeSink::new(Out(tx), 1, 1, started(), 10);
    sink.begin_rows(&defs, RowFormat::Binary).await.unwrap();
    sink.row(RowValues::Text(&text)).await.unwrap();
    sink.row(RowValues::Text(&nulls)).await.unwrap();
    sink.row(RowValues::Binary(&binary)).await.unwrap();
    sink.end_rows(EndOfRows::default()).await.unwrap();
    let fs = match rx.try_recv() {
        Ok(Outbound::Frames(fs)) => fs,
        other => panic!("expected one Frames message: {other:?}"),
    };
    assert_eq!(fs[1].kind, Kind::RowBatch);
    assert_eq!(fs[1].body, oracle.finish());

    // A value that doesn't read as its column's type fails the row, as before.
    let (tx, _rx) = mpsc::channel(16);
    let mut sink = NativeSink::new(Out(tx), 1, 1, started(), 10);
    sink.begin_rows(&[int_def(), int_def()], RowFormat::Text)
        .await
        .unwrap();
    let e = sink
        .row(RowValues::Text(&[Some(b"1"), Some(b"x")]))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("column 2 of the result"), "{e}");
    let e = sink
        .row(RowValues::Binary(&[M::Int(1), M::Double(1.5)]))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("column 2 of the result"), "{e}");
    // Too few values: refused, the batch unchanged; then a good row passes.
    assert!(sink.row(RowValues::Text(&[Some(b"1")])).await.is_err());
    sink.row(RowValues::Text(&[Some(b"1"), Some(b"2")]))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_prepared_statement_executed_twice_answers_alike() {
    let served = serve(Limits::default()).await;
    let mut c = Client::new(served.client);
    assert_eq!(c.login("acme.ann", PASSWORD).await.1.kind, Kind::AuthOk);
    assert_eq!(c.open(1, 1).await.kind, Kind::Done);
    let prep = Request {
        body: Some(request::Body::Sql(SqlRequest {
            op: Some(sql_request::Op::Prepare("SELECT ?".into())),
            ..SqlRequest::default()
        })),
        ..Request::default()
    };
    c.request(1, 1, &prep).await;
    let _header = c.frame().await;
    let id = c.frame().await.decode::<Done>().unwrap().statement_id;
    let exec = |text: &str| {
        let mut enc = RowEncoder::new(vec![WireType::String]);
        enc.push(&[Value::Text(text.into())]).unwrap();
        Request {
            body: Some(request::Body::Sql(SqlRequest {
                op: Some(sql_request::Op::Execute(id)),
                param_types: vec![i32::from(ColumnType::String)],
                params: enc.finish().to_vec(),
                ..SqlRequest::default()
            })),
            ..Request::default()
        }
    };
    let mut headers = Vec::new();
    for (n, text) in [(2u32, "one"), (3, "two"), (4, "three")] {
        c.request(1, n, &exec(text)).await;
        let h = c.frame().await;
        assert_eq!((h.kind, h.request), (Kind::ResultHeader, n));
        headers.push(h.body.clone());
        let b = c.frame().await;
        assert_eq!(
            decode_batch(&[WireType::String], &b.body).unwrap(),
            vec![vec![Value::Text(text.into())]]
        );
        let d = c.frame().await;
        assert!(d.kind == Kind::Done && d.last);
    }
    assert!(headers.windows(2).all(|w| w[0] == w[1]));
}
