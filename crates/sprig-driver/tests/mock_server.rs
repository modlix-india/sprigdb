//! The driver against a small in-process server that speaks the protocol:
//! logins, sessions, rows, parameters, flow control, errors, a session
//! that ends and a `Goaway`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    missing_docs,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::collections::HashMap;
use std::time::Duration;

use bytes::BytesMut;
use sprig_driver::{Config, Connection, Error, Login, Tls, Value};
use sprig_proto_mongo::scram::{Credential, ScramServer};
use sprig_proto_native::frame::{Compression, Frame, FrameCodec, Kind};
use sprig_proto_native::messages::{
    AuthChallenge, AuthOk, AuthResponse, AuthStart, Column, ColumnType, Credit, Done,
    Error as ErrorMsg, Goaway, Hello, Ping, Request, ResultHeader, Welcome, request, sql_request,
};
use sprig_proto_native::rows::{RowEncoder, WireType, decode_batch};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const WINDOW: u32 = 1024;

struct Server {
    s: TcpStream,
    buf: BytesMut,
    codec: FrameCodec,
}

impl Server {
    async fn send(&mut self, f: Frame) {
        let mut b = BytesMut::new();
        self.codec.encode(&f, &mut b).unwrap();
        self.s.write_all(&b).await.unwrap();
    }

    async fn frame(&mut self) -> Option<Frame> {
        loop {
            if let Some(f) = self.codec.decode(&mut self.buf).unwrap() {
                return Some(f);
            }
            if self.s.read_buf(&mut self.buf).await.ok()? == 0 {
                return None;
            }
        }
    }

    async fn error(&mut self, ch: u16, request: u32, code: u32, retryable: bool) {
        let e = ErrorMsg {
            code,
            name: format!("E{code}"),
            message: format!("error {code}"),
            retryable,
            ..ErrorMsg::default()
        };
        self.send(Frame::message(Kind::Error, ch, request, &e).last())
            .await;
    }

    async fn rows(&mut self, ch: u16, request: u32, n: i64, credits: &mut HashMap<u32, i64>) {
        let col = Column {
            name: "n".into(),
            r#type: ColumnType::Int64 as i32,
            sql_type: "bigint".into(),
            ..Column::default()
        };
        let h = ResultHeader {
            columns: vec![col],
            params: Vec::new(),
        };
        self.send(Frame::message(Kind::ResultHeader, ch, request, &h))
            .await;
        let mut window = i64::from(WINDOW);
        let mut i = 1;
        while i <= n {
            let mut enc = RowEncoder::new(vec![WireType::Int64]);
            for k in i..(i + 50).min(n + 1) {
                enc.push(&[Value::Int(k)]).unwrap();
            }
            i = (i + 50).min(n + 1);
            let body = enc.finish();
            let len = i64::try_from(body.len()).unwrap();
            // The window: wait for Credit before sending past it.
            while window < len {
                let f = self.frame().await.unwrap();
                assert_eq!(
                    (f.kind, f.request),
                    (Kind::Credit, request),
                    "only Credit while the window is full"
                );
                window += i64::from(f.decode::<Credit>().unwrap().bytes);
            }
            window -= len;
            *credits.entry(request).or_default() += len;
            self.send(Frame::new(Kind::RowBatch, ch, request, body))
                .await;
        }
        self.send(Frame::message(Kind::Done, ch, request, &Done::default()).last())
            .await;
    }
}

/// Serves one connection. The password for SCRAM is `pencil`; the token
/// for BEARER is `good`.
async fn serve(l: TcpListener) {
    let (s, _) = l.accept().await.unwrap();
    let mut sv = Server {
        s,
        buf: BytesMut::new(),
        codec: FrameCodec::default(),
    };
    let mut preface = [0u8; 8];
    sv.s.read_exact(&mut preface).await.unwrap();
    let hello: Hello = sv.frame().await.unwrap().decode().unwrap();
    let chosen = if hello.compression.iter().any(|c| c == "lz4") {
        Compression::Lz4
    } else {
        Compression::None
    };
    let w = Welcome {
        version: 1,
        compression: chosen.name().into(),
        server_version: "mock".into(),
        mechanisms: vec!["SCRAM-SHA-256".into(), "BEARER".into()],
        connection_id: 7,
        max_frame_bytes: 16 << 20,
        max_channels: 4,
        max_pipelined: 8,
        initial_window_bytes: WINDOW,
    };
    sv.send(Frame::message(Kind::Welcome, 0, 1, &w)).await;
    sv.codec.set_compression(chosen);
    let f = sv.frame().await.unwrap();
    let start: AuthStart = f.decode().unwrap();
    let mut ok = AuthOk {
        tenant: "acme".into(),
        user: "app".into(),
        host: "127.0.0.1".into(),
        ..AuthOk::default()
    };
    if start.mechanism == "BEARER" {
        if start.payload != b"good" {
            sv.error(0, f.request, 1045, false).await;
            return;
        }
    } else {
        let mut scram = ScramServer::new();
        scram.client_first(&start.payload).unwrap();
        let first = scram.server_first(Credential::derive(b"pencil", b"salt-salt", 4096));
        sv.send(Frame::message(
            Kind::AuthChallenge,
            0,
            f.request,
            &AuthChallenge { payload: first },
        ))
        .await;
        let r: AuthResponse = sv.frame().await.unwrap().decode().unwrap();
        let Ok(fin) = scram.client_final(&r.payload) else {
            sv.error(0, f.request, 1045, false).await;
            return;
        };
        ok.payload = fin;
    }
    sv.send(Frame::message(Kind::AuthOk, 0, f.request, &ok))
        .await;
    let mut credits = HashMap::new();
    while let Some(f) = sv.frame().await {
        match (f.kind, f.channel) {
            (Kind::Request, 0) => {
                let r: Request = f.decode().unwrap();
                match r.body {
                    Some(request::Body::OpenChannel(_) | request::Body::CloseChannel(_)) => {
                        sv.send(Frame::message(Kind::Done, 0, f.request, &Done::default()).last())
                            .await;
                    }
                    _ => sv.error(0, f.request, 39150, false).await,
                }
            }
            (Kind::Request, ch) => {
                let r: Request = f.decode().unwrap();
                let Some(request::Body::Sql(sql)) = r.body else {
                    panic!("not SQL");
                };
                match sql.op {
                    Some(sql_request::Op::Query(q)) if q == "SELECT 3 rows" => {
                        sv.rows(ch, f.request, 3, &mut credits).await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "SELECT many" => {
                        sv.rows(ch, f.request, 2000, &mut credits).await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "SELECT ?" => {
                        let types: Vec<WireType> = sql
                            .param_types
                            .iter()
                            .map(|t| ColumnType::try_from(*t).unwrap().wire().unwrap())
                            .collect();
                        let row = decode_batch(&types, &sql.params).unwrap().remove(0);
                        let col = Column {
                            name: "p".into(),
                            r#type: sql.param_types[0],
                            ..Column::default()
                        };
                        sv.send(Frame::message(
                            Kind::ResultHeader,
                            ch,
                            f.request,
                            &ResultHeader {
                                columns: vec![col],
                                params: Vec::new(),
                            },
                        ))
                        .await;
                        let mut enc = RowEncoder::new(types);
                        enc.push(&row).unwrap();
                        sv.send(Frame::new(Kind::RowBatch, ch, f.request, enc.finish()))
                            .await;
                        let d = Done {
                            affected_rows: 0,
                            ..Done::default()
                        };
                        sv.send(Frame::message(Kind::Done, ch, f.request, &d).last())
                            .await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "INSERT" => {
                        let d = Done {
                            affected_rows: 2,
                            last_insert_id: 41,
                            ..Done::default()
                        };
                        sv.send(Frame::message(Kind::Done, ch, f.request, &d).last())
                            .await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "END" => {
                        sv.error(ch, 0, 1927, false).await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "BYE" => {
                        let g = Goaway {
                            reason: Some(ErrorMsg {
                                code: 39_502,
                                name: "ER_SPRIG_SESSION_MOVED".into(),
                                retryable: true,
                                ..ErrorMsg::default()
                            }),
                            last_request: f.request,
                        };
                        sv.send(Frame::message(Kind::Goaway, 0, 0, &g)).await;
                        return;
                    }
                    _ => sv.error(ch, f.request, 1064, false).await,
                }
            }
            (Kind::Ping, ch) => {
                let p: Ping = f.decode().unwrap();
                sv.send(Frame::message(Kind::Pong, ch, f.request, &p)).await;
            }
            (Kind::Goaway, _) => return,
            (Kind::Credit | Kind::Cancel, _) => {}
            (k, _) => panic!("unexpected {}", k.name()),
        }
    }
}

async fn start() -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(serve(l));
    addr
}

fn cfg(addr: &str, login: Login) -> Config {
    let mut c = Config::new(addr, login);
    c.tls = Tls::Off;
    c.connect_timeout = Duration::from_secs(5);
    c
}

fn token(t: &str) -> Login {
    Login::Token {
        login: "acme".into(),
        token: t.into(),
    }
}

#[tokio::test]
async fn a_token_login_then_rows_parameters_and_errors() {
    let addr = start().await;
    let conn = Connection::connect(&cfg(&addr, token("good")))
        .await
        .unwrap();
    assert_eq!(conn.server().connection_id, 7);
    assert_eq!(conn.server().compression, Compression::Lz4);
    assert_eq!(conn.logged_in().tenant, "acme");
    assert!(conn.ping().await.is_ok());
    let s = conn.session(Some("shop")).await.unwrap();
    let r = s.query("SELECT 3 rows").await.unwrap();
    assert_eq!(r.columns[0].name, "n");
    assert_eq!(r.column("n"), Some(0));
    assert_eq!(
        r.rows,
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)]
        ]
    );
    let p = s
        .query_params("SELECT ?", &[Value::Text("hi".into())])
        .await
        .unwrap();
    assert_eq!(p.rows, vec![vec![Value::Text("hi".into())]]);
    let w = s.query("INSERT").await.unwrap();
    assert_eq!((w.affected_rows, w.last_insert_id), (2, 41));
    let e = s.query("NOPE").await.unwrap_err();
    assert_eq!(e.code(), Some(1064));
    assert!(!e.is_retryable());
    // The session goes on after an error.
    assert_eq!(s.query("SELECT 3 rows").await.unwrap().rows.len(), 3);
    s.close().await.unwrap();
    conn.close().await;
}

#[tokio::test]
async fn a_wrong_token_is_refused() {
    let addr = start().await;
    let e = Connection::connect(&cfg(&addr, token("bad")))
        .await
        .unwrap_err();
    assert_eq!(e.code(), Some(1045), "{e}");
}

#[tokio::test]
async fn scram_proves_both_sides() {
    let addr = start().await;
    let login = Login::Password {
        user: "acme.app".into(),
        password: "pencil".into(),
    };
    let conn = Connection::connect(&cfg(&addr, login)).await.unwrap();
    assert_eq!(conn.logged_in().user, "app");
    let addr = start().await;
    let wrong = Login::Password {
        user: "acme.app".into(),
        password: "nope".into(),
    };
    let e = Connection::connect(&cfg(&addr, wrong)).await.unwrap_err();
    assert_eq!(e.code(), Some(1045), "{e}");
}

#[tokio::test]
async fn a_large_result_flows_through_the_window() {
    let addr = start().await;
    let conn = Connection::connect(&cfg(&addr, token("good")))
        .await
        .unwrap();
    let s = conn.session(None).await.unwrap();
    let r = tokio::time::timeout(Duration::from_secs(10), s.query("SELECT many"))
        .await
        .expect("no stall: the driver widens the window as it reads")
        .unwrap();
    assert_eq!(r.rows.len(), 2000);
    assert_eq!(r.rows[1999], vec![Value::Int(2000)]);
}

#[tokio::test]
async fn a_session_that_ends_and_a_goaway() {
    let addr = start().await;
    let conn = Connection::connect(&cfg(&addr, token("good")))
        .await
        .unwrap();
    let a = conn.session(None).await.unwrap();
    let b = conn.session(None).await.unwrap();
    assert_ne!(a.channel(), b.channel());
    // The server ends a's session: its request and later ones fail.
    let e = a.query("END").await.unwrap_err();
    assert!(
        matches!(e, Error::SessionEnded(ref s) if s.code == 1927),
        "{e}"
    );
    assert!(matches!(
        a.query("SELECT 3 rows").await,
        Err(Error::SessionEnded(_))
    ));
    // b goes on.
    assert_eq!(b.query("SELECT 3 rows").await.unwrap().rows.len(), 3);
    // Goaway 39502: the connection closes with that reason; reconnect.
    let e = b.query("BYE").await.unwrap_err();
    assert!(
        matches!(e, Error::Closed(Some(ref s)) if s.code == 39_502),
        "{e}"
    );
    assert!(e.is_retryable());
    assert!(conn.is_closed());
    assert_eq!(conn.close_reason().map(|r| r.code), Some(39_502));
    assert!(matches!(
        b.query("SELECT 3 rows").await,
        Err(Error::Closed(_))
    ));
}
