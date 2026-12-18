//! The smart driver (`Cluster`, SE2495) against a scripted three-node
//! cluster in this process: seeds, redirects to the leader, the layout,
//! sockets per node, failover after a node stops, retries, a transaction
//! lost with its node, reader sessions on copies, and a server too old to
//! answer layout requests.
//!
//! Each mock node speaks the protocol with BEARER logins. A login that asks
//! for redirects (`sprig_redirect`) on a node that doesn't lead is answered
//! 39502 naming the leader; a login without it is served where it lands (no
//! relay here). `SELECT node` answers the serving node's number (1-based).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    missing_docs,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use sprig_driver::{Cluster, ClusterOptions, Config, Error, Login, ReadFrom, Tls, Value};
use sprig_proto_native::frame::{Frame, FrameCodec, Kind};
use sprig_proto_native::messages::{
    AuthOk, AuthStart, Column, ColumnType, Done, Error as ErrorMsg, Hello, Layout, Request,
    ResultHeader, UnitLayout, Welcome, request, sql_request,
};
use sprig_proto_native::rows::{RowEncoder, WireType};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const NONE: usize = usize::MAX;

struct Mock {
    addrs: Vec<String>,
    leader: AtomicUsize,
    layouts: bool,
    /// Logins served (`AuthOk`) and answered with a redirect, per node.
    served: Vec<AtomicU64>,
    redirected: Vec<AtomicU64>,
    /// Reader logins served, per node.
    readers: Vec<AtomicU64>,
    /// Requests named `RETRY` seen (the first is answered 1213, retryable).
    retries: AtomicU64,
    tasks: Mutex<Vec<Vec<JoinHandle<()>>>>,
    dead: Vec<AtomicBool>,
}

impl Mock {
    async fn start(nodes: usize, leader: usize, layouts: bool) -> Arc<Self> {
        let mut ls = Vec::new();
        for _ in 0..nodes {
            ls.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let m = Arc::new(Self {
            addrs: ls
                .iter()
                .map(|l| l.local_addr().unwrap().to_string())
                .collect(),
            leader: AtomicUsize::new(leader),
            layouts,
            served: (0..nodes).map(|_| AtomicU64::new(0)).collect(),
            redirected: (0..nodes).map(|_| AtomicU64::new(0)).collect(),
            readers: (0..nodes).map(|_| AtomicU64::new(0)).collect(),
            retries: AtomicU64::new(0),
            tasks: Mutex::new((0..nodes).map(|_| Vec::new()).collect()),
            dead: (0..nodes).map(|_| AtomicBool::new(false)).collect(),
        });
        for (i, l) in ls.into_iter().enumerate() {
            let mm = Arc::clone(&m);
            let h = tokio::spawn(async move {
                while let Ok((s, _)) = l.accept().await {
                    let m2 = Arc::clone(&mm);
                    let h = tokio::spawn(serve_one(m2, i, s));
                    mm.tasks.lock().unwrap()[i].push(h);
                }
            });
            m.tasks.lock().unwrap()[i].push(h);
        }
        m
    }

    /// Node `i` stops: its listener and every connection close.
    fn kill(&self, i: usize) {
        self.dead[i].store(true, Ordering::SeqCst);
        for h in self.tasks.lock().unwrap()[i].drain(..) {
            h.abort();
        }
    }

    fn served(&self, i: usize) -> u64 {
        self.served[i].load(Ordering::SeqCst)
    }

    fn layout(&self, i: usize) -> Layout {
        let l = self.leader.load(Ordering::SeqCst);
        let live: Vec<String> = (0..self.addrs.len())
            .filter(|n| !self.dead[*n].load(Ordering::SeqCst))
            .map(|n| self.addrs[n].clone())
            .collect();
        Layout {
            node: self.addrs[i].clone(),
            units: vec![UnitLayout {
                unit: 1,
                leader: if l == NONE {
                    String::new()
                } else {
                    self.addrs[l].clone()
                },
                voters: live,
                learners: Vec::new(),
            }],
        }
    }
}

struct Conn {
    s: TcpStream,
    buf: BytesMut,
    codec: FrameCodec,
}

impl Conn {
    async fn send(&mut self, f: Frame) -> bool {
        let mut b = BytesMut::new();
        self.codec.encode(&f, &mut b).unwrap();
        self.s.write_all(&b).await.is_ok()
    }

    async fn frame(&mut self) -> Option<Frame> {
        loop {
            if let Some(f) = self.codec.decode(&mut self.buf).ok()? {
                return Some(f);
            }
            if self.s.read_buf(&mut self.buf).await.ok()? == 0 {
                return None;
            }
        }
    }

    async fn error(&mut self, ch: u16, request: u32, code: u32, retryable: bool, leader: &str) {
        let e = ErrorMsg {
            code,
            name: format!("E{code}"),
            message: format!("error {code}"),
            retryable,
            leader: leader.into(),
            ..ErrorMsg::default()
        };
        self.send(Frame::message(Kind::Error, ch, request, &e).last())
            .await;
    }

    async fn done(&mut self, ch: u16, request: u32, d: &Done) {
        self.send(Frame::message(Kind::Done, ch, request, d).last())
            .await;
    }

    async fn int_row(&mut self, ch: u16, request: u32, v: i64, in_txn: bool) {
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
        let mut enc = RowEncoder::new(vec![WireType::Int64]);
        enc.push(&[Value::Int(v)]).unwrap();
        self.send(Frame::new(Kind::RowBatch, ch, request, enc.finish()))
            .await;
        let d = Done {
            in_transaction: in_txn,
            ..Done::default()
        };
        self.done(ch, request, &d).await;
    }
}

async fn serve_one(m: Arc<Mock>, i: usize, s: TcpStream) {
    let mut c = Conn {
        s,
        buf: BytesMut::new(),
        codec: FrameCodec::default(),
    };
    let mut preface = [0u8; 8];
    if c.s.read_exact(&mut preface).await.is_err() {
        return;
    }
    let Some(f) = c.frame().await else { return };
    let hello: Hello = f.decode().unwrap();
    let w = Welcome {
        version: 1,
        server_version: "mock".into(),
        mechanisms: vec!["BEARER".into()],
        connection_id: 1,
        max_frame_bytes: 16 << 20,
        max_channels: 4,
        max_pipelined: 8,
        initial_window_bytes: 1 << 20,
        ..Welcome::default()
    };
    c.send(Frame::message(Kind::Welcome, 0, 1, &w)).await;
    let Some(f) = c.frame().await else { return };
    let _start: AuthStart = f.decode().unwrap();
    let attr = |k: &str| hello.attributes.get(k).cloned().unwrap_or_default();
    let reader = !attr("sprig_read_from").is_empty();
    let leader = m.leader.load(Ordering::SeqCst);
    if attr("sprig_redirect") == "1" && !reader && leader != i {
        if leader == NONE {
            // An election: no one to name yet.
            c.error(0, f.request, 39_788, true, "").await;
        } else {
            m.redirected[i].fetch_add(1, Ordering::SeqCst);
            c.error(0, f.request, 39_502, true, &m.addrs[leader]).await;
        }
        return;
    }
    if reader {
        m.readers[i].fetch_add(1, Ordering::SeqCst);
    } else {
        m.served[i].fetch_add(1, Ordering::SeqCst);
    }
    let ok = AuthOk {
        tenant: "acme".into(),
        user: "app".into(),
        host: "127.0.0.1".into(),
        ..AuthOk::default()
    };
    c.send(Frame::message(Kind::AuthOk, 0, f.request, &ok))
        .await;
    let mut txn: HashMap<u16, bool> = HashMap::new();
    let node = i64::try_from(i + 1).unwrap();
    while let Some(f) = c.frame().await {
        match (f.kind, f.channel) {
            (Kind::Request, 0) => {
                let r: Request = f.decode().unwrap();
                match r.body {
                    Some(request::Body::OpenChannel(_) | request::Body::CloseChannel(_)) => {
                        c.done(0, f.request, &Done::default()).await;
                    }
                    Some(request::Body::Layout(_)) if m.layouts => {
                        let l = m.layout(i);
                        c.send(Frame::message(Kind::LAYOUT, 0, f.request, &l).last())
                            .await;
                    }
                    _ => c.error(0, f.request, 39_150, false, "").await,
                }
            }
            (Kind::Request, ch) => {
                let r: Request = f.decode().unwrap();
                let Some(request::Body::Sql(sql)) = r.body else {
                    panic!("not SQL");
                };
                let in_txn = txn.get(&ch).copied().unwrap_or(false);
                match sql.op {
                    Some(sql_request::Op::Query(q)) if q == "SELECT node" => {
                        c.int_row(ch, f.request, node, in_txn).await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "BEGIN" => {
                        txn.insert(ch, true);
                        let d = Done {
                            in_transaction: true,
                            ..Done::default()
                        };
                        c.done(ch, f.request, &d).await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "COMMIT" || q == "ROLLBACK" => {
                        txn.insert(ch, false);
                        c.done(ch, f.request, &Done::default()).await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "RETRY" => {
                        if m.retries.fetch_add(1, Ordering::SeqCst) == 0 {
                            c.error(ch, f.request, 1213, true, "").await;
                        } else {
                            let d = Done {
                                in_transaction: in_txn,
                                ..Done::default()
                            };
                            c.done(ch, f.request, &d).await;
                        }
                    }
                    Some(sql_request::Op::Query(q)) if q.starts_with("UPDATE") => {
                        let d = Done {
                            affected_rows: 1,
                            in_transaction: in_txn,
                            ..Done::default()
                        };
                        c.done(ch, f.request, &d).await;
                    }
                    Some(sql_request::Op::Prepare(_)) => {
                        let h = ResultHeader::default();
                        c.send(Frame::message(Kind::ResultHeader, ch, f.request, &h))
                            .await;
                        let d = Done {
                            statement_id: 100 + u32::try_from(i).unwrap(),
                            ..Done::default()
                        };
                        c.done(ch, f.request, &d).await;
                    }
                    // A statement prepared here answers this node's number;
                    // one prepared elsewhere is unknown (1243).
                    Some(sql_request::Op::Execute(id)) => {
                        if id == 100 + u32::try_from(i).unwrap() {
                            c.int_row(ch, f.request, node, in_txn).await;
                        } else {
                            c.error(ch, f.request, 1243, false, "").await;
                        }
                    }
                    _ => c.error(ch, f.request, 1064, false, "").await,
                }
            }
            (Kind::Goaway, _) => return,
            _ => {}
        }
    }
}

fn cfg(seeds: &[&str]) -> Config {
    let mut c = Config::new(
        &seeds.join(","),
        Login::Token {
            login: "acme".into(),
            token: "good".into(),
        },
    );
    c.tls = Tls::Off;
    c.connect_timeout = Duration::from_secs(2);
    c
}

fn opts() -> ClusterOptions {
    ClusterOptions {
        failover_timeout: Duration::from_secs(5),
        ..ClusterOptions::default()
    }
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int(n) => *n,
        other => panic!("{other:?}"),
    }
}

/// An address nothing listens on.
async fn dead_addr() -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    l.local_addr().unwrap().to_string()
}

#[tokio::test]
async fn seeds_skip_a_dead_one_and_sessions_reach_the_leader_with_no_relay() {
    let m = Mock::start(3, 2, true).await;
    let dead = dead_addr().await;
    // The first seed is dead, the second doesn't lead.
    let c = Cluster::connect(&cfg(&[&dead, &m.addrs[0], &m.addrs[1]]), opts())
        .await
        .unwrap();
    let l = c.layout();
    assert_eq!(l.leader, m.addrs[2], "{l:?}");
    assert!(l.placed && !l.relayed);
    assert_eq!(l.voters.len(), 3);
    let mut sessions = Vec::new();
    for _ in 0..6 {
        sessions.push(c.session(Some("db")).await.unwrap());
    }
    for s in &sessions {
        let r = s.query("SELECT node").await.unwrap();
        assert_eq!(int(&r.rows[0][0]), 3, "every session runs on the leader");
        assert_eq!(s.node().as_deref(), Some(m.addrs[2].as_str()));
    }
    // Only the leader served logins; node 1 redirected the first.
    assert_eq!((m.served(0), m.served(1)), (0, 0));
    assert_eq!(m.redirected[0].load(Ordering::SeqCst), 1);
    // 6 sessions on max_channels 4: two sockets to the leader.
    let socks = c.sockets();
    assert_eq!(socks.len(), 2, "{socks:?}");
    assert!(socks.iter().all(|s| s.addr == m.addrs[2]));
    assert_eq!(socks.iter().map(|s| s.sessions).sum::<usize>(), 6);
    assert_eq!(m.served(2), 2);
}

#[tokio::test]
async fn one_socket_per_node_refuses_past_its_channels() {
    let m = Mock::start(1, 0, true).await;
    let o = ClusterOptions {
        max_sockets_per_node: 1,
        ..opts()
    };
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), o).await.unwrap();
    let mut s = Vec::new();
    for _ in 0..4 {
        s.push(c.session(None).await.unwrap());
    }
    assert!(matches!(c.session(None).await, Err(Error::Config(_))));
    assert_eq!(c.sockets().len(), 1);
    // A session closed frees its channel.
    s.pop().unwrap().close().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    s.push(c.session(None).await.unwrap());
}

#[tokio::test]
async fn sessions_serve_again_on_the_new_leader_after_the_leader_stops() {
    let m = Mock::start(3, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[1]]), opts())
        .await
        .unwrap();
    let mut sessions = Vec::new();
    for _ in 0..8 {
        let s = c.session(None).await.unwrap();
        assert_eq!(int(&s.query("SELECT node").await.unwrap().rows[0][0]), 1);
        sessions.push(s);
    }
    let stmt = sessions[0].prepare("SELECT ?").await.unwrap();
    assert_eq!(
        int(&sessions[0].execute(&stmt, &[]).await.unwrap().rows[0][0]),
        1
    );
    // The leader stops; an election names node 3 after 300 ms.
    m.leader.store(NONE, Ordering::SeqCst);
    m.kill(0);
    let mm = Arc::clone(&m);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        mm.leader.store(2, Ordering::SeqCst);
    });
    let killed = Instant::now();
    let mut handles = Vec::new();
    for (k, s) in sessions.into_iter().enumerate() {
        handles.push(tokio::spawn(async move {
            // The application retries what failed.
            loop {
                match s.query("SELECT node").await {
                    Ok(r) => return (k, int(&r.rows[0][0]), killed.elapsed(), s),
                    Err(e) => assert!(e.is_retryable(), "{e}"),
                }
            }
        }));
    }
    let mut back = Vec::new();
    for h in handles {
        let (k, node, took, s) = h.await.unwrap();
        assert_eq!(node, 3, "session {k} runs on the new leader");
        assert!(took < Duration::from_secs(2), "session {k}: {took:?}");
        back.push(s);
    }
    assert_eq!(c.layout().leader, m.addrs[2]);
    // A statement prepared before is prepared again on the new node.
    assert_eq!(
        int(&back[0].execute(&stmt, &[]).await.unwrap().rows[0][0]),
        3
    );
    // Node 2 served nothing: every reopen went to the leader directly.
    assert_eq!(m.served(1), 0);
}

#[tokio::test]
async fn a_retryable_answer_runs_again_outside_a_transaction_only() {
    let m = Mock::start(1, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), opts())
        .await
        .unwrap();
    let s = c.session(None).await.unwrap();
    s.query("RETRY").await.unwrap();
    assert_eq!(
        m.retries.load(Ordering::SeqCst),
        2,
        "answered 1213, then ran"
    );
    // Inside a transaction the error goes to the caller.
    m.retries.store(0, Ordering::SeqCst);
    s.query("BEGIN").await.unwrap();
    let e = s.query("RETRY").await.unwrap_err();
    assert_eq!(e.code(), Some(1213));
    assert_eq!(m.retries.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_transaction_lost_with_its_node_must_start_again() {
    let m = Mock::start(2, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0], &m.addrs[1]]), opts())
        .await
        .unwrap();
    let s = c.session(None).await.unwrap();
    s.query("BEGIN").await.unwrap();
    s.query("UPDATE a").await.unwrap();
    assert!(s.in_transaction());
    m.leader.store(1, Ordering::SeqCst);
    m.kill(0);
    tokio::time::sleep(Duration::from_millis(50)).await;
    // The transaction's statements fail until it starts again.
    let e = s.query("UPDATE b").await.unwrap_err();
    assert!(e.is_retryable(), "{e}");
    let e = s.query("UPDATE b").await.unwrap_err();
    assert_eq!(e.code(), Some(39_502), "{e}");
    s.query("BEGIN").await.unwrap();
    s.query("UPDATE b").await.unwrap();
    s.query("COMMIT").await.unwrap();
    assert_eq!(int(&s.query("SELECT node").await.unwrap().rows[0][0]), 2);
}

/// `transaction_lost` (what DB-API and JDBC-style wrappers read before
/// beginning a transaction by themselves) says so as soon as the socket is
/// gone, and a ROLLBACK clears it.
#[tokio::test]
async fn transaction_lost_reports_a_loss_until_rollback() {
    let m = Mock::start(2, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0], &m.addrs[1]]), opts())
        .await
        .unwrap();
    let s = c.session(None).await.unwrap();
    s.query("BEGIN").await.unwrap();
    s.query("UPDATE a").await.unwrap();
    assert!(!s.transaction_lost());
    m.leader.store(1, Ordering::SeqCst);
    m.kill(0);
    let t0 = Instant::now();
    while !s.transaction_lost() {
        assert!(t0.elapsed() < Duration::from_secs(5), "no loss seen");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!s.in_transaction());
    let e = s.query("COMMIT").await.unwrap_err();
    assert_eq!(e.code(), Some(39_502), "{e}");
    assert!(s.transaction_lost());
    s.query("ROLLBACK").await.unwrap();
    assert!(!s.transaction_lost());
    assert_eq!(int(&s.query("SELECT node").await.unwrap().rows[0][0]), 2);
    // Outside a transaction a lost socket is no lost transaction.
    m.leader.store(0, Ordering::SeqCst);
    m.kill(1);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!s.transaction_lost());
}

#[tokio::test]
async fn reader_sessions_read_from_a_copy() {
    let m = Mock::start(3, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), opts())
        .await
        .unwrap();
    let mut nodes = Vec::new();
    for _ in 0..4 {
        let r = c.reader(None, ReadFrom::Follower).await.unwrap();
        nodes.push(int(&r.query("SELECT node").await.unwrap().rows[0][0]));
    }
    assert!(nodes.iter().all(|n| *n != 1), "never the leader: {nodes:?}");
    assert!(
        nodes.contains(&2) && nodes.contains(&3),
        "spread: {nodes:?}"
    );
    assert_eq!(m.readers[0].load(Ordering::SeqCst), 0);
    // Reader sockets are their own.
    let socks = c.sockets();
    assert_eq!(
        socks.iter().filter(|s| s.read_from.is_some()).count(),
        2,
        "{socks:?}"
    );
}

#[tokio::test]
async fn a_server_without_layouts_keeps_the_driver_where_it_logged_in() {
    let m = Mock::start(1, 0, false).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), opts())
        .await
        .unwrap();
    let l = c.layout();
    assert_eq!(l.leader, m.addrs[0]);
    assert!(!l.placed);
    let s = c.session(None).await.unwrap();
    assert_eq!(int(&s.query("SELECT node").await.unwrap().rows[0][0]), 1);
}

#[tokio::test]
async fn sessions_spread_over_sockets_as_they_open() {
    let m = Mock::start(1, 0, true).await;
    let o = ClusterOptions {
        max_sockets_per_node: 3,
        sessions_per_socket: 2,
        ..opts()
    };
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), o).await.unwrap();
    let mut s = Vec::new();
    for _ in 0..7 {
        s.push(c.session(None).await.unwrap());
    }
    let socks = c.sockets();
    assert_eq!(socks.len(), 3, "{socks:?}");
    let mut n: Vec<usize> = socks.iter().map(|s| s.sessions).collect();
    n.sort_unstable();
    // Two each as they opened; past the cap, the seventh joins one of them.
    assert_eq!(n, [2, 2, 3]);
}
