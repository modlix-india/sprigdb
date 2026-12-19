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
//! As the gateway, a node refuses to open a channel already open on the
//! connection and answers `Ping`. Switches make a node slow to open, freeze
//! (sockets kept, nothing answered: SIGSTOP), refuse opens, or redirect in a
//! cycle (review18 part B).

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
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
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
    /// Frozen nodes: their sockets stay open and nothing is answered.
    frozen: Vec<AtomicBool>,
    /// `OpenChannel` answered after this many milliseconds.
    open_delay_ms: AtomicU64,
    /// `OpenChannel` refused: 1 retryable naming no leader (39788), 2 with
    /// 39502 naming the node itself.
    refuse_opens: AtomicUsize,
    /// Redirect logins go back and forth: nodes 1 and 2 name each other.
    cycle: AtomicBool,
    /// Per node: `OpenChannel` and `CloseChannel` requests seen, `Ping`s.
    opens: Vec<AtomicU64>,
    closes: Vec<AtomicU64>,
    pings: Vec<AtomicU64>,
    /// Reader sockets (logins naming `sprig_read_from`) answer nothing
    /// while set (review19 M3).
    readers_frozen: AtomicBool,
    /// Logins are answered (`AuthOk`) this many milliseconds late: a node
    /// busy at login (review19 L7).
    login_delay_ms: AtomicU64,
    /// `HELD` is answered once this is set (review19 L6).
    release: AtomicBool,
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
            frozen: (0..nodes).map(|_| AtomicBool::new(false)).collect(),
            open_delay_ms: AtomicU64::new(0),
            refuse_opens: AtomicUsize::new(0),
            cycle: AtomicBool::new(false),
            opens: (0..nodes).map(|_| AtomicU64::new(0)).collect(),
            closes: (0..nodes).map(|_| AtomicU64::new(0)).collect(),
            pings: (0..nodes).map(|_| AtomicU64::new(0)).collect(),
            readers_frozen: AtomicBool::new(false),
            login_delay_ms: AtomicU64::new(0),
            release: AtomicBool::new(false),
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

    /// Node `i` freezes: it keeps its sockets and accepts new ones, and
    /// answers nothing (a SIGSTOP, or a cut that sends no RST).
    fn freeze(&self, i: usize) {
        self.frozen[i].store(true, Ordering::SeqCst);
    }

    fn is_frozen(&self, i: usize) -> bool {
        self.frozen[i].load(Ordering::SeqCst)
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

/// A mock connection's reading side.
struct Conn {
    r: OwnedReadHalf,
    buf: BytesMut,
    codec: FrameCodec,
}

impl Conn {
    async fn frame(&mut self) -> Option<Frame> {
        loop {
            if let Some(f) = self.codec.decode(&mut self.buf).ok()? {
                return Some(f);
            }
            if self.r.read_buf(&mut self.buf).await.ok()? == 0 {
                return None;
            }
        }
    }
}

/// A mock connection's writing side, shared with answers sent later.
#[derive(Clone)]
struct W {
    w: Arc<tokio::sync::Mutex<OwnedWriteHalf>>,
    codec: FrameCodec,
}

impl W {
    async fn send(&self, f: Frame) -> bool {
        let mut b = BytesMut::new();
        self.codec.encode(&f, &mut b).unwrap();
        self.w.lock().await.write_all(&b).await.is_ok()
    }

    async fn error(&self, ch: u16, request: u32, code: u32, retryable: bool, leader: &str) {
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

    async fn done(&self, ch: u16, request: u32, d: &Done) {
        self.send(Frame::message(Kind::Done, ch, request, d).last())
            .await;
    }

    async fn int_row(&self, ch: u16, request: u32, v: i64, in_txn: bool) {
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
    let (r, w) = s.into_split();
    let mut c = Conn {
        r,
        buf: BytesMut::new(),
        codec: FrameCodec::default(),
    };
    let out = W {
        w: Arc::new(tokio::sync::Mutex::new(w)),
        codec: FrameCodec::default(),
    };
    let mut preface = [0u8; 8];
    if c.r.read_exact(&mut preface).await.is_err() {
        return;
    }
    let Some(f) = c.frame().await else { return };
    if m.is_frozen(i) {
        // Accepted by the kernel, never answered.
        std::future::pending::<()>().await;
    }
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
    out.send(Frame::message(Kind::Welcome, 0, 1, &w)).await;
    let Some(f) = c.frame().await else { return };
    let _start: AuthStart = f.decode().unwrap();
    let attr = |k: &str| hello.attributes.get(k).cloned().unwrap_or_default();
    let reader = !attr("sprig_read_from").is_empty();
    let leader = m.leader.load(Ordering::SeqCst);
    if attr("sprig_redirect") == "1" && !reader && m.cycle.load(Ordering::SeqCst) {
        let next = usize::from(i == 0);
        out.error(0, f.request, 39_502, true, &m.addrs[next]).await;
        return;
    }
    if attr("sprig_redirect") == "1" && !reader && leader != i {
        if leader == NONE {
            // An election: no one to name yet.
            out.error(0, f.request, 39_788, true, "").await;
        } else {
            m.redirected[i].fetch_add(1, Ordering::SeqCst);
            out.error(0, f.request, 39_502, true, &m.addrs[leader])
                .await;
        }
        return;
    }
    if reader {
        m.readers[i].fetch_add(1, Ordering::SeqCst);
    } else {
        m.served[i].fetch_add(1, Ordering::SeqCst);
    }
    let delay = m.login_delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let ok = AuthOk {
        tenant: "acme".into(),
        user: "app".into(),
        host: "127.0.0.1".into(),
        ..AuthOk::default()
    };
    out.send(Frame::message(Kind::AuthOk, 0, f.request, &ok))
        .await;
    let mut txn: HashMap<u16, bool> = HashMap::new();
    let mut open: std::collections::HashSet<u32> = std::collections::HashSet::new();
    let node = i64::try_from(i + 1).unwrap();
    while let Some(f) = c.frame().await {
        if m.is_frozen(i) || (reader && m.readers_frozen.load(Ordering::SeqCst)) {
            std::future::pending::<()>().await;
        }
        match (f.kind, f.channel) {
            (Kind::Ping, ch) => {
                m.pings[i].fetch_add(1, Ordering::SeqCst);
                out.send(Frame::new(Kind::Pong, ch, f.request, f.body).last())
                    .await;
            }
            (Kind::Request, 0) => {
                let r: Request = f.decode().unwrap();
                match r.body {
                    Some(request::Body::OpenChannel(o)) => {
                        m.opens[i].fetch_add(1, Ordering::SeqCst);
                        let delay = m.open_delay_ms.load(Ordering::SeqCst);
                        if delay > 0 {
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                        }
                        match m.refuse_opens.load(Ordering::SeqCst) {
                            1 => out.error(0, f.request, 39_788, true, "").await,
                            2 => out.error(0, f.request, 39_502, true, &m.addrs[i]).await,
                            // As the gateway: one session per channel number.
                            _ if !open.insert(o.channel) => {
                                out.error(0, f.request, 39_150, false, "").await;
                            }
                            _ => out.done(0, f.request, &Done::default()).await,
                        }
                    }
                    Some(request::Body::CloseChannel(cl)) => {
                        m.closes[i].fetch_add(1, Ordering::SeqCst);
                        open.remove(&cl.channel);
                        out.done(0, f.request, &Done::default()).await;
                    }
                    Some(request::Body::Layout(_)) if m.layouts => {
                        let l = m.layout(i);
                        out.send(Frame::message(Kind::LAYOUT, 0, f.request, &l).last())
                            .await;
                    }
                    _ => out.error(0, f.request, 39_150, false, "").await,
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
                        out.int_row(ch, f.request, node, in_txn).await;
                    }
                    // A statement that runs 4 s: the node still reads (and
                    // answers pings) meanwhile.
                    Some(sql_request::Op::Query(q)) if q == "SLEEP4" => {
                        let out = out.clone();
                        let id = f.request;
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_secs(4)).await;
                            out.int_row(ch, id, node, in_txn).await;
                        });
                    }
                    // Answered once `release` is set.
                    Some(sql_request::Op::Query(q)) if q == "HELD" => {
                        let (out, mm) = (out.clone(), Arc::clone(&m));
                        let id = f.request;
                        tokio::spawn(async move {
                            while !mm.release.load(Ordering::SeqCst) {
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                            out.int_row(ch, id, node, in_txn).await;
                        });
                    }
                    Some(sql_request::Op::Query(q)) if q == "BEGIN" => {
                        txn.insert(ch, true);
                        let d = Done {
                            in_transaction: true,
                            ..Done::default()
                        };
                        out.done(ch, f.request, &d).await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "COMMIT" || q == "ROLLBACK" => {
                        txn.insert(ch, false);
                        out.done(ch, f.request, &Done::default()).await;
                    }
                    Some(sql_request::Op::Query(q)) if q == "RETRY" => {
                        if m.retries.fetch_add(1, Ordering::SeqCst) == 0 {
                            out.error(ch, f.request, 1213, true, "").await;
                        } else {
                            let d = Done {
                                in_transaction: in_txn,
                                ..Done::default()
                            };
                            out.done(ch, f.request, &d).await;
                        }
                    }
                    Some(sql_request::Op::Query(q)) if q.starts_with("UPDATE") => {
                        let d = Done {
                            affected_rows: 1,
                            in_transaction: in_txn,
                            ..Done::default()
                        };
                        out.done(ch, f.request, &d).await;
                    }
                    Some(sql_request::Op::Prepare(_)) => {
                        let h = ResultHeader::default();
                        out.send(Frame::message(Kind::ResultHeader, ch, f.request, &h))
                            .await;
                        let d = Done {
                            statement_id: 100 + u32::try_from(i).unwrap(),
                            ..Done::default()
                        };
                        out.done(ch, f.request, &d).await;
                    }
                    // A statement prepared here answers this node's number;
                    // one prepared elsewhere is unknown (1243).
                    Some(sql_request::Op::Execute(id)) => {
                        if id == 100 + u32::try_from(i).unwrap() {
                            out.int_row(ch, f.request, node, in_txn).await;
                        } else {
                            out.error(ch, f.request, 1243, false, "").await;
                        }
                    }
                    _ => out.error(ch, f.request, 1064, false, "").await,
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
    // Outside a transaction a lost socket is no lost transaction: once the
    // driver has seen the socket closed (the session dropped), the guard is
    // still clear (review18 smarttp 2: a fixed sleep could pass unseen).
    m.leader.store(0, Ordering::SeqCst);
    m.kill(1);
    let t0 = Instant::now();
    loop {
        let lost = s.transaction_lost();
        if s.node().is_none() {
            assert!(!lost, "a lost socket outside a transaction");
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "the closed socket wasn't seen"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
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

/// review18 #1: a session open whose caller stopped waiting (the future
/// dropped) while the node opened the channel closes that channel behind
/// it, so its number can be opened again on the socket.
#[tokio::test]
async fn a_cancelled_open_closes_its_channel_and_frees_its_number() {
    let m = Mock::start(1, 0, true).await;
    let conn = sprig_driver::Connection::connect(&cfg(&[&m.addrs[0]]))
        .await
        .unwrap();
    m.open_delay_ms.store(200, Ordering::SeqCst);
    let r = tokio::time::timeout(Duration::from_millis(50), conn.session(None)).await;
    assert!(r.is_err(), "the open was meant to be cut short");
    m.open_delay_ms.store(0, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(300)).await;
    // The socket has 4 channels: all 4 open again.
    let mut s = Vec::new();
    for k in 0..4 {
        match conn.session(None).await {
            Ok(x) => s.push(x),
            Err(e) => panic!("open {k} after the cancelled open: {e}"),
        }
    }
    assert_eq!(m.closes[0].load(Ordering::SeqCst), 1, "one CloseChannel");
}

/// review18 #3: a frozen leader (sockets open, nothing answered) is left
/// within the liveness timeout; the sessions serve again on the new leader.
#[tokio::test]
async fn sessions_leave_a_frozen_leader_within_the_liveness_timeout() {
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
    m.leader.store(NONE, Ordering::SeqCst);
    m.freeze(0);
    let mm = Arc::clone(&m);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        mm.leader.store(2, Ordering::SeqCst);
    });
    let frozen = Instant::now();
    let mut handles = Vec::new();
    for (k, s) in sessions.into_iter().enumerate() {
        handles.push(tokio::spawn(async move {
            loop {
                match s.query("SELECT node").await {
                    Ok(r) => return (k, int(&r.rows[0][0]), frozen.elapsed()),
                    Err(e) => {
                        println!("session {k} at {:?}: {e}", frozen.elapsed());
                        assert!(e.is_retryable(), "{e}");
                    }
                }
            }
        }));
    }
    let all = tokio::time::timeout(Duration::from_secs(8), async {
        let mut v = Vec::new();
        for h in handles {
            v.push(h.await.unwrap());
        }
        v
    })
    .await
    .expect("sessions still waiting on the frozen leader 8 s after the freeze");
    for (k, node, took) in all {
        assert_eq!(node, 3, "session {k} runs on the new leader");
        assert!(took < Duration::from_millis(3500), "session {k}: {took:?}");
    }
}

/// review18 #3: the liveness check doesn't cut a long statement: the node
/// answers its pings meanwhile.
#[tokio::test]
async fn a_long_statement_is_not_cut_by_the_liveness_check() {
    let m = Mock::start(1, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), opts())
        .await
        .unwrap();
    let s = c.session(None).await.unwrap();
    let r = s.query("SLEEP4").await.unwrap();
    assert_eq!(int(&r.rows[0][0]), 1);
    assert!(
        m.pings[0].load(Ordering::SeqCst) >= 1,
        "no ping while it ran"
    );
}

/// review18 #4: `ROLLBACK TO SAVEPOINT` after a loss doesn't lift the
/// lost-transaction guard; only a new transaction or ROLLBACK does.
#[tokio::test]
async fn rollback_to_a_savepoint_keeps_the_lost_transaction_guard() {
    let m = Mock::start(2, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0], &m.addrs[1]]), opts())
        .await
        .unwrap();
    let s = c.session(None).await.unwrap();
    s.query("BEGIN").await.unwrap();
    s.query("UPDATE a").await.unwrap();
    m.leader.store(1, Ordering::SeqCst);
    m.kill(0);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let e = s.query("UPDATE b").await.unwrap_err();
    assert!(e.is_retryable(), "{e}");
    let e = s.query("ROLLBACK TO SAVEPOINT a").await.unwrap_err();
    assert_eq!(e.code(), Some(39_502), "ROLLBACK TO after the loss: {e}");
    let e = s.query("UPDATE b").await.unwrap_err();
    assert_eq!(e.code(), Some(39_502), "UPDATE after ROLLBACK TO: {e}");
    assert!(s.transaction_lost());
    s.query("ROLLBACK").await.unwrap();
    s.query("UPDATE b").await.unwrap();
}

/// review18 #5: a leader that refuses session opens without naming another
/// leader costs a few logins a second, not one per try, and the sockets stay
/// within `max_sockets_per_node`; also when it names itself.
#[tokio::test]
async fn refused_opens_back_off_and_keep_to_the_socket_cap() {
    for (how, what) in [(1, "no leader named"), (2, "the node names itself")] {
        let m = Mock::start(1, 0, true).await;
        let o = ClusterOptions {
            failover_timeout: Duration::from_secs(1),
            ..opts()
        };
        let c = Cluster::connect(&cfg(&[&m.addrs[0]]), o).await.unwrap();
        let (logins, opens) = (m.served(0), m.opens[0].load(Ordering::SeqCst));
        m.refuse_opens.store(how, Ordering::SeqCst);
        let t0 = Instant::now();
        assert!(c.session(None).await.is_err(), "{what}");
        let took = t0.elapsed();
        let logins = m.served(0) - logins;
        let opens = m.opens[0].load(Ordering::SeqCst) - opens;
        let socks = c.sockets().len();
        println!("{what}: {logins} logins, {opens} opens, {socks} sockets in {took:?}");
        assert!(logins <= 15, "{what}: {logins} logins in {took:?}");
        assert!(opens <= 15, "{what}: {opens} opens in {took:?}");
        assert!(socks <= 4, "{what}: {socks} sockets (cap 4)");
    }
}

/// review18 smartdrv 4: nodes naming each other in a cycle (stale views in
/// an election) are waited out like a node not serving yet, not a final
/// error.
#[tokio::test]
async fn a_redirect_cycle_is_waited_out() {
    let m = Mock::start(3, 2, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), opts())
        .await
        .unwrap();
    let s = c.session(None).await.unwrap();
    assert_eq!(int(&s.query("SELECT node").await.unwrap().rows[0][0]), 3);
    // The leader dies; nodes 1 and 2 name each other for 500 ms.
    m.cycle.store(true, Ordering::SeqCst);
    m.leader.store(1, Ordering::SeqCst);
    m.kill(2);
    let mm = Arc::clone(&m);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        mm.cycle.store(false, Ordering::SeqCst);
    });
    let t0 = Instant::now();
    loop {
        match s.query("SELECT node").await {
            Ok(r) => {
                assert_eq!(int(&r.rows[0][0]), 2);
                break;
            }
            Err(e) => assert!(e.is_retryable(), "during the cycle: {e}"),
        }
        assert!(t0.elapsed() < Duration::from_secs(4), "not back");
    }
}

/// review18 smartdrv 5: a dial to one node that doesn't answer holds up
/// only that node's sessions: a reader socket to a frozen copy doesn't
/// delay a new socket to the leader.
#[tokio::test]
async fn a_slow_dial_holds_up_only_its_node() {
    let m = Mock::start(2, 0, true).await;
    let o = ClusterOptions {
        sessions_per_socket: 1,
        ..opts()
    };
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), o).await.unwrap();
    let _first = c.session(None).await.unwrap();
    m.freeze(1);
    let cc = c.clone();
    let reader = tokio::spawn(async move { cc.reader(None, ReadFrom::Follower).await.is_ok() });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let t0 = Instant::now();
    let s = c.session(None).await.unwrap();
    let took = t0.elapsed();
    assert_eq!(int(&s.query("SELECT node").await.unwrap().rows[0][0]), 1);
    assert!(
        took < Duration::from_secs(1),
        "a leader socket waited {took:?} behind the copy's dial"
    );
    reader.abort();
}

/// review18 smartdrv 6: seeds that each redirect to a leader address that
/// can't be reached cost one connect timeout before the relay, not one per
/// seed.
#[tokio::test]
async fn redirects_to_a_silent_node_cost_one_timeout() {
    // Node 3 leads but answers nothing (an address only the cluster routes).
    let m = Mock::start(4, 3, true).await;
    m.freeze(3);
    let t0 = Instant::now();
    let c = Cluster::connect(&cfg(&[&m.addrs[0], &m.addrs[1], &m.addrs[2]]), opts())
        .await
        .unwrap();
    let took = t0.elapsed();
    // cfg's connect timeout is 2 s: one of them, not three (the mock's
    // relay pass lands on seed 1, whose layout names it).
    assert!(!c.layout().leader.is_empty());
    assert!(took < Duration::from_secs(4), "first connect took {took:?}");
}

/// review18 #3: when one socket to a frozen node closes silent, the node's
/// other sockets close too: sessions on a socket that was idle at the freeze
/// don't wait for their own liveness timeout (live D2 frozen, Go round 2:
/// 4.3 s).
#[tokio::test]
async fn a_silent_node_s_idle_sockets_close_with_it() {
    let m = Mock::start(3, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[1]]), opts())
        .await
        .unwrap();
    let mut busy = Vec::new();
    let mut idle = Vec::new();
    for k in 0..8 {
        let s = c.session(None).await.unwrap();
        assert_eq!(int(&s.query("SELECT node").await.unwrap().rows[0][0]), 1);
        // max_channels 4: sessions 0-3 on one socket, 4-7 on another.
        if k < 4 { busy.push(s) } else { idle.push(s) }
    }
    m.leader.store(2, Ordering::SeqCst);
    m.freeze(0);
    let frozen = Instant::now();
    // The busy socket's sessions find the node silent and reopen; the idle
    // socket's sessions start only then.
    let seen = Arc::new(Mutex::new(None::<Duration>));
    let run = |k: usize,
               s: sprig_driver::ClusterSession,
               wait: bool,
               seen: Arc<Mutex<Option<Duration>>>| {
        tokio::spawn(async move {
            while wait && seen.lock().unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            loop {
                match s.query("SELECT node").await {
                    Ok(r) => return (k, int(&r.rows[0][0]), frozen.elapsed()),
                    Err(e) => {
                        assert!(e.is_retryable(), "{e}");
                        seen.lock().unwrap().get_or_insert(frozen.elapsed());
                    }
                }
            }
        })
    };
    let mut handles = Vec::new();
    for (k, s) in busy.into_iter().enumerate() {
        handles.push(run(k, s, false, Arc::clone(&seen)));
    }
    for (k, s) in idle.into_iter().enumerate() {
        handles.push(run(k + 4, s, true, Arc::clone(&seen)));
    }
    for h in handles {
        let (k, node, took) = tokio::time::timeout(Duration::from_secs(8), h)
            .await
            .expect("a session still waiting 8 s after the freeze")
            .unwrap();
        let detected = seen.lock().unwrap().unwrap();
        assert_eq!(node, 3);
        assert!(
            took < detected + Duration::from_millis(1000),
            "session {k} back after {took:?}; the node was found silent after {detected:?}"
        );
    }
}

/// Opens a leader session in a transaction (BEGIN; UPDATE a) on `c`.
async fn in_transaction(c: &Cluster) -> sprig_driver::ClusterSession {
    let s = c.session(None).await.unwrap();
    s.query("BEGIN").await.unwrap();
    s.query("UPDATE a").await.unwrap();
    s
}

/// A reader session on node 1 (the only node: no copy, so the leader)
/// whose socket the liveness check closes silent: it answers nothing.
async fn silent_reader(m: &Mock, c: &Cluster) {
    let r = c.reader(None, ReadFrom::Follower).await.unwrap();
    assert_eq!(int(&r.query("SELECT node").await.unwrap().rows[0][0]), 1);
    m.readers_frozen.store(true, Ordering::SeqCst);
    let t0 = Instant::now();
    let e = r.query("SELECT node").await.unwrap_err();
    println!("reader socket closed after {:?}: {e}", t0.elapsed());
    assert!(e.is_retryable(), "{e}");
    m.readers_frozen.store(false, Ordering::SeqCst);
}

/// review19 M3: a reader socket that went silent long ago (its session
/// never reopened there) doesn't make its node silent at the next reader
/// open: the node's leader socket and its transaction are left alone.
#[tokio::test]
async fn a_silence_long_past_doesnt_make_its_node_silent_now() {
    let m = Mock::start(1, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), opts())
        .await
        .unwrap();
    let s = in_transaction(&c).await;
    silent_reader(&m, &c).await;
    // Past the 5 s a silent node is skipped.
    tokio::time::sleep(Duration::from_millis(5500)).await;
    let t0 = Instant::now();
    let r = c.reader(None, ReadFrom::Follower).await.unwrap();
    assert_eq!(int(&r.query("SELECT node").await.unwrap().rows[0][0]), 1);
    let took = t0.elapsed();
    s.query("UPDATE b").await.expect(
        "the leader's transaction after a reader open on its node, 5.5 s after an old silence",
    );
    s.query("COMMIT").await.unwrap();
    assert!(
        took < Duration::from_secs(1),
        "the reader opened in {took:?}"
    );
}

/// review19 M3: a silence from before a login to the node (here a
/// refresh's) isn't stamped after it: the login shows the node answers.
#[tokio::test]
async fn a_silence_before_a_login_doesnt_make_its_node_silent_after_it() {
    let m = Mock::start(1, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), opts())
        .await
        .unwrap();
    let s = in_transaction(&c).await;
    silent_reader(&m, &c).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    c.refresh_layout().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let t0 = Instant::now();
    let r = c.reader(None, ReadFrom::Follower).await.unwrap();
    assert_eq!(int(&r.query("SELECT node").await.unwrap().rows[0][0]), 1);
    let took = t0.elapsed();
    s.query("UPDATE b")
        .await
        .expect("the leader's transaction after a reader open on its node, after a login there");
    s.query("COMMIT").await.unwrap();
    assert!(
        took < Duration::from_secs(1),
        "the reader opened in {took:?}"
    );
}

/// review19 L7: a login that times out on a busy node makes it silent for
/// new dials only: its working socket (an open transaction here) is kept,
/// and a new session opens on it.
#[tokio::test]
async fn a_slow_login_doesnt_abandon_the_node_s_working_sockets() {
    let m = Mock::start(1, 0, true).await;
    let o = ClusterOptions {
        failover_timeout: Duration::from_secs(1),
        ..opts()
    };
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), o).await.unwrap();
    let s = in_transaction(&c).await;
    // Logins now take 3 s; cfg's connect timeout is 2 s.
    m.login_delay_ms.store(3000, Ordering::SeqCst);
    let t0 = Instant::now();
    assert!(
        c.reader(None, ReadFrom::Follower).await.is_err(),
        "a reader login past the connect timeout"
    );
    println!("the reader's dial gave up after {:?}", t0.elapsed());
    let t0 = Instant::now();
    let s2 = c
        .session(None)
        .await
        .expect("a new session on the busy node's open socket");
    assert_eq!(int(&s2.query("SELECT node").await.unwrap().rows[0][0]), 1);
    let took = t0.elapsed();
    s.query("UPDATE b")
        .await
        .expect("the open transaction after a login timed out on its node");
    s.query("COMMIT").await.unwrap();
    assert!(
        took < Duration::from_millis(500),
        "the session opened in {took:?}"
    );
}

/// review19 L6: a client that stalls with a request waiting (here the whole
/// runtime, as a GC pause, CPU throttling or a paused VM would) isn't taken
/// for a silent server: the check that wakes late doesn't close the socket,
/// and the next check, after the reader has read the answer, finds it
/// alive. A frozen server is still closed, one tick later.
#[tokio::test]
async fn a_client_stall_isnt_taken_for_a_silent_server() {
    let m = Mock::start(1, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), opts())
        .await
        .unwrap();
    let s = Arc::new(c.session(None).await.unwrap());
    assert_eq!(int(&s.query("SELECT node").await.unwrap().rows[0][0]), 1);
    let logins = m.served(0);
    // A live server: its answer reaches the reader 50 ms after the stall.
    let ss = Arc::clone(&s);
    let q = tokio::spawn(async move { ss.query("HELD").await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Every task of this (current-thread) runtime stalls 2.5 s; the
    // liveness timeout is 2 s.
    std::thread::sleep(Duration::from_millis(2500));
    let mm = Arc::clone(&m);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        mm.release.store(true, Ordering::SeqCst);
    });
    let r = q.await.unwrap();
    assert!(
        r.is_ok(),
        "a request answered 50 ms after a 2.5 s client stall: {:?}",
        r.err()
    );
    assert_eq!(
        m.served(0),
        logins,
        "the socket was closed and logged in again"
    );
    // A frozen server, the same stall: closed within the stall's end plus
    // two ticks (0.25 s each) and 0.2 s.
    m.freeze(0);
    let ss = Arc::clone(&s);
    let q = tokio::spawn(async move { ss.query("SELECT node").await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    std::thread::sleep(Duration::from_millis(2500));
    let resumed = Instant::now();
    let r = tokio::time::timeout(Duration::from_secs(3), q)
        .await
        .expect("a frozen server not closed 3 s after the stall")
        .unwrap();
    let took = resumed.elapsed();
    let e = r.expect_err("a frozen server answered");
    println!("frozen server closed {took:?} after the stall: {e}");
    assert!(e.is_retryable(), "{e}");
    assert!(
        took < Duration::from_millis(700),
        "a frozen server closed {took:?} after the stall"
    );
}

/// SE2655 (review21 L7): a client late on every liveness check (a starved
/// runtime: here every task of this current-thread runtime, the mock
/// included, waits 0.9 s at each turn of a busy task; a check is late past
/// 0.25 s + 0.5 s) still closes a frozen server's socket: a late check
/// passes over a close once per silence, and the next one closes. Before,
/// every check was late and none closed. A live server under the same
/// starvation is kept.
#[tokio::test]
async fn a_client_late_on_every_check_still_closes_a_frozen_server() {
    let m = Mock::start(1, 0, true).await;
    let c = Cluster::connect(&cfg(&[&m.addrs[0]]), opts())
        .await
        .unwrap();
    let s = Arc::new(c.session(None).await.unwrap());
    assert_eq!(int(&s.query("SELECT node").await.unwrap().rows[0][0]), 1);
    let logins = m.served(0);
    let starve = |stop: Arc<AtomicBool>| {
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(900));
                tokio::task::yield_now().await;
            }
        })
    };
    // A live server, a statement answered 4 s later: kept.
    let stop = Arc::new(AtomicBool::new(false));
    let busy = starve(Arc::clone(&stop));
    let ss = Arc::clone(&s);
    let q = tokio::spawn(async move { ss.query("HELD").await });
    tokio::time::sleep(Duration::from_secs(4)).await;
    m.release.store(true, Ordering::SeqCst);
    let r = q.await.unwrap();
    stop.store(true, Ordering::SeqCst);
    busy.await.unwrap();
    assert!(
        r.is_ok(),
        "a live server's statement under a starved client: {:?}",
        r.err()
    );
    assert_eq!(
        m.served(0),
        logins,
        "the live server's socket was closed and logged in again"
    );
    // A frozen server: closed within the 2 s timeout and two late checks.
    m.freeze(0);
    let stop = Arc::new(AtomicBool::new(false));
    let busy = starve(Arc::clone(&stop));
    let t0 = Instant::now();
    let ss = Arc::clone(&s);
    let q = tokio::spawn(async move { ss.query("SELECT node").await });
    let r = tokio::time::timeout(Duration::from_secs(10), q).await;
    let took = t0.elapsed();
    stop.store(true, Ordering::SeqCst);
    busy.await.unwrap();
    let e = r
        .expect("a frozen server not closed 10 s on under a starved client")
        .unwrap()
        .expect_err("a frozen server answered");
    println!(
        "frozen server closed {took:?} after the request, the client late on every check: {e}"
    );
    assert!(e.is_retryable(), "{e}");
    assert!(
        took < Duration::from_secs(6),
        "a frozen server closed {took:?} on under a starved client"
    );
}
