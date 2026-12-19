//! The smart driver (SE2495): seed addresses, the tenant's layout, a few
//! sockets per node, sessions as channels on them, and failover inside the
//! driver.
//!
//! ```text
//! Cluster::connect(seeds)      log in through any seed that answers; read the
//!                              layout (which node leads the tenant's unit,
//!                              where its copies are)
//! cluster.session(db)          a channel on a socket to the leader: the
//!                              socket with the fewest channels, or a new one
//!                              when every socket is full or busy (at most
//!                              `max_sockets_per_node`)
//! cluster.reader(db, from)     a channel on a socket to a copy (follower reads)
//! session.query(..)            runs there; when its socket or channel ends,
//!                              the next call reopens it on the leader the
//!                              layout names then
//! ```
//!
//! - **No hop between nodes.** Every login asks the server to say where the
//!   tenant is served (`sprig_redirect`) instead of handing the connection
//!   over and relaying it: the driver then connects there itself. When the
//!   named node can't be reached from the client (an address only the
//!   cluster can route), the driver logs in through the seed without the
//!   redirect and the server relays, as for any client.
//! - **Sockets.** Each socket's frames are read by one task on the server, so
//!   one socket serves up to about 130,000-140,000 requests a second
//!   (SE2485; 64 tasks of point reads on one socket measured 0.78x of 64
//!   sockets). Sessions are long-lived, so they are spread when they open: a
//!   new socket opens when every socket to the node holds
//!   `sessions_per_socket` sessions, when its channels are full
//!   (`max_channels`), or when its request rate passes
//!   `socket_requests_per_s`, up to `max_sockets_per_node`; past the cap a
//!   session goes to the socket with the fewest.
//! - **Failover.** A socket that closes (its node stopped, the tenant moved)
//!   fails the requests waiting on it; each session reopens on its next call,
//!   on the node the refreshed layout names, with its database and its
//!   read-your-writes token. A request the server answered `retryable`
//!   outside a transaction is retried there. A request whose socket broke
//!   while it waited may or may not have run, so its error goes to the
//!   caller (`is_retryable` says the caller may run it again). A session that
//!   was inside a transaction loses it, as a MySQL connection does: its next
//!   statement must be `BEGIN`, `START TRANSACTION` or `ROLLBACK`, else it
//!   fails, so no statement meant for the lost transaction runs on its own.
//! - **Silent nodes.** A socket that answers nothing, not even a `Ping`,
//!   for `Config::liveness_timeout` while a request waits is closed (a frozen
//!   node, or a cut that sends no RST); its node, and a node whose connect
//!   timed out, is *silent* for 5 s: a refresh skips it while another node
//!   is left, and it isn't dialed again meanwhile (a redirect to it, a
//!   session's reopen), so a frozen leader costs one liveness timeout, not a
//!   connect timeout per try. When one socket to a node closes silent, the
//!   node's other sockets close too, so its sessions fail over together; the
//!   5 s count from that close, and a later login to the node ends them. A
//!   connect that timed out (a node busy at login) leaves the node's open
//!   sockets in use: they have their own liveness check.
//! - **Backoff and the cap.** A session open the server refused without
//!   naming a new leader waits 20 ms, doubling to 200 ms, before the next
//!   try; no path opens more than `max_sockets_per_node` sockets to a node
//!   per kind.
//! - **Session state.** A reopened session starts in the session's database
//!   with the session's limits and token; variables set with `SET` and
//!   temporary tables are not carried over. Prepared statements are prepared
//!   again on first use.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_proto_native::messages::Layout;
use sprig_proto_native::rows::Value;

use crate::config::Config;
use crate::connection::Connection;
use crate::error::{Error, Result, ServerError};
use crate::session::{Column, Limits, ResultSet, Session, Statement};

/// Where a reader session reads from (`sprig_read_from`, as on 3306).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReadFrom {
    /// A copy, as fresh as the leader (a read barrier per read view).
    Follower,
    /// A copy at most this far behind the leader (the server's default,
    /// `reads.nearest_max_lag_ms`, when `None`).
    Nearest(Option<Duration>),
}

impl ReadFrom {
    fn attributes(self) -> Vec<(String, String)> {
        match self {
            Self::Follower => vec![("sprig_read_from".into(), "follower".into())],
            Self::Nearest(lag) => {
                let mut a = vec![("sprig_read_from".to_owned(), "nearest".to_owned())];
                if let Some(l) = lag {
                    a.push(("sprig_max_lag_ms".into(), l.as_millis().to_string()));
                }
                a
            }
        }
    }
}

/// How a [`Cluster`] uses its sockets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterOptions {
    /// Sockets to one node, at most, per kind (sessions on the leader,
    /// reader sessions).
    pub max_sockets_per_node: usize,
    /// Sessions a socket takes before the next session opens another
    /// socket to the node (while under the cap).
    pub sessions_per_socket: usize,
    /// A socket whose requests per second pass this is busy: the next
    /// session opens on another socket, while under the cap.
    pub socket_requests_per_s: u64,
    /// How long finding the tenant's leader again may take after a failure.
    pub failover_timeout: Duration,
    /// How many times a request answered `retryable` (outside a
    /// transaction) is run again.
    pub retries: u32,
}

impl Default for ClusterOptions {
    fn default() -> Self {
        Self {
            max_sockets_per_node: 4,
            sessions_per_socket: 16,
            socket_requests_per_s: 100_000,
            failover_timeout: Duration::from_secs(10),
            retries: 3,
        }
    }
}

/// The tenant's layout as the driver last read it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterLayout {
    /// The address sessions open on: the node leading the tenant's unit.
    pub leader: String,
    /// The name the server gives that node (its registry address), which
    /// the voters and learners use; may differ from `leader` when a seed
    /// names it another way.
    pub leader_name: String,
    /// The nodes holding a voting copy.
    pub voters: Vec<String>,
    /// The nodes holding a read copy.
    pub learners: Vec<String>,
    /// Whether the server placed the tenant's unit on named nodes; `false`:
    /// any node serves it, and the driver stays where it logged in.
    pub placed: bool,
    /// Whether the driver reaches the leader through a seed that relays
    /// (the layout's addresses can't be reached from here).
    pub relayed: bool,
}

/// One socket the cluster holds: its sessions and kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SocketStatus {
    /// The node's address.
    pub addr: String,
    /// Reader sessions' socket (`Some`), or the leader's sessions'.
    pub read_from: Option<ReadFrom>,
    /// Sessions open on it.
    pub sessions: usize,
}

type Key = (String, Option<ReadFrom>);

struct Sock {
    conn: Arc<Connection>,
    /// When the rate was last sampled, the request count then, and the
    /// rate it gave (requests per second).
    rate: Mutex<(Instant, u32, u64)>,
}

impl Sock {
    fn new(conn: Arc<Connection>) -> Self {
        let n = conn.requests_sent();
        Self {
            conn,
            rate: Mutex::new((Instant::now(), n, 0)),
        }
    }

    /// The socket's request rate, sampled at most every 250 ms.
    fn rate(&self) -> u64 {
        let mut r = lock(&self.rate);
        let el = r.0.elapsed();
        if el >= Duration::from_millis(250) {
            let n = self.conn.requests_sent();
            let d = u64::from(n.wrapping_sub(r.1));
            let ms = u64::try_from(el.as_millis()).unwrap_or(u64::MAX).max(1);
            *r = (Instant::now(), n, d.saturating_mul(1000) / ms);
        }
        r.2
    }
}

#[derive(Default)]
struct State {
    layout: ClusterLayout,
    socks: HashMap<Key, Vec<Arc<Sock>>>,
    /// Nodes that refused a connection recently: tried last.
    suspects: HashMap<String, Instant>,
    /// Nodes that answered nothing (a socket closed by the liveness check,
    /// or a connect that timed out): skipped while another node is left.
    silent: HashMap<String, Instant>,
    /// Nodes one of whose sockets the liveness check closed, from when it
    /// closed: no session goes there, and their other sockets close.
    cut: HashMap<String, Instant>,
}

impl State {
    fn is_silent(&self, addr: &str) -> bool {
        self.silent
            .get(addr)
            .is_some_and(|at| at.elapsed() < SILENT_FOR)
    }

    fn is_cut(&self, addr: &str) -> bool {
        self.cut
            .get(addr)
            .is_some_and(|at| at.elapsed() < SILENT_FOR)
    }

    /// Drops `addr`'s closed sockets (every kind). A socket the liveness
    /// check closed within the silent window makes the node silent and cut
    /// from when it closed, not from now (review19 M3).
    fn prune(&mut self, addr: &str) {
        let mut at: Option<Instant> = None;
        for ((a, _), v) in &mut self.socks {
            if a != addr {
                continue;
            }
            for s in v.iter() {
                if let Some(t) = s.conn.silent_since() {
                    at = at.max(Some(t));
                }
            }
            v.retain(|s| !s.conn.is_closed());
        }
        if let Some(t) = at.filter(|t| t.elapsed() < SILENT_FOR) {
            for m in [&mut self.silent, &mut self.cut] {
                let e = m.entry(addr.to_owned()).or_insert(t);
                *e = (*e).max(t);
            }
        }
    }

    /// `addr` logged in: it answers, so it is neither silent nor cut, and
    /// its closed sockets go (a silence from before the login isn't found
    /// after it).
    fn answered(&mut self, addr: &str) {
        self.silent.remove(addr);
        self.cut.remove(addr);
        for ((a, _), v) in &mut self.socks {
            if a == addr {
                v.retain(|s| !s.conn.is_closed());
            }
        }
    }

    /// Open sockets to `addr` of kind `read`.
    fn open(&self, addr: &str, read: Option<ReadFrom>) -> usize {
        self.socks
            .get(&(addr.to_owned(), read))
            .map_or(0, |v| v.iter().filter(|s| !s.conn.is_closed()).count())
    }
}

struct Inner {
    cfg: Config,
    opts: ClusterOptions,
    seeds: Vec<String>,
    rt: Option<tokio::runtime::Handle>,
    state: Mutex<State>,
    /// Bumped at every change of the layout, so concurrent failures refresh
    /// it once.
    epoch: AtomicU64,
    refreshing: tokio::sync::Mutex<()>,
    /// One lock per (node, kind) while a socket to it is made, so a slow
    /// dial holds up only that node's sessions.
    connecting: Mutex<HashMap<Key, Arc<tokio::sync::Mutex<()>>>>,
    next_reader: AtomicUsize,
}

/// A suspect node is tried last for this long.
const SUSPECT_FOR: Duration = Duration::from_secs(5);

/// A silent node is skipped for this long while another node is left: past
/// the election that follows a freeze (1-2 s), short enough that a node that
/// resumes and leads again is used again.
const SILENT_FOR: Duration = Duration::from_secs(5);

/// The first pause between tries of a refused session open, doubled up to
/// [`MAX_PAUSE`].
const FIRST_PAUSE: Duration = Duration::from_millis(20);
const MAX_PAUSE: Duration = Duration::from_millis(200);

/// Redirects followed per connect.
const MAX_REDIRECTS: usize = 3;

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The leader the server named in `e` (39502: the tenant is served there;
/// 39110: the unit moved there), if any.
fn named_leader(e: &Error) -> Option<String> {
    let (Error::Server(s) | Error::SessionEnded(s) | Error::Closed(Some(s))) = e else {
        return None;
    };
    (matches!(s.code, 39_110 | 39_502) && !s.leader.is_empty()).then(|| s.leader.clone())
}

/// Whether `e` means the session can't be used any more: its socket or
/// channel ended.
fn session_lost(e: &Error) -> bool {
    matches!(
        e,
        Error::Closed(_) | Error::SessionEnded(_) | Error::Io(_) | Error::Timeout(_)
    ) || matches!(e, Error::Server(s) if matches!(s.code, 39_110 | 39_502))
}

/// Whether connecting to a node failed for a reason another node may not
/// have: it is down, unreachable, or not serving.
fn node_unusable(e: &Error) -> bool {
    match e {
        Error::Io(_) | Error::Timeout(_) | Error::Closed(_) | Error::Tls(_) => true,
        Error::Server(s) => s.retryable,
        _ => false,
    }
}

/// The tenant's data on a few sockets per node; sessions are channels on
/// them. Cheap to clone: clones share the sockets.
#[derive(Clone)]
pub struct Cluster {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster")
            .field("layout", &self.layout())
            .finish_non_exhaustive()
    }
}

impl Cluster {
    /// Logs in through the first of `cfg`'s seed addresses that answers
    /// (`Config::addr`, separated by commas), reads the tenant's layout and
    /// keeps a socket to the node leading the tenant's unit.
    ///
    /// The sockets and their tasks run on the runtime this is called on
    /// (as a [`Pool`](crate::Pool)'s), which must keep running.
    ///
    /// # Errors
    /// The login's refusal; [`Error::Io`] or [`Error::Timeout`] when no
    /// seed answers within `failover_timeout`.
    pub async fn connect(cfg: &Config, opts: ClusterOptions) -> Result<Self> {
        let seeds = cfg.seeds();
        if seeds.is_empty() {
            return Err(Error::Config("no seed address".into()));
        }
        let c = Self {
            inner: Arc::new(Inner {
                cfg: cfg.clone(),
                opts,
                seeds,
                rt: tokio::runtime::Handle::try_current().ok(),
                state: Mutex::new(State::default()),
                epoch: AtomicU64::new(0),
                refreshing: tokio::sync::Mutex::new(()),
                connecting: Mutex::new(HashMap::new()),
                next_reader: AtomicUsize::new(0),
            }),
        };
        c.refresh(0).await?;
        Ok(c)
    }

    /// The layout as the driver knows it now.
    #[must_use]
    pub fn layout(&self) -> ClusterLayout {
        lock(&self.inner.state).layout.clone()
    }

    /// The open sockets.
    #[must_use]
    pub fn sockets(&self) -> Vec<SocketStatus> {
        let st = lock(&self.inner.state);
        let mut v: Vec<SocketStatus> = st
            .socks
            .iter()
            .flat_map(|((addr, read), socks)| {
                socks
                    .iter()
                    .filter(|s| !s.conn.is_closed())
                    .map(move |s| SocketStatus {
                        addr: addr.clone(),
                        read_from: *read,
                        sessions: s.conn.open_sessions(),
                    })
            })
            .collect();
        v.sort_by(|a, b| a.addr.cmp(&b.addr));
        v
    }

    /// A session on the node leading the tenant's unit, in `database` when
    /// given.
    ///
    /// # Errors
    /// The server's refusal (an unknown database: 1049), or no leader found
    /// within `failover_timeout`.
    pub async fn session(&self, database: Option<&str>) -> Result<ClusterSession> {
        let s = ClusterSession::new(self.clone(), database, None);
        s.current().await?;
        Ok(s)
    }

    /// A reader session: it reads from a copy of the tenant's data (a node
    /// that doesn't lead it, when the layout names one), read-only.
    ///
    /// # Errors
    /// As [`Cluster::session`].
    pub async fn reader(&self, database: Option<&str>, from: ReadFrom) -> Result<ClusterSession> {
        let s = ClusterSession::new(self.clone(), database, Some(from));
        s.current().await?;
        Ok(s)
    }

    /// Reads the layout again (the driver does so by itself after
    /// failures).
    ///
    /// # Errors
    /// As [`Cluster::connect`].
    pub async fn refresh_layout(&self) -> Result<()> {
        self.refresh(self.inner.epoch.load(Ordering::Acquire)).await
    }

    fn epoch(&self) -> u64 {
        self.inner.epoch.load(Ordering::Acquire)
    }

    /// The server named `leader` as the tenant's leader now: whether that
    /// changed the layout.
    fn hint(&self, leader: &str) -> bool {
        let mut st = lock(&self.inner.state);
        if st.layout.leader != leader && !st.layout.relayed {
            leader.clone_into(&mut st.layout.leader);
            leader.clone_into(&mut st.layout.leader_name);
            self.inner.epoch.fetch_add(1, Ordering::AcqRel);
            return true;
        }
        false
    }

    fn mark_silent(&self, addr: &str) {
        lock(&self.inner.state)
            .silent
            .insert(addr.to_owned(), Instant::now());
    }

    fn is_silent(&self, addr: &str) -> bool {
        lock(&self.inner.state).is_silent(addr)
    }

    fn suspect(&self, addr: &str) {
        lock(&self.inner.state)
            .suspects
            .insert(addr.to_owned(), Instant::now());
    }

    fn is_suspect(&self, addr: &str) -> bool {
        lock(&self.inner.state)
            .suspects
            .get(addr)
            .is_some_and(|at| at.elapsed() < SUSPECT_FOR)
    }

    /// The settings of a connection to `addr`.
    fn node_cfg(&self, addr: &str, read: Option<ReadFrom>, redirect: bool) -> Config {
        let mut cfg = self.inner.cfg.clone();
        addr.clone_into(&mut cfg.addr);
        if redirect {
            cfg.attributes.push(("sprig_redirect".into(), "1".into()));
        }
        if let Some(r) = read {
            cfg.attributes.extend(r.attributes());
        }
        cfg
    }

    async fn connect_one(&self, cfg: Config) -> Result<Connection> {
        match &self.inner.rt {
            Some(rt) => rt
                .spawn(async move { Connection::connect(&cfg).await })
                .await
                .map_err(|e| Error::Io(std::io::Error::other(e.to_string())))?,
            None => Connection::connect(&cfg).await,
        }
    }

    /// A connection to `addr`, following the server's redirects to the
    /// node that serves the tenant: the connection and the address it
    /// reached. With `relay` (the layout's addresses can't be reached from
    /// here), no redirect is asked for: the server hands the login on.
    async fn dial(
        &self,
        addr: &str,
        read: Option<ReadFrom>,
        relay: bool,
    ) -> Result<(Connection, String)> {
        if relay {
            let c = self
                .connect_one(self.node_cfg(addr, read, false))
                .await
                .inspect_err(|e| self.timed_out(addr, e))?;
            return Ok((c, addr.to_owned()));
        }
        let mut at = addr.to_owned();
        for _ in 0..MAX_REDIRECTS {
            if at != addr && self.is_silent(&at) {
                // Named by another node, but it answered nothing lately (a
                // stale name during an election): don't wait for it again.
                return Err(Error::Timeout(
                    "the node named as leader answered nothing lately",
                ));
            }
            match self.connect_one(self.node_cfg(&at, read, true)).await {
                Ok(c) => return Ok((c, at)),
                Err(e) => match named_leader(&e) {
                    Some(next) if next != at => at = next,
                    _ => {
                        self.timed_out(&at, &e);
                        if at != addr && node_unusable(&e) {
                            // A node named by another that can't be reached
                            // (stopped, or a name stale during an election).
                            self.suspect(&at);
                        }
                        return Err(e);
                    }
                },
            }
        }
        // Nodes naming each other in turn: their views are stale (an
        // election under way), so this node isn't usable yet; Go and Java
        // treat it the same way.
        Err(Error::Timeout(
            "more than 3 redirects between nodes (an election under way)",
        ))
    }

    /// A connect to `addr` that timed out makes it silent.
    fn timed_out(&self, addr: &str, e: &Error) {
        if matches!(e, Error::Timeout(_)) {
            self.mark_silent(addr);
        }
    }

    /// The nodes to try when the leader is lost: the last leader, the
    /// layout's copies, then the seeds; suspects last; silent nodes only
    /// when every node is silent.
    fn candidates(&self) -> Vec<String> {
        let st = lock(&self.inner.state);
        let l = &st.layout;
        let mut v: Vec<String> = Vec::new();
        for a in std::iter::once(&l.leader)
            .chain(&l.voters)
            .chain(&l.learners)
            .chain(&self.inner.seeds)
        {
            if !a.is_empty() && !v.contains(a) {
                v.push(a.clone());
            }
        }
        let suspect = |a: &String| {
            st.suspects
                .get(a)
                .is_some_and(|at| at.elapsed() < SUSPECT_FOR)
        };
        if v.iter().any(|a| !st.is_silent(a)) {
            v.retain(|a| !st.is_silent(a));
        }
        let (bad, mut good): (Vec<String>, Vec<String>) = v.into_iter().partition(|a| suspect(a));
        good.extend(bad);
        good
    }

    /// Finds the leader again and reads the layout, unless another caller
    /// already did since `seen` (the epoch the caller saw).
    async fn refresh(&self, seen: u64) -> Result<()> {
        let _one = self.inner.refreshing.lock().await;
        if self.epoch() != seen {
            return Ok(());
        }
        let deadline = Instant::now() + self.inner.opts.failover_timeout;
        let mut pause = Duration::from_millis(20);
        let mut first = seen == 0;
        loop {
            let relay = self.layout().relayed;
            let last = match self.refresh_pass(relay).await {
                Ok(()) => return Ok(()),
                Err(e) if !node_unusable(&e) => return Err(e),
                Err(e) => e,
            };
            // At the first connect, a client that can't reach the nodes'
            // own addresses (only the seeds) is served through a seed.
            if first && !relay {
                first = false;
                if self.relay_pass().await.is_ok() {
                    return Ok(());
                }
            }
            if Instant::now() >= deadline {
                return Err(last);
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(200));
        }
    }

    /// One try of every candidate: the first that logs in (following
    /// redirects) and answers the layout wins.
    async fn refresh_pass(&self, relay: bool) -> Result<()> {
        let mut last = Error::Timeout("finding the tenant's leader");
        for addr in self.candidates() {
            match self.dial(&addr, None, relay).await {
                Ok((conn, at)) => match conn.layout().await {
                    Ok(l) => {
                        self.install(l.as_ref(), &at, conn, relay);
                        return Ok(());
                    }
                    Err(e) => last = e,
                },
                Err(e) => {
                    if !node_unusable(&e) {
                        return Err(e);
                    }
                    if !self.is_suspect(&addr) {
                        self.suspect(&addr);
                    }
                    last = e;
                }
            }
        }
        Err(last)
    }

    /// Logs in through a seed without redirects; relayed when the layout
    /// names a leader that isn't the seed.
    async fn relay_pass(&self) -> Result<()> {
        let mut last = Error::Timeout("finding the tenant's leader");
        for addr in &self.inner.seeds {
            match self.dial(addr, None, true).await {
                Ok((conn, at)) => match conn.layout().await {
                    Ok(l) => {
                        let relayed = l.as_ref().is_some_and(|l| {
                            l.units.first().is_some_and(|u| {
                                !u.leader.is_empty() && u.leader != at && l.node != at
                            })
                        });
                        self.install(l.as_ref(), &at, conn, relayed);
                        return Ok(());
                    }
                    Err(e) => last = e,
                },
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Takes `l` (read over `conn`, which reached `at` and is served there
    /// unless `relayed`) as the layout.
    fn install(&self, l: Option<&Layout>, at: &str, conn: Connection, relayed: bool) {
        let mut st = lock(&self.inner.state);
        let name = l
            .map(|l| l.node.clone())
            .filter(|n| !n.is_empty() && !relayed)
            .unwrap_or_else(|| at.to_owned());
        let layout = match l.and_then(|l| l.units.first()) {
            Some(u) => ClusterLayout {
                leader: at.to_owned(),
                leader_name: name,
                voters: u.voters.clone(),
                learners: u.learners.clone(),
                placed: true,
                relayed,
            },
            None => ClusterLayout {
                leader: at.to_owned(),
                leader_name: name,
                ..ClusterLayout::default()
            },
        };
        st.suspects.remove(at);
        st.answered(at);
        // Never past the cap: a refresh's socket beyond it closes (dropped:
        // Goaway) now that its layout is read.
        if st.open(at, None) < self.inner.opts.max_sockets_per_node.max(1) {
            st.socks
                .entry((at.to_owned(), None))
                .or_default()
                .push(Arc::new(Sock::new(Arc::new(conn))));
        }
        st.layout = layout;
        self.inner.epoch.fetch_add(1, Ordering::AcqRel);
    }

    /// A socket to `addr` for sessions of kind `read`: the open one with the
    /// fewest sessions that isn't full or busy, else a new one under the
    /// cap, else the least loaded one with a free channel.
    async fn socket(&self, addr: &str, read: Option<ReadFrom>) -> Result<(Arc<Sock>, String)> {
        if let Some(s) = self.pick(addr, read, false) {
            return Ok((s, addr.to_owned()));
        }
        let gate = Arc::clone(
            lock(&self.inner.connecting)
                .entry((addr.to_owned(), read))
                .or_default(),
        );
        let _one = gate.lock().await;
        if let Some(s) = self.pick(addr, read, false) {
            return Ok((s, addr.to_owned()));
        }
        let (open, silent, cut) = {
            let st = lock(&self.inner.state);
            (st.open(addr, read), st.is_silent(addr), st.is_cut(addr))
        };
        if open >= self.inner.opts.max_sockets_per_node.max(1) {
            return self
                .pick(addr, read, true)
                .map(|s| (s, addr.to_owned()))
                .ok_or_else(|| {
                    Error::Config(format!(
                        "every session of the {open} sockets to {addr} is open"
                    ))
                });
        }
        if silent {
            // A connect to it timed out lately (a node busy at login): its
            // open sockets still serve (review19 L7).
            if !cut && let Some(s) = self.pick(addr, read, true) {
                return Ok((s, addr.to_owned()));
            }
            // It answered nothing lately (its last socket, or a dial, maybe
            // while this caller waited for the lock): find the leader again
            // instead of waiting out a connect timeout.
            return Err(Error::Timeout("the node answered nothing lately"));
        }
        let relay = self.layout().relayed;
        let (conn, at) = self.dial(addr, read, relay).await?;
        if at != addr {
            match read {
                // The server named another leader.
                None => {
                    self.hint(&at);
                }
                // That node serves no reader now (a copy catching up).
                Some(_) => self.suspect(addr),
            }
        }
        let sock = Arc::new(Sock::new(Arc::new(conn)));
        {
            let mut st = lock(&self.inner.state);
            st.answered(&at);
            if st.open(&at, read) >= self.inner.opts.max_sockets_per_node.max(1) {
                // Redirected to a node already at the cap: this socket
                // closes, and the session joins the least loaded one.
                drop(st);
                return self
                    .pick(&at, read, true)
                    .map(|s| (s, at.clone()))
                    .ok_or_else(|| {
                        Error::Config(format!("every session of the sockets to {at} is open"))
                    });
            }
            st.socks
                .entry((at.clone(), read))
                .or_default()
                .push(Arc::clone(&sock));
        }
        Ok((sock, at))
    }

    fn pick(&self, addr: &str, read: Option<ReadFrom>, any: bool) -> Option<Arc<Sock>> {
        let mut st = lock(&self.inner.state);
        // A socket the liveness check closed: its node answered nothing.
        st.prune(addr);
        if st.is_cut(addr) {
            // No new session goes to a silent node, and its other sockets
            // (every kind) close now, so every session on it fails over
            // together, not each after its own socket's timeout.
            for ((a, _), v) in &mut st.socks {
                if a == addr {
                    for s in v.drain(..) {
                        s.conn.abandon();
                    }
                }
            }
            return None;
        }
        let socks = st.socks.get_mut(&(addr.to_owned(), read))?;
        socks.retain(|s| !s.conn.is_closed());
        let ceiling = self.inner.opts.socket_requests_per_s;
        let spread = self.inner.opts.sessions_per_socket.max(1);
        socks
            .iter()
            .filter(|s| {
                let max = usize::try_from(s.conn.server().max_channels).unwrap_or(64);
                let n = s.conn.open_sessions();
                n < max && (any || (n < spread && s.rate() < ceiling))
            })
            .min_by_key(|s| s.conn.open_sessions())
            .cloned()
    }

    /// Opens a session on the leader; refreshes the layout when the leader
    /// can't be reached. The session and the node it runs on.
    async fn open_leader(&self, database: Option<&str>) -> Result<(Session, String)> {
        let deadline = Instant::now() + self.inner.opts.failover_timeout;
        let mut pause = FIRST_PAUSE;
        loop {
            let (leader, epoch) = (self.layout().leader, self.epoch());
            let r = async {
                let (sock, at) = self.socket(&leader, None).await?;
                let s = sock.conn.session(database).await?;
                Ok::<_, Error>((s, at))
            }
            .await;
            match r {
                Ok(x) => return Ok(x),
                Err(e) if Instant::now() < deadline && (node_unusable(&e) || session_lost(&e)) => {
                    if let Some(l) = named_leader(&e) {
                        if self.hint(&l) {
                            continue;
                        }
                    } else {
                        if matches!(e, Error::Io(_) | Error::Timeout(_)) {
                            self.suspect(&leader);
                        }
                        self.refresh(epoch).await?;
                        if self.layout().leader != leader {
                            // Another node leads now: try it at once.
                            continue;
                        }
                    }
                    // The same node again (it refused without naming another
                    // leader): wait before the next try (review18 #5).
                    pause = backoff(pause, deadline).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Opens a reader session on a copy the layout names (round robin), or
    /// on the leader when there is none.
    async fn open_reader(
        &self,
        database: Option<&str>,
        from: ReadFrom,
    ) -> Result<(Session, String)> {
        let deadline = Instant::now() + self.inner.opts.failover_timeout;
        let mut pause = FIRST_PAUSE;
        loop {
            let l = self.layout();
            let epoch = self.epoch();
            let mut copies: Vec<String> = l
                .learners
                .iter()
                .chain(&l.voters)
                .filter(|a| **a != l.leader && **a != l.leader_name && !self.is_suspect(a))
                .cloned()
                .collect();
            copies.dedup();
            if copies.is_empty() || l.relayed {
                copies = vec![l.leader.clone()];
            }
            let i = self.inner.next_reader.fetch_add(1, Ordering::Relaxed) % copies.len();
            let addr = copies[i].clone();
            let r = async {
                let (sock, at) = self.socket(&addr, Some(from)).await?;
                let s = sock.conn.session(database).await?;
                Ok::<_, Error>((s, at))
            }
            .await;
            match r {
                Ok(x) => return Ok(x),
                Err(e) if Instant::now() < deadline && (node_unusable(&e) || session_lost(&e)) => {
                    self.suspect(&addr);
                    if copies.len() == 1 {
                        self.refresh(epoch).await?;
                        // The only node there is, again: not at once.
                        pause = backoff(pause, deadline).await;
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }
}

/// Sleeps `pause` (not past `deadline`): the next pause.
async fn backoff(pause: Duration, deadline: Instant) -> Duration {
    let left = deadline.saturating_duration_since(Instant::now());
    tokio::time::sleep(pause.min(left)).await;
    (pause * 2).min(MAX_PAUSE)
}

/// A prepared statement of a [`ClusterSession`]: prepared again on the new
/// node after a failover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterStatement {
    key: u64,
    /// Its result's columns.
    pub columns: Vec<Column>,
    /// Its parameters (`?`), in order.
    pub params: Vec<Column>,
}

struct Prepared {
    sql: String,
    /// The statement on the session of that generation.
    on: Option<(u64, Statement)>,
}

#[derive(Clone)]
struct Current {
    session: Arc<Session>,
    addr: String,
    generation: u64,
}

/// A session of a [`Cluster`]: one channel on a socket to the node that
/// serves it, reopened there after a failure (see the module's text).
pub struct ClusterSession {
    cluster: Cluster,
    database: Option<String>,
    read: Option<ReadFrom>,
    cur: Mutex<Option<Current>>,
    opening: tokio::sync::Mutex<()>,
    generation: AtomicU64,
    limits: Mutex<Limits>,
    stmts: Mutex<HashMap<u64, Prepared>>,
    next_key: AtomicU64,
    /// The newest read-your-writes token seen, carried to a reopened
    /// session.
    token: Mutex<Vec<u8>>,
    /// The session was lost inside a transaction: the next statement must
    /// begin or roll back one.
    txn_lost: AtomicBool,
}

impl std::fmt::Debug for ClusterSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterSession")
            .field("node", &self.node())
            .field("read", &self.read)
            .finish_non_exhaustive()
    }
}

/// One request of a session.
enum Op<'a> {
    Query(&'a str),
    QueryParams(&'a str, &'a [Value]),
    Prepare(&'a str),
    Execute(u64, &'a [Value]),
}

enum Done {
    Sets(Vec<ResultSet>),
    Set(ResultSet),
    /// A statement, and the generation of the session it was prepared on.
    Stmt(Statement, u64),
}

/// Whether `sql` begins or ends a transaction, or turns autocommit back on:
/// what may follow a transaction lost with its session.
/// `ROLLBACK [WORK] TO [SAVEPOINT] x` doesn't: it stays inside a transaction
/// that was lost (review18 #4).
fn restarts_transaction(sql: &str) -> bool {
    let head: String = sql
        .trim_start()
        .chars()
        .take(40)
        .collect::<String>()
        .to_ascii_lowercase();
    if let Some(rest) = head.strip_prefix("rollback") {
        let mut words = rest.split(|c: char| !c.is_ascii_alphanumeric() && c != '_');
        let mut next = words.find(|w| !w.is_empty());
        if next == Some("work") {
            next = words.find(|w| !w.is_empty());
        }
        // `rollback` must end its word (not `rollbacks`), and not go `to`.
        return rest
            .chars()
            .next()
            .is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_')
            && next != Some("to");
    }
    ["begin", "start transaction", "set autocommit"]
        .iter()
        .any(|p| head.starts_with(p))
}

impl ClusterSession {
    fn new(cluster: Cluster, database: Option<&str>, read: Option<ReadFrom>) -> Self {
        Self {
            cluster,
            database: database.map(str::to_owned),
            read,
            cur: Mutex::new(None),
            opening: tokio::sync::Mutex::new(()),
            generation: AtomicU64::new(0),
            limits: Mutex::new(Limits::default()),
            stmts: Mutex::new(HashMap::new()),
            next_key: AtomicU64::new(1),
            token: Mutex::new(Vec::new()),
            txn_lost: AtomicBool::new(false),
        }
    }

    /// The node the session runs on now (`None` between a failure and the
    /// next call).
    #[must_use]
    pub fn node(&self) -> Option<String> {
        lock(&self.cur).as_ref().map(|c| c.addr.clone())
    }

    /// Whether the session was inside a transaction after its last answer.
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        lock(&self.cur)
            .as_ref()
            .is_some_and(|c| c.session.in_transaction())
    }

    /// Whether the session lost a transaction with its node: until
    /// `BEGIN`, `START TRANSACTION`, `ROLLBACK` or `SET autocommit`, every
    /// statement is refused. APIs that begin transactions by themselves
    /// (DB-API, JDBC with autocommit off) read it so as not to begin a new
    /// one over the loss.
    #[must_use]
    pub fn transaction_lost(&self) -> bool {
        self.check_lost();
        self.txn_lost.load(Ordering::Acquire)
    }

    /// The session's read-your-writes token (see
    /// [`Session::ryw_token`]), kept across a reopen.
    #[must_use]
    pub fn ryw_token(&self) -> Vec<u8> {
        if let Some(c) = lock(&self.cur).as_ref() {
            let t = c.session.ryw_token();
            if !t.is_empty() {
                return t;
            }
        }
        lock(&self.token).clone()
    }

    /// Makes later reads see at least the writes `token` names (see
    /// [`Session::read_after`]), on whichever node serves the session.
    pub fn read_after(&self, token: &[u8]) {
        if token.is_empty() {
            return;
        }
        token.clone_into(&mut lock(&self.token));
        if let Some(c) = lock(&self.cur).as_ref() {
            c.session.read_after(token);
        }
    }

    /// Sets the row and byte caps and the deadline of later requests.
    pub fn set_limits(&self, limits: Limits) {
        *lock(&self.limits) = limits;
        if let Some(c) = lock(&self.cur).as_ref() {
            c.session.apply_limits(limits);
        }
    }

    /// The current session, opening one when there is none or it ended.
    async fn current(&self) -> Result<Current> {
        if let Some(c) = self.live() {
            return Ok(c);
        }
        let _one = self.opening.lock().await;
        if let Some(c) = self.live() {
            return Ok(c);
        }
        let db = self.database.as_deref();
        let (s, addr) = match self.read {
            None => self.cluster.open_leader(db).await?,
            Some(r) => self.cluster.open_reader(db, r).await?,
        };
        s.apply_limits(*lock(&self.limits));
        let token = lock(&self.token).clone();
        s.read_after(&token);
        let c = Current {
            session: Arc::new(s),
            addr,
            generation: self.generation.fetch_add(1, Ordering::AcqRel) + 1,
        };
        *lock(&self.cur) = Some(c.clone());
        Ok(c)
    }

    fn live(&self) -> Option<Current> {
        lock(&self.cur)
            .as_ref()
            .filter(|c| !c.session.is_closed())
            .cloned()
    }

    /// Forgets the current session of `generation`: the next call opens
    /// another.
    fn drop_current(&self, generation: u64) {
        let mut cur = lock(&self.cur);
        if let Some(c) = cur.as_ref() {
            if c.generation != generation {
                return;
            }
            let t = c.session.ryw_token();
            if !t.is_empty() {
                *lock(&self.token) = t;
            }
            *cur = None;
        }
    }

    /// The statement `key` on the session `c`, prepared there if needed.
    async fn statement(&self, c: &Current, key: u64) -> Result<Statement> {
        let sql = {
            let stmts = lock(&self.stmts);
            let p = stmts
                .get(&key)
                .ok_or_else(|| Error::Config("a statement of another session".into()))?;
            if let Some((g, s)) = &p.on
                && *g == c.generation
            {
                return Ok(s.clone());
            }
            p.sql.clone()
        };
        let s = c.session.prepare(&sql).await?;
        if let Some(p) = lock(&self.stmts).get_mut(&key) {
            p.on = Some((c.generation, s.clone()));
        }
        Ok(s)
    }

    async fn once(&self, c: &Current, op: &Op<'_>) -> Result<Done> {
        Ok(match op {
            Op::Query(sql) => Done::Sets(c.session.query_all(sql).await?),
            Op::QueryParams(sql, p) => Done::Set(c.session.query_params(sql, p).await?),
            Op::Prepare(sql) => Done::Stmt(c.session.prepare(sql).await?, c.generation),
            Op::Execute(key, p) => {
                let s = self.statement(c, *key).await?;
                Done::Set(c.session.execute(&s, p).await?)
            }
        })
    }

    /// A session whose socket or channel ended since its last call is
    /// dropped; one that was inside a transaction lost it.
    fn check_lost(&self) {
        let lost = lock(&self.cur)
            .as_ref()
            .filter(|c| c.session.is_closed())
            .map(|c| (c.generation, c.session.in_transaction()));
        if let Some((generation, in_txn)) = lost {
            self.drop_current(generation);
            if in_txn {
                self.txn_lost.store(true, Ordering::Release);
            }
        }
    }

    async fn run(&self, op: Op<'_>) -> Result<Done> {
        self.check_lost();
        if self.txn_lost.load(Ordering::Acquire) {
            match &op {
                Op::Query(sql) | Op::QueryParams(sql, _) if restarts_transaction(sql) => {
                    self.txn_lost.store(false, Ordering::Release);
                }
                _ => {
                    return Err(Error::SessionEnded(ServerError {
                        code: 39_502,
                        name: "ER_SPRIG_SESSION_MOVED".into(),
                        sqlstate: "08S01".into(),
                        message: "the session's transaction was lost with its node: \
                                  start it again (BEGIN) or ROLLBACK"
                            .into(),
                        retryable: true,
                        retry_after_ms: 0,
                        leader: String::new(),
                    }));
                }
            }
        }
        let mut retries = 0;
        loop {
            let c = self.current().await?;
            let in_txn = c.session.in_transaction();
            match self.once(&c, &op).await {
                Ok(d) => {
                    let t = c.session.ryw_token();
                    if !t.is_empty() {
                        *lock(&self.token) = t;
                    }
                    return Ok(d);
                }
                Err(e) => {
                    let lost = session_lost(&e) || c.session.is_closed();
                    if let Some(l) = named_leader(&e)
                        && self.read.is_none()
                    {
                        self.cluster.hint(&l);
                    }
                    if lost {
                        self.drop_current(c.generation);
                        if in_txn {
                            self.txn_lost.store(true, Ordering::Release);
                            return Err(e);
                        }
                    }
                    // Retried only when the server answered that the
                    // request didn't take effect and may run again.
                    let retry = !in_txn
                        && retries < self.cluster.inner.opts.retries
                        && matches!(&e, Error::Server(s) if s.retryable);
                    if !retry {
                        return Err(e);
                    }
                    retries += 1;
                    if let Error::Server(s) = &e
                        && s.retry_after_ms > 0
                    {
                        tokio::time::sleep(Duration::from_millis(u64::from(s.retry_after_ms)))
                            .await;
                    }
                }
            }
        }
    }

    /// Runs `sql` (one statement, or several separated by `;`): every
    /// result set, in order.
    ///
    /// # Errors
    /// As [`Session::query_all`]; after a failure the next call runs on the
    /// reopened session.
    pub async fn query_all(&self, sql: &str) -> Result<Vec<ResultSet>> {
        match self.run(Op::Query(sql)).await? {
            Done::Sets(s) => Ok(s),
            _ => Err(Error::Protocol("unexpected answer".into())),
        }
    }

    /// Runs `sql`: its (last) result set.
    ///
    /// # Errors
    /// As [`ClusterSession::query_all`].
    pub async fn query(&self, sql: &str) -> Result<ResultSet> {
        self.query_all(sql)
            .await?
            .pop()
            .ok_or_else(|| Error::Protocol("a request answered no result".into()))
    }

    /// Runs `sql` with `?` parameters (see [`Session::query_params`]).
    ///
    /// # Errors
    /// As [`ClusterSession::query_all`].
    pub async fn query_params(&self, sql: &str, params: &[Value]) -> Result<ResultSet> {
        match self.run(Op::QueryParams(sql, params)).await? {
            Done::Set(s) => Ok(s),
            _ => Err(Error::Protocol("unexpected answer".into())),
        }
    }

    /// Prepares `sql`.
    ///
    /// # Errors
    /// The statement's error.
    pub async fn prepare(&self, sql: &str) -> Result<ClusterStatement> {
        // The generation the statement was prepared on, not the session's
        // now: another task's call may have reopened it meanwhile
        // (review18 smartdrv 7).
        let Done::Stmt(s, generation) = self.run(Op::Prepare(sql)).await? else {
            return Err(Error::Protocol("unexpected answer".into()));
        };
        let key = self.next_key.fetch_add(1, Ordering::Relaxed);
        let out = ClusterStatement {
            key,
            columns: s.columns.clone(),
            params: s.params.clone(),
        };
        lock(&self.stmts).insert(
            key,
            Prepared {
                sql: sql.to_owned(),
                on: Some((generation, s)),
            },
        );
        Ok(out)
    }

    /// Runs a prepared statement with `params`.
    ///
    /// # Errors
    /// As [`Session::execute`].
    pub async fn execute(&self, stmt: &ClusterStatement, params: &[Value]) -> Result<ResultSet> {
        match self.run(Op::Execute(stmt.key, params)).await? {
            Done::Set(s) => Ok(s),
            _ => Err(Error::Protocol("unexpected answer".into())),
        }
    }

    /// Drops a prepared statement.
    ///
    /// # Errors
    /// As [`Session::close_statement`].
    pub async fn close_statement(&self, stmt: &ClusterStatement) -> Result<()> {
        let p = lock(&self.stmts).remove(&stmt.key);
        if let (
            Some(Prepared {
                on: Some((g, s)), ..
            }),
            Some(c),
        ) = (p, self.live())
            && g == c.generation
        {
            c.session.close_statement(&s).await?;
        }
        Ok(())
    }

    /// Closes the session (an open transaction rolls back).
    ///
    /// # Errors
    /// [`Error::Closed`] when its connection closed first.
    pub async fn close(self) -> Result<()> {
        let c = lock(&self.cur).take();
        if let Some(c) = c
            && let Ok(s) = Arc::try_unwrap(c.session)
        {
            return s.close().await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(code: u32, leader: &str, retryable: bool) -> ServerError {
        ServerError {
            code,
            name: String::new(),
            sqlstate: String::new(),
            message: String::new(),
            retryable,
            retry_after_ms: 0,
            leader: leader.into(),
        }
    }

    #[test]
    fn a_leader_is_named_by_39502_and_39110_only() {
        assert_eq!(
            named_leader(&Error::Server(err(39_502, "n2:1", true))).as_deref(),
            Some("n2:1")
        );
        assert_eq!(
            named_leader(&Error::Closed(Some(err(39_110, "n3:1", true)))).as_deref(),
            Some("n3:1")
        );
        assert_eq!(named_leader(&Error::Server(err(39_502, "", true))), None);
        assert_eq!(named_leader(&Error::Server(err(1213, "n2:1", true))), None);
        assert_eq!(named_leader(&Error::Closed(None)), None);
    }

    #[test]
    fn what_ends_a_session_and_what_ends_a_node() {
        assert!(session_lost(&Error::Closed(None)));
        assert!(session_lost(&Error::SessionEnded(err(1317, "", false))));
        assert!(session_lost(&Error::Server(err(39_502, "", true))));
        assert!(!session_lost(&Error::Server(err(1213, "", true))));
        assert!(!session_lost(&Error::Server(err(1064, "", false))));
        assert!(node_unusable(&Error::Io(std::io::Error::other("refused"))));
        assert!(node_unusable(&Error::Server(err(39_788, "", true))));
        // A refused login is the same on every node.
        assert!(!node_unusable(&Error::Server(err(1045, "", false))));
        assert!(!node_unusable(&Error::Config("x".into())));
    }

    #[test]
    fn after_a_lost_transaction_only_a_new_one_may_start() {
        for ok in [
            "BEGIN",
            "  begin work",
            "START TRANSACTION READ ONLY",
            "ROLLBACK",
            "set autocommit = 0",
        ] {
            assert!(restarts_transaction(ok), "{ok}");
        }
        for ok in [
            "rollback work",
            "ROLLBACK AND CHAIN",
            "rollback;",
            "ROLLBACK AND NO CHAIN",
        ] {
            assert!(restarts_transaction(ok), "{ok}");
        }
        for no in [
            "UPDATE a SET b = 1",
            "COMMIT",
            "SELECT 1",
            "",
            "ROLLBACK TO SAVEPOINT a",
            "rollback to a",
            "ROLLBACK WORK TO SAVEPOINT a",
            "rollback\n  to\tsavepoint a",
            "rollbacks",
        ] {
            assert!(!restarts_transaction(no), "{no}");
        }
    }

    #[test]
    fn reader_logins_name_their_copy_kind() {
        assert_eq!(
            ReadFrom::Follower.attributes(),
            [("sprig_read_from".to_owned(), "follower".to_owned())]
        );
        assert_eq!(
            ReadFrom::Nearest(Some(Duration::from_millis(250))).attributes(),
            [
                ("sprig_read_from".to_owned(), "nearest".to_owned()),
                ("sprig_max_lag_ms".to_owned(), "250".to_owned())
            ]
        );
        assert_eq!(ReadFrom::Nearest(None).attributes().len(), 1);
    }
}
