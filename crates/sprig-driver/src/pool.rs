//! A pool of sessions over a few connections.
//!
//! A connection carries up to the server's `max_channels` sessions, so the
//! pool keeps a handful of connections and hands out their sessions:
//!
//! - [`Pool::get`] gives an idle session, or opens one on a connection with
//!   a free channel, or connects again while under
//!   [`PoolConfig::max_connections`]; past [`PoolConfig::max_sessions`] in
//!   use it waits for one to come back;
//! - a [`PooledSession`] goes back to the pool when dropped, unless it is
//!   inside a transaction, still has a request in flight, or ended. Those
//!   are closed (an open transaction rolls back), so the next user never
//!   inherits one;
//! - a connection the server closed (a drain, the tenant moved: 39000,
//!   39502) is dropped with its sessions, and the next [`Pool::get`]
//!   connects again, through the same address, to the node serving the
//!   tenant now.
//!
//! Sessions keep their state between users (current database, variables,
//! prepared statements), as a MySQL connection pool's connections do. Give
//! [`PoolConfig::database`] so each starts in the same database.
//!
//! The pool's connections run on the runtime [`Pool::new`] was called on
//! (their socket and their reader and writer tasks), whichever runtime
//! calls [`Pool::get`]: one pool can serve several runtimes, and a caller
//! whose runtime stops (a short `block_on`, a per-test runtime) leaves the
//! connections it opened working for the others. A pool made outside any
//! runtime connects on its callers' runtimes, which must keep running.

use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::Config;
use crate::connection::Connection;
use crate::error::{Error, Result};
use crate::session::Session;

/// How a [`Pool`] sizes itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolConfig {
    /// Connections at most.
    pub max_connections: usize,
    /// Sessions in use at once, at most: [`Pool::get`] waits past it.
    pub max_sessions: usize,
    /// Idle sessions kept for reuse, at most.
    pub max_idle: usize,
    /// The database each session starts in, as `USE`.
    pub database: Option<String>,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 4,
            max_sessions: 64,
            max_idle: 64,
            database: None,
        }
    }
}

/// Sessions over a few connections to one SprigDB address. Cheap to clone:
/// clones share the pool.
#[derive(Clone)]
pub struct Pool {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool")
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

struct Inner {
    cfg: Config,
    pool: PoolConfig,
    /// Where connections are made and their tasks run: the runtime
    /// [`Pool::new`] ran on, if any (SE2045).
    rt: Option<tokio::runtime::Handle>,
    permits: Arc<Semaphore>,
    state: Mutex<State>,
    /// One connect at a time, so a burst of callers doesn't open a
    /// connection each.
    connecting: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct State {
    conns: Vec<Arc<Connection>>,
    idle: Vec<Idle>,
    closed: bool,
}

struct Idle {
    conn: Arc<Connection>,
    session: Session,
}

/// What a pool holds now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolStatus {
    /// Open connections.
    pub connections: usize,
    /// Sessions waiting in the pool.
    pub idle: usize,
    /// Sessions handed out.
    pub in_use: usize,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Pool {
    /// A pool for `cfg`'s address and login. It connects on first use, on
    /// the runtime this is called on (see the module's docs).
    ///
    /// # Errors
    /// [`Error::Config`] for a pool of no connections or no sessions.
    pub fn new(cfg: Config, pool: PoolConfig) -> Result<Self> {
        if pool.max_connections == 0 || pool.max_sessions == 0 {
            return Err(Error::Config(
                "a pool needs at least one connection and one session".into(),
            ));
        }
        Ok(Self {
            inner: Arc::new(Inner {
                cfg,
                rt: tokio::runtime::Handle::try_current().ok(),
                permits: Arc::new(Semaphore::new(pool.max_sessions)),
                pool,
                state: Mutex::new(State::default()),
                connecting: tokio::sync::Mutex::new(()),
            }),
        })
    }

    /// A session: an idle one, or a new one.
    ///
    /// # Errors
    /// What connecting or opening a session returns ([`Error::Server`] for
    /// a refused login or an unknown database, [`Error::Io`] and the
    /// like); [`Error::Closed`] once the pool is closed; [`Error::Config`]
    /// when every connection's channels are taken (more
    /// [`PoolConfig::max_sessions`] than the connections can carry).
    pub async fn get(&self) -> Result<PooledSession> {
        let permit = Arc::clone(&self.inner.permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::Closed(None))?;
        if let Some(idle) = self.take_idle()? {
            return Ok(self.lend(idle.conn, idle.session, permit));
        }
        let db = self.inner.pool.database.as_deref();
        for conn in self.live_conns()? {
            match conn.session(db).await {
                Ok(s) => return Ok(self.lend(conn, s, permit)),
                // Every channel taken, or the connection just closed.
                Err(Error::Config(_) | Error::Closed(_)) => {}
                Err(e) => return Err(e),
            }
        }
        let _one = self.inner.connecting.lock().await;
        // Another caller may have connected while this one waited.
        for conn in self.live_conns()? {
            if let Ok(s) = conn.session(db).await {
                return Ok(self.lend(conn, s, permit));
            }
        }
        if self.live_conns()?.len() >= self.inner.pool.max_connections {
            return Err(Error::Config(format!(
                "every channel of the pool's {} connections is taken",
                self.inner.pool.max_connections
            )));
        }
        let conn = Arc::new(self.connect().await?);
        let s = conn.session(db).await?;
        {
            let mut st = lock(&self.inner.state);
            if st.closed {
                return Err(Error::Closed(None));
            }
            st.conns.push(Arc::clone(&conn));
        }
        Ok(self.lend(conn, s, permit))
    }

    /// A new connection, made on the pool's runtime so its socket and
    /// tasks don't depend on the caller's (SE2045).
    async fn connect(&self) -> Result<Connection> {
        let Some(rt) = &self.inner.rt else {
            return Connection::connect(&self.inner.cfg).await;
        };
        let cfg = self.inner.cfg.clone();
        match rt
            .spawn(async move { Connection::connect(&cfg).await })
            .await
        {
            Ok(r) => r,
            // The pool's runtime shut down: connect on the caller's.
            Err(e) if e.is_cancelled() => Connection::connect(&self.inner.cfg).await,
            Err(e) => std::panic::resume_unwind(e.into_panic()),
        }
    }

    /// What the pool holds now.
    #[must_use]
    pub fn status(&self) -> PoolStatus {
        let st = lock(&self.inner.state);
        PoolStatus {
            connections: st.conns.iter().filter(|c| !c.is_closed()).count(),
            idle: st.idle.len(),
            in_use: self.inner.pool.max_sessions - self.inner.permits.available_permits(),
        }
    }

    /// Closes the pool: idle sessions and connections close now, and
    /// sessions in use close when they come back. Later [`Pool::get`]s
    /// fail with [`Error::Closed`].
    pub fn close(&self) {
        let (idle, conns) = {
            let mut st = lock(&self.inner.state);
            st.closed = true;
            (std::mem::take(&mut st.idle), std::mem::take(&mut st.conns))
        };
        self.inner.permits.close();
        drop(idle);
        drop(conns);
    }

    fn lend(
        &self,
        conn: Arc<Connection>,
        session: Session,
        permit: OwnedSemaphorePermit,
    ) -> PooledSession {
        PooledSession {
            session: Some(session),
            conn: Some(conn),
            inner: Arc::clone(&self.inner),
            _permit: permit,
        }
    }

    /// An idle session that can still run requests; the others are dropped.
    fn take_idle(&self) -> Result<Option<Idle>> {
        let mut st = lock(&self.inner.state);
        if st.closed {
            return Err(Error::Closed(None));
        }
        while let Some(idle) = st.idle.pop() {
            if !idle.session.is_closed() {
                return Ok(Some(idle));
            }
        }
        Ok(None)
    }

    /// The open connections; closed ones leave the pool.
    fn live_conns(&self) -> Result<Vec<Arc<Connection>>> {
        let mut st = lock(&self.inner.state);
        if st.closed {
            return Err(Error::Closed(None));
        }
        st.conns.retain(|c| !c.is_closed());
        Ok(st.conns.clone())
    }
}

/// A session lent by a [`Pool`]; it goes back when dropped.
pub struct PooledSession {
    session: Option<Session>,
    conn: Option<Arc<Connection>>,
    inner: Arc<Inner>,
    _permit: OwnedSemaphorePermit,
}

impl std::fmt::Debug for PooledSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PooledSession")
            .field("session", &self.session)
            .finish_non_exhaustive()
    }
}

impl Deref for PooledSession {
    type Target = Session;

    fn deref(&self) -> &Session {
        self.session
            .as_ref()
            .unwrap_or_else(|| unreachable!("a pooled session is only taken when dropped"))
    }
}

impl PooledSession {
    /// Keeps the session out of the pool: it closes when dropped (an open
    /// transaction rolls back).
    pub fn detach(mut self) -> Session {
        self.conn = None;
        self.session
            .take()
            .unwrap_or_else(|| unreachable!("a pooled session is only taken when dropped"))
    }
}

impl Drop for PooledSession {
    fn drop(&mut self) {
        let (Some(session), Some(conn)) = (self.session.take(), self.conn.take()) else {
            return;
        };
        if session.is_closed() || session.in_transaction() || session.busy() {
            return;
        }
        let mut st = lock(&self.inner.state);
        if !st.closed && st.idle.len() < self.inner.pool.max_idle {
            st.idle.push(Idle { conn, session });
        }
    }
}
