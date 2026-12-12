//! Leadership events: when this node stops leading a tenant's unit, the
//! tenant's sessions here close at their next safe point, so their clients
//! reconnect (through any node) to where the tenant is now served.
//!
//! Sessions in the [`SessionTable`] (MySQL, MariaDB, Bolt) are marked with
//! [`CloseReason::Moved`]; front ends without table sessions (Redis,
//! MongoDB) hold a [`Watched`] and select on [`Watched::moved`] while they
//! wait for the client's next command. Kafka and AMQP connections are not
//! closed: Kafka clients follow `NOT_LEADER_OR_FOLLOWER` and Metadata, and
//! AMQP connections end with their queue owners.
//!
//! The same loop closes every session here while the node serves nothing
//! because of its clock (SE1610, `ops::clock::not_serving`): table sessions
//! get [`CloseReason::ClockOffset`] (withdrawn if the node serves again
//! before they close), [`Watched`] connections are closed. Kafka and AMQP
//! connections stay: their units are led elsewhere once the node has handed
//! them away.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use sprig_common::CancellationToken;
use sprig_common::ids::TenantId;

use crate::node_engine::{self, UnitLeader};
use crate::session::{CloseReason, SessionTable};

/// How often the watcher looks.
const EVERY: Duration = Duration::from_millis(200);

/// How long a replica may know no leader of a tenant's unit before the
/// tenant's sessions here close too: longer than an election takes, so
/// only a node cut off from the others (or a unit without a majority)
/// sends its clients elsewhere.
const LEADERLESS_CLOSE: Duration = Duration::from_secs(3);

#[derive(Default)]
struct Registry {
    next: AtomicU64,
    open: Mutex<HashMap<u64, (u64, CancellationToken)>>,
}

/// Wakes the watcher before its next look (a planned leadership hand-off
/// here just finished).
static NUDGE: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Makes the watcher look now: called right after this node handed a
/// unit's leadership away on purpose, so the tenant's sessions here close
/// at once instead of at the next look.
pub fn nudge() {
    NUDGE.notify_one();
}

fn registry() -> &'static Registry {
    static R: OnceLock<Registry> = OnceLock::new();
    R.get_or_init(Registry::default)
}

/// A connection of a tenant served here, outside the session table; closed
/// (cancelled) when this node stops leading the tenant's unit. Dropping it
/// unregisters the connection.
#[derive(Debug)]
pub struct Watched {
    id: u64,
    moved: CancellationToken,
}

impl Watched {
    /// Registers a connection of `tenant`.
    #[must_use]
    pub fn new(tenant: u64) -> Self {
        let r = registry();
        let id = r.next.fetch_add(1, Ordering::Relaxed);
        let moved = CancellationToken::new();
        r.open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, (tenant, moved.clone()));
        Self { id, moved }
    }

    /// Resolves once the tenant's unit is led elsewhere.
    pub async fn moved(&self) {
        self.moved.cancelled().await;
    }

    /// Whether the tenant's unit is led elsewhere now.
    #[must_use]
    pub fn is_moved(&self) -> bool {
        self.moved.is_cancelled()
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        registry()
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.id);
    }
}

/// The tenants of [`Watched`] connections open here.
#[must_use]
pub fn watched_tenants() -> BTreeSet<u64> {
    registry()
        .open
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .values()
        .filter(|(_, c)| !c.is_cancelled())
        .map(|(t, _)| *t)
        .collect()
}

/// Closes every [`Watched`] connection of `tenant` here (an unfinished
/// restore holds it, SE1960). Returns how many.
pub fn close_watched(tenant: u64) -> usize {
    let open: Vec<CancellationToken> = registry()
        .open
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .values()
        .filter(|(t, c)| *t == tenant && !c.is_cancelled())
        .map(|(_, c)| c.clone())
        .collect();
    for c in &open {
        c.cancel();
    }
    open.len()
}

/// Whether this node has lost `tenant`'s unit to another node (an election
/// in progress, or the node not knowing yet, doesn't count).
fn led_elsewhere(tenant: u64, me: u64) -> bool {
    matches!(node_engine::tenant_leader(tenant), UnitLeader::Node(n) if n != me)
}

/// Starts the watcher on a replicated node (no-op otherwise).
pub fn start(sessions: Arc<SessionTable>, stop: CancellationToken) {
    let Some(me) = node_engine::raft_id_from_env() else {
        return;
    };
    tokio::spawn(async move {
        let mut leaderless: HashMap<u64, std::time::Instant> = HashMap::new();
        let mut clock_stop = false;
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(EVERY) => {}
                () = NUDGE.notified() => {}
            }
            clock_stop = clock_sessions(&sessions, clock_stop);
            let mut tenants: BTreeSet<u64> = sessions.tenants().into_iter().map(|t| t.0).collect();
            let open: Vec<(u64, CancellationToken)> = registry()
                .open
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .values()
                .filter(|(_, c)| !c.is_cancelled())
                .cloned()
                .collect();
            tenants.extend(open.iter().map(|(t, _)| *t));
            leaderless.retain(|t, _| tenants.contains(t));
            for t in tenants {
                if t == 0 {
                    continue;
                }
                // Led elsewhere, or no leader known here for a while (this
                // node is cut off): either way the sessions go.
                let gone = if super::leaderless_here(t) {
                    let since = *leaderless.entry(t).or_insert_with(std::time::Instant::now);
                    since.elapsed() >= LEADERLESS_CLOSE
                } else {
                    leaderless.remove(&t);
                    led_elsewhere(t, me)
                };
                if !gone {
                    continue;
                }
                // SQL sessions of a tenant served on any node stay (SE1628);
                // a node cut off from the others still sends them away.
                let keep_sql = !super::leaderless_here(t)
                    && super::anywhere(t, crate::frontend::Protocol::MySql84);
                let n = sessions.close_moved_but(TenantId(t), keep_sql);
                let mut m = 0;
                for (_, c) in open.iter().filter(|(ot, _)| *ot == t) {
                    c.cancel();
                    m += 1;
                }
                if n + m > 0 {
                    metrics::counter!("sprig_node_sessions_moved_total").increment((n + m) as u64);
                    tracing::info!(
                        tenant = t,
                        sessions = n + m,
                        "tenant's unit is led elsewhere now: its sessions here close at their next safe point"
                    );
                }
            }
        }
    });
}

/// The clock stop's part (SE1610): while this node serves nothing, every
/// session here is asked to close at its next command and every
/// [`Watched`] connection is closed; when it serves again, the marks not
/// acted on yet are withdrawn. `was` is the last look's state; returns this
/// one's.
fn clock_sessions(sessions: &SessionTable, was: bool) -> bool {
    let now = crate::ops::clock::not_serving();
    if now {
        let open: Vec<CancellationToken> = registry()
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|(_, c)| !c.is_cancelled())
            .map(|(_, c)| c.clone())
            .collect();
        for c in &open {
            c.cancel();
        }
        let n = sessions.close_for_clock() + open.len();
        if n > 0 {
            metrics::counter!("sprig_node_sessions_closed_clock_total").increment(n as u64);
            tracing::warn!(
                sessions = n,
                "this node serves nothing (its clock): its sessions close at their next statement"
            );
        }
    } else if was {
        let n = sessions.withdraw_clock();
        if n > 0 {
            tracing::info!(
                sessions = n,
                "this node serves again: sessions not closed yet stay open"
            );
        }
    }
    now
}

/// The close reason sessions get (for front ends that print it).
#[must_use]
pub fn reason() -> CloseReason {
    CloseReason::Moved
}
