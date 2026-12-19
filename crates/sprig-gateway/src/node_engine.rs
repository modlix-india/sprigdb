//! The node's storage engine: one [`Engine`] per process, shared by every
//! front end whose data lives on it (engine-backed SQL databases and Redis
//! databases).
//!
//! It opens on first use, from the environment:
//! - `SPRIGDB_ENGINE_DIR`: its directory (RocksDB and its commit log),
//!   default `/var/lib/sprigdb/engine`;
//! - `SPRIGDB_ENGINE_STORE`: `rocks` (default) or `mem` (an in-memory store
//!   rebuilt from the log at start; for tests);
//! - `SPRIGDB_ENGINE_MB`: its memory in MiB; default 40% of the process's
//!   cgroup memory limit when it has one (a `systemd-run -p MemoryMax`
//!   unit, a pod's limit), else 1,024 (SE680). A value above 60% of the
//!   limit is used but warned about: the engine's budget is its cache,
//!   memtables and pools, and the rest of the process (sessions, the Raft
//!   log, the allocators' slack) needs the remainder;
//! - `SPRIGDB_ENGINE_RAFT_ID` and `SPRIGDB_ENGINE_RAFT_PEERS`: when both are
//!   set, this node is one replica of several: every tenant's unit commits
//!   through Raft with the listed nodes as its voters (a majority synced),
//!   and the engine opens at start, not on first use, so the node takes
//!   part in replication without clients. `PEERS` lists every member,
//!   this one included: `1=10.0.0.11:26171,2=10.0.0.12:26171,...`.
//!   `SPRIGDB_ENGINE_RAFT_LISTEN` is the address the Raft listener binds
//!   (default: this node's own entry). Unset: one node, as before.
//! - `SPRIGDB_ENGINE_STREAM_GROUPS`: on a replicated node, the partition
//!   groups per tenant: a number, or `auto` (the default): one group per
//!   replica where the Raft log writer thread is on, else `0` (every
//!   partition in its tenant's unit). With `n` groups, partition `p` of a
//!   stream commits through its tenant's group unit `p % n`, each group's
//!   leader preferably on a different replica, so Kafka writes spread over
//!   the nodes. Groups pay only with the writer thread: without it each
//!   node's one Raft loop syncs for a group it leads and groups it follows
//!   in turn. A stream log keeps the groups it was written with. Every
//!   replica must use the same value (and the same writer-thread setting
//!   under `auto`).
//! - `SPRIGDB_ENGINE_RAFT_LOG_THREAD`: on a replicated node, the Raft
//!   log's writes and syncs run on a thread of their own, so the Raft loop
//!   keeps stepping groups (and answering) while a sync runs, and writes
//!   queued meanwhile share the next sync (default `true`; `false` writes
//!   on the loop, as before).
//! - `SPRIGDB_ENGINE_RAFT_RESTORE_THREAD`: on a replicated node, a unit's
//!   snapshot that arrived as a file is restored on a thread of its own,
//!   so the Raft loop goes on with the node's other units meanwhile
//!   (default `true`; `false` restores it on the loop, as before SE1134).
//! - `SPRIGDB_ENGINE_STREAM_WRITE_ONCE`: on a replicated node, each stream
//!   append's batch is written once: the Raft log keeps it in a note blob
//!   file (`<engine dir>/raft-notes`) with only a reference in the log, and
//!   the stream's segments refer to the same bytes instead of copying them
//!   (default `true`; `false` writes the batch into both, as before; blobs
//!   already written are still read).
//! - `SPRIGDB_ENGINE_BLOB_POOL_FILES`, `SPRIGDB_ENGINE_BLOB_POOL_MAX_FILES`,
//!   `SPRIGDB_ENGINE_BLOB_POOL_MB_S`: a note blob file (64 MiB) that no log
//!   entry or segment needs any more is kept in a pool and written again in
//!   place, so the syncs of a stream append don't wait for a file system
//!   journal commit (SE1450). The node writes `..._FILES` pool files of
//!   zeros ahead while no stream append has come for 2 s, at most
//!   `..._MB_S` MiB/s, so a fresh node gains too (default 32, about
//!   2 GiB; `0` writes none ahead); the pool keeps at most `..._MAX_FILES`
//!   files, freed and written ahead together (default 32, about 2 GiB;
//!   `0`: freed files are deleted, as before). Default pace 32 MiB/s.
//! - `SPRIGDB_ENGINE_STREAM_COMPRESS`: a stream batch that arrives
//!   uncompressed goes into the log LZ4-compressed when that makes it an
//!   eighth smaller (default `true`; `false` stores it as it arrives).
//!   Batches a client compressed are always stored as they arrive.
//! - `SPRIGDB_ENGINE_PLACEMENT` (default on, SE1619): on a replicated
//!   node, each tenant's unit lives on the three nodes its unit descriptor
//!   names (the controller places it when it creates the tenant), not on
//!   every node: this node starts a unit's group only where the descriptor
//!   lists it, prefers the descriptor's home node as the unit's leader, and
//!   refuses reads and writes of units placed elsewhere as retryable
//!   (39110). Tenants made while it was off are adopted where they are
//!   (SE1618). `off` (or `false`, `0`, `no`): every node holds every tenant
//!   unit, as before SE1619. Every replica must use the same value.
//! - `SPRIGDB_ENGINE_SHARD_PLACEMENT=own` (S1b, with placement on): a split
//!   or merge writes each new shard unit a descriptor of its own (a copy of
//!   the one its source follows) once it cuts over, so re-replication,
//!   read copies and the balancer's moves treat it as a unit of its own and
//!   a table's shards can live on different nodes; a retired shard source
//!   loses its own. `tenant` (the default): new shards follow their
//!   tenant's descriptor and are led on its home, as before (SE584). Any
//!   node honours descriptors it finds either way.
//! - `SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT=own` (SE1652, with placement
//!   on): each of a tenant's partition groups gets a descriptor of its own
//!   (a copy of its tenant's, written by the tenant's leader once the group
//!   runs on the tenant's voters; `ops::groups`), so moves, homes,
//!   re-replication and the balancer place it as a unit of its own and a
//!   topic's partitions spread past the tenant's three voters. `tenant`
//!   (the default): groups follow their tenant's descriptor (SE227).
//! - `SPRIGDB_ENGINE_SHARD_LEADERS`: where a sharded table's shard units are
//!   led: `home` (the default) on the tenant's home, `spread` over the
//!   tenant's own voters (SE1600; module `shard_leaders`, with its damping,
//!   `SPRIGDB_ENGINE_SHARD_LEADER_HOLD_MS`). Every replica must use the same
//!   value.
//! - `SPRIGDB_ENGINE_FAILURE_DOMAIN`: this node's failure domain (rack or
//!   zone) for placement: a unit's voters sit in distinct domains. Unset:
//!   a domain of its own.
//! - `SPRIGDB_ENGINE_RAFT_TLS_DIR`: on a replicated node, a directory with
//!   the internal CA (`ca.pem`) and this node's certificate and key
//!   (`node.pem`, `node-key.pem`); the certificate names the node
//!   (subjectAltName `node-<raft id>`). Set, Raft traffic uses mutual TLS
//!   with node identity: a node dials only the node it means and accepts
//!   frames only from the node a peer's certificate names. Unset, a node
//!   that replicates refuses to start: without it Raft is plain TCP, and
//!   whoever reaches the port can send votes, appends and snapshots for
//!   any tenant's group.
//! - `SPRIGDB_ENGINE_INSECURE_CLUSTER=true`: development and test clusters
//!   only: lets a node replicate over that plain, unauthenticated TCP.
//! - `SPRIGDB_ENGINE_RAFT_TRANSPORT=peer`: Raft traffic arrives on the
//!   peer listener instead of a listener of its own; then
//!   `SPRIGDB_ENGINE_RAFT_PEERS` names every node's peer listener. A Raft
//!   connection offers its own ALPN protocol over TLS (or a preface in
//!   plaintext), and the peer listener hands it to the transport; the
//!   bytes, node identity and revocation are the same. `tcp` (the
//!   default): its own listener, as before.
//! - `SPRIGDB_ENGINE_RAFT_TLS_ISSUED=on`: the files in that directory come
//!   from the internal CA (`crate::node_certs`): the node makes its key,
//!   the controller issues and renews its certificate, and the transport
//!   reloads renewed ones and drops revoked peers without a restart.
//! - `SPRIGDB_ENGINE_RAFT_SYNC_PIPELINE`: with the log writer thread, how
//!   many syncs of the Raft log may run at once while the thread goes on
//!   writing (default 8; 0 on macOS, where each sync flushes the whole
//!   drive): a write counts as persisted once a sync that began after it
//!   has returned, and every earlier write counts too. `0` writes and syncs
//!   one after another, as before.
//! - `SPRIGDB_ENGINE_SIM_SYNC_US` (benchmarks only): every log sync in the
//!   process sleeps this many microseconds instead of reaching the disk, so
//!   nothing is durable; `SPRIGDB_ENGINE_SIM_SYNC_SERIAL=true` runs them one
//!   at a time, each covering every sync that waited for it (a journaling
//!   file system's commits).
//! - `SPRIGDB_ENGINE_RAFT_JOIN=true`: this node replaces a lost replica.
//!   It starts with no units of its own and takes each unit only from the
//!   unit's leader, once an operator runs `sprigctl engine replace-replica`
//!   (the route [`REPLACE_PATH`] on a surviving gateway).
//! - `SPRIGDB_ENGINE_RAFT_CUT_FILE`: fault tests only. A file this node
//!   reads every 100 ms: the Raft ids it lists (comma- or space-separated)
//!   are cut off, as a network partition would cut them: frames to them
//!   aren't sent and frames from them are dropped. An empty or missing
//!   file heals every link. Unset (always, outside fault tests): no cuts.
//! - `SPRIGDB_TEST_LINK_DELAY_FILE`: test clusters only (with
//!   `SPRIGDB_ENGINE_INSECURE_CLUSTER=true`). A file of one-way delays per
//!   peer (`<raft id> <ms>`, `<host>:<port> <ms>`), re-read every 100 ms:
//!   Raft frames and peer gRPC calls to a listed peer wait that long
//!   (`sprig_common::link_delay`). Unset: the transport isn't wrapped.
//! - `SPRIGDB_TEST_HOLD_APPLY_FILE`: test clusters only. A file of unit
//!   ids, re-read every 100 ms: this node holds back each listed unit's
//!   apply (its copy goes on storing the unit's entries but applies none),
//!   as a copy cut off from its apply (SE2569). Unset: nothing is held.
//!
//! If it can't open, every caller gets the same error, naming the
//! directory; nothing falls back to MariaDB.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use sprig_common::time::SystemClock;
use sprig_common::{Result, SprigError};
use sprig_engine::log::{Durability, SyncMode};
use sprig_engine::{Engine, EngineConfig, StoreKind};

pub mod shard_leaders;

/// The variable naming the engine's directory.
pub const DIR_VAR: &str = "SPRIGDB_ENGINE_DIR";
/// The variable choosing the engine's store (`rocks` or `mem`).
pub const STORE_VAR: &str = "SPRIGDB_ENGINE_STORE";
/// The variable giving the engine's memory, in MiB.
pub const MB_VAR: &str = "SPRIGDB_ENGINE_MB";
/// The variable giving this node's Raft id (1..N).
pub const RAFT_ID_VAR: &str = "SPRIGDB_ENGINE_RAFT_ID";
/// The variable listing every replica: `<id>=<host:port>,...`.
pub const RAFT_PEERS_VAR: &str = "SPRIGDB_ENGINE_RAFT_PEERS";
/// The variable giving the address this node's Raft listener binds.
pub const RAFT_LISTEN_VAR: &str = "SPRIGDB_ENGINE_RAFT_LISTEN";
/// The variable saying this node joins as a replacement replica.
pub const RAFT_JOIN_VAR: &str = "SPRIGDB_ENGINE_RAFT_JOIN";
/// The variable giving the partition groups per tenant on a replicated
/// node.
pub const STREAM_GROUPS_VAR: &str = "SPRIGDB_ENGINE_STREAM_GROUPS";
/// The variable that turns the Raft log writer thread off (`false`).
pub const RAFT_LOG_THREAD_VAR: &str = "SPRIGDB_ENGINE_RAFT_LOG_THREAD";
/// The variable that turns the Raft apply threads off (`false`): the
/// driver applies committed entries itself, as before SE1090.
pub const RAFT_APPLY_THREAD_VAR: &str = "SPRIGDB_ENGINE_RAFT_APPLY_THREAD";
/// The variable that turns restoring snapshots off the driver off
/// (`false`): a follower restores a unit's snapshot on its Raft driver, as
/// before SE1134.
pub const RAFT_RESTORE_THREAD_VAR: &str = "SPRIGDB_ENGINE_RAFT_RESTORE_THREAD";
/// The variable that turns writing stream appends once off (`false`).
pub const STREAM_WRITE_ONCE_VAR: &str = "SPRIGDB_ENGINE_STREAM_WRITE_ONCE";
/// Note blob pool files written ahead while idle (SE1450).
pub const BLOB_POOL_FILES_VAR: &str = "SPRIGDB_ENGINE_BLOB_POOL_FILES";
/// Note blob pool files kept at most (SE1450).
pub const BLOB_POOL_MAX_FILES_VAR: &str = "SPRIGDB_ENGINE_BLOB_POOL_MAX_FILES";
/// The pace of writing note blob pool files ahead, MiB/s (SE1450).
pub const BLOB_POOL_MB_S_VAR: &str = "SPRIGDB_ENGINE_BLOB_POOL_MB_S";
/// The variable that turns LZ4 on uncompressed stream batches off
/// (`false`).
pub const STREAM_COMPRESS_VAR: &str = "SPRIGDB_ENGINE_STREAM_COMPRESS";
/// The variable that places each tenant's unit on the nodes its
/// descriptor names (`on`, the default since SE1619) instead of every node
/// (`off`).
pub const PLACEMENT_VAR: &str = "SPRIGDB_ENGINE_PLACEMENT";
/// The variable naming this node's failure domain.
pub const FAILURE_DOMAIN_VAR: &str = "SPRIGDB_ENGINE_FAILURE_DOMAIN";
/// The variable naming the directory of the Raft transport's certificates.
pub const RAFT_TLS_DIR_VAR: &str = "SPRIGDB_ENGINE_RAFT_TLS_DIR";
/// The variable choosing where Raft traffic arrives: `tcp` (the default,
/// its own listener) or `peer` (the peer listener).
pub const RAFT_TRANSPORT_VAR: &str = "SPRIGDB_ENGINE_RAFT_TRANSPORT";

/// `true` lets a replicated node run without mutual TLS on its Raft
/// traffic (development and test clusters).
pub const INSECURE_CLUSTER_VAR: &str = "SPRIGDB_ENGINE_INSECURE_CLUSTER";

/// Test clusters only (with [`INSECURE_CLUSTER_VAR`]` = true`): the Raft
/// node's clock stands still while the process is stopped (SIGSTOP), as a
/// VM guest's clocks do across its host's stop and resume, for live tests
/// of leases on a frozen leader (SE1821). `counter`: its cycle counter keeps
/// counting (an x86 TSC on a plain KVM stop); `nocounter`: no second clock.
pub const TEST_RAFT_CLOCK_FREEZE_VAR: &str = "SPRIGDB_TEST_RAFT_CLOCK_FREEZE";

/// The Raft node's clock: the system's, or a test cluster's freezing one
/// ([`TEST_RAFT_CLOCK_FREEZE_VAR`]).
fn raft_clock() -> Arc<dyn sprig_common::time::Clock> {
    let counter = match std::env::var(TEST_RAFT_CLOCK_FREEZE_VAR)
        .ok()
        .as_deref()
        .map(str::trim)
    {
        Some("counter") => true,
        Some("nocounter") => false,
        _ => return Arc::new(SystemClock),
    };
    if !std::env::var(INSECURE_CLUSTER_VAR).is_ok_and(|v| v.trim().eq_ignore_ascii_case("true")) {
        tracing::warn!(
            "{TEST_RAFT_CLOCK_FREEZE_VAR} ignored: test clusters only ({INSECURE_CLUSTER_VAR}=true)"
        );
        return Arc::new(SystemClock);
    }
    tracing::warn!(
        counter,
        "test cluster: the Raft clock stands still while this process is stopped"
    );
    FreezingClock::start(counter)
}

/// [`TEST_RAFT_CLOCK_FREEZE_VAR`]'s clock: the monotonic and wall clocks
/// minus every stretch of more than [`FreezingClock::GAP`] in which nothing
/// of the process ran (a ticker thread reads it every 2 ms). The first
/// reading after a stop takes the stretch out before anyone sees it, so the
/// clock never goes back.
struct FreezingClock {
    base: std::time::Instant,
    /// Nanoseconds since `base` last seen, and not counted.
    seen: std::sync::atomic::AtomicU64,
    lost: std::sync::atomic::AtomicU64,
    gap_lock: std::sync::Mutex<()>,
    counter: bool,
}

impl FreezingClock {
    const GAP: std::time::Duration = std::time::Duration::from_millis(300);

    fn start(counter: bool) -> Arc<dyn sprig_common::time::Clock> {
        let c = Arc::new(Self {
            base: std::time::Instant::now(),
            seen: std::sync::atomic::AtomicU64::new(0),
            lost: std::sync::atomic::AtomicU64::new(0),
            gap_lock: std::sync::Mutex::new(()),
            counter,
        });
        let w = Arc::downgrade(&c);
        let _ = std::thread::Builder::new()
            .name("raft-test-clock".into())
            .spawn(move || {
                while let Some(c) = w.upgrade() {
                    let _ = sprig_common::time::Clock::now(&*c);
                    drop(c);
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
            });
        c
    }

    fn real_ns(&self) -> u64 {
        u64::try_from(self.base.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    /// Nanoseconds not counted, after taking out a stop that ends now.
    fn lost_ns(&self) -> u64 {
        use std::sync::atomic::Ordering::SeqCst;
        let real = self.real_ns();
        let gap = u64::try_from(Self::GAP.as_nanos()).unwrap_or(u64::MAX);
        if real.saturating_sub(self.seen.load(SeqCst)) > gap {
            let _g = self
                .gap_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let seen = self.seen.load(SeqCst);
            if real.saturating_sub(seen) > gap {
                self.lost.fetch_add(real - seen, SeqCst);
                self.seen.store(real, SeqCst);
            }
        } else {
            self.seen.fetch_max(real, SeqCst);
        }
        self.lost.load(SeqCst)
    }
}

impl sprig_common::time::Clock for FreezingClock {
    fn now(&self) -> std::time::Instant {
        let lost = self.lost_ns();
        let real = self.base + self.base.elapsed();
        real.checked_sub(std::time::Duration::from_nanos(lost))
            .unwrap_or(self.base)
    }
    fn wall(&self) -> std::time::SystemTime {
        let lost = std::time::Duration::from_nanos(self.lost_ns());
        std::time::SystemTime::now() - lost
    }
    fn stop_sources(&self) -> sprig_common::time::StopSources {
        sprig_common::time::StopSources {
            // A frozen VM's boot time stands still too.
            boot: None,
            counter: if self.counter {
                sprig_common::time::Clock::stop_sources(&SystemClock).counter
            } else {
                None
            },
        }
    }
}

/// Why a node with replication settings `r` may not start: it would take
/// Raft traffic over plain TCP from anyone who reaches its port (`tls`:
/// [`RAFT_TLS_DIR_VAR`] is set), and nobody asked for that by name.
/// `None` with mutual TLS, with [`INSECURE_CLUSTER_VAR`] set to `true`,
/// and for one node alone that listens on a loopback address.
fn plain_raft_refused(
    r: &RaftSetup,
    tls: bool,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<Option<String>> {
    let insecure = match lookup(INSECURE_CLUSTER_VAR)
        .map(|v| v.trim().to_ascii_lowercase())
        .as_deref()
    {
        None | Some("" | "false" | "0" | "no" | "off") => false,
        Some("true" | "1" | "yes" | "on") => true,
        Some(other) => {
            return Err(SprigError::internal(format!(
                "{INSECURE_CLUSTER_VAR} must be true or false, not '{other}'"
            )));
        }
    };
    if tls || insecure {
        return Ok(None);
    }
    let others = r.peers.iter().filter(|(p, _)| *p != r.id).count();
    if others == 0 && !r.join && r.listen.ip().is_loopback() {
        return Ok(None);
    }
    Ok(Some(format!(
        "this node would replicate with {others} other node(s), listening on {}, over plain \
         TCP that nothing authenticates: set {RAFT_TLS_DIR_VAR} (mutual TLS with node \
         certificates; SPRIGDB_ENGINE_RAFT_TLS_ISSUED=on has the controller's internal CA issue \
         them), or, on a development or test cluster only, {INSECURE_CLUSTER_VAR}=true",
        r.listen
    )))
}

/// Whether Raft traffic arrives on the peer listener ([`RAFT_TRANSPORT_VAR`]).
fn raft_on_peer_from(lookup: impl Fn(&str) -> Option<String>) -> Result<bool> {
    match lookup(RAFT_TRANSPORT_VAR)
        .map(|v| v.trim().to_ascii_lowercase())
        .as_deref()
    {
        None | Some("" | "tcp") => Ok(false),
        Some("peer") => Ok(true),
        Some(other) => Err(SprigError::internal(format!(
            "{RAFT_TRANSPORT_VAR} must be tcp or peer, not '{other}'"
        ))),
    }
}

/// The variable naming a fault test's file of Raft ids to cut off.
pub const RAFT_CUT_FILE_VAR: &str = "SPRIGDB_ENGINE_RAFT_CUT_FILE";

/// The Raft ids listed in a cut file's text.
fn cut_ids(text: &str) -> std::collections::BTreeSet<u64> {
    text.split(|c: char| c == ',' || c.is_whitespace())
        .filter_map(|t| t.trim().parse().ok())
        .collect()
}

/// For fault tests ([`RAFT_CUT_FILE_VAR`]): keeps `transport`'s cut links
/// equal to the file's list.
fn follow_cut_file(transport: Arc<sprig_raft::tcp::TcpTransport>) {
    let Ok(path) = std::env::var(RAFT_CUT_FILE_VAR) else {
        return;
    };
    let spawned = std::thread::Builder::new()
        .name("sprig-raft-cut".into())
        .spawn(move || {
            loop {
                let want = std::fs::read_to_string(&path)
                    .map(|t| cut_ids(&t))
                    .unwrap_or_default();
                if want != transport.cut() {
                    tracing::warn!(cut = ?want, "engine: fault test: raft links cut off");
                    transport.set_cut(want);
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        });
    if let Err(e) = spawned {
        tracing::warn!(error = %e, "engine: the raft cut file isn't followed");
    }
}

/// Test clusters only (with [`INSECURE_CLUSTER_VAR`]` = true`): a file of
/// unit ids whose apply this node holds back (SE2569's live test of a stale
/// reference copy).
pub const TEST_HOLD_APPLY_FILE_VAR: &str = "SPRIGDB_TEST_HOLD_APPLY_FILE";

/// For live tests ([`TEST_HOLD_APPLY_FILE_VAR`]): every 100 ms, this node
/// holds back the apply of each unit the file lists
/// (`sprig_raft::Node::hold_apply`) and lets go of those no longer listed;
/// an empty or missing file holds nothing. A unit not here yet is held once
/// its replica starts.
fn follow_hold_apply_file() {
    let Ok(path) = std::env::var(TEST_HOLD_APPLY_FILE_VAR) else {
        return;
    };
    if !std::env::var(INSECURE_CLUSTER_VAR).is_ok_and(|v| v.trim().eq_ignore_ascii_case("true")) {
        tracing::warn!(
            "{TEST_HOLD_APPLY_FILE_VAR} ignored: test clusters only ({INSECURE_CLUSTER_VAR}=true)"
        );
        return;
    }
    let spawned = std::thread::Builder::new()
        .name("sprig-hold-apply".into())
        .spawn(move || {
            let mut held = std::collections::BTreeSet::new();
            loop {
                let want = std::fs::read_to_string(&path)
                    .map(|t| cut_ids(&t))
                    .unwrap_or_default();
                if let Some(node) = raft_node() {
                    for u in want.difference(&held).copied().collect::<Vec<_>>() {
                        if node.hold_apply(u, true) {
                            tracing::warn!(
                                unit = u,
                                "engine: live test: this node holds back the unit's apply"
                            );
                            held.insert(u);
                        }
                    }
                    for u in held.difference(&want).copied().collect::<Vec<_>>() {
                        let _ = node.hold_apply(u, false);
                        tracing::warn!(
                            unit = u,
                            "engine: live test: this node applies the unit again"
                        );
                        held.remove(&u);
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        });
    if let Err(e) = spawned {
        tracing::warn!(error = %e, "engine: the hold-apply file isn't followed");
    }
}

/// The transport the Raft node sends through: `transport` itself, or on a
/// test cluster with `SPRIGDB_TEST_LINK_DELAY_FILE` set, `transport` behind
/// a delay per peer (a WAN between nodes on one machine, SE2109).
fn raft_link_delay(
    id: u64,
    transport: &Arc<sprig_raft::tcp::TcpTransport>,
    handle: &tokio::runtime::Handle,
) -> Arc<dyn sprig_raft::Transport> {
    let inner = Arc::clone(transport) as Arc<dyn sprig_raft::Transport>;
    let Some(delays) = sprig_common::link_delay::active() else {
        return inner;
    };
    tracing::warn!(
        node = id,
        "test cluster: raft frames wait each peer's delay from the link delay file"
    );
    let delays = Arc::clone(delays);
    sprig_raft::transport::delay::DelayTransport::new(inner, handle.clone(), move |to| {
        delays.raft(to)
    })
}

/// The Raft transport's mutual TLS for node `id` from
/// [`RAFT_TLS_DIR_VAR`]; `None` when it isn't set.
fn raft_tls(id: u64) -> Result<Option<sprig_raft::tcp::TlsConfig>> {
    let Some(dir) = std::env::var(RAFT_TLS_DIR_VAR)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
    else {
        return Ok(None);
    };
    let dir = PathBuf::from(dir);
    let read = |name: &str| {
        std::fs::read(dir.join(name)).map_err(|e| {
            SprigError::internal(format!(
                "{RAFT_TLS_DIR_VAR}: {}: {e}",
                dir.join(name).display()
            ))
        })
    };
    sprig_raft::tcp::TlsConfig::node_identity(
        id,
        &read("ca.pem")?,
        &read("node.pem")?,
        &read("node-key.pem")?,
    )
    .map(Some)
    .map_err(|e| SprigError::internal(format!("{RAFT_TLS_DIR_VAR}: {e}")))
}

/// Shard units placed on their own (S1b): `own` or `tenant` (default).
pub const SHARD_PLACEMENT_VAR: &str = "SPRIGDB_ENGINE_SHARD_PLACEMENT";

/// Whether new shard units get descriptors of their own
/// ([`SHARD_PLACEMENT_VAR`] `own`, with placement on).
#[must_use]
pub fn shard_placement_own() -> bool {
    shard_placement_from(|k| std::env::var(k).ok())
}

fn shard_placement_from(lookup: impl Fn(&str) -> Option<String>) -> bool {
    placement_from(&lookup)
        && lookup(SHARD_PLACEMENT_VAR).is_some_and(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "own" | "on" | "true"
            )
        })
}

/// Whether units are placed per tenant on a replicated node
/// ([`PLACEMENT_VAR`]: on unless it says `off`, `false`, `0` or `no`,
/// SE1619).
#[must_use]
pub fn placement_from_env() -> bool {
    placement_from(|k| std::env::var(k).ok())
}

fn placement_from(lookup: impl Fn(&str) -> Option<String>) -> bool {
    matches!(raft_from(&lookup), Ok(Some(_)))
        && !lookup(PLACEMENT_VAR).is_some_and(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "off" | "false" | "0" | "no"
            )
        })
}

/// This node's failure domain ([`FAILURE_DOMAIN_VAR`]), if set.
#[must_use]
pub fn failure_domain_from_env() -> Option<String> {
    std::env::var(FAILURE_DOMAIN_VAR)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

/// The unit descriptors this node follows, when units are placed per
/// tenant (made when the engine opens; filled by [`follow_units`]).
static UNITS: OnceLock<Arc<sprig_catalog::units::UnitDirectory>> = OnceLock::new();

/// The unit descriptors this node follows, when units are placed per
/// tenant.
#[must_use]
pub fn unit_directory() -> Option<Arc<sprig_catalog::units::UnitDirectory>> {
    UNITS.get().cloned()
}

/// The copies this node's DC keeps of descriptors of units homed in other
/// DCs (`standby-units/`, SE2101), with the cluster across DCs and units
/// placed per tenant; followed by `ops::dcs`.
static STANDBY_UNITS: OnceLock<Arc<sprig_catalog::units::UnitDirectory>> = OnceLock::new();

/// The copies of descriptors of units homed in other DCs that this DC
/// keeps (`None` unless the cluster spans DCs and units are placed).
#[must_use]
pub fn standby_directory() -> Option<Arc<sprig_catalog::units::UnitDirectory>> {
    if !crate::ops::dcs::on() || UNITS.get().is_none() {
        return None;
    }
    Some(Arc::clone(
        STANDBY_UNITS.get_or_init(sprig_catalog::units::UnitDirectory::new),
    ))
}

/// On one replica of several: records this node in the DC tier's node
/// registry (`nodes/<raft id>`, retried until it lands), and with units
/// placed per tenant keeps this node's unit descriptors equal to the DC
/// tier's until `stop`, dropping this node's replicas of a tenant's units
/// once its descriptor is deleted (the tenant is gone; also, once at
/// start, those of tenants deleted while this node was down). Does nothing
/// on a one-node engine.
pub fn start_placement(
    dc: Arc<dyn sprig_meta::MetaStore>,
    global: Arc<dyn sprig_meta::MetaStore>,
    stop: sprig_common::CancellationToken,
    gateway_id: String,
    addr: String,
) {
    let Some(id) = raft_id_from_env() else {
        return;
    };
    let rec = sprig_catalog::units::NodeRecord {
        id,
        gateway_id,
        addr,
        raft_addr: raft_from(|k| std::env::var(k).ok())
            .ok()
            .flatten()
            .and_then(|r| {
                r.peers
                    .iter()
                    .find(|(p, _)| *p == r.id)
                    .map(|(_, a)| a.to_string())
            })
            .unwrap_or_default(),
        failure_domain: failure_domain_from_env().unwrap_or_default(),
        placement: placement_from_env(),
        state: "active".to_owned(),
        version: crate::ops::node_version(),
        since_ms: 0,
        reason: String::new(),
        raft_features: vec![sprig_catalog::units::RAFT_SNAPSHOT_CHUNKS.to_owned()],
        // Its DC: the tier it registers in (N3, SE2100).
        dc: crate::ops::dcs::dc_of(dc.as_ref()),
        region: String::new(),
    };
    crate::ops::start(id, &dc, stop.clone());
    // One cluster across DCs (off by default): this node's global record.
    crate::ops::dcs::start(id, &dc, &global, rec.gateway_id.clone(), stop.clone());
    let store = Arc::clone(&dc);
    let until = stop.clone();
    tokio::spawn(async move {
        let mut backoff = std::time::Duration::from_millis(200);
        while !until.is_cancelled() {
            // A draining or removed node keeps that state across its restart.
            match sprig_catalog::units::register_starting_node(store.as_ref(), &rec).await {
                Ok(r) => {
                    crate::ops::nodes::note_own(r);
                    return;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "node registry: this node's record wasn't written; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(std::time::Duration::from_secs(5));
                }
            }
        }
    });
    if let Some(dir) = unit_directory() {
        let _ = DC_STORE.set(Arc::clone(&dc));
        dir.on_removed(|unit| {
            // Only the tenant's own descriptor goes with the tenant. A shard
            // unit's own descriptor that goes (a merge took the shard, or it
            // was folded back) leaves the shard following its tenant's
            // again; the stale-replica sweep drops copies placed nowhere.
            if tenant_of_unit(unit) != unit {
                return;
            }
            // Off the watch's task: dropping clears the units' keys.
            tokio::task::spawn_blocking(move || drop_tenant_units(unit));
        });
        // Tenant units made while placement was off: their leaders write
        // descriptors of where they are (SE1618). Nothing moves.
        tokio::spawn(crate::adopt::follow(
            Arc::clone(&dir),
            Arc::clone(&dc),
            Arc::clone(&global),
            stop.clone(),
        ));
        tokio::spawn(sweep_deleted(
            Arc::clone(&dir),
            Arc::clone(&dc),
            global,
            stop.clone(),
        ));
        // Extra read copies: the leader keeps its units' learners equal to
        // their descriptors'.
        tokio::spawn(crate::read_copies::follow(
            Arc::clone(&dir),
            Arc::clone(&dc),
            stop.clone(),
        ));
        tokio::spawn(dir.follow(dc, stop));
    } else {
        // Every node holds every unit: no descriptor tells it a tenant
        // went, the directory does (`tenant::close_deleted_tenants` drops
        // the units when the entry goes). This catches the tenants deleted
        // while this node was down.
        tokio::spawn(sweep_deleted_unplaced(global, stop));
    }
}

/// [`sweep_deleted`] for a cluster whose nodes hold every unit: once
/// replication runs, drops the units this node holds whose tenant has no
/// directory entry (read linearizably; a tenant's entry is written before
/// anything of its unit).
async fn sweep_deleted_unplaced(
    global: Arc<dyn sprig_meta::MetaStore>,
    stop: sprig_common::CancellationToken,
) {
    let raft = loop {
        if let Some(r) = RAFT.get() {
            break r;
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(std::time::Duration::from_millis(200)) => {}
        }
    };
    let tenants: std::collections::BTreeSet<u64> = raft
        .node
        .node()
        .groups()
        .into_iter()
        .filter(|g| *g < sprig_engine::NODE_UNIT.0)
        .map(tenant_of_unit)
        .filter(|t| *t != 0)
        .collect();
    for t in tenants {
        let Ok(key) = global.tier().key(&format!("tenants/{t}")) else {
            continue;
        };
        if matches!(
            global
                .get(&key, sprig_meta::Consistency::Linearizable)
                .await,
            Ok(None)
        ) {
            let _ = tokio::task::spawn_blocking(move || drop_tenant_units(t)).await;
        }
    }
    // Dropped tenants whose shred a crash cut short (SE2229).
    crate::keys::shred_orphans(global).await;
}

/// The Raft peers this node was started with (`SPRIGDB_ENGINE_RAFT_PEERS`),
/// this node included; empty on a one-node engine.
pub(crate) fn raft_peers() -> Vec<(u64, SocketAddr)> {
    raft_from(|k| std::env::var(k).ok())
        .ok()
        .flatten()
        .map(|r| r.peers)
        .unwrap_or_default()
}

/// Gives the Raft transport the address of node `id` (a node added after
/// this one started). `false` before replication runs.
pub(crate) fn learn_raft_peer(id: u64, addr: SocketAddr) -> bool {
    RAFT.get().is_some_and(|r| {
        r.transport.set_peer(id, addr);
        true
    })
}

/// This node's Raft node, once replication started.
#[must_use]
pub fn raft_node() -> Option<sprig_raft::Node> {
    RAFT.get().map(|r| r.node.node().clone())
}

/// Drops this node's replicas of `tenant`'s units (its own and its
/// partition groups), whose descriptor was deleted with the tenant: each
/// group leaves this node with a tombstone, and the unit's keys here are
/// cleared. Returns how many it dropped.
pub(crate) fn drop_tenant_units(tenant: u64) -> usize {
    let Ok(engine) = engine() else {
        return 0;
    };
    if tenant == 0 {
        return 0;
    }
    let Some(raft) = RAFT.get() else {
        let (n, left) = drop_tenant_data_here(&engine, tenant);
        // Then its data here is shredded (SE2226), once no unit is left.
        crate::keys::shred_here(&engine, tenant, &left);
        return n;
    };
    let node = raft.node.node();
    let idx = engine.data_dir().join("idx").join(format!("u{tenant}"));
    let vidx = engine
        .data_dir()
        .join(crate::engine::vector::ROOT)
        .join(format!("u{tenant}"));
    let snaps = sprig_raft::EngineSnapshots::new(engine.clone());
    let mut n = 0;
    for g in node.groups() {
        if g >= sprig_engine::NODE_UNIT.0 || tenant_of_unit(g) != tenant {
            continue;
        }
        match node.drop_group(g) {
            Ok(true) => {
                n += 1;
                if let Err(e) =
                    sprig_raft::UnitSnapshots::ingest(&snaps, sprig_engine::UnitId(g), 0, &[])
                {
                    tracing::warn!(unit = g, error = %e, "engine: a deleted tenant's unit keys weren't cleared");
                }
                crate::ops::replicate::forget_streams(g);
            }
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(unit = g, error = %e, "engine: a deleted tenant's unit replica wasn't dropped");
            }
        }
    }
    if n > 0 {
        // Its full-text indexes' files (built on every replica as entries
        // apply) go too; nothing reopens them.
        match crate::engine::vector::manager() {
            Some(m) => m.forget_tenant(tenant),
            // Not started yet (the sweep at start): only the files.
            None => {
                if let Err(e) = std::fs::remove_dir_all(&vidx)
                    && e.kind() != std::io::ErrorKind::NotFound
                {
                    tracing::warn!(dir = %vidx.display(), error = %e, "a deleted tenant's vector index files weren't removed");
                }
            }
        }
        match crate::engine::fulltext::manager() {
            Some(m) => m.forget_tenant(tenant),
            // Not started yet (the sweep at start): only the files.
            None => {
                if let Err(e) = std::fs::remove_dir_all(&idx)
                    && e.kind() != std::io::ErrorKind::NotFound
                {
                    tracing::warn!(dir = %idx.display(), error = %e, "a deleted tenant's full-text index files weren't removed");
                }
            }
        }
        tracing::info!(
            tenant,
            units = n,
            "engine: dropped this node's replicas of a deleted tenant's units"
        );
    }
    // Then its data here is shredded (SE2226): refused while a replica
    // of it is still here (a drop that failed; the next pass retries).
    let left: Vec<u64> = node
        .groups()
        .into_iter()
        .filter(|g| *g < sprig_engine::NODE_UNIT.0 && tenant_of_unit(*g) == tenant)
        .collect();
    crate::keys::shred_here(&engine, tenant, &left);
    n
}

/// A one-node engine's half of [`drop_tenant_units`] (SE771): its units
/// are no Raft groups to drop, so each unit of the deleted tenant gets one
/// entry in its own log deleting its key range (the tenant's shards 0 and
/// 1 in its own unit, a shard's range in a shard unit) and its records of
/// XA branches and commits across units (SE2336). Through the log, so
/// a restart replays the deletion rather than the rows. Its full-text index
/// files go too. Returns the units cleared, and the units still holding
/// its data (a clear that failed, or a replicated unit before replication
/// started).
pub(crate) fn drop_tenant_data_here(engine: &Engine, tenant: u64) -> (usize, Vec<u64>) {
    use sprig_engine::keys;
    use sprig_engine::log::Payload;
    use sprig_engine::store::Cf;
    let mut n = 0;
    // Units still holding its data: the shred waits for them (SE2226).
    let mut left = Vec::new();
    for (u, _) in engine.units() {
        if u == sprig_engine::NODE_UNIT || tenant_of_unit(u.0) != tenant {
            continue;
        }
        if engine.is_replicated_unit(u) {
            // Replication hasn't started yet: its drop comes later.
            left.push(u.0);
            continue;
        }
        let ranges = match sprig_engine::shards::shard_of_unit(u) {
            Some((t, shard)) => vec![keys::shard_range(t, shard)],
            None if u.0 == tenant => {
                vec![keys::shard_range(tenant, 0), keys::shard_range(tenant, 1)]
            }
            // A partition group: its records are the stream log's files.
            None => continue,
        };
        let mut p = Payload::new();
        for r in &ranges {
            p.delete_range(Cf::Data, &r.start, r.end.as_deref().unwrap_or_default());
        }
        // No versioned write: a restore to a moment places the drop by its
        // time note (SE2353).
        sprig_engine::log::payload::stamp(&mut p);
        // And the unit's records of XA branches and commits across units,
        // kept beside its applied index rather than in its range (SE2336).
        let done = sprig_engine::txn::delete_dropped_records(engine.store().as_ref(), u.0, &mut p)
            .and_then(|kept| {
                if kept > 0 {
                    tracing::info!(unit = u.0, kept, "engine: a deleted tenant's unit keeps transaction records naming another tenant's units until they resolve");
                }
                engine
                    .consensus()
                    .propose(u, p.into_bytes(), Durability::Local)
            })
            .and_then(|t| t.wait_applied());
        match done {
            Ok(()) => n += 1,
            Err(e) => {
                left.push(u.0);
                tracing::warn!(unit = u.0, error = %e, "engine: a deleted tenant's keys weren't cleared");
            }
        }
    }
    if n > 0 {
        if let Some(m) = crate::engine::fulltext::manager() {
            m.forget_tenant(tenant);
        }
        if let Some(m) = crate::engine::vector::manager() {
            m.forget_tenant(tenant);
        }
        tracing::info!(
            tenant,
            units = n,
            "engine: cleared a deleted tenant's keys on this one-node engine"
        );
    }
    (n, left)
}

/// Once the descriptors are listed: drops the units this node holds whose
/// tenant has neither a descriptor nor a directory entry any more (deleted
/// while this node was down, so no watch told it).
async fn sweep_deleted(
    dir: Arc<sprig_catalog::units::UnitDirectory>,
    dc: Arc<dyn sprig_meta::MetaStore>,
    global: Arc<dyn sprig_meta::MetaStore>,
    stop: sprig_common::CancellationToken,
) {
    while !dir.is_ready() {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(std::time::Duration::from_millis(200)) => {}
        }
    }
    let Some(raft) = RAFT.get() else {
        return;
    };
    let tenants: std::collections::BTreeSet<u64> = raft
        .node
        .node()
        .groups()
        .into_iter()
        .filter(|g| *g < sprig_engine::NODE_UNIT.0)
        .map(tenant_of_unit)
        .filter(|t| {
            *t != 0
                && dir.get(*t).is_none()
                && standby_directory().is_none_or(|s| s.get(*t).is_none())
        })
        .collect();
    for t in tenants {
        // Both read again, linearizably: a tenant being created has its
        // directory entry before its descriptor, and its descriptor
        // before any write to its unit.
        if !matches!(sprig_catalog::units::read(dc.as_ref(), t).await, Ok(None)) {
            continue;
        }
        // A replica this node holds for another DC (a standby, a read copy
        // placed here): kept while this DC keeps a copy of its descriptor
        // (SE2101).
        if !matches!(
            sprig_catalog::units::has_standby_copies(dc.as_ref(), t).await,
            Ok(false)
        ) {
            continue;
        }
        let Ok(key) = global.tier().key(&format!("tenants/{t}")) else {
            continue;
        };
        if matches!(
            global
                .get(&key, sprig_meta::Consistency::Linearizable)
                .await,
            Ok(None)
        ) {
            let _ = tokio::task::spawn_blocking(move || drop_tenant_units(t)).await;
        }
    }
    // Dropped tenants whose shred a crash cut short (SE2229).
    crate::keys::shred_orphans(global).await;
}

/// The peer service's client identity (`[tls]`), for catalog
/// transactions this node sends to another node's peer service.
static PEER_PEMS: OnceLock<Option<sprig_catalog::records::remote::PeerPems>> = OnceLock::new();

/// Records this process's peer identity (`None`: plaintext, development).
/// Call once at start, before the first catalog write.
pub fn set_peer_pems(p: Option<sprig_catalog::records::remote::PeerPems>) {
    let _ = PEER_PEMS.set(p);
}

/// The peer identity [`set_peer_pems`] recorded.
#[must_use]
pub fn peer_pems() -> Option<sprig_catalog::records::remote::PeerPems> {
    PEER_PEMS.get().cloned().flatten()
}

/// The DC tier, for reading a descriptor the watch hasn't delivered yet.
static DC_STORE: OnceLock<Arc<dyn sprig_meta::MetaStore>> = OnceLock::new();

/// Makes sure the directory knows `tenant`'s descriptor: when the watch
/// hasn't delivered it yet (a tenant created a moment ago), reads it from
/// the DC tier. Returns `Some(false)` only when that read found none.
async fn know_unit(tenant: u64) -> Option<bool> {
    let (Some(dir), Some(dc)) = (unit_directory(), DC_STORE.get()) else {
        return None;
    };
    if dir.get(tenant).is_some() {
        return Some(true);
    }
    match sprig_catalog::units::read(dc.as_ref(), tenant).await {
        Ok(Some(d)) => {
            dir.put(d);
            Some(true)
        }
        Ok(None) => Some(false),
        Err(e) => {
            tracing::debug!(tenant, error = %e, "unit descriptor unreadable");
            None
        }
    }
}

/// The tenant a unit belongs to: its own, a partition group's tenant, or
/// a shard's (a table split into units of its own; such a unit follows its
/// tenant's descriptor, as partition groups do, and is led on its home).
pub(crate) fn tenant_of_unit(unit: u64) -> u64 {
    if let Some((t, _)) = sprig_engine::shards::shard_of_unit(sprig_engine::UnitId(unit)) {
        return t;
    }
    sprig_streams::seg::group_of_unit(unit).map_or(unit, |(t, _)| t)
}

/// The unit whose descriptor `unit` follows: its own when it has one (a
/// shard unit placed on its own, S1b), else its tenant's (the tenant's own
/// unit, its partition groups, and shard units placed with the tenant).
pub(crate) fn placed_by(dir: &sprig_catalog::units::UnitDirectory, unit: u64) -> u64 {
    if dir.get(unit).is_some_and(|d| d.unit == unit) {
        unit
    } else {
        tenant_of_unit(unit)
    }
}

/// The descriptor `unit` follows ([`placed_by`]).
pub(crate) fn descriptor_of(
    dir: &sprig_catalog::units::UnitDirectory,
    unit: u64,
) -> Option<sprig_catalog::units::UnitDescriptor> {
    dir.get(placed_by(dir, unit))
}

/// Where a unit starts, from the descriptors: its own or its tenant's voters; tenant
/// 0's (data no tenant owns) on every node; anything else not known yet.
/// A unit not known yet has its descriptor read from the DC tier on
/// `rt` (once per tenant every 2 s at most): a new tenant's home node
/// campaigns as soon as the descriptor is written, which can be before
/// this node's watch delivers it, and its next try then finds this node
/// ready to vote.
fn placement_of(
    dir: &sprig_catalog::units::UnitDirectory,
    unit: u64,
    rt: &tokio::runtime::Handle,
) -> sprig_raft::UnitPlacement {
    let tenant = tenant_of_unit(unit);
    match descriptor_of(dir, unit) {
        Some(d) => sprig_raft::UnitPlacement::Voters(d.voters),
        None if tenant == 0 => sprig_raft::UnitPlacement::Static,
        None => {
            if unit < sprig_engine::NODE_UNIT.0 && fetch_due(tenant) {
                rt.spawn(async move {
                    know_unit(tenant).await;
                });
            }
            sprig_raft::UnitPlacement::Unknown
        }
    }
}

/// Whether to read `tenant`'s descriptor now: not within 2 s of the last
/// read started for it.
fn fetch_due(tenant: u64) -> bool {
    static LAST: OnceLock<std::sync::Mutex<std::collections::HashMap<u64, std::time::Instant>>> =
        OnceLock::new();
    let mut last = LAST
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let now = std::time::Instant::now();
    if last
        .get(&tenant)
        .is_some_and(|t| now.duration_since(*t) < std::time::Duration::from_secs(2))
    {
        return false;
    }
    if last.len() > 10_000 {
        last.retain(|_, t| now.duration_since(*t) < std::time::Duration::from_secs(2));
    }
    last.insert(tenant, now);
    true
}

/// Syncs of the Raft log that may run at once (`SPRIGDB_ENGINE_RAFT_SYNC_PIPELINE`).
pub const RAFT_SYNC_PIPELINE_VAR: &str = "SPRIGDB_ENGINE_RAFT_SYNC_PIPELINE";
/// Benchmarks only: simulated log syncs, in microseconds.
pub const SIM_SYNC_US_VAR: &str = "SPRIGDB_ENGINE_SIM_SYNC_US";
/// Benchmarks only: simulated syncs one at a time.
pub const SIM_SYNC_SERIAL_VAR: &str = "SPRIGDB_ENGINE_SIM_SYNC_SERIAL";

/// Syncs of the Raft log that may run at once by default. On macOS a sync
/// is a full flush of the whole drive (`F_FULLFSYNC`), so overlapping them
/// gains nothing there (measured 10% slower); everywhere else, and with
/// simulated syncs, [`sprig_raft::logstore::SYNC_PIPELINE`].
/// The note blob pool's settings ([`BLOB_POOL_FILES_VAR`] and the two
/// beside it); a value that isn't a number keeps the default.
fn blob_pool_from_env() -> sprig_engine::log::blobs::PoolConfig {
    let d = sprig_engine::log::blobs::PoolConfig::DEFAULT;
    let num = |var: &str| -> Option<u64> { std::env::var(var).ok()?.trim().parse().ok() };
    sprig_engine::log::blobs::PoolConfig {
        ahead_files: num(BLOB_POOL_FILES_VAR)
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(d.ahead_files),
        max_files: num(BLOB_POOL_MAX_FILES_VAR)
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(d.max_files),
        mb_per_sec: num(BLOB_POOL_MB_S_VAR).unwrap_or(d.mb_per_sec),
    }
}

fn default_sync_pipeline() -> usize {
    if cfg!(target_os = "macos") && !sprig_engine::log::syncs_simulated() {
        0
    } else {
        sprig_raft::logstore::SYNC_PIPELINE
    }
}

/// Turns on simulated syncs when [`SIM_SYNC_US_VAR`] is set (benchmarks).
fn simulate_syncs_from_env() {
    let Some(us) = std::env::var(SIM_SYNC_US_VAR)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
    else {
        return;
    };
    let serial =
        std::env::var(SIM_SYNC_SERIAL_VAR).is_ok_and(|v| v.trim().eq_ignore_ascii_case("true"));
    if sprig_engine::log::simulate_syncs(sprig_engine::log::SimSyncs {
        delay: std::time::Duration::from_micros(us),
        serial,
    }) {
        tracing::warn!(
            us,
            serial,
            "engine log syncs are SIMULATED: nothing is durable (benchmarks only)"
        );
    }
}

/// Whether uncompressed stream batches go into the log LZ4-compressed
/// ([`STREAM_COMPRESS_VAR`], default on).
#[must_use]
pub fn stream_compress() -> bool {
    !std::env::var(STREAM_COMPRESS_VAR).is_ok_and(|v| v.trim().eq_ignore_ascii_case("false"))
}
/// The node-local Admin API route that replaces a lost replica.
pub const REPLACE_PATH: &str = "/admin/v1/engine/replicas:replace";

/// This node's place among the replicas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftSetup {
    /// This node's id.
    pub id: u64,
    /// Every member, this one included, by id.
    pub peers: Vec<(u64, SocketAddr)>,
    /// The address the Raft listener binds.
    pub listen: SocketAddr,
    /// A replacement replica: no fixed voters, units only from leaders.
    pub join: bool,
}

/// Whether this node is configured as one replica of several.
#[must_use]
pub fn replicated_from_env() -> bool {
    raft_from(|k| std::env::var(k).ok()).is_ok_and(|r| r.is_some())
}

/// This node's Raft id when it is one replica of several.
#[must_use]
pub fn raft_id_from_env() -> Option<u64> {
    raft_from(|k| std::env::var(k).ok())
        .ok()
        .flatten()
        .map(|r| r.id)
}

/// Who leads a tenant's engine unit, as this node knows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitLeader {
    /// No one alone: a one-node engine, or a unit no replica has started
    /// yet (the first write starts it where it lands).
    Any,
    /// This node.
    Here,
    /// Another replica, by Raft id.
    Node(u64),
    /// Not known now (an election is running, or replication is still
    /// starting).
    Unknown,
}

/// Who leads `tenant`'s unit (the unit that holds its records, streams and
/// queues), from this node's Raft state.
#[must_use]
pub fn tenant_leader(tenant: u64) -> UnitLeader {
    unit_leader(tenant)
}

/// Who leads engine unit `unit` (a tenant's, or a partition group's: see
/// [`stream_groups`]), from this node's Raft state. A partition group no
/// replica has started yet is named by its preferred leader, where its
/// first write starts it.
#[must_use]
pub fn unit_leader(unit: u64) -> UnitLeader {
    #[cfg(test)]
    if let Some(l) = leader_seam::answer(unit) {
        return l;
    }
    let Some(raft) = RAFT.get() else {
        return if replicated_from_env() {
            UnitLeader::Unknown
        } else {
            UnitLeader::Any
        };
    };
    let me = raft.node.node().id();
    match raft.node.node().status(unit) {
        None => unstarted_leader(raft, unit, me),
        Some(st) if st.is_leader => UnitLeader::Here,
        Some(st) => st.leader.map_or(UnitLeader::Unknown, UnitLeader::Node),
    }
}

/// A test's own answer for [`unit_leader`] (SE2641): `unit_leader` reads
/// process-wide state (`RAFT`, the environment), which a lib test can't
/// set per test. Per thread, so tests running side by side don't see each
/// other's answer, and gone when the guard drops (a test that panics too).
/// Compiled into tests only.
#[cfg(test)]
pub(crate) mod leader_seam {
    use std::cell::RefCell;

    use super::UnitLeader;

    type Answer = Box<dyn Fn(u64) -> Option<UnitLeader>>;

    thread_local! {
        static ANSWER: RefCell<Option<Answer>> = const { RefCell::new(None) };
    }

    /// While the guard lives, [`super::unit_leader`] on this thread answers
    /// `f(unit)` where it is `Some`, and as usual where it is `None`.
    pub(crate) fn set(f: impl Fn(u64) -> Option<UnitLeader> + 'static) -> Guard {
        ANSWER.with(|a| *a.borrow_mut() = Some(Box::new(f)));
        Guard(())
    }

    pub(crate) fn answer(unit: u64) -> Option<UnitLeader> {
        ANSWER.with(|a| a.borrow().as_ref().and_then(|f| f(unit)))
    }

    /// Clears this thread's answer when dropped.
    pub(crate) struct Guard(());

    impl Drop for Guard {
        fn drop(&mut self) {
            ANSWER.with(|a| *a.borrow_mut() = None);
        }
    }
}

/// Who leads `unit` for a node that holds no replica of it yet: where its
/// first write should start it.
fn unstarted_leader(raft: &Raft, unit: u64, me: u64) -> UnitLeader {
    let named = if raft.placed {
        // Placed per tenant: led where its descriptor says, or by no one
        // known.
        match preferred(&raft.voters, unit) {
            Some(p) => Some(p),
            None => {
                return match raft.node.node().start_voters(unit) {
                    Some(_) => UnitLeader::Any,
                    None => UnitLeader::Unknown,
                };
            }
        }
    } else {
        preferred_leader(&raft.voters, unit)
    };
    match named {
        Some(p) if p == me => UnitLeader::Here,
        Some(p) => UnitLeader::Node(p),
        None => UnitLeader::Any,
    }
}

/// Whether Metadata names this node as `unit`'s leader, so a produce
/// refused only because the leadership is still being taken here waits for
/// it (SE1175, SE1243): this node leads the unit; or no replica here knows
/// a leader yet (none started, or its election is running) and the unit is
/// named for this node, or for whichever node starts it. A replica that
/// knows another leader is not named.
#[must_use]
pub fn named_leader(unit: u64) -> bool {
    let Some(raft) = RAFT.get() else {
        return !replicated_from_env();
    };
    let node = raft.node.node();
    let st = node.status(unit).map(|s| (s.is_leader, s.leader));
    named_rule(st, || unstarted_leader(raft, unit, node.id()))
}

/// [`named_leader`] over this replica's state (`None`: no replica here;
/// else whether it leads and the leader it knows) and the leader a unit no
/// replica started is named for.
fn named_rule(status: Option<(bool, Option<u64>)>, named: impl FnOnce() -> UnitLeader) -> bool {
    match status {
        Some((true, _)) => true,
        Some((false, Some(_))) => false,
        // SE1243: a replica whose (first) election is running knows no
        // leader yet; the node Metadata named for it is the one standing.
        None | Some((false, None)) => matches!(named(), UnitLeader::Here | UnitLeader::Any),
    }
}

/// `unit`'s leader as Kafka Metadata names it: [`unit_leader`], except
/// that while this node's replica knows no leader (an election is
/// running) the partition stays named for the node it was named for
/// before the unit started, when that is a single node (SE1244). Without
/// this a client asking during a new partition group's first election
/// would be sent to a hashed broker.
#[must_use]
pub fn partition_leader(unit: u64) -> UnitLeader {
    let l = unit_leader(unit);
    if l != UnitLeader::Unknown {
        return l;
    }
    let Some(raft) = RAFT.get() else {
        return l;
    };
    let node = raft.node.node();
    match node.status(unit) {
        Some(st) if !st.is_leader && st.leader.is_none() => {
            match unstarted_leader(raft, unit, node.id()) {
                n @ (UnitLeader::Here | UnitLeader::Node(_)) => n,
                UnitLeader::Any | UnitLeader::Unknown => l,
            }
        }
        _ => l,
    }
}

/// Before a produce on this node proposes to `unit`, which it doesn't lead:
/// whether the unit is named for another node that may lead units now, and
/// this node holds no replica of it yet (SE1244). The produce is then
/// refused at once instead of starting the unit's first election here,
/// which this node would win (it alone asks) only for the named node's
/// preferred-leader check to take the leadership back about a second
/// later, failing the writes sent in between. A SQL publish already goes
/// to the named node (`stream_peer`); a named node that is draining, lost
/// or out of clock bounds isn't deferred to.
#[must_use]
pub fn first_write_elsewhere(unit: u64) -> bool {
    let Some(raft) = RAFT.get() else {
        return false;
    };
    let node = raft.node.node();
    if node.status(unit).is_some() {
        return false;
    }
    match unstarted_leader(raft, unit, node.id()) {
        UnitLeader::Node(p) => crate::ops::nodes::takes_leadership(p),
        UnitLeader::Here | UnitLeader::Any | UnitLeader::Unknown => false,
    }
}

/// The replica that should lead `unit`: for a tenant's partition group
/// `g`, the voters in id order, starting at the tenant's own offset, so
/// the groups of one tenant (and of tenants side by side) sit on
/// different replicas. `None` for other units (wherever elections put
/// them).
pub(crate) fn preferred_leader(voters: &[u64], unit: u64) -> Option<u64> {
    let (tenant, g) = sprig_streams::seg::group_of_unit(unit)?;
    let n = u64::try_from(voters.len()).ok().filter(|n| *n > 0)?;
    let at = (tenant % n + u64::from(g)) % n;
    voters.get(usize::try_from(at).ok()?).copied()
}

/// The replica that should lead `unit` on this node's cluster: with units
/// placed per tenant, a tenant's unit is led by its descriptor's home and
/// its partition groups spread over the tenant's own voters; otherwise as
/// [`preferred_leader`] over every member.
fn preferred(all: &[u64], unit: u64) -> Option<u64> {
    // A node that is draining, gone or out of clock bounds is nobody's
    // preferred leader: its units stay wherever their leadership went.
    // Nor is anyone while a voter is on a lost node: leadership stays put
    // until the unit's leader has replaced it (a transfer would stall the
    // membership change).
    if crate::ops::replicate::short_of_copies(unit) {
        return None;
    }
    // Nor is a node leaving the unit by a planned move: leadership handed
    // away from it stays away.
    preferred_any(all, unit).filter(|n| {
        crate::ops::nodes::takes_leadership(*n) && !crate::ops::moves::leaving(unit, *n)
    })
}

fn preferred_any(all: &[u64], unit: u64) -> Option<u64> {
    // SE1600: with `SPRIGDB_ENGINE_SHARD_LEADERS=spread` a shard's unit is
    // led as partition groups are, spread over the voters of the
    // descriptor it follows (its tenant's, or its own with S1b).
    let spread = shard_leaders::spreads(unit);
    if let Some(dir) = unit_directory() {
        let d = descriptor_of(&dir, unit)?;
        // SE1652: a partition group placed on its own is led on its own
        // descriptor's home, as a tenant's unit is (moved by
        // `POST /admin/v1/units/<tenant>:home` and the balancer), where that
        // node holds a copy of the tenant's unit, a voter or a read copy
        // (`ops::groups::group_leader`, SE2188).
        if d.unit == unit
            && let Some((tenant, _)) = sprig_streams::seg::group_of_unit(unit)
        {
            let own = sprig_engine::Engine::unit_of_tenant(tenant).0;
            let td = dir.get(own).filter(|t| t.unit == own);
            return Some(crate::ops::groups::group_leader(&d, td.as_ref()));
        }
        let base = if spread || sprig_streams::seg::group_of_unit(unit).is_some() {
            let mut voters = d.voters.clone();
            voters.sort_unstable();
            if spread {
                shard_leaders::spread_leader(&voters, unit)
            } else {
                preferred_leader(&voters, unit)
            }
        } else {
            Some(d.home)
        };
        // SE2390: a unit placed on its own whose leader serves the tenant's
        // clients (a queue shard) is led where a copy of the tenant's unit
        // is, while one of its voters holds one.
        if d.unit == unit && d.with_tenant {
            let own = sprig_engine::Engine::unit_of_tenant(d.tenant).0;
            let td = dir.get(own).filter(|t| t.unit == own);
            return shard_leaders::with_tenant_leader(&d, td.as_ref(), base);
        }
        return base;
    }
    if spread {
        return shard_leaders::spread_leader(all, unit);
    }
    preferred_leader(all, unit)
}

/// The partition groups per tenant for this node's stream log: 0 on one
/// node; on a replicated node [`STREAM_GROUPS_VAR`], where `auto` (also
/// when unset) is one group per replica with the Raft log writer thread on,
/// 0 with it off.
#[must_use]
pub fn stream_groups() -> u32 {
    groups_from(|k| std::env::var(k).ok())
}

fn groups_from(lookup: impl Fn(&str) -> Option<String>) -> u32 {
    let Ok(Some(r)) = raft_from(&lookup) else {
        return 0;
    };
    let auto = || {
        let thread =
            !lookup(RAFT_LOG_THREAD_VAR).is_some_and(|v| v.trim().eq_ignore_ascii_case("false"));
        if thread {
            u32::try_from(r.peers.len()).unwrap_or(0).min(255)
        } else {
            0
        }
    };
    let v = lookup(STREAM_GROUPS_VAR).map(|v| v.trim().to_owned());
    match v.as_deref() {
        None | Some("") => auto(),
        Some(a) if a.eq_ignore_ascii_case("auto") => auto(),
        Some(n) => n.parse::<u32>().map_or_else(
            |_| {
                tracing::warn!("{STREAM_GROUPS_VAR} isn't a number or auto; no partition groups");
                0
            },
            |n| n.min(255),
        ),
    }
}

/// The replication settings from `lookup`: `None` for one node.
fn raft_from(lookup: impl Fn(&str) -> Option<String>) -> Result<Option<RaftSetup>> {
    let var = |k: &str| lookup(k).filter(|v| !v.trim().is_empty());
    let bad = |m: String| SprigError::internal(m);
    let (id, peers) = match (var(RAFT_ID_VAR), var(RAFT_PEERS_VAR)) {
        (None, None) => return Ok(None),
        (Some(i), Some(p)) => (i, p),
        _ => {
            return Err(bad(format!(
                "{RAFT_ID_VAR} and {RAFT_PEERS_VAR} are set together or not at all"
            )));
        }
    };
    let id: u64 = id.trim().parse().ok().filter(|i| *i > 0).ok_or_else(|| {
        bad(format!(
            "{RAFT_ID_VAR} must be a node id above 0, not '{id}'"
        ))
    })?;
    let mut list = Vec::new();
    for item in peers.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let parsed = item.split_once('=').and_then(|(i, a)| {
            Some((
                i.trim().parse::<u64>().ok()?,
                a.trim().parse::<SocketAddr>().ok()?,
            ))
        });
        let Some((pid, addr)) = parsed.filter(|(pid, _)| *pid > 0) else {
            return Err(bad(format!(
                "{RAFT_PEERS_VAR}: '{item}' is not <id>=<host:port>"
            )));
        };
        if list.iter().any(|(p, _)| *p == pid) {
            return Err(bad(format!("{RAFT_PEERS_VAR} names node {pid} twice")));
        }
        list.push((pid, addr));
    }
    let Some(own) = list.iter().find(|(p, _)| *p == id).map(|(_, a)| *a) else {
        return Err(bad(format!(
            "{RAFT_PEERS_VAR} doesn't list this node ({id})"
        )));
    };
    let listen = match var(RAFT_LISTEN_VAR) {
        None => own,
        Some(l) => l
            .trim()
            .parse()
            .map_err(|_| bad(format!("{RAFT_LISTEN_VAR} must be host:port, not '{l}'")))?,
    };
    let join = match var(RAFT_JOIN_VAR).as_deref().map(str::trim) {
        None | Some("false" | "0" | "no") => false,
        Some("true" | "1" | "yes") => true,
        Some(other) => {
            return Err(bad(format!(
                "{RAFT_JOIN_VAR} must be true or false, not '{other}'"
            )));
        }
    };
    Ok(Some(RaftSetup {
        id,
        peers: list,
        listen,
        join,
    }))
}

/// The engine's settings from the environment.
///
/// # Errors
/// `SPRIGDB_ENGINE_STORE` or `SPRIGDB_ENGINE_MB` has a value it can't use.
pub fn config_from_env() -> Result<EngineConfig> {
    config_from(
        |k| std::env::var(k).ok(),
        sprig_common::memory::cgroup_limit(),
    )
}

/// The engine's share of a cgroup memory limit when `SPRIGDB_ENGINE_MB`
/// isn't set, percent.
pub const ENGINE_SHARE_OF_LIMIT_PCT: u64 = 40;
/// Above this share of the cgroup limit an explicit `SPRIGDB_ENGINE_MB` is
/// warned about, percent.
pub const ENGINE_SHARE_WARN_PCT: u64 = 60;

/// The engine's directory as [`config_from`] resolves it
/// (`SPRIGDB_ENGINE_DIR`, default `/var/lib/sprigdb/engine`), without
/// opening the engine: the MySQL front end keeps its RSA key under it.
pub(crate) fn data_dir() -> PathBuf {
    std::env::var(DIR_VAR)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map_or_else(|| PathBuf::from("/var/lib/sprigdb/engine"), PathBuf::from)
}

/// The engine's settings from `lookup` (a variable's value by name).
fn config_from(
    lookup: impl Fn(&str) -> Option<String>,
    limit: Option<u64>,
) -> Result<EngineConfig> {
    let var = |k: &str| lookup(k).filter(|v| !v.trim().is_empty());
    let dir = var(DIR_VAR).map_or_else(|| PathBuf::from("/var/lib/sprigdb/engine"), PathBuf::from);
    let mut cfg = EngineConfig::new(dir);
    cfg.store = match var(STORE_VAR).as_deref().map(str::trim) {
        None | Some("rocks") => StoreKind::Rocks,
        Some("mem") => StoreKind::Mem,
        Some(other) => {
            return Err(SprigError::internal(format!(
                "{STORE_VAR} must be 'rocks' or 'mem', not '{other}'"
            )));
        }
    };
    let limit_mb = limit.map(|b| b >> 20);
    if let Some(mb) = var(MB_VAR) {
        cfg.budget.engine_mb = mb.trim().parse().map_err(|_| {
            SprigError::internal(format!("{MB_VAR} must be a number of MiB, not '{mb}'"))
        })?;
        if let Some(l) = limit_mb
            && cfg.budget.engine_mb > l * ENGINE_SHARE_WARN_PCT / 100
        {
            tracing::warn!(
                engine_mb = cfg.budget.engine_mb,
                limit_mb = l,
                "{MB_VAR} is more than {ENGINE_SHARE_WARN_PCT}% of the process's memory limit: the rest of the process may not fit"
            );
        }
    } else if let Some(l) = limit_mb {
        cfg.budget.engine_mb = (l * ENGINE_SHARE_OF_LIMIT_PCT / 100).max(64);
        tracing::info!(
            engine_mb = cfg.budget.engine_mb,
            limit_mb = l,
            "the engine's memory: {ENGINE_SHARE_OF_LIMIT_PCT}% of the process's memory limit"
        );
    }
    Ok(cfg)
}

/// A failure of the node engine's open keeps its kind (SE2079: SE2029's
/// refusal is 39998, not 39999), with its message; `SprigError` itself isn't
/// Clone.
type Failed = (sprig_common::ErrorKind, String);
static ENGINE: OnceLock<std::result::Result<Engine, Failed>> = OnceLock::new();

/// The node's engine if [`engine`] opened it already (nothing is opened).
pub(crate) fn engine_if_open() -> Option<Engine> {
    ENGINE.get().and_then(|r| r.as_ref().ok()).cloned()
}

/// The node's engine, opened on the first call; every call returns the
/// same handle, or the same failure.
///
/// # Errors
/// The settings are malformed, or the engine failed to open in its
/// directory.
pub fn engine() -> Result<Engine> {
    let kept = |e: &SprigError| (e.kind, e.message.clone());
    ENGINE
        .get_or_init(|| {
            let mut cfg = config_from_env().map_err(|e| kept(&e))?;
            // SE2225: with backups on, a born unit's log is held from its
            // birth until the archive takes it over.
            cfg.hold_born_logs = crate::backup::holds_born_logs();
            // SE2029: no key-encryption key inside the engine directory
            // outside development.
            sprig_engine::crypt::check_node_kek(
                &cfg.data_dir,
                std::env::var(INSECURE_CLUSTER_VAR)
                    .is_ok_and(|v| v.trim().eq_ignore_ascii_case("true")),
            )
            .map_err(|e| kept(&e))?;
            // SE890: one memory governor per node sizes the engine's caches
            // and pools from the node's load, starting at the engine's share.
            cfg.governor = Some(crate::engine::memgov::governor(cfg.budget.engine_bytes()));
            simulate_syncs_from_env();
            let raft = raft_from(|k| std::env::var(k).ok()).map_err(|e| kept(&e))?;
            let dir = cfg.data_dir.display().to_string();
            if raft.is_some() {
                cfg.replicated = true;
                // A commit is acknowledged once a majority synced it.
                cfg.default_durability = Durability::Strict;
            }
            let raft_dir = cfg.data_dir.join("raft-repl");
            let opened = Engine::open(cfg).and_then(|e| match &raft {
                Some(r) => start_raft(&e, r, raft_dir).map(|()| e),
                None => Ok(e),
            });
            match opened {
                Ok(e) => {
                    tracing::info!(dir = %dir, replicated = raft.is_some(), "storage engine open");
                    crate::changelog::open_on(&e);
                    crate::backup::open_on(&e);
                    // The apply-time indexes (full text, vectors, retrieval's
                    // graphs) follow every apply from the engine's first
                    // use, whichever protocol uses it first: a node serving
                    // only MongoDB, Redis or Kafka had none until something
                    // opened the SQL backend (SE937).
                    crate::engine::fulltext::start(&e);
                    crate::engine::memgov::report_on(&e);
                    // The daily key sweep (encrypted engines only).
                    crate::keys::start(&e);
                    // Deadlocks across nodes (SE43): replicated nodes only.
                    crate::deadlock::start(&e, raft.as_ref().map(|r| r.id));
                    Ok(e)
                }
                Err(e) => {
                    tracing::error!(dir = %dir, error = %e, "storage engine failed to open");
                    Err((e.kind, format!("storage engine in {dir}: {}", e.message)))
                }
            }
        })
        .clone()
        .map_err(|(kind, message)| SprigError {
            kind,
            message,
            retryable: false,
            source: None,
        })
}

/// Joins this node's engine to its replicas: the Raft log beside the
/// engine, the TCP transport on its own small runtime, the listener and the
/// driver thread. They live as long as the process.
#[allow(clippy::too_many_lines)] // start-up, step by step
fn start_raft(engine: &Engine, r: &RaftSetup, dir: PathBuf) -> Result<()> {
    let raft_err = |m: String| SprigError::internal(format!("engine replication: {m}"));
    // Runs once per process (inside `engine()`'s initialisation); the
    // runtime lives as long as the process, like the node.
    let rt: &'static tokio::runtime::Runtime = Box::leak(Box::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("sprig-raft-net")
            .enable_all()
            .build()
            .map_err(|e| raft_err(e.to_string()))?,
    ));
    let tls = raft_tls(r.id)?;
    let mtls = tls.is_some();
    // Before anything listens: plain Raft is asked for by name, or not run.
    if let Some(why) = plain_raft_refused(r, mtls, |k| std::env::var(k).ok())? {
        return Err(raft_err(why));
    }
    if !mtls {
        tracing::warn!(
            node = r.id,
            listen = %r.listen,
            "engine replication: Raft traffic is plain TCP that nothing authenticates \
             (development and test clusters only)"
        );
    }
    let on_peer = raft_on_peer_from(|k| std::env::var(k).ok())?;
    let transport = sprig_raft::tcp::TcpTransport::new(r.id, rt.handle().clone(), tls);
    transport.set_preface(on_peer);
    for (pid, addr) in &r.peers {
        transport.set_peer(*pid, *addr);
    }
    let notes_dir = dir.with_file_name("raft-notes");
    let snapshots_dir = dir.with_file_name("raft-snapshots");
    let store = sprig_raft::EngineLogStore::open_sealed(
        dir,
        SyncMode::Full,
        None,
        engine.keyring().cloned(),
    )
    .map_err(|e| raft_err(e.to_string()))?;
    store.set_sync_pipeline(
        std::env::var(RAFT_SYNC_PIPELINE_VAR)
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or_else(default_sync_pipeline),
    );
    // Before the node opens: its recovery reads the log, whose references
    // to note blobs must be put back. Opened even with writing once off, to
    // read the blobs an earlier run wrote.
    let write_once =
        !std::env::var(STREAM_WRITE_ONCE_VAR).is_ok_and(|v| v.trim().eq_ignore_ascii_case("false"));
    // Sealed with the node key on an encrypted engine (SE2070).
    let blobs = sprig_engine::log::blobs::NoteBlobs::open_sealed(
        &notes_dir,
        SyncMode::Full,
        sprig_streams::seg::note::is_append,
        write_once,
        engine.keyring().cloned(),
    )
    .map_err(|e| raft_err(format!("note blobs in {}: {e}", notes_dir.display())))?;
    blobs.set_pool(blob_pool_from_env());
    store.set_note_blobs(Arc::clone(&blobs));
    let _ = NOTE_BLOBS.set(blobs);
    let placed = placement_from_env();
    let placement = if placed {
        let dir = Arc::clone(UNITS.get_or_init(sprig_catalog::units::UnitDirectory::new));
        let fetch_rt = rt.handle().clone();
        Some(sprig_raft::PlacementLookup::new(move |g| {
            placement_of(&dir, g, &fetch_rt)
        }))
    } else {
        None
    };
    // Across DCs: no replica of a tenant whose residency doesn't allow this
    // node's DC (SE2101).
    let admit = crate::ops::dcs::on().then(|| {
        let rt = rt.handle().clone();
        sprig_raft::AdmitLookup::new(move |g| crate::ops::dcs::admits(g, &rt))
    });
    let node = sprig_raft::EngineNode::open(
        engine,
        sprig_raft::EngineNodeOptions {
            id: r.id,
            config: sprig_raft::RaftConfig {
                placement,
                admit,
                // A replacement starts no unit itself: each comes from its
                // leader when the operator replaces the lost replica.
                static_voters: if r.join {
                    Vec::new()
                } else {
                    r.peers.iter().map(|(p, _)| *p).collect()
                },
                log_writer_thread: !std::env::var(RAFT_LOG_THREAD_VAR)
                    .is_ok_and(|v| v.trim().eq_ignore_ascii_case("false")),
                // Committed entries applied on threads of their own (SE1090).
                apply_off_driver: !std::env::var(RAFT_APPLY_THREAD_VAR)
                    .is_ok_and(|v| v.trim().eq_ignore_ascii_case("false")),
                // Snapshots restored on a thread of their own (SE1134).
                restore_off_driver: !std::env::var(RAFT_RESTORE_THREAD_VAR)
                    .is_ok_and(|v| v.trim().eq_ignore_ascii_case("false")),
                // Unit snapshots built, sent and received as files beside
                // the Raft log; paced by `replication.snapshot_mb_per_second`
                // (its default until the ops loop reads the setting).
                snapshot_dir: Some(snapshots_dir),
                // Sealed with each unit's tenant key (SE2027).
                snapshot_keyring: engine.keyring().cloned(),
                snapshot_bytes_per_second: crate::ops::report::SNAPSHOT_MB_PER_SECOND.default << 20,
                // `replication.lease_reads` (SE1821); the ops loop follows
                // the setting from here on.
                lease_reads: crate::ops::report::lease_reads(),
                lease_uncounted: crate::ops::report::lease_uncounted(),
                ..sprig_raft::RaftConfig::default()
            },
            store,
            transport: raft_link_delay(r.id, &transport, rt.handle()),
            clock: raft_clock(),
            seed: r.id ^ u64::from(std::process::id()),
            observer: None,
            inline_roles: false,
        },
    )
    .map_err(|e| raft_err(e.to_string()))?;
    // The listener is async; bind it from a plain thread so this works
    // whether or not the caller runs inside a runtime.
    let (listen, raft_node, handle) = (r.listen, node.node().clone(), rt.handle().clone());
    // On the peer listener, which binds later: peers retry until it does.
    let bound = if on_peer {
        "peer listener".to_owned()
    } else {
        std::thread::scope(|s| {
            s.spawn(|| handle.block_on(transport.listen(listen, raft_node)))
                .join()
                .map_err(|_| raft_err("the listener thread panicked".into()))
        })?
        .map_err(|e| raft_err(format!("raft listener on {listen}: {e}")))?
        .to_string()
    };
    // The change log opens before the node applies anything (SE2160): its
    // open reads each unit's applied index and then registers for the
    // entries above it. Opened while the node replayed a restart, a unit
    // the store hadn't applied yet was cut to nothing and then read from
    // an index its log starts after ("no longer holds entry 1"); the open
    // failed and was tried again (`engine()` calls this again, a no-op).
    crate::changelog::open_on(engine);
    // The DC write fence at the unit, when the permit loop made one
    // (across data centres, SE2104; it may start after this, and then sets
    // it itself).
    if let Some(f) = sprig_common::dcfence::global() {
        node.node().set_write_fence(f);
    }
    node.spawn().map_err(|e| raft_err(e.to_string()))?;
    let mut voters: Vec<u64> = r.peers.iter().map(|(p, _)| *p).collect();
    voters.sort_unstable();
    let prefer = voters.clone();
    let mover = node.node().clone();
    node.prefer_leaders(
        // A spread shard lost to a write elsewhere is asked back only after
        // its hold (SE1600's damping against SE142).
        Arc::new(move |u: sprig_engine::UnitId| {
            let p = shard_leaders::for_mover(preferred(&prefer, u.0), mover.id(), u.0, || {
                mover
                    .status(u.0)
                    .map_or((false, 0), |s| (s.is_leader, s.term))
            });
            // Not while an unfinished restore holds the unit's tenant: the
            // restore leads every unit it writes on its own node (SE1683),
            // and a pull back here refused its writes with 39110 for as long
            // as it was retried (SE1944). Read only when this node would
            // ask for a unit another node leads.
            p.filter(|n| {
                *n != mover.id()
                    || mover.status(u.0).is_none_or(|s| s.is_leader)
                    || crate::restore_guard::unfinished(
                        sprig_backup::units::owner(u).map_or(u.0, |(t, _)| t),
                    )
                    .is_none()
            })
        }),
        std::time::Duration::from_millis(500),
        std::time::Duration::from_secs(10),
    )
    .map_err(|e| raft_err(e.to_string()))?;
    tracing::info!(id = r.id, raft = %bound, voters = r.peers.len(), join = r.join, placed, mtls, stream_groups = groups_from(|k| std::env::var(k).ok()), stream_write_once = write_once, "engine units replicate through raft");
    follow_cut_file(Arc::clone(&transport));
    let _ = RAFT.set(Raft {
        node,
        transport,
        voters,
        placed,
        on_peer,
    });
    follow_hold_apply_file();
    Ok(())
}

/// Loads the Raft certificates again from [`RAFT_TLS_DIR_VAR`] (renewed
/// ones) into the running transport: new connections use them, and
/// outgoing ones reconnect with them. `Ok(false)` when Raft doesn't run
/// with TLS.
///
/// # Errors
/// The files don't load, or the certificate doesn't name this node.
pub fn reload_raft_tls() -> Result<bool> {
    let (Some(raft), Some(id)) = (RAFT.get(), raft_id_from_env()) else {
        return Ok(false);
    };
    let Some(tls) = raft_tls(id)? else {
        return Ok(false);
    };
    raft.transport
        .set_tls(tls)
        .map(|()| true)
        .map_err(|e| SprigError::internal(format!("{RAFT_TLS_DIR_VAR}: {e}")))
}

/// Revoked node certificates by serial number: the Raft transport refuses
/// peers presenting one and closes their connections.
pub fn set_raft_revoked(serials: std::collections::BTreeSet<Vec<u8>>) {
    if let Some(raft) = RAFT.get() {
        raft.transport.set_revoked(serials);
    }
}

/// The process's Raft node and transport, once started.
struct Raft {
    node: sprig_raft::EngineNode,
    transport: Arc<sprig_raft::tcp::TcpTransport>,
    /// Every member's id, in order.
    voters: Vec<u64>,
    /// Units are placed per tenant ([`PLACEMENT_VAR`]).
    placed: bool,
    /// Raft traffic arrives on the peer listener ([`RAFT_TRANSPORT_VAR`]).
    on_peer: bool,
}

/// With Raft on the peer listener: the transport and the node its
/// connections feed, for the peer listener to hand Raft connections to.
#[must_use]
pub fn raft_on_peer() -> Option<(Arc<sprig_raft::tcp::TcpTransport>, sprig_raft::Node)> {
    RAFT.get()
        .filter(|r| r.on_peer)
        .map(|r| (Arc::clone(&r.transport), r.node.node().clone()))
}

/// For the catalog peer service: `Ok` when this node may run `tenant`'s
/// catalog transactions, that is it leads the tenant's unit (or the engine
/// doesn't replicate). A member that holds no replica yet starts it and
/// stands for election; an election in progress is waited out for up to
/// 3 s. Otherwise 39110 naming the leader when known (`leader node <id>`),
/// so the caller goes there.
///
/// # Errors
/// 39110 (retryable) when another node leads the unit or none is known;
/// 39072 when units are placed per tenant and the tenant has no unit
/// descriptor (not placed yet, or deleted).
pub async fn lead_catalog(tenant: u64) -> Result<()> {
    let Some(raft) = RAFT.get() else {
        return Ok(());
    };
    let unit = sprig_engine::Engine::unit_of_tenant(tenant);
    // A tenant with no descriptor in the DC tier has no unit anywhere yet,
    // so no records: said at once (39072), not after waiting for a leader
    // nobody can elect.
    if raft.placed
        && tenant != 0
        && unit != sprig_engine::NODE_UNIT
        && know_unit(tenant).await == Some(false)
    {
        return Err(SprigError::new(
            sprig_common::SprigCode::TenantNotReady,
            format!("tenant {tenant}'s unit isn't placed on any node yet"),
        ));
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    let engine = engine()?;
    let node = raft.node.node();
    let mut started = false;
    let mut asked = std::time::Instant::now();
    loop {
        if engine.leader_epoch(unit) > 0 {
            return Ok(());
        }
        let leader = if let Some(st) = node.status(unit.0) {
            // A first election whose pre-votes found no voter ready (their
            // watch hadn't delivered the new unit's descriptor yet) is
            // asked again soon, rather than after a whole election timeout,
            // in which a member's own timer could win it first and the
            // leadership then move back here.
            if (started || preferred(&raft.voters, unit.0) == Some(node.id()))
                && st.leader.is_none()
                && st.term == sprig_raft::INIT_TERM
                && asked.elapsed() >= std::time::Duration::from_millis(150)
            {
                asked = std::time::Instant::now();
                let _ = node.campaign(unit.0);
            }
            st.leader.filter(|l| *l != node.id())
        } else {
            // A member starts the unit; a unit nobody started on a
            // one-cluster membership starts here too. Only the unit's home
            // (or, with no home, this node) campaigns at once: another
            // member points the caller at the home, so a new unit's first
            // election isn't won elsewhere and its leadership then moved
            // (a transfer during the tenant's bootstrap). Its own election
            // timer still elects a leader if the home is down.
            if !started && let Some(voters) = node.start_voters(unit.0) {
                started = true;
                let home = if raft.placed {
                    preferred(&raft.voters, unit.0).filter(|h| *h != node.id())
                } else {
                    None
                };
                if let Some(h) = home {
                    if let Err(e) = node.create_group(unit.0, &voters) {
                        tracing::debug!(tenant, error = %e, "catalog: could not start the tenant's unit");
                    }
                    return Err(SprigError::new(
                        sprig_common::SprigCode::ShardMoved,
                        format!(
                            "tenant {tenant}'s unit is new; its home, leader node {h}, leads it first; retry there"
                        ),
                    ));
                }
                if let Err(e) = raft.node.start_unit(unit, &voters) {
                    tracing::debug!(tenant, error = %e, "catalog: could not start the tenant's unit");
                }
                continue;
            }
            if raft.placed {
                preferred(&raft.voters, unit.0).filter(|p| *p != node.id())
            } else {
                None
            }
        };
        if let Some(l) = leader {
            return Err(SprigError::new(
                sprig_common::SprigCode::ShardMoved,
                format!("tenant {tenant}'s unit is led by leader node {l}; retry there"),
            ));
        }
        if std::time::Instant::now() >= deadline {
            return Err(SprigError::new(
                sprig_common::SprigCode::ShardMoved,
                format!("tenant {tenant}'s unit has no leader yet; retry"),
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

static RAFT: OnceLock<Raft> = OnceLock::new();

/// This process's Raft node over the engine, once replication started.
pub(crate) fn engine_raft() -> Option<&'static sprig_raft::EngineNode> {
    RAFT.get().map(|r| &r.node)
}

/// Whether another node is known to lead `unit` now (this replicated
/// node's Raft view): a write refused as retryable here can't succeed here
/// then, so it is answered at once instead of retried in place (SE831).
pub(crate) fn led_elsewhere(unit: u64) -> bool {
    engine_raft().is_some_and(|r| {
        let node = r.node();
        node.status(unit)
            .is_some_and(|s| !s.is_leader && s.leader.is_some_and(|l| l != node.id()))
    })
}

/// The units this node is handing over to another node now (a move's
/// drained leadership transfer, SE830/SE1878).
static HANDING_OFF: std::sync::Mutex<Vec<u64>> = std::sync::Mutex::new(Vec::new());

/// Marks `unit` as being handed over by this node until dropped
/// ([`handing_off`]).
pub(crate) struct HandingOff(u64);

impl HandingOff {
    /// Marks `unit` until the guard drops.
    pub(crate) fn start(unit: u64) -> Self {
        HANDING_OFF
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(unit);
        Self(unit)
    }
}

impl Drop for HandingOff {
    fn drop(&mut self) {
        let mut v = HANDING_OFF
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(i) = v.iter().position(|u| *u == self.0) {
            v.swap_remove(i);
        }
    }
}

/// Whether this node is handing `unit`'s leadership to another node now:
/// from the start of a move's drain until the new leader is known here.
pub(crate) fn handing_off(unit: u64) -> bool {
    HANDING_OFF
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains(&unit)
}

/// Whether a write on `unit` refused as retryable here should go back to
/// the client at once (TRYAGAIN) rather than be retried in place: another
/// node leads the unit ([`led_elsewhere`]), or this node is handing it over
/// ([`handing_off`]), so no write can commit here until the new leader
/// takes it, and the client's own retry then reaches the new leader
/// (SE1878).
pub(crate) fn retry_elsewhere(unit: u64) -> bool {
    handing_off(unit) || led_elsewhere(unit)
}

/// [`led_elsewhere`] for `tenant`'s unit.
pub(crate) fn tenant_led_elsewhere(tenant: u64) -> bool {
    led_elsewhere(sprig_engine::Engine::unit_of_tenant(tenant).0)
}

/// [`led_elsewhere`] for any unit holding table `object` of `tenant`: the
/// tenant's own unit, and each shard unit of a sharded table (whose
/// leaders may sit on other nodes: SE1660).
pub(crate) fn table_led_elsewhere(tenant: u64, object: u32) -> bool {
    if tenant_led_elsewhere(tenant) {
        return true;
    }
    let Ok(e) = engine() else {
        return false;
    };
    e.object_map(tenant, object).is_some_and(|m| {
        m.ranges.iter().any(|(_, shard)| {
            sprig_engine::shards::shard_unit(tenant, *shard).is_some_and(|u| led_elsewhere(u.0))
        })
    })
}

/// Whether units are placed per tenant on this replicated node.
pub(crate) fn raft_placed() -> bool {
    RAFT.get().is_some_and(|r| r.placed)
}

/// The tenants whose unit this replicated node leads now, by the engine's
/// leadership (the check a local record write passes), in id order;
/// `None` on an engine that doesn't replicate, where every unit is led
/// here. Partition groups, tenant 0 and the node's own unit aren't
/// tenants' units and are left out. Empty while replication is starting.
pub(crate) fn led_tenants() -> Option<Vec<u64>> {
    let Some(raft) = RAFT.get() else {
        return replicated_from_env().then(Vec::new);
    };
    let Ok(eng) = engine() else {
        return Some(Vec::new());
    };
    let mut out: Vec<u64> = raft
        .node
        .node()
        .groups()
        .into_iter()
        .filter(|u| {
            *u != 0
                && *u < sprig_engine::NODE_UNIT.0
                && tenant_of_unit(*u) == *u
                && eng.leader_epoch(sprig_engine::UnitId(*u)) > 0
        })
        .collect();
    out.sort_unstable();
    Some(out)
}

static NOTE_BLOBS: OnceLock<Arc<sprig_engine::log::blobs::NoteBlobs>> = OnceLock::new();

/// The Raft log's note blobs on a replicated node (after [`engine`]
/// opened), for the stream log's segments to refer to.
#[must_use]
pub fn note_blobs() -> Option<Arc<sprig_engine::log::blobs::NoteBlobs>> {
    NOTE_BLOBS.get().cloned()
}

/// What a unit's Raft log holds on this replica, and which observer's floor
/// holds it (SE1151).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct UnitLog {
    /// The index the log is trimmed to: entries above it are held.
    pub trimmed_to: u64,
    /// The last index in the log.
    pub last: u64,
    /// Payload bytes of the entries held (in memory or on disk).
    pub bytes: u64,
    /// Every observer floor on the unit: the highest index each lets a
    /// trim reach.
    pub floors: std::collections::BTreeMap<String, u64>,
    /// The floor that holds the log now: the lowest one, when it is below
    /// the applied index (checkpoints trim no further). `None`: the log is
    /// trimmed up to the applied index (as checkpoints run, and less what
    /// a leader keeps for a lagging replica).
    pub held_by: Option<String>,
    /// Payload bytes between `held_by`'s floor and the applied index: what
    /// the floor keeps that a checkpoint could otherwise trim.
    pub held_bytes: u64,
    /// This node leads the unit and its archive is failing (`passes` > 0:
    /// the `backup` floor holds the log until it uploads, up to its bound)
    /// or has a gap a new backup must cover (SE1161).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive: Option<sprig_backup::archive::Stall>,
}

/// [`UnitLog`] for `group` at `applied` (`None`: no such group here);
/// `stalls` are this node's failing archives ([`crate::backup::archive_stalls`]).
#[must_use]
pub fn unit_log(
    node: &sprig_raft::Node,
    eng: Option<&Engine>,
    group: u64,
    applied: u64,
    stalls: &[sprig_backup::archive::Stall],
) -> Option<UnitLog> {
    let held = node.log_held(group)?;
    let floors = eng.map_or_else(Vec::new, |e| e.log_floors_on(sprig_engine::UnitId(group)));
    let holder = floors.first().filter(|(_, f)| *f < applied).cloned();
    let held_bytes = holder.as_ref().map_or(0, |(_, f)| {
        node.log_bytes_above(group, *f)
            .unwrap_or(0)
            .saturating_sub(node.log_bytes_above(group, applied).unwrap_or(0))
    });
    Some(UnitLog {
        trimmed_to: held.trimmed_to,
        last: held.last,
        bytes: held.bytes,
        floors: floors.into_iter().collect(),
        held_by: holder.map(|(n, _)| n),
        held_bytes,
        archive: stalls.iter().find(|s| s.unit == group).cloned(),
    })
}

/// A floor's family for the metrics: `backup`, `changes`, `streams`,
/// `ai/ft`, `ai/vec`, ... (a floor name without the index it is for).
#[must_use]
pub fn floor_family(name: &str) -> &str {
    let mut parts = name.splitn(3, '/');
    match (parts.next(), parts.next()) {
        (Some("ai"), Some(kind)) => &name[..3 + kind.len()],
        (Some(head), _) => head,
        _ => name,
    }
}

/// The node-local Admin API route that lists the engine units this node
/// holds ([`units_report`]).
pub const UNITS_PATH: &str = "/admin/v1/engine/units";

/// The units this node holds a replica of, with their membership and
/// leader as this node knows them: `{"node": id, "placed": bool,
/// "shard_leaders": "home"|"spread", "shard_leader_losses": n,
/// "units": [{"unit", "home", "preferred", "hold_ms", "voters", "learners",
/// "leader", "leading", "term", "committed", "applied", "log"}], "stats":
/// {"role_changes", "late_ticks", "max_turn_ms", "turns", "syncs"}}` (the
/// driver's counters since start). `preferred` is the node the unit's
/// leadership should be on now (none: wherever it is); `hold_ms` the time
/// left before this node asks back a spread shard it lost (SE1600);
/// `shard_leader_losses` how many it lost so since it started.
/// `log` is the unit's [`UnitLog`] here: where it is trimmed to, its bytes,
/// every observer floor and the one holding it (SE1151).
/// On a one-node engine, `{"node": null}`.
#[must_use]
pub fn units_report() -> serde_json::Value {
    let Some(raft) = RAFT.get() else {
        return serde_json::json!({"node": null, "placed": false, "units": []});
    };
    let node = raft.node.node();
    let eng = engine().ok();
    let stalls = crate::backup::archive_stalls();
    let mut groups = node.groups();
    groups.sort_unstable();
    let units: Vec<serde_json::Value> = groups
        .into_iter()
        .filter_map(|g| node.status(g))
        .map(|st| {
            let home = unit_directory()
                .and_then(|d| descriptor_of(&d, st.group))
                .map(|d| d.home);
            serde_json::json!({
                "unit": st.group,
                "home": home,
                "preferred": preferred(&raft.voters, st.group),
                "hold_ms": shard_leaders::hold_left_ms(st.group),
                "voters": st.voters,
                "learners": st.learners,
                "leader": st.leader,
                "leading": st.is_leader,
                "term": st.term,
                "committed": st.committed,
                "applied": st.applied,
                "log": unit_log(node, eng.as_ref(), st.group, st.applied, &stalls),
            })
        })
        .collect();
    // The driver's health (SE980's measurements: elections under load).
    let st = node.stats();
    serde_json::json!({
        "node": node.id(),
        "placed": raft.placed,
        "shard_leaders": shard_leaders::mode().as_str(),
        "shard_leader_losses": shard_leaders::losses(),
        "units": units,
        "stats": {
            "role_changes": st.role_changes,
            "late_ticks": st.late_ticks,
            "max_turn_ms": st.max_turn_micros / 1000,
            "turns": st.turns,
            "syncs": st.syncs,
            "heartbeats_coalesced": st.heartbeats_coalesced,
            "appends_deduplicated": st.appends_deduplicated,
            "applies_deferred": st.applies_deferred,
            "persist_holds": st.persist_holds,
            "apply_barrier_waits": st.apply_barrier_waits,
            "stale_snapshots_refused": st.stale_snapshots_refused,
        },
    })
}

/// What a replacement of a lost replica did
/// ([`crate::ops::replicate::replace_lost`], the route [`REPLACE_PATH`]).
#[derive(Debug, Default, serde::Serialize)]
pub struct ReplaceReport {
    /// Units whose lost replica was replaced from here.
    pub replaced: Vec<u64>,
    /// Units that already had the new replica in place of the lost one.
    pub already: usize,
    /// Units that could not be replaced, with the reason.
    pub failed: Vec<(u64, String)>,
}

/// The units a replacement of `dead` by `new` works on
/// ([`crate::ops::replicate::replace_lost`]).
#[derive(Debug, Default)]
pub(crate) struct ReplaceWork {
    /// Units this node holds that count `dead` as a voter.
    pub units: Vec<u64>,
    /// Units that already have `new` in place of `dead`.
    pub already: usize,
}

/// Checks a replacement's arguments, learns the new node's address, and
/// lists the units this node holds with `dead` among their voters.
///
/// # Errors
/// This node doesn't replicate, or the arguments name the same node.
pub(crate) fn replace_work(
    dead: u64,
    new: u64,
    new_addr: Option<SocketAddr>,
) -> Result<ReplaceWork> {
    let bad = |m: &str| SprigError::new(sprig_common::SprigCode::AdminRequestInvalid, m);
    let raft = RAFT
        .get()
        .ok_or_else(|| bad("this gateway's engine doesn't replicate"))?;
    let me = raft.node.node().id();
    if dead == new || dead == 0 || new == 0 || dead == me || new == me {
        return Err(bad(
            "dead and new must be two other nodes' ids, neither this node's",
        ));
    }
    if let Some(a) = new_addr {
        raft.transport.set_peer(new, a);
    }
    let node = raft.node.node();
    let mut work = ReplaceWork::default();
    let mut groups = node.groups();
    groups.sort_unstable();
    for g in groups {
        let Some(st) = node.status(g) else { continue };
        if st.voters.contains(&dead) || st.voters_outgoing.contains(&dead) {
            work.units.push(g);
        } else if st.voters.contains(&new) {
            work.already += 1;
        }
    }
    Ok(work)
}

/// Moves `unit`'s leadership to this node (a replacement runs on the
/// unit's leader), waiting until `deadline`. A unit whose leader is the
/// lost node (or no leader known) has its followers elect one first; this
/// node then asks for it. Blocks.
///
/// # Errors
/// Why the leadership isn't here by the deadline.
pub(crate) fn lead_for_replace(
    unit: u64,
    dead: u64,
    deadline: std::time::Instant,
) -> std::result::Result<(), String> {
    let raft = RAFT
        .get()
        .ok_or_else(|| "this gateway's engine doesn't replicate".to_owned())?;
    let engine = engine().map_err(|e| e.to_string())?;
    let node = raft.node.node();
    let u = sprig_engine::UnitId(unit);
    loop {
        if engine.leader_epoch(u) > 0 {
            return Ok(());
        }
        let st = node
            .status(unit)
            .ok_or_else(|| "the unit left this node".to_owned())?;
        let last = if st.is_leader {
            // Raft leads here; the engine is told once the leader's first
            // entry is applied.
            "this node leads the unit's Raft group; its first entry isn't applied yet".to_owned()
        } else {
            match st.leader {
                Some(l) if l == dead => {
                    // The lost node still counts as the leader here until
                    // the followers' election timeout runs out: campaign.
                    let _ = node.campaign(unit);
                    format!("the unit's leader is the lost node {dead}; campaigning")
                }
                None => {
                    let _ = node.campaign(unit);
                    "no leader known; campaigning".to_owned()
                }
                Some(l) => match node.request_leadership(unit) {
                    Err(e) => format!("asked node {l} for the leadership: {e}"),
                    Ok(()) => format!("asked node {l} for the leadership"),
                },
            }
        };
        if std::time::Instant::now() >= deadline {
            return Err(format!("its leadership didn't move here in time ({last})"));
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

/// Replaces `dead` with `new` in `unit`'s Raft group, on its leader (this
/// node), within `deadline`: learner, snapshot and log, one joint change.
/// Returns the group's voters after it. Blocks.
///
/// # Errors
/// What Raft refused or didn't finish in time; [`sprig_raft::RaftError::NotLeader`]
/// when the leadership moved away meanwhile (the caller takes it back and
/// tries again).
pub(crate) fn replace_in_raft(
    unit: u64,
    dead: u64,
    new: u64,
    deadline: std::time::Instant,
) -> std::result::Result<Vec<u64>, sprig_raft::RaftError> {
    let raft = RAFT.get().ok_or_else(|| {
        sprig_raft::RaftError::Invalid("this gateway's engine doesn't replicate".into())
    })?;
    let left = deadline.saturating_duration_since(std::time::Instant::now());
    raft.node
        .replace_replica(sprig_engine::UnitId(unit), dead, new, left)?;
    Ok(raft
        .node
        .node()
        .status(unit)
        .map(|s| s.voters)
        .unwrap_or_default())
}

/// On one replica of several: drops a tenant's cached catalog whenever its
/// unit applies an entry that writes the tenant's catalog records while
/// this node doesn't lead it. A follower's catalog records change through
/// replication, not through its own commits, so its cache would otherwise
/// keep what it first loaded (a tenant without the users added later, say)
/// and serve that after it takes the unit's leadership. Entries that write
/// only data (rows, documents, stream appends) leave the cache alone. Does
/// nothing on a one-node engine.
///
/// # Errors
/// The engine failed to open.
pub fn follow_catalogs(cache: sprig_catalog::TenantCache) -> Result<()> {
    if !replicated_from_env() {
        return Ok(());
    }
    let engine = engine()?;
    let from = engine.last_applied();
    engine.observe(
        Arc::new(FollowCatalogs {
            cache,
            engine: engine.downgrade(),
        }),
        from,
    )?;
    Ok(())
}

struct FollowCatalogs {
    cache: sprig_catalog::TenantCache,
    engine: sprig_engine::WeakEngine,
}

impl sprig_engine::ApplyObserver for FollowCatalogs {
    fn applied(&self, unit: sprig_engine::UnitId, entries: &[sprig_engine::log::LogEntry]) {
        // Partition groups carry stream appends only, no catalog rows.
        if unit == sprig_engine::NODE_UNIT || sprig_streams::seg::group_of_unit(unit.0).is_some() {
            return;
        }
        let Some(e) = self.engine.upgrade() else {
            return;
        };
        // A follower: its cached catalog reloads from what was applied,
        // and keeps serving until the reload is in.
        if e.leader_epoch(unit) == 0 && writes_catalog(unit.0, entries) {
            self.cache.applied(sprig_common::ids::TenantId(unit.0));
        }
    }
}

/// Whether any of `entries` writes `tenant`'s catalog records (an entry
/// that doesn't decode counts as one that does).
fn writes_catalog(tenant: u64, entries: &[sprig_engine::log::LogEntry]) -> bool {
    let prefix = crate::tenant::catalog_records::catalog_prefix(tenant);
    entries
        .iter()
        .filter(|e| !e.data.is_empty())
        .any(|e| sprig_engine::log::payload::writes_under(&e.data, &prefix).unwrap_or(true))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SE771: on an engine that doesn't replicate, a deleted tenant's keys
    /// go through its unit's log, and another tenant's stay.
    #[test]
    fn a_deleted_tenants_keys_go_on_a_one_node_engine() {
        use sprig_engine::keys::{KeyPrefix, kind};
        use sprig_engine::txn::{ReadMode, TxnOptions};
        let dir = std::env::temp_dir().join(format!(
            "sprig-gw-drop-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        let mut c = EngineConfig::new(&dir);
        c.store = StoreKind::Mem;
        c.checkpoint_interval = std::time::Duration::ZERO;
        let e = Engine::open(c).unwrap_or_else(|e| panic!("{e}"));
        let key = |t: u64, i: u32| {
            let mut k = KeyPrefix {
                tenant: t,
                shard: 0,
                object: 40,
                kind: kind::PRIMARY,
                index: 0,
            }
            .to_vec();
            k.extend_from_slice(&i.to_be_bytes());
            k
        };
        let mut tx = e
            .begin(TxnOptions::default())
            .unwrap_or_else(|e| panic!("{e}"));
        for i in 0..50 {
            tx.put(key(9_000_001, i), bytes::Bytes::from_static(b"v"))
                .unwrap_or_else(|e| panic!("{e}"));
        }
        tx.commit()
            .unwrap_or_else(|e| panic!("{e}"))
            .wait()
            .unwrap_or_else(|e| panic!("{e}"));
        let mut tx = e
            .begin(TxnOptions::default())
            .unwrap_or_else(|e| panic!("{e}"));
        tx.put(key(9_000_002, 1), bytes::Bytes::from_static(b"w"))
            .unwrap_or_else(|e| panic!("{e}"));
        tx.commit()
            .unwrap_or_else(|e| panic!("{e}"))
            .wait()
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(drop_tenant_data_here(&e, 9_000_001).0, 1);
        let get = |k: Vec<u8>| {
            let mut t = e
                .begin(TxnOptions::default())
                .unwrap_or_else(|e| panic!("{e}"));
            t.get(&k, ReadMode::Snapshot)
                .unwrap_or_else(|e| panic!("{e}"))
                .expect_ready()
                .unwrap_or_else(|e| panic!("{e}"))
        };
        assert!(get(key(9_000_001, 7)).is_none());
        assert!(get(key(9_000_002, 1)).is_some());
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn cfg(vars: &[(&str, &str)]) -> Result<EngineConfig> {
        config_from(
            |k| {
                vars.iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| (*v).to_owned())
            },
            None,
        )
    }

    /// SE680: under a cgroup memory limit and without `SPRIGDB_ENGINE_MB`,
    /// the engine takes 40% of the limit; an explicit value wins.
    #[test]
    fn the_engine_takes_a_share_of_the_memory_limit() {
        let lookup = |vars: &'static [(&'static str, &'static str)]| {
            move |k: &str| {
                vars.iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| (*v).to_owned())
            }
        };
        let c = config_from(lookup(&[]), Some(4 << 30)).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(c.budget.engine_mb, 4096 * 40 / 100);
        let c = config_from(lookup(&[]), Some(1 << 30)).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(c.budget.engine_mb, 409);
        let c = config_from(lookup(&[]), None).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(c.budget.engine_mb, 1024);
        let c = config_from(lookup(&[(MB_VAR, "2048")]), Some(4 << 30))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(c.budget.engine_mb, 2048);
    }

    #[test]
    fn settings_from_the_environment() {
        let d = cfg(&[]).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(d.data_dir, PathBuf::from("/var/lib/sprigdb/engine"));
        assert_eq!(d.store, StoreKind::Rocks);
        assert_eq!(d.budget.engine_mb, 1024);
        let c = cfg(&[(DIR_VAR, "/tmp/e"), (STORE_VAR, "mem"), (MB_VAR, " 256 ")])
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(c.data_dir, PathBuf::from("/tmp/e"));
        assert_eq!(c.store, StoreKind::Mem);
        assert_eq!(c.budget.engine_mb, 256);
        assert!(cfg(&[(STORE_VAR, "disk")]).is_err());
        assert!(cfg(&[(MB_VAR, "lots")]).is_err());
    }

    /// SE1619: a replicated node places units per tenant unless told
    /// `off`; a one-node engine never does.
    #[test]
    fn placement_is_on_by_default_on_a_replicated_node() {
        let peers = "1=127.0.0.1:26171,2=127.0.0.1:26172,3=127.0.0.1:26173";
        let placed = |v: Option<&str>| {
            placement_from(|k| match k {
                RAFT_ID_VAR => Some("2".to_owned()),
                RAFT_PEERS_VAR => Some(peers.to_owned()),
                PLACEMENT_VAR => v.map(str::to_owned),
                _ => None,
            })
        };
        assert!(placed(None));
        for v in ["on", "true", "1", "yes", "", " ON "] {
            assert!(placed(Some(v)), "{v:?}");
        }
        for v in ["off", "false", "0", "no", " Off "] {
            assert!(!placed(Some(v)), "{v:?}");
        }
        assert!(!placement_from(
            |k| (k == PLACEMENT_VAR).then(|| "on".to_owned())
        ));
    }

    fn raft(vars: &[(&str, &str)]) -> Result<Option<RaftSetup>> {
        raft_from(|k| {
            vars.iter()
                .find(|(n, _)| *n == k)
                .map(|(_, v)| (*v).to_owned())
        })
    }

    /// A node that replicates never takes Raft traffic over plain TCP
    /// unless its operator asked for that by name.
    #[test]
    fn plain_raft_needs_the_insecure_switch() {
        let three = "1=10.0.0.1:26171,2=10.0.0.2:26171,3=10.0.0.3:26171";
        let local = "1=127.0.0.1:26171,2=127.0.0.1:26172,3=127.0.0.1:26173";
        let setup = |vars: &[(&str, &str)]| {
            raft(vars)
                .unwrap_or_else(|e| panic!("{e}"))
                .unwrap_or_else(|| panic!("replicated"))
        };
        let check = |r: &RaftSetup, tls: bool, switch: Option<&str>| {
            plain_raft_refused(r, tls, |k| {
                (k == INSECURE_CLUSTER_VAR)
                    .then(|| switch.map(str::to_owned))
                    .flatten()
            })
        };
        for peers in [three, local] {
            let r = setup(&[(RAFT_ID_VAR, "2"), (RAFT_PEERS_VAR, peers)]);
            // No TLS, nothing said: refused, and the message names both
            // ways out.
            let why = check(&r, false, None)
                .unwrap_or_else(|e| panic!("{e}"))
                .unwrap_or_else(|| panic!("{peers}: a plain cluster started"));
            assert!(
                why.contains(RAFT_TLS_DIR_VAR) && why.contains(INSECURE_CLUSTER_VAR),
                "{why}"
            );
            for off in ["false", "0", "no", "off", "", " "] {
                assert!(
                    check(&r, false, Some(off))
                        .unwrap_or_else(|e| panic!("{e}"))
                        .is_some()
                );
            }
            // Mutual TLS, or the switch by name.
            assert_eq!(
                check(&r, true, None).unwrap_or_else(|e| panic!("{e}")),
                None
            );
            for on in ["true", "TRUE", "1", "yes", "on", " true "] {
                assert_eq!(
                    check(&r, false, Some(on)).unwrap_or_else(|e| panic!("{e}")),
                    None
                );
            }
            // A value that is neither isn't read as yes.
            assert!(check(&r, false, Some("maybe")).is_err());
        }
        // One node alone on loopback has nobody to listen to; on another
        // address, or joining a cluster, it does.
        let alone = setup(&[(RAFT_ID_VAR, "1"), (RAFT_PEERS_VAR, "1=127.0.0.1:26171")]);
        assert_eq!(
            check(&alone, false, None).unwrap_or_else(|e| panic!("{e}")),
            None
        );
        let open = setup(&[
            (RAFT_ID_VAR, "1"),
            (RAFT_PEERS_VAR, "1=127.0.0.1:26171"),
            (RAFT_LISTEN_VAR, "0.0.0.0:26171"),
        ]);
        assert!(
            check(&open, false, None)
                .unwrap_or_else(|e| panic!("{e}"))
                .is_some()
        );
        let joining = setup(&[
            (RAFT_ID_VAR, "1"),
            (RAFT_PEERS_VAR, "1=127.0.0.1:26171"),
            (RAFT_JOIN_VAR, "true"),
        ]);
        assert!(
            check(&joining, false, None)
                .unwrap_or_else(|e| panic!("{e}"))
                .is_some()
        );
    }

    #[test]
    fn replication_settings() {
        assert_eq!(raft(&[]).unwrap_or_else(|e| panic!("{e}")), None);
        let peers = "1=127.0.0.1:26171, 2=127.0.0.1:26172,3=127.0.0.1:26173";
        let r = raft(&[(RAFT_ID_VAR, "2"), (RAFT_PEERS_VAR, peers)])
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("replicated"));
        assert_eq!(r.id, 2);
        assert_eq!(r.peers.len(), 3);
        assert_eq!(r.listen.to_string(), "127.0.0.1:26172");
        let r = raft(&[
            (RAFT_ID_VAR, "1"),
            (RAFT_PEERS_VAR, peers),
            (RAFT_LISTEN_VAR, "0.0.0.0:26171"),
        ])
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("replicated"));
        assert_eq!(r.listen.to_string(), "0.0.0.0:26171");
        // Malformed: one without the other, an unlisted id, a duplicate,
        // a bad address, id 0.
        assert!(raft(&[(RAFT_ID_VAR, "1")]).is_err());
        assert!(raft(&[(RAFT_PEERS_VAR, peers)]).is_err());
        assert!(raft(&[(RAFT_ID_VAR, "4"), (RAFT_PEERS_VAR, peers)]).is_err());
        assert!(
            raft(&[
                (RAFT_ID_VAR, "1"),
                (RAFT_PEERS_VAR, "1=127.0.0.1:1,1=127.0.0.1:2")
            ])
            .is_err()
        );
        assert!(raft(&[(RAFT_ID_VAR, "1"), (RAFT_PEERS_VAR, "1=nowhere")]).is_err());
        assert!(raft(&[(RAFT_ID_VAR, "0"), (RAFT_PEERS_VAR, "0=127.0.0.1:1")]).is_err());
        // A replacement replica.
        let r = raft(&[
            (RAFT_ID_VAR, "2"),
            (RAFT_PEERS_VAR, peers),
            (RAFT_JOIN_VAR, "true"),
        ])
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("replicated"));
        assert!(r.join);
        assert!(
            raft(&[
                (RAFT_ID_VAR, "2"),
                (RAFT_PEERS_VAR, peers),
                (RAFT_JOIN_VAR, "maybe")
            ])
            .is_err()
        );
    }

    #[test]
    fn a_cut_file_lists_raft_ids() {
        assert_eq!(cut_ids("2, 3\n"), [2, 3].into());
        assert_eq!(cut_ids("4 5,x"), [4, 5].into());
        assert!(cut_ids("").is_empty());
    }

    #[test]
    fn only_catalog_writes_drop_a_followers_cached_catalog() {
        use sprig_engine::Cf;
        use sprig_engine::log::{LogEntry, Payload};
        let tenant = 28_306_000_001;
        let entry = |key: Vec<u8>| {
            let mut p = Payload::new();
            p.put(
                Cf::Data,
                &sprig_engine::keys::versioned(&key, sprig_engine::Ts(9)),
                b"v",
            );
            LogEntry::new(6, 7, p.into_bytes())
        };
        let mut cat = crate::tenant::catalog_records::catalog_prefix(tenant);
        cat.extend_from_slice(b"users/1");
        let mut row = sprig_engine::keys::KeyPrefix {
            tenant,
            shard: 0,
            object: 5,
            kind: sprig_engine::keys::kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        row.push(1);
        let other = crate::tenant::catalog_records::catalog_prefix(tenant + 1);
        assert!(writes_catalog(
            tenant,
            &[entry(row.clone()), entry(cat.clone())]
        ));
        assert!(!writes_catalog(tenant, &[entry(row)]));
        assert!(!writes_catalog(tenant, &[entry(other)]));
        // An empty entry (a new leader's) writes nothing; a malformed one
        // counts as a catalog write.
        assert!(!writes_catalog(tenant, &[LogEntry::new(6, 8, Vec::new())]));
        assert!(writes_catalog(tenant, &[LogEntry::new(6, 9, vec![1, 9])]));
    }

    /// SE1243: a produce waits for a unit's leadership when Metadata names
    /// this node: it leads the unit, or no replica here knows a leader yet
    /// (none started, or its first election is running) and the unit is
    /// named for this node or for whichever node starts it. The running
    /// election is the case SE1175 missed on three nodes: the produce had
    /// already started the replica, which knew no leader, so it was refused
    /// at once.
    #[test]
    fn a_produce_waits_while_the_named_node_elects_itself() {
        use UnitLeader::{Any, Here, Node, Unknown};
        let named = |st: Option<(bool, Option<u64>)>, n: UnitLeader| named_rule(st, || n);
        // No replica started yet: as Metadata names it (SE1175).
        assert!(named(None, Here));
        assert!(named(None, Any));
        assert!(!named(None, Node(2)));
        assert!(!named(None, Unknown));
        // The replica this produce started, in its first election.
        assert!(named(Some((false, None)), Here), "named here, electing");
        assert!(named(Some((false, None)), Any));
        assert!(!named(Some((false, None)), Node(2)), "named elsewhere");
        assert!(!named(Some((false, None)), Unknown));
        // Settled: whoever leads.
        assert!(named(Some((true, Some(1))), Node(2)));
        assert!(!named(Some((false, Some(2))), Here), "another node won");
    }

    #[test]
    fn partition_groups_and_their_preferred_leaders() {
        let peers = "1=127.0.0.1:26171,2=127.0.0.1:26172,3=127.0.0.1:26173";
        let groups = |vars: &[(&str, &str)]| {
            let vars: Vec<(String, String)> = vars
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            groups_from(|k| vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()))
        };
        assert_eq!(groups(&[]), 0, "one node: no groups");
        let repl = [(RAFT_ID_VAR, "1"), (RAFT_PEERS_VAR, peers)];
        assert_eq!(
            groups(&repl),
            3,
            "by default one per replica (writer thread on)"
        );
        let mut set = repl.to_vec();
        set.push((RAFT_LOG_THREAD_VAR, "false"));
        assert_eq!(groups(&set), 0, "none without the writer thread");
        set.push((STREAM_GROUPS_VAR, "auto"));
        assert_eq!(groups(&set), 0);
        set.pop();
        set.pop();
        set.push((STREAM_GROUPS_VAR, "AUTO"));
        assert_eq!(groups(&set), 3);
        set.pop();
        set.push((STREAM_GROUPS_VAR, "0"));
        assert_eq!(groups(&set), 0);
        set.pop();
        set.push((STREAM_GROUPS_VAR, "6"));
        assert_eq!(groups(&set), 6);
        set.pop();
        set.push((STREAM_GROUPS_VAR, "three"));
        assert_eq!(groups(&set), 0, "malformed: none");
        // A tenant's groups land on different replicas; tenant units have
        // no preference.
        let voters = [1, 2, 3];
        let leads: Vec<Option<u64>> = (0..3)
            .map(|g| preferred_leader(&voters, sprig_streams::seg::group_unit(7, g)))
            .collect();
        assert_eq!(leads, vec![Some(2), Some(3), Some(1)]);
        assert_eq!(preferred_leader(&voters, 7), None);
    }

    /// A unit this node hands over sends its refused writes back to their
    /// clients at once until the hand-off ends; other units keep retrying
    /// in place (SE1878).
    #[test]
    fn a_unit_being_handed_over_retries_elsewhere_until_the_guard_drops() {
        // Unit ids no other test hands over.
        let (a, b) = (u64::MAX - 11, u64::MAX - 12);
        assert!(!handing_off(a) && !retry_elsewhere(a));
        let ga = HandingOff::start(a);
        assert!(handing_off(a) && retry_elsewhere(a));
        assert!(!handing_off(b), "only the unit being handed over");
        {
            let _gb = HandingOff::start(b);
            assert!(handing_off(a) && handing_off(b));
        }
        assert!(handing_off(a) && !handing_off(b));
        drop(ga);
        assert!(!handing_off(a) && !retry_elsewhere(a));
    }
}
