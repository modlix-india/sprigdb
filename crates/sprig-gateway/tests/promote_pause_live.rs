//! A repeated, probabilistic probe of review20's M1: a move whose source
//! leads the unit stops between Promote and `HandOff`, and the target wins the
//! election, with entries in no archive.
//!
//! When a unit's leader L is the move's `from`, the move runs Promote, then
//! `HandOff`, then Remove and Finish (`ops/moves.rs`). The target `to` joins
//! as a learner by a snapshot, past the unit's archive head. Promote makes
//! it a voter (four voters); `HandOff` comes at least `WARM_FOR` (2 s) later.
//! Before the fix the archive pass (`archive_before_hand_off`) ran only in
//! `HandOff`, so if L stops in that window and `to` wins the election, `to`'s
//! archive takes over after its own log floor and logs an "archive gap"
//! warning (sprig-backup `archive.rs`): the entries between the old head and
//! `to`'s snapshot are in no archive. With the fix, Promote runs the archive
//! pass before `AddVoter`, and no gap is logged.
//!
//! `promote_pause_probe` makes a tenant, a table split four ways, and a
//! backup, then runs `PROBE_ATTEMPTS` (default 9) attempts. Each attempt
//! takes a settled shard unit and its leader L, forces an archive pass on L,
//! writes a burst of `PROBE_BURST` rows (default 600, 100 a statement) so the
//! shard's log runs past its archive head, starts a move from L to a node
//! with no copy, and polls L's `/admin/v1/engine/units` every
//! `PROBE_POLL_MS` (default 25) until `to` is a voter beside L. Then it runs
//! `stack.sh pause gwL`, waits up to 20 s for a new leader among the other
//! voters, runs `stack.sh cont gwL`, waits for the move to end and the unit
//! to settle, forces an archive pass on `to` (and the winner), and reads
//! every gateway's log written since the attempt began for "archive gap"
//! lines naming the unit.
//!
//! It prints one line an attempt, a table, and
//! `pp: attempts N, to won K, gaps when to won G`.
//!
//! Expected: on the old code, attempts where `to` won show a gap on `to`
//! (and the `exposed` column, `to`'s log floor past L's archive floor when
//! `to` became a voter, is yes in most attempts whoever won); on the new
//! code, no gap and `exposed` no.
//!
//! It is probabilistic: `to` wins only when its election timeout fires first
//! and its log is as up to date as the others'; either old voter can win
//! too, and then no gap is possible (it holds the entries). Over 9 attempts
//! `to` wins about a third of the time. Nothing here gates: the test fails
//! only when it can't run (setup errors).
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_SHARD_PLACEMENT=own SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on \
//!   SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on \
//!   SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIG_LIVE_BACKUP_DIR=$PWD/target/live-backups \
//!   SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 6
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh ctl settings set balancer.mode off --scope dc:dc-a --reason test --yes
//! eval "$(tools/live/stack.sh env live | grep '=' | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! # where gw<N>.log is, if the stack was started with SPRIG_LIVE_STATE
//! # (default: target/live-stack of this tree)
//! # export SPRIG_LIVE_STATE=...
//! PROBE_ATTEMPTS=9 cargo test -p sprig-gateway --test promote_pause_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::many_single_char_names,
    clippy::similar_names,
    missing_docs
)]

use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sprig_catalog::units;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const IGNORE: &str = "live: tools/live/stack.sh up 6 with placement on, own placement, a backup dir, balancer off, and a tenant";
const NODES: u64 = 6;
/// Rows written before the split.
const ROWS: u64 = 1200;
/// How many shards the table is split into.
const WAYS: u64 = 4;
/// How long `to` may take to become a voter after the move starts.
const VOTER_WAIT: Duration = Duration::from_secs(120);
/// How long the probe waits for a new leader while L is paused.
const ELECTION_WAIT: Duration = Duration::from_secs(20);
/// How long a move may take to end after L wakes.
const MOVE_END_WAIT: Duration = Duration::from_secs(180);
/// How long a unit may take to settle (one leader, Raft's voters the
/// descriptor's).
const SETTLE_WAIT: Duration = Duration::from_secs(60);
/// The two warnings an archive taking over past the archive's head logs
/// (sprig-backup `archive.rs`).
const GAP_LINES: [&str; 2] = [
    "archive gap: this node's floor had moved past the archive's head",
    "archive gap: nothing archived since the backup, and this node's log starts past it",
];

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

fn env_or(k: &str, default: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// `tools/live/stack.sh args...`; whether it succeeded.
fn stack(args: &[&str]) -> bool {
    std::process::Command::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tools/live/stack.sh"
    ))
    .args(args)
    .status()
    .is_ok_and(|s| s.success())
}

/// A paused gateway, continued when this is dropped (also when the test
/// panics while it is paused).
struct Paused(u64);

impl Drop for Paused {
    fn drop(&mut self) {
        let gw = format!("gw{}", self.0);
        if !stack(&["cont", &gw]) {
            println!("pp: stack.sh cont {gw} failed");
        }
    }
}

async fn stores() -> (Arc<dyn MetaStore>, Arc<dyn MetaStore>) {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    (global, dc)
}

async fn tenant_id(global: &dyn MetaStore, name: &str) -> u64 {
    let prefix = global.tier().key("tenants/").unwrap();
    let t0 = Instant::now();
    loop {
        let page = global
            .list(
                &prefix,
                sprig_meta::ListOpts {
                    limit: 10_000,
                    ..sprig_meta::ListOpts::default()
                },
            )
            .await
            .unwrap();
        for kv in page.kvs {
            if let Ok(r) =
                sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
                && r.body.name == name
            {
                return r.body.tenant_id;
            }
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "no tenant {name} in the directory"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// `tenant`'s unit descriptor, once it is written.
async fn descriptor(dc: &dyn MetaStore, tenant: u64) -> units::UnitDescriptor {
    let t0 = Instant::now();
    loop {
        if let Ok(Some(d)) = units::read(dc, tenant).await {
            return d;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "tenant {tenant}'s unit descriptor"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn http_addr(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_HTTP"))
}

/// One HTTP/1.0 request; `auth` as Basic. A connect over 2 s or an answer
/// over `wait` is `(0, null)`: a paused gateway accepts the connection (the
/// kernel does) and never answers.
async fn http(
    method: &str,
    addr: &str,
    path: &str,
    auth: Option<(&str, &str)>,
    body: Option<&Value>,
    wait: Duration,
) -> (u16, Value) {
    use base64::Engine as _;
    let b = body.map(Value::to_string).unwrap_or_default();
    let Ok(Ok(mut s)) =
        tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr)).await
    else {
        return (0, Value::Null);
    };
    let auth = auth.map_or_else(String::new, |(u, p)| {
        format!(
            "Authorization: Basic {}\r\n",
            base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"))
        )
    });
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n{auth}\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    if s.write_all(req.as_bytes()).await.is_err() {
        return (0, Value::Null);
    }
    let mut out = Vec::new();
    if tokio::time::timeout(wait, s.read_to_end(&mut out))
        .await
        .is_err()
    {
        return (0, Value::Null);
    }
    let text = String::from_utf8_lossy(&out);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (
        status,
        serde_json::from_str(body).unwrap_or_else(|_| Value::String(body.to_owned())),
    )
}

/// An admin route on gateway `n`.
async fn admin(n: u64, path: &str, body: &Value) -> (u16, Value) {
    http(
        "POST",
        &http_addr(n),
        path,
        None,
        Some(body),
        Duration::from_secs(120),
    )
    .await
}

/// Where the test's SQL goes: the tenant's home, as its app user.
struct Tenant {
    id: u64,
    gw: u64,
    user: String,
    pw: String,
}

/// SQL through the tenant's home, retried while the answer is retryable (a
/// leader moving: 39110, 39470, 39424, 39301, 1213, 1205, 503), up to two
/// minutes; it must succeed.
async fn sql(t: &Tenant, db: &str, q: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let r = http(
            "POST",
            &http_addr(t.gw),
            &format!("/v1/databases/{db}/sql:execute"),
            Some((&t.user, &t.pw)),
            Some(&json!({"sql": q, "max_rows": 100_000})),
            Duration::from_secs(120),
        )
        .await;
        let body = r.1.to_string();
        let retry = matches!(r.0, 0 | 429 | 503)
            || body.contains("39502")
            || ["1213", "1205", "39110", "39470", "39424", "39301"]
                .iter()
                .any(|c| body.contains(&format!("\"code\":{c}")));
        if !retry || Instant::now() > deadline {
            assert_eq!(r.0, 200, "{q}: {}", r.1);
            return r.1;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Rows `from..to` of `pp_db.t`, `per` a statement.
async fn insert_rows(t: &Tenant, from: u64, to: u64, per: u64) {
    let mut i = from;
    while i < to {
        let end = (i + per).min(to);
        let vals: Vec<String> = (i..end).map(|k| format!("({k}, 'v{k}')")).collect();
        sql(
            t,
            "pp_db",
            &format!("INSERT INTO t (id, v) VALUES {}", vals.join(",")),
        )
        .await;
        i = end;
    }
}

/// `shards:list` for `tenant` from the gateway that answers with the most
/// jobs (then objects).
async fn list(tenant: u64) -> Value {
    let mut best = Value::Null;
    let size = |v: &Value| {
        (
            v["jobs"].as_array().map_or(0, Vec::len),
            v["objects"].as_array().map_or(0, Vec::len),
        )
    };
    for n in 1..=NODES {
        let (st, v) = admin(
            n,
            "/admin/v1/engine/shards:list",
            &json!({"tenant": tenant}),
        )
        .await;
        if st == 200 && size(&v) >= size(&best) {
            best = v;
        }
    }
    best
}

async fn retired(tenant: u64, job: u64) {
    let t0 = Instant::now();
    loop {
        let mine: Vec<Value> = list(tenant).await["jobs"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|j| j["job"].as_u64() == Some(job))
            .collect();
        if !mine.is_empty() && mine.iter().all(|j| j["phase"] == "retired") {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "job {job} didn't cut over: {mine:?}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Gateway `n`'s `/admin/v1/engine/units` report (2 s at most: a paused
/// gateway gives none).
async fn units_of(n: u64) -> Option<Value> {
    let (st, v) = http(
        "GET",
        &http_addr(n),
        "/admin/v1/engine/units",
        None,
        None,
        Duration::from_secs(2),
    )
    .await;
    (st == 200).then_some(v)
}

/// `unit`'s entry in a units report.
fn entry(rep: &Value, unit: u64) -> Option<Value> {
    rep["units"]
        .as_array()?
        .iter()
        .find(|u| u["unit"].as_u64() == Some(unit))
        .cloned()
}

fn ids(v: &Value) -> Vec<u64> {
    let mut out: Vec<u64> = v
        .as_array()
        .map_or_else(Vec::new, |a| a.iter().filter_map(Value::as_u64).collect());
    out.sort_unstable();
    out
}

/// The node that says it leads `unit` (its own `leading`), skipping
/// `skip`, with its entry.
async fn leading(unit: u64, skip: &[u64]) -> Option<(u64, Value)> {
    for n in (1..=NODES).filter(|n| !skip.contains(n)) {
        if let Some(e) = units_of(n).await.and_then(|r| entry(&r, unit))
            && e["leading"] == true
        {
            return Some((n, e));
        }
    }
    None
}

/// `unit` with no move pending, one node leading it, and that node's Raft
/// voters the descriptor's: the descriptor and the leader, within
/// [`SETTLE_WAIT`].
async fn settled(
    dc: &dyn MetaStore,
    tenant: u64,
    unit: u64,
) -> Option<(units::UnitDescriptor, u64)> {
    let t0 = Instant::now();
    loop {
        if let Ok(Some(d)) = units::read_unit(dc, tenant, unit).await
            && d.moving.is_none()
            && let Some((l, e)) = leading(unit, &[]).await
        {
            let mut want = d.voters.clone();
            want.sort_unstable();
            if ids(&e["voters"]) == want && d.voters.contains(&l) {
                return Some((d, l));
            }
        }
        if t0.elapsed() > SETTLE_WAIT {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Gateway `n`'s log (`$SPRIG_LIVE_STATE/gw<n>.log`, default this tree's
/// `target/live-stack`, as tools/live/stack.sh places it).
fn log_path(n: u64) -> std::path::PathBuf {
    let dir = std::env::var("SPRIG_LIVE_STATE")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| concat!(env!("CARGO_MANIFEST_DIR"), "/../../target/live-stack").into());
    std::path::Path::new(&dir).join(format!("gw{n}.log"))
}

fn log_len(n: u64) -> u64 {
    std::fs::metadata(log_path(n)).map_or(0, |m| m.len())
}

/// What gateway `n` logged from byte `off` on (all of it if the log is
/// shorter: it was started again empty).
fn log_since(n: u64, off: u64) -> String {
    let Ok(mut f) = std::fs::File::open(log_path(n)) else {
        return String::new();
    };
    let len = f.metadata().map_or(0, |m| m.len());
    let _ = f.seek(SeekFrom::Start(if len >= off { off } else { 0 }));
    let mut buf = Vec::new();
    let _ = f.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

/// "archive gap" lines naming `unit` in `text` (JSON log lines, fields at
/// the top level): (lines of [`GAP_LINES`], any other archive gap line).
fn gaps_in(text: &str, unit: u64) -> (usize, usize) {
    let (mut named, mut other) = (0, 0);
    for line in text.lines().filter(|l| l.contains("archive gap")) {
        let v: Value = serde_json::from_str(line).unwrap_or(Value::Null);
        let field = v["unit"].as_u64().or_else(|| v["fields"]["unit"].as_u64());
        let ours = field.map_or_else(
            || {
                line.contains(&format!("\"unit\":{unit},"))
                    || line.contains(&format!("\"unit\":{unit}}}"))
            },
            |u| u == unit,
        );
        if !ours {
            continue;
        }
        if GAP_LINES.iter().any(|g| line.contains(g)) {
            named += 1;
        } else {
            other += 1;
        }
    }
    (named, other)
}

fn opt(v: Option<u64>) -> String {
    v.map_or_else(|| "-".into(), |x| x.to_string())
}

/// One attempt's record.
#[derive(Debug, Default)]
struct Attempt {
    k: u64,
    unit: u64,
    l: u64,
    to: u64,
    /// The voters before the move.
    voters: Vec<u64>,
    /// ms from the move's start until `to` was seen a voter on L.
    seen_ms: Option<u64>,
    /// ms from that sight until `stack.sh pause` returned.
    pause_ms: Option<u64>,
    /// L's `backup` log floor (about its archive head) when `to` was seen
    /// a voter.
    l_floor: Option<u64>,
    /// `to`'s log `trimmed_to` (its floor: where its snapshot put it).
    to_trimmed: Option<u64>,
    /// The first node that said it leads the unit after the pause.
    winner: Option<u64>,
    /// ms from the pause to that.
    elect_ms: Option<u64>,
    /// A `GAP_LINES` line naming the unit in `to`'s log.
    gap: bool,
    /// Other "archive gap" lines naming the unit: `gw<n>:<named>+<other>`.
    other_gaps: Vec<String>,
    /// How the move ended.
    ended: String,
    /// Why there was no pause, or anything odd.
    note: String,
}

impl Attempt {
    fn paused(&self) -> bool {
        self.pause_ms.is_some()
    }

    fn to_won(&self) -> bool {
        self.winner == Some(self.to)
    }

    fn winner_word(&self) -> String {
        match self.winner {
            _ if !self.paused() => "-".into(),
            None => "none".into(),
            Some(w) if w == self.to => format!("to({w})"),
            Some(w) => format!("old({w})"),
        }
    }

    /// `to`'s log starts past L's archive floor when it became a voter:
    /// the entries between them were in no archive, so a gap was possible.
    fn exposed(&self) -> Option<bool> {
        Some(self.to_trimmed? > self.l_floor?)
    }

    fn line(&self) -> String {
        format!(
            "{:>2} {:>20} {:>2} {:>2} {:<10} {:>6} {:>6} {:>8} {:>8} {:>3} {:<7} {:>6} {:<3} {:<14} {:<14} {}",
            self.k,
            self.unit,
            self.l,
            self.to,
            format!("{:?}", self.voters).replace(' ', ""),
            opt(self.seen_ms),
            opt(self.pause_ms),
            opt(self.l_floor),
            opt(self.to_trimmed),
            self.exposed().map_or("-", |e| if e { "yes" } else { "no" }),
            self.winner_word(),
            opt(self.elect_ms),
            match (self.paused(), self.gap) {
                (false, _) => "-",
                (true, true) => "yes",
                (true, false) => "no",
            },
            if self.other_gaps.is_empty() {
                "-".into()
            } else {
                self.other_gaps.join(",")
            },
            self.ended,
            self.note
        )
    }
}

const HEADER: &str = " # unit                  L to voters     seen_ms pause_ms l_floor to_trim exp winner  elect  gap other_gaps     ended          note";

/// One attempt (module docs).
async fn attempt(
    k: u64,
    t: &Tenant,
    dc: &dyn MetaStore,
    shards: &[u64],
    next_id: &mut u64,
) -> Attempt {
    let mut a = Attempt {
        k,
        ..Attempt::default()
    };
    let poll = Duration::from_millis(env_or("PROBE_POLL_MS", 25));
    let burst = env_or("PROBE_BURST", 600);

    // A settled shard, one whose leader isn't the tenant's home if any (a
    // pause there moves the tenant's own unit too).
    let mut picked = None;
    let mut fallback = None;
    for i in 0..shards.len() {
        let unit = shards[(usize::try_from(k).unwrap() + i) % shards.len()];
        let Some((d, l)) = settled(dc, t.id, unit).await else {
            println!("pp: #{k}: unit {unit} isn't settled");
            continue;
        };
        if l != t.gw {
            picked = Some((unit, d, l));
            break;
        }
        if fallback.is_none() {
            fallback = Some((unit, d, l));
        }
    }
    let Some((unit, d, l)) = picked.or(fallback) else {
        a.note = "no settled shard".into();
        return a;
    };
    let free: Vec<u64> = (1..=NODES).filter(|n| !d.holds(*n)).collect();
    if free.is_empty() {
        a.unit = unit;
        a.l = l;
        a.note = format!("no node without a copy: {d:?}");
        return a;
    }
    let to = free[usize::try_from(k).unwrap() % free.len()];
    a.unit = unit;
    a.l = l;
    a.to = to;
    a.voters.clone_from(&d.voters);
    println!(
        "pp: #{k}: unit {unit} voters {:?} led by {l}; moving {l} -> {to}",
        d.voters
    );
    let offsets: Vec<u64> = (1..=NODES).map(log_len).collect();

    // The archive head where L applied now, then a burst past it.
    let (st, v) = admin(l, "/admin/v1/engine/backups:archive", &json!({})).await;
    if st != 200 || v["failed"].as_array().is_some_and(|f| !f.is_empty()) {
        println!("pp: #{k}: archive pass on gw{l}: {st} {v}");
    }
    insert_rows(t, *next_id, *next_id + burst, 100).await;
    *next_id += burst;

    // The move, from the leader.
    let t0 = Instant::now();
    loop {
        match units::start_move_unit(dc, t.id, unit, l, to, "test: review20 M1 probe").await {
            Ok(_) => break,
            Err(e) => {
                if t0.elapsed() > Duration::from_secs(60) {
                    a.note = format!("move not started: {e}");
                    return a;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    let started = Instant::now();

    // `to` a voter beside L, on L's own report.
    let mut seen = None;
    let mut checked = Instant::now();
    while started.elapsed() < VOTER_WAIT {
        if let Some(e) = units_of(l).await.and_then(|r| entry(&r, unit)) {
            let voters = ids(&e["voters"]);
            if voters.contains(&to) {
                let at = Instant::now();
                a.seen_ms = Some(ms(started.elapsed()));
                a.l_floor = e["log"]["floors"]["backup"].as_u64();
                if voters.contains(&l) && e["leading"] == true {
                    seen = Some((at, voters));
                } else {
                    a.note = format!(
                        "to seen a voter with voters {voters:?}, gw{l} leading {}: no Promote window",
                        e["leading"]
                    );
                }
                break;
            }
        }
        if checked.elapsed() > Duration::from_secs(1) {
            checked = Instant::now();
            if let Ok(Some(d)) = units::read_unit(dc, t.id, unit).await
                && d.moving.is_none()
            {
                a.note = format!(
                    "the move ended before to was seen a voter: voters {:?}",
                    d.voters
                );
                break;
            }
        }
        tokio::time::sleep(poll).await;
    }
    if seen.is_none() && a.note.is_empty() {
        a.note = format!("to not a voter after {} s", VOTER_WAIT.as_secs());
    }

    if let Some((at, voters)) = seen {
        assert!(stack(&["pause", &format!("gw{l}")]), "stack.sh pause gw{l}");
        let guard = Paused(l);
        a.pause_ms = Some(ms(at.elapsed()));
        let paused = Instant::now();
        println!(
            "pp: #{k}: to {to} a voter {} ms after the move began; gw{l} paused {} ms later",
            opt(a.seen_ms),
            opt(a.pause_ms)
        );
        let others: Vec<u64> = voters.iter().copied().filter(|v| *v != l).collect();
        while paused.elapsed() < ELECTION_WAIT {
            for &n in &others {
                let Some(e) = units_of(n).await.and_then(|r| entry(&r, unit)) else {
                    continue;
                };
                if n == to && a.to_trimmed.is_none() {
                    a.to_trimmed = e["log"]["trimmed_to"].as_u64();
                }
                if a.winner.is_none() && e["leading"] == true {
                    a.winner = Some(n);
                    a.elect_ms = Some(ms(paused.elapsed()));
                }
            }
            if a.winner.is_some() && a.to_trimmed.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        drop(guard);
        println!(
            "pp: #{k}: winner {} after {} ms; gw{l} continued",
            a.winner_word(),
            opt(a.elect_ms)
        );
    }

    // The move's end.
    let t1 = Instant::now();
    a.ended = loop {
        if let Ok(Some(d)) = units::read_unit(dc, t.id, unit).await
            && d.moving.is_none()
        {
            break if d.voters.contains(&to) && !d.voters.contains(&l) {
                String::from("done")
            } else if d.voters.contains(&l) && !d.voters.contains(&to) {
                String::from("given up")
            } else {
                let voters = format!("{:?}", d.voters).replace(' ', "");
                format!("ended:{voters}")
            };
        }
        if t1.elapsed() > MOVE_END_WAIT {
            break String::from("still moving");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let after = settled(dc, t.id, unit).await;
    if after.is_none() {
        a.note = format!("{} unsettled after the move", a.note).trim().into();
    }

    // `to`'s archive takes over at its next pass as leader: forced here
    // where it (or the winner) still leads.
    let mut pass_on = vec![to];
    if let Some(w) = a.winner.filter(|w| *w != to && *w != l) {
        pass_on.push(w);
    }
    if let Some((_, n)) = &after
        && !pass_on.contains(n)
    {
        pass_on.push(*n);
    }
    for n in pass_on {
        let (st, v) = admin(n, "/admin/v1/engine/backups:archive", &json!({})).await;
        if st != 200 || v["failed"].as_array().is_some_and(|f| !f.is_empty()) {
            println!("pp: #{k}: archive pass on gw{n}: {st} {v}");
        }
    }
    tokio::time::sleep(Duration::from_secs(2)).await;

    for n in 1..=NODES {
        let (named, other) = gaps_in(
            &log_since(n, offsets[usize::try_from(n - 1).unwrap()]),
            unit,
        );
        if n == to {
            a.gap = named > 0;
            if other > 0 {
                a.other_gaps.push(format!("gw{n}:0+{other}"));
            }
        } else if named + other > 0 {
            a.other_gaps.push(format!("gw{n}:{named}+{other}"));
        }
    }
    a
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 6 with placement on, own placement, a backup dir, balancer off, and a tenant"]
async fn promote_pause_probe() {
    let attempts = env_or("PROBE_ATTEMPTS", 9);
    for n in 1..=NODES {
        assert!(
            log_path(n).is_file(),
            "gw{n}'s log at {} (set SPRIG_LIVE_STATE to the stack's state directory)",
            log_path(n).display()
        );
    }
    let (global, dc) = stores().await;
    let pw = var("SPRIG_LIVE_PASSWORD");
    let name = format!("pp{}", std::process::id());
    assert!(stack(&["tenant", &name, &pw]), "stack.sh tenant {name}");
    let id = tenant_id(global.as_ref(), &name).await;
    let home = descriptor(dc.as_ref(), id).await.home;
    let t = Tenant {
        id,
        gw: home,
        user: format!("{name}.app"),
        pw,
    };
    println!("pp: tenant {name} ({id}), its SQL and admin calls through its home gw{home}");

    sql(&t, "-", "DROP DATABASE IF EXISTS pp_db").await;
    sql(&t, "-", "CREATE DATABASE pp_db").await;
    let objects = |v: &Value| -> std::collections::BTreeSet<u64> {
        v["objects"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|o| o["object"].as_u64())
            .collect()
    };
    let before = objects(&list(id).await);
    sql(
        &t,
        "pp_db",
        "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(40) NOT NULL)",
    )
    .await;
    insert_rows(&t, 0, ROWS, 300).await;
    let after = objects(&list(id).await);
    let new: Vec<u64> = after.difference(&before).copied().collect();
    assert_eq!(
        new.len(),
        1,
        "the table's object: before {before:?}, after {after:?}"
    );
    let (st, v) = admin(
        t.gw,
        "/admin/v1/engine/shards:split",
        &json!({"tenant": id, "object": new[0], "ways": WAYS}),
    )
    .await;
    assert_eq!(st, 200, "split: {v}");
    retired(id, v["job"].as_u64().unwrap()).await;
    let shards: Vec<u64> = v["targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| {
            let s = u32::try_from(x["shard"].as_u64().unwrap()).unwrap();
            sprig_engine::shards::shard_unit(id, s).unwrap().0
        })
        .collect();
    println!("pp: table {} split {WAYS} ways: units {shards:?}", new[0]);
    tokio::time::sleep(Duration::from_secs(3)).await;

    // A backup, then a pass everywhere: every shard has an archive head (or
    // a backup) a take-over is checked against.
    let (st, v) = admin(
        t.gw,
        "/admin/v1/engine/backups:take",
        &json!({"tenant": id}),
    )
    .await;
    assert_eq!(st, 200, "backup: {v}");
    for n in 1..=NODES {
        let (st, v) = admin(n, "/admin/v1/engine/backups:archive", &json!({})).await;
        assert_eq!(st, 200, "archive pass on gw{n}: {v}");
    }

    let mut next_id = ROWS;
    let mut done = Vec::new();
    for k in 0..attempts {
        let a = attempt(k, &t, dc.as_ref(), &shards, &mut next_id).await;
        println!("pp: {HEADER}");
        println!("pp: {}", a.line());
        done.push(a);
        tokio::time::sleep(Duration::from_secs(env_or("PROBE_GAP_S", 5))).await;
    }

    println!("pp: attempts:");
    println!("pp: {HEADER}");
    for a in &done {
        println!("pp: {}", a.line());
    }
    let paused = done.iter().filter(|a| a.paused()).count();
    let to_won = done.iter().filter(|a| a.to_won()).count();
    let gaps_to_won = done.iter().filter(|a| a.to_won() && a.gap).count();
    let old_won = done
        .iter()
        .filter(|a| a.paused() && a.winner.is_some() && !a.to_won())
        .count();
    let gaps_old_won = done
        .iter()
        .filter(|a| a.paused() && a.winner.is_some() && !a.to_won() && a.gap)
        .count();
    let no_leader = done
        .iter()
        .filter(|a| a.paused() && a.winner.is_none())
        .count();
    let exposed = done.iter().filter(|a| a.exposed() == Some(true)).count();
    println!(
        "pp: paused {paused} of {}; an old voter won {old_won} (gaps on to {gaps_old_won}), \
         no leader in {} s {no_leader}; exposed (to's log floor past L's archive floor) {exposed}",
        done.len(),
        ELECTION_WAIT.as_secs()
    );
    println!(
        "pp: attempts {}, to won {to_won}, gaps when to won {gaps_to_won}",
        done.len()
    );
}
